import 'dart:developer';
import 'dart:ffi';
import 'dart:io' show sleep;
import 'dart:isolate';
import 'dart:typed_data';

import 'libc.dart' as c;
import 'poller.dart';

/// What a [Waker] wakes.
abstract interface class Wakeable {
  /// A socket of its poller may be ready.
  void onWake();

  /// The time that it gave to [Waker.due] may have come. The waker forgot
  /// it: it gives the next one.
  void onDue();
}

/// Wakes the engines of an isolate when a socket is ready or a time comes
/// while the isolate is idle.
///
/// A helper isolate sleeps in a blocking (non-leaf) call. On Linux and macOS
/// it waits on an outer poller that has the poller of each engine as a
/// one-shot: it posts one message, and the engine arms it again (one leaf
/// call) when it goes idle. One helper serves all engines of the isolate. On
/// Windows it waits on an event that all sockets of an engine set, and each
/// engine has its own helper.
///
/// The helper also watches the first due time. A Dart timer can not do that:
/// it keeps the isolate alive, also when only idle connections are open.
///
/// The waker does not hold an engine: one that nobody uses can be collected.
/// When the isolate ends, a finalizer tells the helper to end.
final class Waker implements Finalizable {
  Waker._() {
    _words = c.malloc(_wordsSize).cast<Int64>();
    _words[0] = _never;
    _words[1] = 0;
    List<int> files;
    if (c.isWindows) {
      _kick = _createEvent(nullptr, 0, 0, nullptr);
      int stop = _createEvent(nullptr, 1, 0, nullptr);
      wakeEvent = _createEvent(nullptr, 1, 0, nullptr);
      _stop = stop;
      _stopper.attach(this, c.token(stop), detach: this);
      files = <int>[_kick, stop, wakeEvent];
    } else {
      // The helper reads one end. A byte is a kick, the end of the file is
      // the stop: the finalizer of the other end needs only a close.
      Int32List ends = Int32List(2);
      int rc = c.isMac
          ? _pipe(ends.address)
          : _pipe2(ends.address, 0x800 | 0x80000);
      if (rc != 0) {
        c.free(_words.cast());
        throw StateError('dox_http_client: no pipe');
      }
      if (c.isMac) {
        c.setFlags(ends[0]);
        c.setFlags(ends[1]);
      }
      _kick = _stop = ends[1];
      c.closer.attach(this, c.token(_stop), detach: this);
      _outer = Poller(forHelper: true)..set(ends[0], 0, pollIn);
      files = <int>[_outer.fd, ends[0]];
    }
    _port = RawReceivePort(_onMessage, 'dox_http_client')
      ..keepIsolateAlive = false;
    Isolate.spawn(
      c.isWindows ? _waitWindows : _wait,
      _Args(files, _words.address, _port.sendPort),
      debugName: 'dox_http_client waker',
    );
  }

  /// the waker of this isolate, or null (Linux and macOS)
  static Waker? _current;

  /// The waker for a new engine. Call [join] next.
  static Waker get() {
    if (c.isWindows) return Waker._();
    return _current ??= Waker._();
  }

  static const int _never = 0x7fffffffffffffff;

  /// how long a helper with no engine stays: a client for one request often
  /// comes after another one
  static const int _linger = 2000000;

  /// Shared with the helper, which frees it. 0: the due time in microseconds
  /// of [Timeline.now]. 1 (Windows): not 0 when the helper must watch the
  /// event of the sockets.
  late final Pointer<Int64> _words;
  static const int _wordsSize = 16;

  late final RawReceivePort _port;

  /// the files (Windows: events) that kick and stop the helper
  late final int _kick;
  late final int _stop;

  /// Linux and macOS: has the pollers of the engines
  late final Poller _outer;

  /// Windows: the event for the sockets of the engine
  int wakeEvent = 0;

  /// the engines by the fd of their poller
  final Map<int, WeakReference<Wakeable>> _engines =
      <int, WeakReference<Wakeable>>{};
  int _due = _never;
  int _busy = 0;
  bool _stopped = false;

  void join(Poller poller, Wakeable engine) {
    _engines[poller.fd] = WeakReference<Wakeable>(engine);
    if (!c.isWindows) _outer.oneShot(poller.fd, add: true);
  }

  /// The engine of [poller] is closed or was collected: closes [poller].
  void leave(Poller poller) {
    _engines.remove(poller.fd);
    poller.close();
    if (_engines.isNotEmpty || _stopped) return;
    if (c.isWindows) {
      _end();
    } else {
      due(Timeline.now + _linger);
    }
  }

  void _end() {
    _stopped = true;
    if (identical(_current, this)) _current = null;
    _port.close();
    // the helper closes its files and frees the words
    if (c.isWindows) {
      _stopper.detach(this);
      _setEvent(_stop);
    } else {
      c.closer.detach(this);
      c.close(_stop);
    }
  }

  /// An engine has requests, or it has none any more. Only requests keep the
  /// isolate alive.
  void busy(bool on) {
    _busy += on ? 1 : -1;
    if (_busy == (on ? 1 : 0)) _port.keepIsolateAlive = on;
  }

  /// Wake the engine of [poller] on the next event of it.
  void arm(Poller poller) {
    if (_stopped) return;
    if (c.isWindows) {
      _words[1] = 1;
      _setEvent(_kick);
    } else {
      _outer.oneShot(poller.fd);
    }
  }

  /// Call [Wakeable.onDue] at [at] (of [Timeline.now]) or before.
  void due(int at) {
    if (at >= _due || _stopped) return;
    _due = at;
    _words[0] = at;
    // The helper looks at the word once a second: only a near time needs a
    // kick. So a request with a usual timeout costs no call.
    if (at - Timeline.now >= _look) return;
    if (c.isWindows) {
      _setEvent(_kick);
    } else {
      _write(_kick, _words.cast(), 1);
    }
  }

  /// the longest sleep of the helper, in microseconds
  static const int _look = 1000000;

  void _onMessage(Object? id) {
    if (_stopped) return;
    if (id != _dueId) {
      // a late message for a closed engine finds nothing, or one with the
      // same number: one more look at its sockets
      _engines[id]?.target?.onWake();
      return;
    }
    _due = _never;
    _words[0] = _never;
    if (_engines.isEmpty) return _end();
    for (WeakReference<Wakeable> engine in _engines.values.toList()) {
      engine.target?.onDue();
    }
  }

  // ---- the helper isolate ----

  static const int _dueId = -1;

  /// How long to sleep, in milliseconds. A due time that came goes to the
  /// port once: [told] has the last one.
  static int _sleep(Pointer<Int64> words, List<int> told, SendPort port) {
    int due = words[0];
    if (due == _never || due == told[0]) return 1000;
    int left = due - Timeline.now;
    if (left > _look) return 1000;
    // up, so that a time a bit in the future does not spin
    if (left > 0) return (left + 999) ~/ 1000;
    told[0] = due;
    port.send(_dueId);
    return 1000;
  }

  static const int _maxWait = 16;

  /// ponytail: back in Dart once a second, also with nothing to do, so the
  /// VM can end this isolate at `exit()`: one thread wake a second.
  static void _wait(_Args args) {
    int outer = args.files[0];
    int kick = args.files[1];
    Pointer<Int64> words = Pointer<Int64>.fromAddress(args.words);
    // the events, and a timespec after them
    Pointer<Uint8> buf = c.malloc(_maxWait * 32 + 16);
    Pointer<Int64> time = (buf + _maxWait * 32).cast<Int64>();
    Pointer<Uint8> byte = c.malloc(64);
    List<int> told = <int>[0];
    int errors = 0;
    try {
      while (true) {
        int ms = _sleep(words, told, args.port);
        int n;
        if (c.isMac) {
          time[0] = ms ~/ 1000;
          time[1] = ms % 1000 * 1000000;
          n = _keventWait(outer, nullptr, 0, buf, _maxWait, time.cast());
        } else {
          n = _epollWait(outer, buf, _maxWait, ms);
        }
        if (n < 0) {
          // A signal is no error (the JIT profiler sends many). Another one
          // would come each time: then it must not spin.
          if (c.lastError() != c.eIntr && ++errors > 1000) {
            sleep(const Duration(milliseconds: 50));
          }
          continue;
        }
        errors = 0;
        for (int i = 0; i < n; i++) {
          int id = c.isMac
              ? (buf + i * 32).cast<Int64>().value
              : (buf + i * eventSize + eventDataAt).cast<Int32>().value;
          if (id != kick) {
            args.port.send(id);
          } else if (_readPipe(kick, byte, 64) == 0) {
            return;
          }
        }
      }
    } finally {
      c.free(buf);
      c.free(byte);
      c.free(words.cast());
      c.close(outer);
      c.close(kick);
    }
  }

  /// Windows: waits for a kick, the stop and, when armed, the event of the
  /// sockets.
  static void _waitWindows(_Args args) {
    Pointer<Int64> words = Pointer<Int64>.fromAddress(args.words);
    Pointer<IntPtr> events = c.malloc(3 * 8).cast<IntPtr>();
    // the stop first: the lowest index wins
    events[0] = args.files[1];
    events[1] = args.files[0];
    events[2] = args.files[2];
    List<int> told = <int>[0];
    try {
      while (true) {
        int ms = _sleep(words, told, args.port);
        int r = _waitForObjects(words[1] != 0 ? 3 : 2, events, 0, ms);
        if (r == 0) return;
        if (r == 2) {
          // off until the next arm
          words[1] = 0;
          args.port.send(args.files[2]);
        } else if (r == 0xffffffff) {
          // WAIT_FAILED: no spin
          sleep(const Duration(milliseconds: 50));
        }
      }
    } finally {
      for (int i = 0; i < 3; i++) {
        _closeHandle(events[i]);
      }
      c.free(events.cast());
      c.free(words.cast());
    }
  }
}

/// What a helper gets.
class _Args {
  _Args(this.files, this.words, this.port);

  /// Linux and macOS: the outer poller and the read end of the pipe.
  /// Windows: the events for a kick, the stop and the sockets.
  final List<int> files;
  final int words;
  final SendPort port;
}

@Native<Int32 Function(Pointer<Int32>)>(symbol: 'pipe', isLeaf: true)
external int _pipe(Pointer<Int32> ends);

@Native<Int32 Function(Pointer<Int32>, Int32)>(symbol: 'pipe2', isLeaf: true)
external int _pipe2(Pointer<Int32> ends, int flags);

@Native<IntPtr Function(Int32, Pointer<Uint8>, Size)>(
  symbol: 'write',
  isLeaf: true,
)
external int _write(int fd, Pointer<Uint8> buf, int length);

@Native<IntPtr Function(Int32, Pointer<Uint8>, Size)>(
  symbol: 'read',
  isLeaf: true,
)
external int _readPipe(int fd, Pointer<Uint8> buf, int length);

// The calls that wait. Not leaf calls: the VM runs GC, and the other
// isolates, while they wait.

@Native<Int32 Function(Int32, Pointer<Uint8>, Int32, Int32)>(
  symbol: 'epoll_wait',
)
external int _epollWait(int epfd, Pointer<Uint8> events, int max, int ms);

@Native<
  Int32 Function(
    Int32,
    Pointer<Uint8>,
    Int32,
    Pointer<Uint8>,
    Int32,
    Pointer<Uint8>,
  )
>(symbol: 'kevent')
external int _keventWait(
  int kq,
  Pointer<Uint8> changes,
  int nChanges,
  Pointer<Uint8> events,
  int nEvents,
  Pointer<Uint8> timeout,
);

@Native<Uint32 Function(Uint32, Pointer<IntPtr>, Int32, Uint32)>(
  symbol: 'WaitForMultipleObjects',
)
external int _waitForObjects(int n, Pointer<IntPtr> handles, int all, int ms);

@Native<IntPtr Function(Pointer<Void>, Int32, Int32, Pointer<Void>)>(
  symbol: 'CreateEventW',
  isLeaf: true,
)
external int _createEvent(
  Pointer<Void> attributes,
  int manualReset,
  int initialState,
  Pointer<Void> name,
);

@Native<Int32 Function(IntPtr)>(symbol: 'SetEvent', isLeaf: true)
external int _setEvent(int event);

@Native<Void Function(Pointer<Void>)>(symbol: 'SetEvent')
external void _setEventToken(Pointer<Void> event);

final NativeFinalizer _stopper = NativeFinalizer(
  Native.addressOf<NativeFinalizerFunction>(_setEventToken),
);

@Native<Int32 Function(IntPtr)>(symbol: 'CloseHandle', isLeaf: true)
external int _closeHandle(int handle);
