import 'dart:ffi';
import 'dart:typed_data';

import 'libc.dart' as c;

/// The readiness bits (the numbers of epoll; the events of kqueue and
/// WSAPoll are turned into them).
const int pollIn = 0x001;
const int pollOut = 0x004;
const int pollErr = 0x008;
const int pollHup = 0x010;

/// The readiness API of the OS, level triggered: epoll on Linux, kqueue on
/// macOS, WSAPoll on Windows. All calls are leaf calls that never block.
///
/// A finalizer closes [fd] when the isolate ends.
final class Poller implements Finalizable {
  /// Windows: [event] is the event that each socket of this poller sets, for
  /// the helper of `waker.dart` (it closes the event). [forHelper]: the
  /// helper closes this poller, not a finalizer.
  Poller({int event = 0, bool forHelper = false})
    : fd = c.isWindows ? event : (c.isMac ? _kqueue() : _epollCreate(0x80000)) {
    if (c.isWindows) return;
    if (fd < 0) throw StateError('dox_http_client: no poller');
    if (c.isMac) c.setFlags(fd);
    if (!forHelper) c.closer.attach(this, c.token(fd), detach: this);
  }

  /// the epoll or kqueue fd; on Windows the event
  final int fd;

  /// most events one [waitNow] gives
  static const int max = 256;

  /// the events of the last [waitNow]
  final Uint8List _events = Uint8List(max * _kevSize);
  late final ByteData _ev = ByteData.sublistView(_events);
  final Uint8List _change = Uint8List(2 * _kevSize);
  late final ByteData _ch = ByteData.sublistView(_change);

  /// [file] had interest in the events [old] and now has it in [now] (0:
  /// none). With no interest it gives no event at all, also no hang-up.
  void set(int file, int old, int now) {
    if (c.isWindows) return _winSet(file, now);
    if (c.isMac) {
      // both filters every time: a disabled filter stays added (no ENOENT)
      _kev(_ch, 0, file, _read, now & pollIn != 0 ? _on : _off);
      _kev(_ch, 1, file, _write, now & pollOut != 0 ? _on : _off);
      _kevent(fd, _change.address, 2, nullptr, 0, nullptr);
      return;
    }
    // epoll reports a hang-up also for no events: such a file is taken out
    _epoll(old == 0 ? _ctlAdd : (now == 0 ? _ctlDel : _ctlMod), file, now);
  }

  /// [file] (a poller) is ready once, then it is off until the next call.
  /// Not on Windows.
  void oneShot(int file, {bool add = false}) {
    if (c.isMac) {
      _kev(_ch, 0, file, _read, _on | _evOneShot);
      _kevent(fd, _change.address, 1, nullptr, 0, nullptr);
      return;
    }
    _epoll(add ? _ctlAdd : _ctlMod, file, pollIn | _oneShot);
  }

  void _epoll(int op, int file, int events) {
    _ch.setUint32(0, events, Endian.host);
    _ch.setUint32(4, 0, Endian.host);
    _ch.setInt32(eventDataAt, file, Endian.host);
    _epollCtl(fd, op, file, _change.address);
  }

  /// The ready files, without waiting: the count. Read each with [fdAt]
  /// and [eventsAt].
  int waitNow() {
    if (c.isWindows) return _winWait();
    int n = c.isMac
        ? _kevent(fd, nullptr, 0, _events.address, max, _zero.address)
        : _epollNow(fd, _events.address, max, 0);
    return n < 0 ? 0 : n;
  }

  int fdAt(int i) => c.isWindows
      ? _readyFd[i]
      : c.isMac
      ? _ev.getUint64(i * _kevSize, Endian.host)
      : _ev.getInt32(i * eventSize + eventDataAt, Endian.host);

  int eventsAt(int i) {
    if (c.isWindows) return _readyEvents[i];
    if (!c.isMac) return _ev.getUint32(i * eventSize, Endian.host);
    int at = i * _kevSize;
    int flags = _ev.getUint16(at + 10, Endian.host);
    if (flags & _evError != 0) return pollErr;
    bool write = _ev.getInt16(at + 8, Endian.host) == _write;
    return (write ? pollOut : pollIn) | (flags & _evEof != 0 ? pollHup : 0);
  }

  void close() {
    if (c.isWindows) return;
    c.closer.detach(this);
    c.close(fd);
  }

  /// [file] is about to close. Windows drops it from the list; epoll and
  /// kqueue drop a closed file themselves.
  void remove(int file) {
    if (!c.isWindows) return;
    int? i = _slot.remove(file);
    if (i == null) return;
    int last = --_count;
    if (i == last) return;
    // the last entry moves into the hole
    _slot[_list.getInt64(last * 16, Endian.host)] = i;
    _fds.setRange(i * 16, i * 16 + 16, _fds, last * 16);
  }

  // ---- Windows: WSAPoll over a list, WSAEventSelect for the helper ----

  /// WSAPOLLFD {SOCKET fd 8; SHORT events 2; SHORT revents 2} (16 bytes
  /// with the padding)
  Uint8List _fds = Uint8List(c.isWindows ? 64 * 16 : 0);
  late ByteData _list = ByteData.sublistView(_fds);
  int _count = 0;
  late final Map<int, int> _slot = <int, int>{};
  late final Int64List _readyFd = Int64List(max);
  late final Int32List _readyEvents = Int32List(max);

  static const int _pollRdNorm = 0x100;
  static const int _pollRdBand = 0x200;
  static const int _pollWrNorm = 0x10;

  void _winSet(int file, int events) {
    // WSAPoll reports a hang-up also for no events
    if (events == 0) return remove(file);
    int? i = _slot[file];
    if (i == null) {
      if (_count * 16 == _fds.length) {
        _fds = Uint8List(_fds.length * 2)..setAll(0, _fds);
        _list = ByteData.sublistView(_fds);
      }
      i = _slot[file] = _count++;
      _list.setInt64(i * 16, file, Endian.host);
      _list.setInt32(i * 16 + 12, 0, Endian.host);
      // read, write, connect and close set the event
      c.wsaEventSelect(file, fd, 1 | 2 | 16 | 32);
    }
    int want =
        (events & pollIn != 0 ? _pollRdNorm : 0) |
        (events & pollOut != 0 ? _pollWrNorm : 0);
    _list.setInt16(i * 16 + 8, want, Endian.host);
    _list.setInt16(i * 16 + 10, 0, Endian.host);
  }

  /// the slot where the next scan of [_winWait] starts
  int _scanFrom = 0;

  int _winWait() {
    // before the poll: an event after it sets it again for the helper
    _resetEvent(fd);
    if (_count == 0) return 0;
    if (c.wsaPoll(_fds.address, _count, 0) <= 0) return 0;
    // From where the last scan stopped: WSAPoll keeps no order, so a scan
    // from slot 0 each time never got past [max] ready sockets.
    int got = 0;
    int from = _scanFrom % _count;
    int k = 0;
    for (; k < _count && got < max; k++) {
      int at = (from + k) % _count * 16;
      int r = _list.getInt16(at + 10, Endian.host);
      if (r == 0) continue;
      int ev = 0;
      if (r & (_pollRdNorm | _pollRdBand) != 0) ev |= pollIn;
      if (r & _pollWrNorm != 0) ev |= pollOut;
      if (r & 0x2 != 0) ev |= pollHup;
      if (r & (0x1 | 0x4) != 0) ev |= pollErr;
      _readyFd[got] = _list.getInt64(at, Endian.host);
      _readyEvents[got++] = ev;
    }
    _scanFrom = from + k;
    return got;
  }
}

@Native<Int32 Function(IntPtr)>(symbol: 'ResetEvent', isLeaf: true)
external int _resetEvent(int event);

// ---- epoll (Linux) ----

/// `struct epoll_event` is packed on x86_64 (12 bytes, data at byte 4) and
/// naturally aligned elsewhere (16 bytes, data at byte 8). The fd is in the
/// low 32 bits of the data.
final bool _packed = Abi.current() == Abi.linuxX64;
final int eventSize = _packed ? 12 : 16;
final int eventDataAt = _packed ? 4 : 8;

const int _oneShot = 1 << 30;
const int _ctlAdd = 1;
const int _ctlDel = 2;
const int _ctlMod = 3;

@Native<Int32 Function(Int32)>(symbol: 'epoll_create1', isLeaf: true)
external int _epollCreate(int flags);

@Native<Int32 Function(Int32, Int32, Int32, Pointer<Uint8>)>(
  symbol: 'epoll_ctl',
  isLeaf: true,
)
external int _epollCtl(int epfd, int op, int fd, Pointer<Uint8> event);

/// epoll_wait with a timeout of 0 only: it never blocks.
@Native<Int32 Function(Int32, Pointer<Uint8>, Int32, Int32)>(
  symbol: 'epoll_wait',
  isLeaf: true,
)
external int _epollNow(int epfd, Pointer<Uint8> events, int max, int ms);

// ---- kqueue (macOS) ----

/// `struct kevent` on 64-bit macOS: ident 8, filter 2, flags 2, fflags 4,
/// data 8, udata 8
const int _kevSize = 32;
const int _read = -1; // EVFILT_READ
const int _write = -2; // EVFILT_WRITE
const int _evOneShot = 0x10;
const int _evError = 0x4000;
const int _evEof = 0x8000;
const int _on = 0x1 | 0x4; // EV_ADD, EV_ENABLE
const int _off = 0x1 | 0x8; // EV_ADD, EV_DISABLE

/// a timeout of 0
final Uint8List _zero = Uint8List(16);

void _kev(ByteData d, int i, int ident, int filter, int flags) {
  int at = i * _kevSize;
  d.setUint64(at, ident, Endian.host);
  d.setInt16(at + 8, filter, Endian.host);
  d.setUint16(at + 10, flags, Endian.host);
  d.setUint32(at + 12, 0, Endian.host);
  d.setInt64(at + 16, 0, Endian.host);
  d.setUint64(at + 24, 0, Endian.host);
}

@Native<Int32 Function()>(symbol: 'kqueue', isLeaf: true)
external int _kqueue();

@Native<
  Int32 Function(
    Int32,
    Pointer<Uint8>,
    Int32,
    Pointer<Uint8>,
    Int32,
    Pointer<Uint8>,
  )
>(symbol: 'kevent', isLeaf: true)
external int _kevent(
  int kq,
  Pointer<Uint8> changes,
  int nChanges,
  Pointer<Uint8> events,
  int nEvents,
  Pointer<Uint8> timeout,
);
