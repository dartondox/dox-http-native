part of 'client.dart';

// PROTOTYPE, Linux only: the HTTP/1.1 engine of the client in Dart. Plain
// http://, whole answers. No TLS, HTTP/2, gzip, streams or connect race.

@Native<Int32 Function(Int32, Int32, Int32)>(symbol: 'socket', isLeaf: true)
external int _cSocket(int domain, int type, int protocol);
@Native<Int32 Function(Int32, Pointer<Uint8>, Uint32)>(
  symbol: 'connect',
  isLeaf: true,
)
external int _cConnect(int fd, Pointer<Uint8> address, int length);
@Native<Int32 Function(Int32, Int32, Int32, Pointer<Uint8>, Uint32)>(
  symbol: 'setsockopt',
  isLeaf: true,
)
external int _cSetOpt(int fd, int level, int name, Pointer<Uint8> v, int n);
@Native<Int32 Function(Int32, Int32, Int32, Pointer<Uint8>, Pointer<Uint8>)>(
  symbol: 'getsockopt',
  isLeaf: true,
)
external int _cGetOpt(
  int fd,
  int level,
  int name,
  Pointer<Uint8> v,
  Pointer<Uint8> n,
);
@Native<IntPtr Function(Int32, Pointer<Uint8>, Size, Int32)>(
  symbol: 'recv',
  isLeaf: true,
)
external int _cRecv(int fd, Pointer<Uint8> buf, int length, int flags);
@Native<IntPtr Function(Int32, Pointer<Uint8>, Size, Int32)>(
  symbol: 'send',
  isLeaf: true,
)
external int _cSend(int fd, Pointer<Uint8> buf, int length, int flags);
@Native<Int32 Function(Int32)>(symbol: 'close', isLeaf: true)
external int _cClose(int fd);
@Native<Int32 Function(Int32)>(symbol: 'epoll_create1', isLeaf: true)
external int _cEpollCreate(int flags);
@Native<Int32 Function(Int32, Int32, Int32, Pointer<Uint8>)>(
  symbol: 'epoll_ctl',
  isLeaf: true,
)
external int _cEpollCtl(int epfd, int op, int fd, Pointer<Uint8> event);
@Native<Int32 Function(Int32, Pointer<Uint8>, Int32, Int32)>(
  symbol: 'epoll_wait',
  isLeaf: true,
)
external int _cEpollNow(int epfd, Pointer<Uint8> events, int max, int ms);
@Native<Int32 Function(Int32, Pointer<Uint8>, Int32, Int32)>(
  symbol: 'epoll_wait',
)
external int _cEpollWait(int epfd, Pointer<Uint8> events, int max, int ms);
@Native<Int32 Function(Uint32, Int32)>(symbol: 'eventfd', isLeaf: true)
external int _cEventFd(int initval, int flags);
@Native<IntPtr Function(Int32, Pointer<Uint8>, Size)>(
  symbol: 'write',
  isLeaf: true,
)
external int _cWrite(int fd, Pointer<Uint8> buf, int length);
@Native<Pointer<Int32> Function()>(symbol: '__errno_location', isLeaf: true)
external Pointer<Int32> _cErrno();
@Native<Pointer<Uint8> Function(Size)>(symbol: 'malloc', isLeaf: true)
external Pointer<Uint8> _cMalloc(int size);
@Native<Void Function(Pointer<Uint8>)>(symbol: 'free', isLeaf: true)
external void _cFree(Pointer<Uint8> p);

const int _epIn = 1;
const int _epOut = 4;
const int _epOneShot = 1 << 30;
const int _epAdd = 1;
const int _epMod = 3;
const int _noSignal = 0x4000;
const int _againErr = 11;

final bool _packedEvent = Abi.current() == Abi.linuxX64;
final int _evSize = _packedEvent ? 12 : 16;
final int _evData = _packedEvent ? 4 : 8;

/// One connection of [_DartEngine].
class _DConn {
  _DConn(this.fd, this.pool);

  final int fd;
  final _DPool pool;
  _WholePending? req;

  bool connecting = true;
  bool wantOut = false;
  bool closed = false;

  /// It had an answer before: the server may have closed it.
  bool used = false;

  /// Bytes of the request that went out.
  int sent = 0;

  /// Bytes of an answer that is not whole yet.
  Uint8List? held;
  int heldLen = 0;

  // an answer whose length is known: its bytes go straight to [body]
  Uint8List? body;
  int bodyLen = 0;
  Uint8List? lines;
  int status = 0;
  bool keep = true;

  int idleSince = 0;
}

/// The connections to one address and port.
class _DPool {
  _DPool(this.address);

  final Uint8List address;
  final List<_DConn> idle = <_DConn>[];
}

/// The result of [_DartEngine._head].
class _DHead {
  int status = 0;
  int end = 0;
  int length = -1;
  bool chunked = false;
  bool keep = true;
  bool coded = false;
  late Uint8List lines;
}

class _DartEngine {
  _DartEngine(this.client) {
    _ep = _cEpollCreate(0x80000);
    _outer = _cEpollCreate(0x80000);
    _stopFd = _cEventFd(0, 0x80800);
    _ctl(_outer, _epAdd, _stopFd, _epIn);
    _ctl(_outer, _epAdd, _ep, 0);
    _port = RawReceivePort(_onWake)..keepIsolateAlive = false;
    Isolate.spawn(_helper, <Object>[_outer, _stopFd, _port.sendPort]);
  }

  final DoxHttpClient client;
  late final int _ep;
  late final int _outer;
  late final int _stopFd;
  late final RawReceivePort _port;

  final Map<int, _DPool> _pools = <int, _DPool>{};
  final Map<int, _DConn> _conns = <int, _DConn>{};
  int _busy = 0;
  bool _ticking = false;
  bool _armed = false;
  Timer? _sweeper;

  static const int _maxEvents = 256;
  final Uint8List _events = Uint8List(_maxEvents * 16);
  late final ByteData _ev = ByteData.sublistView(_events);
  final Uint8List _change = Uint8List(16);
  late final ByteData _ch = ByteData.sublistView(_change);
  static const int _bufSize = 1 << 18;
  final Uint8List _buf = Uint8List(_bufSize);
  final _DHead _h = _DHead();

  /// Sleeps in the kernel until [_ep] has events, posts one message.
  static void _helper(List<Object> args) {
    int outer = args[0] as int;
    int stop = args[1] as int;
    SendPort port = args[2] as SendPort;
    Pointer<Uint8> buf = _cMalloc(16 * 4);
    int data = Abi.current() == Abi.linuxX64 ? 4 : 8;
    int size = Abi.current() == Abi.linuxX64 ? 12 : 16;
    Isolate.current.setErrorsFatal(true);
    while (true) {
      int n = _cEpollWait(outer, buf, 4, 1000);
      for (int i = 0; i < n; i++) {
        if ((buf + i * size + data).cast<Int32>().value == stop) {
          _cClose(outer);
          _cClose(stop);
          _cFree(buf);
          return;
        }
        port.send(null);
      }
    }
  }

  void _ctl(int ep, int op, int fd, int events) {
    _ch.setUint32(0, events, Endian.host);
    _ch.setInt32(_evData, fd, Endian.host);
    _cEpollCtl(ep, op, fd, _change.address);
  }

  void submit(_WholePending req) {
    Uint8List raw = req.addresses[req.index].rawAddress;
    if (raw.length != 4) return client._fail(req, DoxHttpFailure.connectionFailed);
    int port = req.url.port;
    int key = (raw[0] << 40) | (raw[1] << 32) | (raw[2] << 24) | (raw[3] << 16) | port;
    _DPool pool = _pools[key] ??= _DPool(
      Uint8List(16)
        ..[0] = 2
        ..[2] = port >> 8
        ..[3] = port & 0xff
        ..setRange(4, 8, raw),
    );
    if (_busy++ == 0) {
      _port.keepIsolateAlive = true;
      DoxHttpClient._busy.add(client);
      _sweeper ??= Timer.periodic(const Duration(milliseconds: 100), _sweep);
    }
    if (pool.idle.isNotEmpty) {
      _DConn conn = pool.idle.removeLast();
      conn
        ..req = req
        ..sent = 0;
      _write(conn);
    } else {
      _open(pool, req);
    }
    if (!_ticking && !_armed) _arm();
  }

  void _open(_DPool pool, _WholePending req) {
    int fd = _cSocket(2, 0x80801, 0);
    if (fd < 0) return _done(req, 1);
    _ch.setInt32(0, 1, Endian.host);
    _cSetOpt(fd, 6, 1, _change.address, 4);
    _cConnect(fd, pool.address.address, 16);
    _DConn conn = _DConn(fd, pool)..req = req;
    _conns[fd] = conn;
    _ctl(_ep, _epAdd, fd, _epIn | _epOut);
    conn.wantOut = true;
  }

  void _write(_DConn conn) {
    Uint8List bytes = conn.req!.request;
    int sent = conn.sent;
    while (sent < bytes.length) {
      int n = sent == 0
          ? _cSend(conn.fd, bytes.address, bytes.length, _noSignal)
          : _cSend(
              conn.fd,
              Uint8List.sublistView(bytes, sent).address,
              bytes.length - sent,
              _noSignal,
            );
      if (n < 0) {
        int err = _cErrno().value;
        if (err != _againErr && err != 4) {
          // the read shows the close and gives the error
          break;
        }
        conn.sent = sent;
        if (!conn.wantOut) {
          conn.wantOut = true;
          _ctl(_ep, _epMod, conn.fd, _epIn | _epOut);
        }
        return;
      }
      sent += n;
    }
    conn.sent = sent;
    if (conn.wantOut) {
      conn.wantOut = false;
      _ctl(_ep, _epMod, conn.fd, _epIn);
    }
  }

  void _arm() {
    _armed = true;
    _ctl(_outer, _epMod, _ep, _epIn | _epOneShot);
  }

  void _onWake(Object? _) {
    _armed = false;
    if (!_ticking) _tick();
  }

  void _tick() {
    _ticking = false;
    if (client._closed) return;
    int n = _cEpollNow(_ep, _events.address, _maxEvents, 0);
    for (int i = 0; i < n; i++) {
      int at = i * _evSize;
      _DConn? conn = _conns[_ev.getInt32(at + _evData, Endian.host)];
      if (conn != null) _ready(conn, _ev.getUint32(at, Endian.host));
    }
    if (n > 0 && _busy > 0) {
      // more answers may wait: look again after a turn of the event loop
      _ticking = true;
      Timer.run(_tick);
    } else if (!_armed) {
      _arm();
    }
  }

  void _ready(_DConn conn, int events) {
    if (conn.connecting) {
      if (events & ~_epIn == 0) return;
      Uint8List v = Uint8List(4);
      Uint8List n = Uint8List(4)..[0] = 4;
      _cGetOpt(conn.fd, 1, 4, v.address, n.address);
      if (v[0] != 0 || v[1] != 0) return _lost(conn, 1);
      conn.connecting = false;
      _write(conn);
      return;
    }
    if (events & _epOut != 0 && conn.req != null) _write(conn);
    if (events & ~_epOut != 0) _read(conn);
  }

  void _read(_DConn conn) {
    while (!conn.closed) {
      Uint8List? body = conn.body;
      if (body != null) {
        int left = body.length - conn.bodyLen;
        int n = _cRecv(
          conn.fd,
          Uint8List.sublistView(body, conn.bodyLen).address,
          left,
          0,
        );
        if (n <= 0) return _noBytes(conn, n);
        conn.bodyLen += n;
        if (n == left) _finish(conn, conn.status, conn.lines!, body, conn.keep);
        return;
      }
      Uint8List buf = _buf;
      int n = _cRecv(conn.fd, buf.address, _bufSize, 0);
      if (n <= 0) return _noBytes(conn, n);
      if (conn.req == null) {
        // bytes with no request: the server is not in step
        return _drop(conn);
      }
      Uint8List? held = conn.held;
      if (held != null) {
        int total = conn.heldLen + n;
        if (total > held.length) {
          held = Uint8List(total * 2)..setRange(0, conn.heldLen, held);
          conn.held = held;
        }
        held.setRange(conn.heldLen, total, buf);
        conn.heldLen = total;
        buf = held;
        n = total;
      }
      _parse(conn, buf, n);
      return;
    }
  }

  void _noBytes(_DConn conn, int n) {
    if (n < 0) {
      int err = _cErrno().value;
      if (err == _againErr || err == 4) return;
    } else if (conn.held != null && _h.end >= 0) {
      // the end of a body with no length
      Uint8List held = conn.held!;
      int at = _head(held, conn.heldLen, conn.req!);
      if (at > 0 && _h.length < 0 && !_h.chunked) {
        return _finish(
          conn,
          _h.status,
          _h.lines,
          held.sublist(at, conn.heldLen),
          false,
        );
      }
    }
    _lost(conn, 3);
  }

  void _parse(_DConn conn, Uint8List buf, int n) {
    _WholePending req = conn.req!;
    int from = 0;
    int at = _head(buf, n, req);
    if (at < 0) return _lost(conn, 4);
    if (at == 0) return _hold(conn, buf, n);
    from = at;
    _DHead h = _h;
    if (h.coded) return _lost(conn, 4); // no gzip in the prototype
    if (h.length >= 0) {
      int have = n - from;
      if (have > h.length) return _lost(conn, 4);
      if (have == h.length) {
        return _finish(
          conn,
          h.status,
          h.lines,
          h.length == 0 ? _noLines : buf.sublist(from, n),
          h.keep,
        );
      }
      conn
        ..body = (Uint8List(h.length)..setRange(0, have, buf, from))
        ..bodyLen = have
        ..status = h.status
        ..lines = h.lines
        ..keep = h.keep
        ..held = null
        ..heldLen = 0;
      // the rest may be there: the next event reads it
      return;
    }
    if (h.chunked) {
      Uint8List? body = _chunks(buf, from, n);
      if (body == null) return _hold(conn, buf, n);
      return _finish(conn, h.status, h.lines, body, h.keep);
    }
    _hold(conn, buf, n); // the body ends with the connection
  }

  void _hold(_DConn conn, Uint8List buf, int n) {
    if (conn.held != null) return;
    conn
      ..held = (Uint8List(n * 2)..setRange(0, n, buf))
      ..heldLen = n;
  }

  /// The body in chunks from [p], or null when it is not whole.
  /// ponytail: starts again at the first chunk on each read; the real one
  /// keeps its place.
  static Uint8List? _chunks(Uint8List b, int p, int n) {
    BytesBuilder out = BytesBuilder();
    while (true) {
      int size = 0;
      while (true) {
        if (p >= n) return null;
        int c = b[p++];
        if (c == 0x0d) break;
        int digit = c <= 0x39 ? c - 0x30 : (c | 0x20) - 0x57;
        size = size << 4 | digit;
      }
      p++; // \n
      if (p + size + 2 > n) return null;
      if (size == 0) return out.takeBytes();
      out.add(Uint8List.sublistView(b, p, p + size));
      p += size + 2;
    }
  }

  /// Reads the head of an answer into [_h]. The place after it, 0 when it
  /// is not whole, -1 when it is not HTTP.
  int _head(Uint8List b, int n, _WholePending req) {
    _DHead h = _h;
    int p = 0;
    while (true) {
      // HTTP/1.x 200 OK
      if (n - p < 14) return 0;
      if (b[p] != 0x48 || b[p + 5] != 0x31 || b[p + 8] != 0x20) return -1;
      int status =
          (b[p + 9] - 0x30) * 100 + (b[p + 10] - 0x30) * 10 + b[p + 11] - 0x30;
      if (status < 100 || status > 999) return -1;
      h
        ..status = status
        ..length = -1
        ..chunked = false
        ..coded = false
        ..keep = b[p + 7] != 0x30;
      // `:reason\n`, then `name:value\n` with the name in lower case
      int max = n - p < 65536 ? n - p : 65536;
      Uint8List out = _scratch.length >= max ? _scratch : _scratch = Uint8List(max);
      int o = 0;
      p += 12;
      if (b[p] == 0x20) p++;
      out[o++] = 0x3a;
      while (true) {
        if (p >= n) return 0;
        int c = b[p++];
        if (c == 0x0a) break;
        if (c != 0x0d) out[o++] = c;
      }
      if (o == 1) {
        o = 0;
      } else {
        out[o++] = 0x0a;
      }
      bool whole = false;
      while (true) {
        if (p >= n) return 0;
        int c = b[p];
        if (c == 0x0d) {
          if (p + 1 >= n) return 0;
          p += 2;
          whole = true;
          break;
        }
        int start = o;
        while (true) {
          c = b[p++];
          if (p >= n) return 0;
          if (c == 0x3a) break;
          if (c >= 0x41 && c <= 0x5a) c |= 0x20;
          out[o++] = c;
        }
        int name = o - start;
        out[o++] = 0x3a;
        while (p < n && b[p] == 0x20) {
          p++;
        }
        int value = o;
        while (true) {
          if (p >= n) return 0;
          c = b[p++];
          if (c == 0x0d) break;
          out[o++] = c;
        }
        if (p >= n) return 0;
        if (b[p++] != 0x0a) return -1;
        // the few names that matter, by length first
        if (name == 14 && _is(out, start, 'content-length')) {
          int length = 0;
          for (int i = value; i < o; i++) {
            int digit = out[i] - 0x30;
            if (digit < 0 || digit > 9) return -1;
            length = length * 10 + digit;
          }
          if (o == value || (h.length >= 0 && h.length != length)) return -1;
          h.length = length;
        } else if (name == 17 && _is(out, start, 'transfer-encoding')) {
          h.chunked = true;
        } else if (name == 10 && _is(out, start, 'connection')) {
          if (out[value] | 0x20 == 0x63) h.keep = false; // close
        } else if (name == 16 && _is(out, start, 'content-encoding')) {
          h.coded = req.flags & DoxHttpClient._decode != 0;
        }
        out[o++] = 0x0a;
      }
      if (!whole) return 0;
      if (status < 200) continue; // 100 Continue, 103 Early Hints
      h.lines = out.sublist(0, o);
      if (h.chunked) h.length = -1;
      if (status == 204 ||
          status == 304 ||
          req.flags & DoxHttpClient._headOnly != 0) {
        h.length = 0;
        h.chunked = false;
      }
      h.end = p;
      return p;
    }
  }

  Uint8List _scratch = Uint8List(4096);

  static bool _is(Uint8List b, int at, String name) {
    for (int i = 0; i < name.length; i++) {
      if (b[at + i] != name.codeUnitAt(i)) return false;
    }
    return true;
  }

  void _finish(
    _DConn conn,
    int status,
    Uint8List lines,
    Uint8List body,
    bool keep,
  ) {
    _WholePending req = conn.req!;
    conn
      ..req = null
      ..used = true
      ..body = null
      ..held = null
      ..heldLen = 0;
    if (keep) {
      conn.idleSince = client._clock.elapsedMicroseconds;
      conn.pool.idle.add(conn);
    } else {
      _drop(conn);
    }
    _less();
    req.completer.complete(
      DoxHttpClientResponse._(req.url, status, lines, body)
        .._setSent(req.url, req.method, req.headers, req.body),
    );
  }

  void _less() {
    if (--_busy > 0) return;
    _port.keepIsolateAlive = false;
    DoxHttpClient._busy.remove(client);
  }

  /// The connection broke. Its request goes again when that is safe.
  void _lost(_DConn conn, int error) {
    _WholePending? req = conn.req;
    bool again =
        error == 3 &&
        conn.used &&
        conn.held == null &&
        conn.body == null &&
        req != null &&
        req.flags & DoxHttpClient._again != 0;
    conn.req = null;
    _drop(conn);
    if (req == null) return;
    if (again) return _open(conn.pool, req);
    _done(req, error);
  }

  void _done(_WholePending req, int error) {
    _less();
    client._failed(req, error);
  }

  void _drop(_DConn conn) {
    if (conn.closed) return;
    conn.closed = true;
    _conns.remove(conn.fd);
    conn.pool.idle.remove(conn);
    _cClose(conn.fd);
  }

  void _sweep(Timer timer) {
    int now = client._clock.elapsedMicroseconds;
    for (_DConn conn in _conns.values.toList()) {
      _WholePending? req = conn.req;
      if (req != null) {
        if (req.deadline != 0 && now >= req.deadline) _lost(conn, 2);
      } else if (now - conn.idleSince > 15000000) {
        _drop(conn);
      }
    }
    if (_conns.isEmpty) {
      timer.cancel();
      _sweeper = null;
    }
  }

  void close() {
    List<_DConn> all = _conns.values.toList();
    for (_DConn conn in all) {
      _WholePending? req = conn.req;
      conn.req = null;
      _drop(conn);
      if (req != null) {
        _less();
        client._fail(req, DoxHttpFailure.clientClosed);
      }
    }
    _sweeper?.cancel();
    Uint8List one = Uint8List(8)..[0] = 1;
    _cWrite(_stopFd, one.address, 8);
    _cClose(_ep);
    _port.close();
  }
}
