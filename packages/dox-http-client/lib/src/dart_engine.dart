part of 'client.dart';

/// Where a [_DConn] is in its answer.
const int _mHead = 0;

/// a body with a length
const int _mLength = 1;
const int _mChunked = 2;

/// a body that ends with the connection
const int _mEnd = 3;

/// The errors of a request, as in native/src/client.rs. The parsers of
/// answer.dart give 4 (bad) and 5 (too big).
const int _eConnect = 1;
const int _eTimeout = 2;
const int _eClosed = 3;
const int _eBad = 4;
const int _eTooBig = 5;
const int _eTls = 6;

/// A coded body, and no library to decode it.
const int _eCoded = 7;

/// One connection of [_DartEngine]. It has one request at a time.
class _DConn implements Finalizable {
  _DConn(this.pool);

  final _DPool pool;

  /// The socket, -1 while a race runs. A finalizer closes it when nobody
  /// uses the client any more, and when the isolate ends.
  int fd = -1;

  /// the poll events it has interest in
  int events = 0;
  _Pending? req;

  /// The tick in which it opened its last socket. An event of that tick is
  /// for an old socket with the same number.
  int born = 0;

  /// The connect goes on, as a race when it has more than one address.
  bool connecting = true;

  /// TLS of an `https://` connection, from the end of its connect on.
  Tls? tls;

  /// The TLS handshake goes on: the certificate is not checked yet.
  bool shaking = false;

  /// TLS has records that the socket did not take yet.
  bool waits = false;

  /// It is in [_DartEngine._looks].
  bool looks = false;
  _DRace? race;

  /// how many addresses the connect tried, 0 when it had only one
  int tried = 0;
  bool closed = false;

  /// It had an answer before: the server may have closed it.
  bool used = false;

  /// when its last answer was whole
  int idleSince = 0;

  // the request

  /// The bytes to send: out[0, outLen). [sent] of them went out.
  Uint8List out = _noLines;
  int outLen = 0;
  int sent = 0;

  /// Not all of the request is out.
  bool get unsent => sent < outLen || waits;

  /// a send failed: the read shows why
  bool broken = false;

  // a request with a body stream

  /// All bytes that went out, how many of them the request knows, and how
  /// many bytes of chunk framing are in the request so far.
  int wrote = 0;
  int told = 0;
  int framing = 0;

  /// The body did not end yet, or the caller stopped it.
  bool more = false;
  bool aborted = false;

  // the answer
  int mode = _mHead;

  /// bytes that wait for more: a head or a chunk line that is not whole
  Uint8List? held;
  int heldLen = 0;

  int status = 0;
  Uint8List lines = _noLines;
  bool keep = false;

  /// the length of the body, for [_mLength]
  int length = 0;
  ChunkReader? chunks;

  /// The body so far: body[0, bodyLen). A streamed answer has only the
  /// count.
  Uint8List? body;
  int bodyLen = 0;

  // a body to decode

  /// [Decoder.gzip], [Decoder.brotli], or 0: the body stays as it is.
  int coding = 0;

  /// For a streamed body, with the count of decoded bytes.
  Decoder? decoder;
  int decoded = 0;

  /// The listener has enough: these coded bytes wait. [restWhole]: they are
  /// the last ones, and [restClean]: no byte came after them.
  Uint8List? rest;
  bool restWhole = false;
  bool restClean = false;
}

/// The connect race of a connection with more than one address (RFC 8305):
/// when an address has not connected after [_DartEngine._raceDelay], the
/// next one starts too. One that fails starts the next one at once. The
/// first one that connects wins.
class _DRace {
  _DRace(this.total);

  /// how many addresses there are, and the place of the next one
  final int total;
  int next = 0;

  /// when the next one starts
  int nextAt = 0;
  final List<_DDial> dials = <_DDial>[];
}

/// One connect of a race.
class _DDial implements Finalizable {
  _DDial(this.fd, this.place);

  final int fd;
  final int place;
}

/// The connections to one address and port. For `https://` also to one server
/// name: the certificate of a connection was checked for that name only.
class _DPool {
  _DPool(this.key, this.address, this.port, this.host);

  /// its key in [_DartEngine._pools]
  final int key;
  final Uint8List address;
  final int port;

  /// the host of the URL for `https://`, null for `http://`
  final String? host;
  final List<_DConn> idle = <_DConn>[];

  /// open connections, busy and idle
  int count = 0;

  /// requests that wait for a connection
  Queue<_Pending>? queue;

  /// [_DartEngine._pump] works on it
  bool pumping = false;
}

/// The HTTP/1.1 engine in Dart, on the sockets of the OS. TLS and the decoding
/// of bodies are in the native library, see native.dart.
///
/// All work is in [submit] (the request goes out at once) and in [_tick],
/// which reads the sockets that are ready. After a tick with events the next
/// one comes after a turn of the event loop. Else the [Waker] wakes the
/// engine.
///
/// Code of the user (a listener, the source of a body) can run inside of the
/// calls to a [_StreamPending]. It can start or stop requests and close the
/// client: after such a call, the state of the connection is checked again.
class _DartEngine implements Wakeable {
  _DartEngine(
    this.client,
    int maxPerHost,
    int maxBody,
    Duration idleTimeout,
    this._context,
  ) : _maxPerHost = maxPerHost < 0 ? 0 : maxPerHost,
      _maxWhole = maxBody <= 0 || maxBody > _bodyLimit ? _bodyLimit : maxBody,
      _maxStream = maxBody <= 0 ? noLimit : maxBody,
      _idleTime = idleTimeout.inMicroseconds {
    _waker = Waker.get();
    _poller = Poller(event: _waker.wakeEvent);
    _waker.join(_poller, this);
    _collected.attach(this, (_waker, _poller), detach: this);
  }

  final DoxHttpClient client;

  /// Null before the first `https://` connection of a client with no
  /// certificates of its own.
  TlsContext? _context;
  late final Waker _waker;
  late final Poller _poller;

  /// For a client that was collected. The finalizers of its connections
  /// close them.
  static final Finalizer<(Waker, Poller)> _collected =
      Finalizer<(Waker, Poller)>(((Waker, Poller) of) => of.$1.leave(of.$2));

  final int _maxPerHost;

  /// The biggest body of a whole answer, and of a streamed one.
  final int _maxWhole;
  final int _maxStream;

  /// The biggest whole body when the caller gives no limit: 4 GiB, as in the
  /// Rust engine.
  static const int _bodyLimit = 0xffffffff - maxHead - 24;

  /// 0 or less: idle connections stay open.
  final int _idleTime;

  final Map<int, _DPool> _pools = <int, _DPool>{};

  /// The connections by socket. One that connects can have more sockets.
  final Map<int, _DConn> _conns = <int, _DConn>{};

  /// requests with no whole answer
  int _busy = 0;

  /// how many connections connect
  int _connecting = 0;

  /// counts the ticks
  int _turn = 0;

  /// A tick runs, or a timer for one does.
  bool _ticking = false;

  /// The waker will call [onWake].
  bool _armed = false;

  /// The first time that something is due, in microseconds of the clock of
  /// the client. What was due can be over by then.
  int _due = _never;
  static const int _never = 0x7fffffffffffffff;

  /// The clock of the waker at time 0 of the clock of the client.
  late final int _clockStart = Timeline.now - client._clock.elapsedMicroseconds;

  /// How long an address has to connect before the next one starts too.
  static const int _raceDelay = 250000;

  /// Idle connections are checked at most this often.
  static const int _sweepStep = 1000000;

  static const int _bufSize = 1 << 18;
  final Uint8List _buf = Uint8List(_bufSize);

  /// macOS and Windows take no length over 31 bits
  static const int _readMax = 1 << 30;

  /// for the look at an idle connection
  final Uint8List _one = Uint8List(1);
  final AnswerHead _head = AnswerHead();

  /// A streamed answer holds at most this many bytes that its listener did
  /// not get.
  static const int _high = 256 * 1024;

  /// The first piece of memory for a big body. The server can say any
  /// length, so the rest comes only when this much is there.
  static const int _firstBody = 64 << 20;

  /// the streams that got parts in this tick
  final List<_StreamPending> _touched = <_StreamPending>[];

  /// The connections that have more bytes, but no event will say it: TLS or
  /// a decoder holds them. The next tick goes on with them.
  List<_DConn> _looks = <_DConn>[];

  /// for the TLS records of one read
  late final Uint8List _raw = Uint8List(_rawSize);
  static const int _rawSize = 1 << 17;

  /// for one part of a decoded body
  late final Uint8List _part = Uint8List(_partSize);
  static const int _partSize = 1 << 16;

  // ---- the requests ----

  void submit(_Pending req) {
    if (_busy++ == 0) {
      _waker.busy(true);
      DoxHttpClient._busy.add(client);
    }
    if (req is _StreamPending) req.handed = req.request.length;
    // the timeout of an upload starts again each time bytes go out
    if (req.uploadWait != 0) {
      req.deadline = client._clock.elapsedMicroseconds + req.uploadWait;
    }
    if (req.deadline != 0) _dueAt(req.deadline);
    _begin(
      _pool(
        req.addresses[req.index].rawAddress,
        req.url.port,
        req.flags & DoxHttpClient._tls != 0 ? req.url.host : null,
      ),
      req,
    );
    if (!_ticking && !_armed && !client._closed) _arm();
  }

  /// The pool of an address. The key of an IPv4 address is the address and
  /// the port. That of an IPv6 address or of `https://` is a hash: the next
  /// key when another one has it.
  _DPool _pool(Uint8List address, int port, String? host) {
    int key = port;
    if (address.length == 4) {
      for (int i = 0; i < 4; i++) {
        key = key << 8 | address[i];
      }
    } else {
      for (int i = 0; i < address.length; i++) {
        key = (key * 31 + address[i]) & 0xffffffffffff;
      }
      key |= 1 << 60;
    }
    if (host != null) key = (key ^ host.hashCode << 20) | 1 << 61;
    while (true) {
      _DPool? pool = _pools[key];
      if (pool == null) return _pools[key] = _DPool(key, address, port, host);
      if (pool.port == port &&
          pool.host == host &&
          _same(pool.address, address)) {
        return pool;
      }
      key++;
    }
  }

  static bool _same(Uint8List a, Uint8List b) {
    if (a.length != b.length) return false;
    for (int i = 0; i < a.length; i++) {
      if (a[i] != b[i]) return false;
    }
    return true;
  }

  /// Sends [req] on an idle connection or on a new one, or lets it wait.
  void _begin(_DPool pool, _Pending req) {
    while (pool.idle.isNotEmpty) {
      _DConn conn = pool.idle.removeLast();
      // Read first. The server may have closed the connection, or sent
      // bytes nobody asked for: they must not become the answer to this
      // request.
      Tls? tls = conn.tls;
      bool quiet = tls != null
          ? tls.read(_raw, _one, 0, 1) == TlsResult.wait
          : c.recv(conn.fd, _one, 1) < 0 && c.isWait(c.errno());
      if (!quiet) {
        _drop(conn);
        continue;
      }
      _assign(conn, req);
      _write(conn);
      return;
    }
    if (_maxPerHost == 0 || pool.count < _maxPerHost) {
      _open(pool, req);
    } else {
      (pool.queue ??= Queue<_Pending>()).addLast(req);
    }
  }

  void _assign(_DConn conn, _Pending req) {
    req.conn = conn;
    conn
      ..req = req
      ..out = req.request
      ..outLen = req.request.length
      ..sent = 0;
    if (req.flags & DoxHttpClient._upload != 0) {
      conn
        ..wrote = 0
        ..told = 0
        ..framing = 0
        ..aborted = false
        ..more = true;
    }
  }

  /// Starts the requests that wait for a connection to [pool], while there
  /// is a free one. Drops a pool with nothing. Call it after each [_drop].
  void _pump(_DPool pool) {
    // a request that starts can end at once and come here again
    if (pool.pumping || client._closed) return;
    pool.pumping = true;
    Queue<_Pending>? queue;
    while (!client._closed &&
        (queue = pool.queue) != null &&
        queue!.isNotEmpty &&
        (pool.idle.isNotEmpty ||
            _maxPerHost == 0 ||
            pool.count < _maxPerHost)) {
      _begin(pool, queue.removeFirst());
    }
    pool.pumping = false;
    if (pool.count == 0 && (queue == null || queue.isEmpty)) {
      _pools.remove(pool.key);
    }
  }

  // ---- connect ----

  void _open(_DPool pool, _Pending req) {
    _DConn conn = _DConn(pool);
    pool.count++;
    _connecting++;
    _assign(conn, req);
    int total = dialCount(
      req.addresses.length,
      req.index,
      req.best,
      req.bestTried,
    );
    req.sent = total;
    if (total > 1) {
      conn.race = _DRace(total);
      return _dialNext(conn);
    }
    int slot = dialSlot(req.index, req.best, req.bestTried, 0);
    int fd = _dial(conn, req.addresses[slot]);
    if (fd < 0) return _lost(conn, _eConnect);
    _own(conn, fd);
  }

  /// Starts a connect to [address]: the socket, or -1 when it failed at
  /// once.
  int _dial(_DConn conn, InternetAddress address) {
    Uint8List raw = address.rawAddress;
    if (raw.length != 4 && raw.length != 16) return -1;
    int fd = c.socket(raw.length);
    if (fd < 0) return -1;
    conn.born = _turn;
    // Windows does not tell of a connect that ended before
    if (c.isWindows) _poller.set(fd, 0, pollIn | pollOut);
    if (!c.connect(fd, raw, conn.pool.port)) {
      _poller.remove(fd);
      c.close(fd);
      return -1;
    }
    if (!c.isWindows) _poller.set(fd, 0, pollIn | pollOut);
    _conns[fd] = conn;
    return fd;
  }

  /// [fd] is the socket of [conn] from now on.
  void _own(_DConn conn, int fd) {
    c.closer.attach(conn, c.token(fd), detach: conn);
    conn
      ..fd = fd
      ..events = pollIn | pollOut;
  }

  void _close(int fd) {
    _conns.remove(fd);
    _poller.remove(fd);
    c.close(fd);
  }

  /// Starts the next address of the race of [conn]. The request fails when
  /// there is none and no other connect runs.
  void _dialNext(_DConn conn) {
    _DRace race = conn.race!;
    _Pending req = conn.req!;
    race.nextAt = _never;
    while (race.next < race.total) {
      int place = race.next++;
      int slot = dialSlot(req.index, req.best, req.bestTried, place);
      int fd = _dial(conn, req.addresses[slot]);
      if (fd < 0) continue;
      _DDial dial = _DDial(fd, place);
      c.closer.attach(dial, c.token(fd), detach: dial);
      race.dials.add(dial);
      if (race.next < race.total) {
        race.nextAt = client._clock.elapsedMicroseconds + _raceDelay;
        _dueAt(race.nextAt);
      }
      return;
    }
    if (race.dials.isEmpty) _lost(conn, _eConnect | race.total << 8);
  }

  void _closeDial(_DDial dial) {
    c.closer.detach(dial);
    _close(dial.fd);
  }

  /// An event of the socket [fd] of a connection that connects.
  void _dialed(_DConn conn, int fd, int events) {
    int state = c.dial(fd, events & (pollErr | pollHup) != 0);
    if (state == 0) return;
    _DRace? race = conn.race;
    if (race == null) {
      if (state < 0) return _lost(conn, _eConnect);
    } else {
      int at = race.dials.indexWhere((_DDial dial) => dial.fd == fd);
      if (at < 0) return;
      _DDial dial = race.dials.removeAt(at);
      if (state < 0) {
        _closeDial(dial);
        // any failure starts the next address at once
        return _dialNext(conn);
      }
      c.closer.detach(dial);
      _own(conn, fd);
      for (_DDial other in race.dials) {
        _closeDial(other);
      }
      conn
        ..race = null
        ..tried = race.next;
      if (dial.place > 0) client._won(conn.req, dial.place);
    }
    conn.connecting = false;
    _connecting--;
    if (conn.pool.host != null) return _secure(conn);
    _write(conn);
    // closed before one byte went out
    if (conn.broken && conn.sent == 0 && !conn.closed) {
      _lost(conn, _eConnect | conn.tried << 8);
    }
  }

  // ---- TLS ----

  /// Starts the TLS handshake of [conn].
  void _secure(_DConn conn) {
    String host = conn.pool.host!;
    InternetAddress? ip = InternetAddress.tryParse(host);
    Tls? tls = Tls.create(
      _context ??= TlsContext.create(_noLines, false)!,
      conn.fd,
      ip?.rawAddress ?? utf8.encode(host),
      ip != null,
      conn.pool.port,
    );
    if (tls == null) return _lost(conn, _eTls);
    conn
      ..tls = tls
      ..shaking = true;
    _shake(conn);
  }

  /// Goes on with the handshake. The request goes out only after it: then the
  /// certificate is good.
  void _shake(_DConn conn) {
    Tls tls = conn.tls!;
    int result = tls.handshake();
    switch (result) {
      case > 0:
        conn.shaking = false;
        _write(conn);
        if (result & Tls.held != 0 && !conn.closed) _look(conn);
      case TlsResult.wait:
        _want(conn, tls.waits ? pollIn | pollOut : pollIn);
      case TlsResult.failed:
        _lost(conn, _eTls);
      case TlsResult.unreached:
        _lost(conn, _eConnect | conn.tried << 8);
      case _:
        _lost(conn, _eClosed);
    }
  }

  /// The next tick goes on with [conn], also with no event.
  void _look(_DConn conn) {
    if (!conn.looks) {
      conn.looks = true;
      _looks.add(conn);
    }
    _soon();
  }

  void _lookAgain() {
    List<_DConn> list = _looks;
    _looks = <_DConn>[];
    for (_DConn conn in list) {
      conn.looks = false;
      Uint8List? rest = conn.rest;
      if (conn.closed) continue;
      if (rest != null) {
        _inflate(
          conn,
          conn.req! as _StreamPending,
          rest,
          0,
          rest.length,
          conn.restWhole,
          conn.restClean,
        );
      } else if (conn.events != 0) {
        // not for a listener that has enough: see [resume]
        _read(conn);
      }
    }
  }

  // ---- send ----

  /// Sends what is left of the request of [conn].
  void _write(_DConn conn) {
    _flush(conn);
    _Pending? req = conn.req;
    if (req != null && req.flags & DoxHttpClient._upload != 0) {
      _progress(conn, req as _StreamPending);
    }
  }

  void _flush(_DConn conn) {
    Tls? tls = conn.tls;
    if (tls != null) return _flushTls(conn, tls);
    int sent = conn.sent;
    int start = sent;
    int length = conn.outLen;
    Uint8List out = conn.out;
    while (sent < length && !conn.broken) {
      int n = c.send(
        conn.fd,
        sent == 0 && length == out.length
            ? out
            : Uint8List.sublistView(out, sent, length),
      );
      if (n >= 0) {
        sent += n;
      } else {
        int error = c.errno();
        if (error == c.eIntr) continue;
        if (error == c.eAgain) break;
        // The server may have answered before it closed: the read gives the
        // answer or the error.
        conn.broken = true;
        _soon();
      }
    }
    conn.sent = sent;
    conn.wrote += sent - start;
    _want(conn, sent < length && !conn.broken ? pollIn | pollOut : pollIn);
  }

  /// [_flush] through TLS. [_DConn.sent] is what TLS took.
  void _flushTls(_DConn conn, Tls tls) {
    int start = conn.sent;
    while (!conn.broken) {
      int n = tls.write(conn.out, conn.sent, conn.outLen);
      if (n < 0) {
        conn.broken = true;
        _look(conn);
        break;
      }
      conn
        ..sent += n
        ..waits = tls.waits;
      if (conn.waits || conn.sent == conn.outLen) break;
    }
    conn.wrote += conn.sent - start;
    _want(conn, conn.unsent && !conn.broken ? pollIn | pollOut : pollIn);
  }

  void _want(_DConn conn, int events) {
    if (conn.events == events) return;
    _poller.set(conn.fd, conn.events, events);
    conn.events = events;
  }

  /// Tells an upload how many bytes went out. The first call also says that
  /// the connection works.
  void _progress(_DConn conn, _StreamPending req) {
    if (conn.wrote <= conn.told) return;
    conn.told = conn.wrote;
    if (req.deadline != 0) {
      req.deadline = client._clock.elapsedMicroseconds + req.uploadWait;
      _dueAt(req.deadline);
    }
    // the request counts the bytes it gave, not the chunk framing
    int total = conn.wrote - conn.framing;
    req.onProgress(total < 0 ? 0 : total);
  }

  /// The most bytes of one chunk.
  static const int _chunkMax = 256 * 1024;

  /// More bytes of the body of [req].
  void body(_StreamPending req, Uint8List bytes) {
    req.handed += bytes.length;
    _DConn? conn = req.conn;
    if (conn == null || !conn.more || conn.aborted || conn.broken) return;
    if (req.flags & DoxHttpClient._chunked != 0) {
      for (int at = 0; at < bytes.length; at += _chunkMax) {
        int left = bytes.length - at;
        int size = left < _chunkMax ? left : _chunkMax;
        String line = '${size.toRadixString(16)}\r\n';
        int head = line.length;
        Uint8List chunk = Uint8List(head + size + 2)
          ..setAll(0, line.codeUnits)
          ..setRange(head, head + size, bytes, at)
          ..[head + size] = 0x0d
          ..[head + size + 1] = 0x0a;
        conn.framing += head + 2;
        _append(conn, chunk, false);
      }
    } else {
      _append(conn, bytes, true);
    }
    _progress(conn, req);
  }

  /// Sends [bytes] after what waits. [borrowed]: the caller may change them
  /// later, so what does not go out now is copied.
  void _append(_DConn conn, Uint8List bytes, bool borrowed) {
    int waits = conn.outLen - conn.sent;
    if (waits == 0) {
      conn
        ..out = bytes
        ..outLen = bytes.length
        ..sent = 0;
      _flush(conn);
      if (conn.sent == conn.outLen) {
        conn
          ..out = _noLines
          ..outLen = 0
          ..sent = 0;
      } else if (borrowed) {
        conn
          ..out = bytes.sublist(conn.sent)
          ..outLen = bytes.length - conn.sent
          ..sent = 0;
      }
      return;
    }
    int need = waits + bytes.length;
    Uint8List out = conn.out;
    if (conn.outLen + bytes.length > out.length) {
      out = need * 2 <= out.length ? out : Uint8List(need * 2);
      out.setRange(0, waits, conn.out, conn.sent);
      conn
        ..out = out
        ..sent = 0
        ..outLen = waits;
    }
    out.setRange(conn.outLen, conn.outLen + bytes.length, bytes);
    conn.outLen += bytes.length;
    _flush(conn);
  }

  /// The body of [req] is whole, or the caller stops it ([aborted]): then
  /// the connection is not used again.
  void endBody(_StreamPending req, bool aborted) {
    _DConn? conn = req.conn;
    if (conn == null || !conn.more) return;
    conn.more = false;
    if (aborted) {
      conn
        ..aborted = true
        ..out = _noLines
        ..outLen = 0
        ..sent = 0;
      if (!conn.connecting) _want(conn, conn.events & ~pollOut);
    } else if (req.flags & DoxHttpClient._chunked != 0 && !conn.broken) {
      conn.framing += 5;
      _append(conn, Uint8List.fromList('0\r\n\r\n'.codeUnits), false);
      _progress(conn, req);
    }
  }

  // ---- the loop ----

  void _arm() {
    _armed = true;
    _waker.arm(_poller);
  }

  @override
  void onWake() {
    _armed = false;
    if (!_ticking) _tick();
  }

  /// A tick after a turn of the event loop. Not in the zone of the user.
  void _soon() {
    if (_ticking) return;
    _ticking = true;
    Zone.root.createTimer(Duration.zero, _tick);
  }

  void _tick() {
    if (client._closed) return;
    // no timer and no arm inside of a tick: it does one at its end
    _ticking = true;
    _turn++;
    int n = 0;
    try {
      n = _poller.waitNow();
      for (int i = 0; i < n; i++) {
        int fd = _poller.fdAt(i);
        _DConn? conn = _conns[fd];
        if (conn == null || conn.born == _turn) continue;
        int events = _poller.eventsAt(i);
        if (conn.connecting) {
          _dialed(conn, fd, events);
        } else if (conn.shaking) {
          _shake(conn);
        } else {
          if (events & pollOut != 0 && conn.unsent) _write(conn);
          if (events & ~pollOut != 0 && !conn.closed) _read(conn);
        }
      }
      if (_looks.isNotEmpty) _lookAgain();
      if (c.isWindows && _connecting > 0) _lookAtDials();
      if (_touched.isNotEmpty) _giveParts();
    } finally {
      _ticking = false;
      if (!client._closed) {
        // more answers may wait: look again after a turn of the event loop
        if ((n > 0 && _busy > 0) || _looks.isNotEmpty) {
          _soon();
        } else if (!_armed) {
          _arm();
        }
      }
    }
  }

  /// WSAPoll of an old Windows does not tell of a connect that failed.
  void _lookAtDials() {
    for (int fd in _conns.keys.toList()) {
      _DConn? conn = _conns[fd];
      if (conn != null && conn.connecting) _dialed(conn, fd, 0);
    }
  }

  void _giveParts() {
    List<_StreamPending> list = _touched.toList();
    _touched.clear();
    for (_StreamPending req in list) {
      req.pump();
    }
  }

  // ---- receive ----

  /// Reads at most [n] bytes of [conn] into [buf] at [at]: the count, or 0 and
  /// below for [_noBytes].
  int _recv(_DConn conn, Uint8List buf, int at, int n) {
    Tls? tls = conn.tls;
    if (tls == null) {
      return c.recv(conn.fd, at == 0 ? buf : Uint8List.sublistView(buf, at), n);
    }
    int got = tls.read(_raw, buf, at, n);
    if (tls.more) _look(conn);
    return got;
  }

  void _read(_DConn conn) {
    _Pending? req = conn.req;
    Uint8List? body = conn.body;
    if (body != null && conn.mode == _mLength) {
      return _readBody(conn, body);
    }
    int room = _bufSize;
    if (conn.mode != _mHead && req is _StreamPending) {
      room = _high - (req.received - req.consumed);
      if (room > _bufSize) room = _bufSize;
      // The listener has enough: leave the bytes in the socket. [resume]
      // goes on.
      if (room <= 0) return _want(conn, 0);
    }
    Uint8List buf = _buf;
    int n = _recv(conn, buf, 0, room);
    if (n <= 0) return _noBytes(conn, n);
    if (req == null) {
      // bytes with no request: the server is not in step
      _drop(conn);
      return _pump(conn.pool);
    }
    Uint8List? held = conn.held;
    if (held != null) {
      int total = conn.heldLen + n;
      if (total > held.length) {
        held = Uint8List(total * 2)..setRange(0, conn.heldLen, held);
        conn.held = held;
      }
      held.setRange(conn.heldLen, total, buf);
      buf = held;
      n = total;
    }
    if (conn.mode == _mHead) {
      _readHead(conn, req, buf, n);
    } else {
      _take(conn, req, buf, 0, n);
    }
  }

  /// The body of a whole answer goes from the socket to its place.
  void _readBody(_DConn conn, Uint8List body) {
    int have = conn.bodyLen;
    int left = body.length - have;
    int n = _recv(conn, body, have, left < _readMax ? left : _readMax);
    if (n <= 0) return _noBytes(conn, n);
    have += n;
    conn.bodyLen = have;
    if (have == conn.length) return _finish(conn, body, true);
    if (have == body.length) {
      int size = have * 2 < conn.length ? have * 2 : conn.length;
      conn.body = Uint8List(size)..setRange(0, have, body);
    }
  }

  /// A read gave no byte: nothing is there, or the connection ended.
  void _noBytes(_DConn conn, int n) {
    if (conn.tls != null) {
      if (n == TlsResult.wait) return;
      if (n == TlsResult.failed) return _lost(conn, _eTls);
    } else if (n < 0 && c.isWait(c.errno())) {
      return;
    }
    // A body that ends with the connection. For TLS, 0 is the close of TLS:
    // an end with none may be a cut body.
    _Pending? req = conn.req;
    if (req != null && conn.mode == _mEnd && n == 0 && !conn.broken) {
      if (req is! _StreamPending) return _finish(conn, _bodyOf(conn), false);
      if (conn.coding == 0) return _finishStream(conn, req, false);
      return _inflate(conn, req, _noLines, 0, 0, true, false);
    }
    _lost(conn, _eClosed);
  }

  void _readHead(_DConn conn, _Pending req, Uint8List buf, int n) {
    bool streamed = req.flags & DoxHttpClient._stream != 0;
    AnswerHead head = _head;
    int at = head.parse(
      buf,
      n,
      req.flags & DoxHttpClient._headOnly != 0,
      // a streamed body has its limit while it comes
      streamed ? noLimit : _maxWhole,
    );
    if (at < 0) return _lost(conn, -at);
    if (at == 0) return _hold(conn, buf, 0, n);
    int length = head.length;
    // An answer to a request that asks for its own codings, or for a part,
    // stays as it is.
    conn.coding = length != 0 && req.flags & DoxHttpClient._decode != 0
        ? head.coding
        : 0;
    if (conn.coding != 0 && !hasNative) {
      // a redirect is read for its `location`
      if (head.status < 300 || head.status >= 400) return _lost(conn, _eCoded);
      conn.coding = 0;
    }
    conn.status = head.status;
    // what comes after the head has no part in it
    conn.held = null;
    conn.keep = head.keep;
    if (length < 0) {
      if (head.chunked) {
        conn.mode = _mChunked;
        (conn.chunks ??= ChunkReader()).reset();
      } else {
        conn.mode = _mEnd;
      }
    }
    if (req is _StreamPending) {
      if (length > 0) {
        conn
          ..mode = _mLength
          ..length = length;
      }
      // the timeout is for the head
      req.deadline = 0;
      req.onHead(
        head.status,
        conn.coding == 0 ? head.lines : decodedLines(head.lines),
      );
      // it may have stopped an upload: code of the user
      if (conn.closed || !identical(conn.req, req)) return;
      if (length == 0) return _finishStream(conn, req, at == n);
      if (at < n) _take(conn, req, buf, at, n);
      return;
    }
    conn.lines = head.lines;
    if (length < 0) {
      if (at < n) _take(conn, req, buf, at, n);
      return;
    }
    int have = n - at;
    if (have >= length) {
      // Bytes after the answer are not ours: do not use the connection
      // again.
      return _finish(
        conn,
        length == 0 ? _noLines : buf.sublist(at, at + length),
        have == length,
      );
    }
    // the rest may be there: the next event reads it
    int size = length < _firstBody ? length : _firstBody;
    if (size <= have) size = length;
    conn
      ..mode = _mLength
      ..length = length
      ..body = (Uint8List(size)..setRange(0, have, buf, at))
      ..bodyLen = have;
  }

  /// Keeps buf[from, n) until more bytes come.
  void _hold(_DConn conn, Uint8List buf, int from, int n) {
    if (from == n) {
      conn.held = null;
      return;
    }
    if (from > 0 || !identical(buf, conn.held)) {
      conn.held = Uint8List((n - from) * 2)..setRange(0, n - from, buf, from);
    }
    conn.heldLen = n - from;
  }

  /// The bytes buf[p, n) are the next ones of the body.
  void _take(_DConn conn, _Pending req, Uint8List buf, int p, int n) {
    int end = n;
    bool whole = false;
    bool clean = true;
    if (conn.mode == _mLength) {
      int left = conn.length - conn.bodyLen;
      if (n - p >= left) {
        end = p + left;
        whole = true;
        clean = end == n;
      }
    } else if (conn.mode == _mChunked) {
      ChunkReader chunks = conn.chunks!;
      int max = req is _StreamPending ? noLimit : _maxWhole - conn.bodyLen;
      int result = chunks.step(buf, p, n, max);
      if (result < 0) return _lost(conn, -result);
      end = chunks.end;
      whole = result == 1;
      clean = chunks.read == n;
      if (!whole) _hold(conn, buf, chunks.read, n);
    }
    int size = end - p;
    if (req is _StreamPending) {
      conn.bodyLen += size;
      if (conn.coding != 0) {
        return _inflate(conn, req, buf, p, end, whole, clean);
      }
      if (conn.bodyLen > _maxStream) return _lost(conn, _eTooBig);
      if (size > 0) {
        req.received += size;
        req.onPart(buf.sublist(p, end));
        _touched.add(req);
      }
      if (whole) _finishStream(conn, req, clean);
      return;
    }
    if (conn.bodyLen + size > _maxWhole) return _lost(conn, _eTooBig);
    if (whole && conn.body == null) {
      return _finish(conn, buf.sublist(p, end), clean);
    }
    Uint8List? body = conn.body;
    int total = conn.bodyLen + size;
    if (body == null || total > body.length) {
      Uint8List grown = Uint8List(total < 8192 ? 16384 : total * 2);
      if (body != null) grown.setRange(0, conn.bodyLen, body);
      conn.body = body = grown;
    }
    body.setRange(conn.bodyLen, total, buf, p);
    conn.bodyLen = total;
    if (whole) _finish(conn, _bodyOf(conn), clean);
  }

  static Uint8List _bodyOf(_DConn conn) {
    Uint8List? body = conn.body;
    if (body == null) return _noLines;
    return Uint8List.sublistView(body, 0, conn.bodyLen);
  }

  // ---- decode ----

  /// Gives the listener of [req] what the coded bytes buf[p, end) decode to,
  /// as far as it has room. [whole]: they are the last of the body.
  void _inflate(
    _DConn conn,
    _StreamPending req,
    Uint8List buf,
    int p,
    int end,
    bool whole,
    bool clean,
  ) {
    Decoder? decoder = conn.decoder;
    if (decoder == null) {
      if (p == end) {
        // an empty body is not coded
        if (whole) _finishStream(conn, req, clean);
        return;
      }
      decoder = conn.decoder = Decoder(conn.coding);
    }
    while (true) {
      int room = _high - (req.received - req.consumed);
      if (room <= 0) {
        // the listener has enough: [resume] goes on
        conn
          ..rest = identical(buf, conn.rest)
              ? Uint8List.sublistView(buf, p, end)
              : buf.sublist(p, end)
          ..restWhole = whole
          ..restClean = clean;
        return _want(conn, 0);
      }
      if (room > _partSize) room = _partSize;
      int result = decoder.step(
        buf,
        p,
        end,
        whole ? Decoder.last : Decoder.part,
        _part,
        0,
        room,
      );
      p += decoder.used;
      int made = decoder.made;
      if (made > 0) {
        conn.decoded += made;
        if (conn.decoded > _maxStream) return _lost(conn, _eTooBig);
        req.received += made;
        req.onPart(_part.sublist(0, made));
        _touched.add(req);
      }
      switch (result) {
        case Decoder.full:
          continue;
        case Decoder.wait:
          if (conn.rest == null) return;
          // the socket was left alone for these bytes
          conn.rest = null;
          _want(conn, conn.unsent ? pollIn | pollOut : pollIn);
          if (conn.tls != null) _look(conn);
          return;
        case Decoder.done:
          return _finishStream(conn, req, clean);
        case _:
          // a redirect is read for its `location`, not for its body
          if (conn.status >= 300 && conn.status < 400) {
            return _finishStream(conn, req, false);
          }
          return _lost(conn, _eBad);
      }
    }
  }

  /// The most bytes that one step of [_decode] makes: the VM can not stop the
  /// isolate during it.
  static const int _stepMax = 1 << 20;

  /// The decoded [body]. Null: an error, in [_decodeError].
  Uint8List? _decode(int coding, Uint8List body) {
    int n = body.length;
    // gzip has the size at the end. Any size can be there: it is only the
    // first try.
    int size = n * 4;
    if (coding == Decoder.gzip && n >= 18) {
      size = ByteData.sublistView(body).getUint32(n - 4, Endian.little);
    }
    if (size > _firstBody) size = _firstBody;
    if (size > _maxWhole) size = _maxWhole;
    if (size < 64) size = 64;
    Uint8List out = Uint8List(size);
    int at = 0;
    int made = 0;
    Decoder decoder = Decoder(coding);
    try {
      while (true) {
        int room = out.length - made;
        // no room: this step can still find the end of the body
        bool last = room == 0;
        if (room > _stepMax) room = _stepMax;
        int result = decoder.step(body, at, n, Decoder.whole, out, made, room);
        at += decoder.used;
        made += decoder.made;
        if (made > _maxWhole) {
          _decodeError = _eTooBig;
          return null;
        }
        if (result == Decoder.done) {
          if (made == out.length) return out;
          return Uint8List.sublistView(out, 0, made);
        }
        if (result != Decoder.full) {
          _decodeError = _eBad;
          return null;
        }
        if (last) {
          // one over the limit shows that it is too big
          int more = out.length * 2;
          if (more > _maxWhole) more = _maxWhole + 1;
          out = Uint8List(more)..setRange(0, made, out);
        }
      }
    } finally {
      decoder.close();
    }
  }

  int _decodeError = 0;

  // ---- the end of a request ----

  /// The whole answer of [conn] is there. [clean]: no byte came after it.
  void _finish(_DConn conn, Uint8List body, bool clean) {
    _WholePending req = conn.req! as _WholePending;
    int status = conn.status;
    Uint8List lines = conn.lines;
    int coding = conn.coding;
    // The server may answer before it has the whole request (eg. 401 or 413
    // for a big body). It then still waits for the other bytes, and would
    // read the next request as those bytes.
    _release(conn, clean && conn.keep && !conn.unsent);
    _less();
    // the connection is in order, also when the body is not
    if (coding != 0 && body.isNotEmpty) {
      Uint8List? plain = _decode(coding, body);
      if (plain != null) {
        lines = decodedLines(lines);
        body = plain;
      } else if (_decodeError != _eBad || status < 300 || status >= 400) {
        // a redirect is read for its `location`, not for its body
        return client._failed(req, _decodeError);
      }
    }
    req.completer.complete(
      DoxHttpClientResponse._(req.url, status, lines, body)
        .._setSent(req.url, req.method, req.headers, req.body),
    );
  }

  /// The streamed answer of [conn] is whole.
  void _finishStream(_DConn conn, _StreamPending req, bool clean) {
    req.onEnd();
    _touched.add(req);
    bool sent = !conn.unsent && !conn.more && !conn.aborted;
    _release(conn, clean && conn.keep && sent);
    _less();
  }

  /// The request of [conn] is over. [again]: the next one can use it.
  void _release(_DConn conn, bool again) {
    conn.req!.conn = null;
    _DPool pool = conn.pool;
    conn
      ..req = null
      ..used = true
      ..mode = _mHead
      ..out = _noLines
      ..outLen = 0
      ..sent = 0
      ..lines = _noLines
      ..body = null
      ..bodyLen = 0
      ..held = null
      ..heldLen = 0
      ..coding = 0;
    _endDecoder(conn);
    if (again && !conn.broken) {
      int now = client._clock.elapsedMicroseconds;
      conn.idleSince = now;
      if (_idleTime > 0) _dueAt(now + _idleTime);
      pool.idle.add(conn);
      if (pool.queue == null) return;
    } else {
      _drop(conn);
    }
    _pump(pool);
  }

  void _endDecoder(_DConn conn) {
    Decoder? decoder = conn.decoder;
    if (decoder == null) return;
    decoder.close();
    conn
      ..decoder = null
      ..decoded = 0
      ..rest = null;
  }

  /// One request less has no whole answer.
  void _less() {
    if (--_busy > 0) return;
    _waker.busy(false);
    DoxHttpClient._busy.remove(client);
  }

  /// The request of [conn] failed with [error]. It goes again when the
  /// connection was a kept one with no answer byte.
  void _lost(_DConn conn, int error) {
    _Pending? req = conn.req;
    bool again =
        req != null &&
        error == _eClosed &&
        conn.used &&
        conn.mode == _mHead &&
        conn.held == null &&
        !req.retried &&
        req.flags & DoxHttpClient._again != 0 &&
        req.flags & DoxHttpClient._upload == 0;
    _DPool pool = conn.pool;
    _drop(conn);
    if (req != null) {
      req.conn = null;
      if (again) {
        // first in the queue: it is older than each request there
        req.retried = true;
        (pool.queue ??= Queue<_Pending>()).addFirst(req);
      } else {
        _less();
        client._failed(req, error);
      }
    }
    _pump(pool);
  }

  /// Closes [conn] and its connects. Call [_pump] after it.
  void _drop(_DConn conn) {
    if (conn.closed) return;
    conn.closed = true;
    if (conn.connecting) _connecting--;
    conn.pool.count--;
    if (conn.req == null) conn.pool.idle.remove(conn);
    conn.req = null;
    _DRace? race = conn.race;
    if (race != null) {
      for (_DDial dial in race.dials) {
        _closeDial(dial);
      }
      conn.race = null;
    }
    _endDecoder(conn);
    conn.tls?.close();
    conn.tls = null;
    if (conn.fd >= 0) {
      c.closer.detach(conn);
      _close(conn.fd);
    }
  }

  /// Forgets a streamed request and closes its connection.
  void cancel(_StreamPending req) {
    _DConn? conn = req.conn;
    if (conn != null) {
      req.conn = null;
      _drop(conn);
      _less();
      return _pump(conn.pool);
    }
    // it waits for a connection, or it is over
    for (_DPool pool in _pools.values) {
      if (pool.queue?.remove(req) ?? false) {
        _less();
        return _pump(pool);
      }
    }
  }

  /// The listener of [req] took bytes: its connection reads again.
  void resume(_StreamPending req) {
    _DConn? conn = req.conn;
    if (conn == null || conn.events != 0) return;
    // what the decoder holds goes first, see [_inflate]
    if (conn.rest == null) {
      _want(conn, conn.unsent ? pollIn | pollOut : pollIn);
    }
    if (conn.rest == null && conn.tls == null) return _soon();
    _look(conn);
  }

  // ---- the times ----

  void _dueAt(int at) {
    if (at >= _due) return;
    _due = at;
    _waker.due(at + _clockStart);
  }

  /// Fails the requests that are over their timeout, starts the next address
  /// of a race and closes the connections that are idle for too long.
  @override
  void onDue() {
    if (client._closed) return;
    int now = client._clock.elapsedMicroseconds;
    if (_due > now) {
      // the time of another engine
      if (_due != _never) _waker.due(_due + _clockStart);
      return;
    }
    _due = _never;
    // The queues first: a connection that closes below gives its place to a
    // request that waits, and that one must not be over its timeout too.
    List<_Pending> late = <_Pending>[];
    for (_DPool pool in _pools.values) {
      pool.queue?.removeWhere((_Pending req) {
        if (!_isLate(req, now)) return false;
        late.add(req);
        return true;
      });
    }
    for (_Pending req in late) {
      _less();
      client._failed(req, _eTimeout);
      if (client._closed) return;
    }
    int next = _never;
    for (_DConn conn in _conns.values.toList()) {
      if (conn.closed) continue;
      _Pending? req = conn.req;
      if (req == null) {
        if (_idleTime <= 0) continue;
        int at = conn.idleSince + _idleTime;
        if (at <= now) {
          // a request may wait for the place of this connection
          _drop(conn);
          _pump(conn.pool);
        } else {
          // not one look for each connection
          if (at < now + _sweepStep) {
            at = now + (_idleTime < _sweepStep ? _idleTime : _sweepStep);
          }
          if (at < next) next = at;
        }
        continue;
      }
      if (_isLate(req, now)) {
        _lost(conn, _eTimeout);
        if (client._closed) return;
        continue;
      }
      if (req.deadline != 0 && req.deadline < next) next = req.deadline;
      _DRace? race = conn.race;
      if (race != null) {
        // this sets the next time of the race
        if (race.nextAt <= now) {
          _dialNext(conn);
        } else if (race.nextAt < next) {
          next = race.nextAt;
        }
      }
    }
    for (_DPool pool in _pools.values) {
      for (_Pending req in pool.queue ?? const <_Pending>[]) {
        if (req.deadline != 0 && req.deadline < next) next = req.deadline;
      }
    }
    if (next != _never) _dueAt(next);
  }

  static bool _isLate(_Pending req, int now) =>
      req.deadline != 0 && now >= req.deadline;

  /// Closes all connections. The client is closed already. Its open requests
  /// fail.
  void close() {
    _collected.detach(this);
    List<_Pending> open = <_Pending>[
      for (_DPool pool in _pools.values) ...?pool.queue,
    ];
    for (_DConn conn in _conns.values.toList()) {
      _Pending? req = conn.req;
      _drop(conn);
      if (req == null) continue;
      req.conn = null;
      open.add(req);
    }
    _pools.clear();
    _touched.clear();
    _looks.clear();
    _context?.close();
    if (_busy > 0) {
      _busy = 1;
      _less();
    }
    _waker.leave(_poller);
    for (_Pending req in open) {
      client._fail(req, DoxHttpFailure.clientClosed);
    }
  }
}
