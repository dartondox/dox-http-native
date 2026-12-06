import 'dart:async';
import 'dart:collection';
import 'dart:ffi';
import 'dart:io';
import 'dart:typed_data';

import 'package:dox_http_native/src/bindings.dart';
import 'package:dox_http_native/src/headers.dart';
import 'package:dox_http_native/src/response.dart';
import 'package:dox_http_native/src/server.dart';

/// [HttpRequest] for the native server. A body of up to 1 MiB is already
/// read (Rust stops at the size limit with 413), so the stream gives it at
/// once. By default a bigger body is read first too.
///
/// With `streamBodies` on in [NativeHttpServer.bind], a bigger body (a
/// `Content-Length` over 1 MiB, or a body with no length once it passes
/// 1 MiB), HTTP/1.1 or HTTP/2, comes in parts while the handler runs
/// ([isStreamed]). Without it, every body is read first. So the app routes the request before the
/// body is read. The client may send more only after the listener took
/// the parts (at most 1 MiB waits), so a paused listener (or none) holds
/// the client back. The size limits and the body timeout of `bind` still
/// apply. A handler that answers without reading the body (eg. 404 or 401)
/// ends it: Rust drops the rest. When the body fails (over the limit, the
/// body timeout, or the client resets the stream or goes away), the body
/// stream ends with an [HttpException].
///
/// An HTTP/2 request with `content-type: application/grpc*` streams its
/// body too, with no size limit and no body timeout.
class NativeRequest extends Stream<Uint8List> implements HttpRequest {
  NativeRequest(
    this.server,
    this.id,
    this.method,
    this._target,
    Uint8List rawHeaders,
    this._body,
    Uint8List ip,
    this._remotePort, {
    required this._http10,
    this._http2 = false,
    this.isStreamed = false,
    this.isWebSocketUpgrade = false,
  }) : _rawHeaders = rawHeaders,
       _ip = ip;

  /// For the server: the headers and the address stay offsets into
  /// [batch] until they are read, so a request that never reads them
  /// makes no view object for them.
  NativeRequest.inBatch(
    this.server,
    this.id,
    this.method,
    this._target,
    Uint8List batch,
    this._headersAt,
    this._headersLength,
    this._body,
    this._ipAt,
    this._remotePort, {
    required this._http10,
    this._http2 = false,
    this.isStreamed = false,
    this.isWebSocketUpgrade = false,
  }) : _batch = batch;

  final NativeHttpServer server;

  /// id of the request in Rust. The response is sent back with it.
  final int id;

  @override
  final String method;

  final String _target;
  // not final: [detach] swaps views into the batch for copies
  Uint8List? _rawHeaders;
  Uint8List _body;
  Uint8List? _ip;

  /// the batch of [NativeRequest.inBatch], until [detach]
  Uint8List? _batch;
  int _headersAt = 0;
  int _headersLength = 0;
  int _ipAt = 0;

  Uint8List get _headerBytes => _rawHeaders ??= Uint8List.sublistView(
    _batch!,
    _headersAt,
    _headersAt + _headersLength,
  );

  Uint8List get _ipBytes =>
      _ip ??= Uint8List.sublistView(_batch!, _ipAt, _ipAt + 16);
  final int _remotePort;
  final bool _http10;

  /// the request came over HTTP/2
  final bool _http2;

  /// true when the body comes in parts as the handler runs: a body over
  /// 1 MiB with `streamBodies` on, or HTTP/2
  /// `content-type: application/grpc*`. Then [body] is
  /// empty: listen to the request instead. A gRPC body has no size limit
  /// and no body timeout.
  final bool isStreamed;

  /// true when Rust found a valid WebSocket upgrade request (GET,
  /// HTTP/1.1, `Upgrade: websocket`, version 13, a key).
  final bool isWebSocketUpgrade;

  NativeHeaders? _headers;

  @override
  NativeHeaders get headers =>
      _headers ??= NativeHeaders.request(_headerBytes, http10: _http10);

  @override
  late final Uri uri = _uri(_target);

  /// The path of the request, with no query. Always the same as
  /// `uri.path`, but a plain target (like `/api/users?page=2`) makes no
  /// [Uri]: the path is the text before `?` as it came.
  late final String path = plainPath(_target) ?? uri.path;

  /// The part of [target] before `?`, when [Uri] gives it back unchanged
  /// as the path. Else null. Plain means: it starts with one `/`, has no
  /// `//`, no `#`, no segment that starts with `.`, and only characters
  /// that a path keeps as they are (no `%`, no space, no non-ASCII).
  static String? plainPath(String target) {
    int end = _plainPathEnd(target);
    if (end < 0) return null;
    return end == target.length ? target : target.substring(0, end);
  }

  /// The end of the plain path of [target] (see [plainPath]), -1 when it
  /// is not plain.
  static int _plainPathEnd(String target) {
    int n = target.length;
    if (n == 0 || target.codeUnitAt(0) != 0x2f) return -1;
    int prev = 0x2f;
    for (int i = 1; i < n; i++) {
      int c = target.codeUnitAt(i);
      if (c == 0x3f) {
        // `?`: the rest is the query. A `#` in it changes the query, not
        // the path, but stay with the full parse for it.
        for (int j = i + 1; j < n; j++) {
          if (target.codeUnitAt(j) == 0x23) return -1;
        }
        return i;
      }
      if (c >= 128 || !_pathSafe[c]) return -1;
      // `//`, or a segment that starts with `.` (`/.`, `/..`, `/.well-known`)
      if (prev == 0x2f && (c == 0x2f || c == 0x2e)) return -1;
      prev = c;
    }
    return n;
  }

  /// The query of the target (the text after `?`, `''` for none), when it
  /// is the same text as `uri.query`: the path is plain (see [plainPath])
  /// and the query has only characters that a [Uri] query keeps as they
  /// are (no `%`, no space, no non-ASCII). Else null: read [uri].
  String? plainQuery() => plainQueryOf(_target);

  /// [plainQuery] of [target].
  static String? plainQueryOf(String target) {
    int end = _plainPathEnd(target);
    if (end < 0) return null;
    if (end == target.length) return '';
    for (int i = end + 1; i < target.length; i++) {
      int c = target.codeUnitAt(i);
      if (c >= 128 || !(c == 0x3f || _pathSafe[c])) return null;
    }
    return target.substring(end + 1);
  }

  /// ASCII characters that a [Uri] path keeps as they are: letters,
  /// digits, `-._~`, `!$&'()*+,;=`, `:@` and `/` (RFC 3986 pchar).
  static final List<bool> _pathSafe = List<bool>.generate(128, (int c) {
    if (c >= 0x30 && c <= 0x39) return true;
    if (c >= 0x41 && c <= 0x5a) return true;
    if (c >= 0x61 && c <= 0x7a) return true;
    return "-._~!\$&'()*+,;=:@/".codeUnits.contains(c);
  });

  /// A plain path (no query) skips the full parse. Same result.
  static Uri _uri(String target) {
    bool plain =
        target.startsWith('/') &&
        !target.startsWith('//') &&
        !target.contains('?') &&
        !target.contains('#');
    return plain ? Uri(path: target) : Uri.parse(target);
  }

  NativeResponse? _response;

  @override
  NativeResponse get response => _response ??= NativeResponse(this);

  /// true when the response is sent (or upgraded to a WebSocket). A file
  /// that Rust still sends ([NativeResponse.addFile]) is not: the request
  /// lives until the file is out, so it must not keep the bytes of its
  /// batch (see [detach]).
  bool get isAnswered {
    NativeResponse? res = _response;
    return res != null && res.isClosed && !res.sendsFile;
  }

  /// For the server. The request still runs after its batch: copy the
  /// bytes it holds from [batch], so it does not keep the whole batch
  /// (up to some 100 KB) alive. Bytes from elsewhere (a big body in native
  /// memory) stay as they are.
  // ponytail: a body view the handler already took still holds the batch
  void detach(Uint8List batch) {
    ByteBuffer buffer = batch.buffer;
    NativeHeaders? headers = _headers;
    if (headers != null) {
      headers.detach();
      _rawHeaders = _none;
    } else {
      Uint8List raw = _headerBytes;
      if (raw.buffer == buffer) _rawHeaders = Uint8List.fromList(raw);
    }
    if (_body.buffer == buffer) _body = Uint8List.fromList(_body);
    Uint8List ip = _ipBytes;
    if (ip.buffer == buffer) _ip = Uint8List.fromList(ip);
    _batch = null;
  }

  static final Uint8List _none = Uint8List(0);

  /// the body bytes. Same bytes the stream gives. Empty when [isStreamed].
  Uint8List get body => _body;

  /// The whole body in one buffer. Use it, not the stream, when the app
  /// needs all of a big body at once (eg. to parse JSON): the parts of a
  /// streamed body are copied into one buffer of native memory, not into
  /// a list of the Dart heap, so a big body costs one copy and no garbage.
  ///
  /// A body that is not streamed comes as it is, with no copy. Throws
  /// [BodyTooLargeException] once the body passes [max] bytes (then the
  /// rest of the body is dropped), and [HttpException] when the body
  /// does not come whole. Read the body once: with [readBody] or with the
  /// stream.
  Future<Uint8List> readBody({required int max}) async {
    if (!isStreamed) {
      if (_body.length > max) throw BodyTooLargeException(max);
      return _body;
    }
    if (headers.contentLength > max) throw BodyTooLargeException(max);
    // the parts wait (each is its own native memory or a small copy), then
    // they are copied once. No buffer of the Content-Length up front: a
    // slow client must not make the server hold bytes it never sent.
    List<Uint8List> parts = <Uint8List>[];
    int total = 0;
    await for (Uint8List part in this) {
      total += part.length;
      if (total > max) throw BodyTooLargeException(max);
      parts.add(part);
    }
    if (parts.length == 1) return parts.first;
    if (total == 0) return Uint8List(0);
    Uint8List whole = _nativeBytes(total);
    int at = 0;
    for (Uint8List part in parts) {
      whole.setRange(at, at + part.length, part);
      at += part.length;
    }
    return whole;
  }

  /// [size] bytes of native memory as a list. The Dart VM frees it with
  /// its finalizer, and counts its size for the GC.
  static Uint8List _nativeBytes(int size) {
    Pointer<Uint8> ptr = doxAllocMem(size);
    return ptr.asTypedList(size, finalizer: _freeMem, token: ptr.cast());
  }

  static final Pointer<NativeFinalizerFunction> _freeMem =
      Native.addressOf<NativeFinalizerFunction>(doxFreeMem);

  @override
  int get contentLength => isStreamed
      ? headers.contentLength
      : (headers.chunkedTransferEncoding
            ? -1
            // no body: -1 without a Content-Length, like dart:io
            : (_body.isEmpty ? headers.contentLength : _body.length));

  @override
  Uri get requestedUri {
    // an absolute-form target (RFC 9112 3.2.2) is the URI already
    Uri? absolute = Uri.tryParse(_target);
    if (absolute != null && absolute.hasScheme && absolute.hasAuthority) {
      return absolute;
    }
    String host = headers.value(HttpHeaders.hostHeader) ?? '127.0.0.1';
    String scheme = server.tls == null ? 'http' : 'https';
    return Uri.parse('$scheme://$host$_target');
  }

  @override
  late final List<Cookie> cookies = _cookies();

  List<Cookie> _cookies() {
    List<Cookie> out = <Cookie>[];
    for (String header in headers[HttpHeaders.cookieHeader] ?? <String>[]) {
      for (String part in header.split(';')) {
        int eq = part.indexOf('=');
        if (eq <= 0) continue;
        try {
          out.add(
            Cookie(part.substring(0, eq).trim(), part.substring(eq + 1).trim()),
          );
        } on FormatException {
          // skip a cookie with bad characters
        }
      }
    }
    return out;
  }

  @override
  bool get persistentConnection => _http2 || headers.persistentConnection;

  @override
  String get protocolVersion => _http2 ? '2.0' : (_http10 ? '1.0' : '1.1');

  @override
  X509Certificate? get certificate => null;

  @override
  HttpSession get session {
    throw UnsupportedError('dox_http_native has no HttpSession');
  }

  @override
  late final HttpConnectionInfo connectionInfo = _ConnectionInfo(
    InternetAddress.fromRawAddress(_ipBytes),
    _remotePort,
    server.port,
  );

  @override
  StreamSubscription<Uint8List> listen(
    void Function(Uint8List event)? onData, {
    Function? onError,
    void Function()? onDone,
    bool? cancelOnError,
  }) {
    if (isStreamed && _taken) {
      throw StateError('The body of this request was read already');
    }
    _taken = isStreamed;
    Stream<Uint8List> stream = isStreamed
        ? _parts.stream
        : _body.isEmpty
        ? Stream<Uint8List>.empty()
        : Stream<Uint8List>.value(_body);
    return stream.listen(
      onData,
      onError: onError,
      onDone: onDone,
      cancelOnError: cancelOnError,
    );
  }

  // ---- a body in parts ([isStreamed]) ----

  /// parts from Rust the listener did not take yet, at most the stream
  /// window of Rust (1 MiB): the client waits for our acks. Each part is
  /// this request's own (see `bodyPart`) and goes to the listener as it
  /// is, with no join: a big part is native memory, so [readBody] copies
  /// each byte once. Made on the first part: most requests have no
  /// streamed body.
  late final ListQueue<Uint8List> _waiting = ListQueue<Uint8List>();

  /// small parts (under [_smallPart]) are joined here first: a million
  /// tiny parts are some chunks of 4 KiB, not a million objects
  BytesBuilder? _small;
  static const int _smallPart = 4096;

  /// the bytes in [_waiting] and [_small]
  int _waitingBytes = 0;

  /// sync: a part counts as taken once `add` returns (the listener's
  /// `onData` ran). A paused listener gets no part, so none is acked.
  late final StreamController<Uint8List> _parts = StreamController<Uint8List>(
    sync: true,
    onListen: _listened,
    onResume: _drainSoon,
    onCancel: _dropAll,
  );
  bool _ended = false;
  bool _cancelled = false;

  /// a streamed body has a listener already (the stream or [readBody])
  bool _taken = false;
  bool _drainQueued = false;

  /// The listener came: tell Rust (an ack of 0 bytes), so it sends the
  /// `100 Continue` of an `Expect` request. Not before: an answer with no
  /// read (eg. a 404) then never makes the client upload the body.
  void _listened() {
    server.sendBodyAck(id, 0);
    _drainSoon();
  }

  /// For the server: a part of the body came (BODY_PART). The part is
  /// the request's own: the server copied it out of its batch, or it is
  /// native memory of its own.
  void bodyPart(Uint8List part) {
    if (_cancelled) {
      // nobody reads any more: drop it, but let the client go on
      server.sendBodyAck(id, part.length);
      return;
    }
    _waitingBytes += part.length;
    if (part.length < _smallPart) {
      BytesBuilder small = _small ??= BytesBuilder(copy: false);
      small.add(part);
      if (small.length >= _smallPart) _flushSmall();
    } else {
      _flushSmall();
      _waiting.add(part);
    }
    _drainSoon();
  }

  /// For the server: the body ended (BODY_END). [status] 0 is a clean end.
  /// 2 means the answer was all sent before the body ended: Rust drops
  /// the rest. A listener that still reads gets an error, so a cut body
  /// never looks whole. gRPC is the exception: its call ends with the
  /// answer, and its request stream ends cleanly. Any other status: the
  /// stream was reset (or the connection died): the parts not taken yet
  /// are dropped and the body stream ends with an error.
  void bodyEnd(int status) {
    if (_ended) return;
    _ended = true;
    if (status == 0 || (status == 2 && _isGrpc)) return _drainSoon();
    _clearWaiting();
    if (_cancelled) return;
    _parts.addError(
      HttpException(
        status == 2 ? 'answer sent before the body was read' : 'stream reset',
        uri: uri,
      ),
    );
    _parts.close();
  }

  /// as Rust: the last `content-type`, `application/grpc` in any case,
  /// then the end, `+` or `;` (not `application/grpc-web`)
  bool get _isGrpc {
    if (!_http2) return false;
    String type = (headers['content-type']?.last ?? '').toLowerCase();
    const String grpc = 'application/grpc';
    return type.startsWith(grpc) &&
        (type.length == grpc.length ||
            type[grpc.length] == '+' ||
            type[grpc.length] == ';');
  }

  /// In a microtask: the listener's code does not run inside `listen` or
  /// inside the message loop of the server.
  void _drainSoon() {
    if (_drainQueued) return;
    _drainQueued = true;
    scheduleMicrotask(_drain);
  }

  void _drain() {
    _drainQueued = false;
    StreamController<Uint8List> parts = _parts;
    if (parts.isClosed) return;
    int taken = 0;
    try {
      // each part that waits goes as it is, and what the listener got is
      // acked. The listener may pause or cancel in `add`.
      _flushSmall();
      while (_waiting.isNotEmpty && parts.hasListener && !parts.isPaused) {
        Uint8List part = _waiting.removeFirst();
        _waitingBytes -= part.length;
        taken += part.length;
        parts.add(part);
      }
    } finally {
      // also when the listener throws: the client must not stall
      if (taken > 0) server.sendBodyAck(id, taken);
      if (_ended && _waitingBytes == 0 && !parts.isClosed) parts.close();
    }
  }

  void _flushSmall() {
    BytesBuilder? small = _small;
    if (small != null && small.isNotEmpty) _waiting.add(small.takeBytes());
  }

  void _clearWaiting() {
    _waiting.clear();
    _small?.clear();
    _waitingBytes = 0;
  }

  /// The listener cancelled: drop what waits, and ack it and all later
  /// parts, so the client is not stuck.
  void _dropAll() {
    _cancelled = true;
    int dropped = _waitingBytes;
    _clearWaiting();
    server.sendBodyAck(id, dropped);
  }
}

class _ConnectionInfo implements HttpConnectionInfo {
  _ConnectionInfo(this.remoteAddress, this.remotePort, this.localPort);

  @override
  final InternetAddress remoteAddress;

  @override
  final int remotePort;

  @override
  final int localPort;
}

/// The request body passed the `max` of [NativeRequest.readBody]. The
/// answer for it is 413 Payload Too Large.
class BodyTooLargeException implements IOException {
  const BodyTooLargeException(this.max);

  /// the most bytes the body may have
  final int max;

  @override
  String toString() => 'BodyTooLargeException: the body is over $max bytes';
}
