import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:dox_http_native/src/detached.dart';
import 'package:dox_http_native/src/file.dart';
import 'package:dox_http_native/src/headers.dart';
import 'package:dox_http_native/src/request.dart';
import 'package:dox_http_native/src/server.dart';

/// [HttpResponse] for the native server.
///
/// A small body is kept in memory and sent to Rust in one piece on
/// [close]. When [addStream] passes [streamAt] bytes, the answer starts and
/// the body goes out in parts. At most [window] bytes wait in Rust, so a
/// big file never sits in memory and the client gets data early.
class NativeResponse implements HttpResponse {
  NativeResponse(this._request)
    : headers = NativeHeaders.response(_request.server.defaultResponseHeaders);

  final NativeRequest _request;

  @override
  final NativeHeaders headers;

  NativeHeaders? _trailers;

  /// Headers sent after the body, eg. `grpc-status` for gRPC. HTTP/2 only:
  /// on HTTP/1.1 they are dropped. Set them before [close]. `HttpResponse`
  /// has no trailers, so cast to [NativeResponse] to use them.
  ///
  /// When [close] sends a whole body with trailers, it goes out as a
  /// streamed answer. It gets a `content-length` of the body (when you set
  /// none), but it is never compressed, also not with `autoCompress`.
  NativeHeaders get trailers => _trailers ??= NativeHeaders.empty();

  /// Header lines encoded once, sent after the [headers]. Set them before
  /// the head goes out. A `content-type` in them replaces the one of
  /// [headers]. See [HeaderLines].
  HeaderLines? headerLines;

  /// Trailer lines encoded once, sent after [trailers]. Like [trailers]:
  /// HTTP/2 only, set them before [close].
  HeaderLines? trailerLines;

  /// true when trailers go out: some are set, and HTTP/2
  bool get _hasTrailers {
    if (_request.protocolVersion != '2.0') return false;
    if (trailerLines != null) return true;
    NativeHeaders? trailers = _trailers;
    if (trailers == null) return false;
    bool any = false;
    trailers.forEachLine((String name, String value) => any = true);
    return any;
  }

  int _statusCode = HttpStatus.ok;
  String _reasonPhrase = '';

  @override
  int get statusCode => _statusCode;

  @override
  /// 100 to 999, like dart:io (a code that is not 3 digits would break the
  /// status line). A 1xx answer closes the connection after it (the
  /// client still waits for a final answer). `101` is only for a head that
  /// [detachSocket] writes (dart:io's `WebSocketTransformer` does that):
  /// as a normal answer it would make a proxy open a tunnel, so it goes
  /// out as 500. HTTP/2 has no 1xx final answer: 200 to 999. Else
  /// [ArgumentError].
  set statusCode(int code) {
    if (_headSent()) return;
    int min = _request.protocolVersion == '2.0' ? 200 : 100;
    if (code < min || code > 999) {
      throw ArgumentError.value(code, 'statusCode', 'must be $min to 999');
    }
    _statusCode = code;
  }

  /// a 101 that is not a [detachSocket]: 500 (see [statusCode])
  void _no101() {
    if (_statusCode == HttpStatus.switchingProtocols) {
      _statusCode = HttpStatus.internalServerError;
    }
  }

  @override
  String get reasonPhrase => _reasonPhrase;

  @override
  set reasonPhrase(String phrase) {
    if (_headSent()) return;
    // a line break would end the status line
    _reasonPhrase = checkHeaderValue(phrase);
  }

  /// true when the head went out (a flush or a streamed body): a status
  /// change is then ignored, with a warning once
  bool _headSent() {
    if (!headers.sent) return false;
    warnHeadSent();
    return true;
  }

  @override
  bool bufferOutput = true;

  /// Like dart:io: an answer that is not done when it passes is cut (the
  /// client sees an error) and [done] completes with an [HttpException].
  /// Later writes are dropped. An answer with no body (HEAD, 204, 304)
  /// has a whole head once it is sent, so that client sees no error.
  @override
  Duration? get deadline => _deadline;

  @override
  set deadline(Duration? d) {
    _deadlineTimer?.cancel();
    _deadlineTimer = null;
    _deadline = d;
    if (d != null && !_closed && !_gone) _deadlineTimer = Timer(d, _expired);
  }

  Duration? _deadline;
  Timer? _deadlineTimer;

  void _expired() {
    _deadlineTimer = null;
    // isGone also takes a client that left out of `goneIds`
    if (_closed || isGone) return;
    if (_stream == null) {
      try {
        _startStream();
      } catch (_) {
        // cookies or a body over the length: a 500 instead
        _cookies?.clear();
        takeBody();
        statusCode = HttpStatus.internalServerError;
        headers.contentLength = -1;
        _fail(const HttpException('The response deadline passed'));
        end();
        // later writes are dropped, a running addStream stops
        _cut = true;
        markGone();
        return;
      }
    }
    // later writes and close() are dropped
    _cut = true;
    _request.server.endStream(_stream!, ok: false);
    _fail(const HttpException('The response deadline passed'));
    markGone();
  }

  /// Completes [done] with [error]. Nobody waits yet: a later `done` or
  /// close() gets it, and an unread one is not an uncaught error.
  void _fail(Object error) {
    if (_done == null) (_done = Completer<HttpResponse>()).future.ignore();
    addError(error);
  }

  /// the deadline cut the answer: [end] sends nothing more
  bool _cut = false;

  List<Cookie>? _cookies;

  @override
  List<Cookie> get cookies => _cookies ??= <Cookie>[];
  bool _closed = false;
  Completer<HttpResponse>? _done;
  Encoding? _encoding;

  List<int>? _first;
  BytesBuilder? _more;
  int _size = 0;

  /// [addStream] starts a streamed answer from this many body bytes
  static const int streamAt = 64 * 1024;

  /// most bytes given to Rust and not yet sent to the client
  static const int window = 1024 * 1024;

  /// the stream id, once the body goes out in parts
  int? _stream;
  int _unsent = 0;

  /// the content length of a streamed body (-1: none), and the bytes it
  /// still may have
  int _length = -1;
  int _left = 0;
  Completer<void>? _room;
  bool _gone = false;

  /// the source of [addStream] while it runs. Cancelled when the client
  /// leaves, so a quiet source (eg. server-sent events) does not stay.
  StreamIterator<List<int>>? _source;

  /// that cancel, so [addStream] gets an error of the source's `onCancel`
  Future<void>? _cancel;

  /// the zone of [addStream]. The cancel runs there: a future error can
  /// not go to another error zone (it would be an uncaught error).
  Zone? _zone;

  /// true after [close]
  bool get isClosed => _closed;

  /// true once the status and the headers went out (a [flush], or
  /// [addStream] past [streamAt] bytes). Then an error can not change the
  /// status any more, and later header or status changes are ignored. A
  /// body that is not streamed sends its head on [close].
  bool get headSent => headers.sent;

  /// the body, all chunks together
  List<int> takeBody() {
    BytesBuilder? more = _more;
    List<int> body = more != null ? more.takeBytes() : _first ?? const <int>[];
    _first = null;
    _more = null;
    _size = 0;
    return body;
  }

  /// The Future of [addFile] while the file is sent
  Completer<void>? _file;

  /// true while Rust sends the file of [addFile]. The response is closed,
  /// but the app still holds the request until the Future completes.
  bool get sendsFile => _file != null;
  String _filePath = '';

  /// Rust ended the stream of this response (STREAM_GONE). [code] 0: the
  /// client is gone. A file answer also ends with 1 (sent) or 2 (the file
  /// could not be sent).
  void streamEnded(int code) {
    Completer<void>? file = _file;
    if (file == null || code == 0) return markGone();
    _file = null;
    if (code == 1) {
      file.complete();
    } else {
      file.completeError(
        FileSystemException('The file could not be sent', _filePath),
      );
    }
    _complete();
  }

  /// Rust sent [bytes] of the streamed body to the client. -1: the client
  /// is gone, stop sending.
  void streamed(int bytes) {
    if (bytes < 0) return markGone();
    _unsent -= bytes;
    _wake();
  }

  Completer<void>? _goneSignal;

  /// True once the client is gone: it reset the stream, or the
  /// connection died, before the response was sent. False for a response
  /// that finished normally.
  bool get isGone {
    NativeHttpServer server = _request.server;
    // the client left before anyone asked (see `goneIds`)
    if (!_gone &&
        server.goneIds.isNotEmpty &&
        server.goneIds.remove(_request.id)) {
      markGone();
    }
    return _gone;
  }

  /// Completes once, when the client is gone (see [isGone]). It never
  /// completes for a response that finishes normally, so do not wait for
  /// it without a timeout or a [done] to race against. It has no error.
  Future<void> get gone {
    Completer<void> signal = _goneSignal ??= Completer<void>();
    if (isGone) {
      if (!signal.isCompleted) signal.complete();
    } else if (!_closed && _stream == null) {
      // a response with no stream yet hears it from the server
      _request.server.watched[_request.id] = this;
    }
    return signal.future;
  }

  /// The client is gone. Writes are dropped from now on, [addStream] stops
  /// and [done] completes (with no error). A running [addFile] fails.
  void markGone() {
    _gone = true;
    Completer<void>? file = _file;
    if (file != null) {
      _file = null;
      file.completeError(
        const HttpException('The client is gone before the file was sent'),
      );
    }
    Completer<void>? signal = _goneSignal;
    if (signal != null && !signal.isCompleted) signal.complete();
    StreamIterator<List<int>>? source = _source;
    // ends a pending wait for the next chunk in [addStream]. An error of
    // the source's `onCancel` goes to [addStream], not to the zone.
    if (source != null && _cancel == null) {
      // in a microtask: the source's `onCancel` (app code) does not run
      // inside the message loop of the server
      _cancel = (_zone ?? Zone.current).run(
        () => Future<void>.microtask(() => _cancelSource(source))..ignore(),
      );
    }
    _wake();
    _complete();
  }

  static Future<void> _cancelSource(StreamIterator<List<int>> source) {
    Future<void> cancel;
    try {
      cancel = source.cancel();
    } catch (e, s) {
      // an `onCancel` that throws at once
      cancel = Future<void>.error(e, s);
    }
    // [addStream] awaits it. Until then the error is not uncaught.
    return cancel..ignore();
  }

  /// Lets a waiting [addStream] go on.
  void _wake() {
    Completer<void>? room = _room;
    if (room != null && (_gone || _unsent <= window)) {
      _room = null;
      room.complete();
    }
  }

  /// Completes [done], once.
  void _complete() {
    _deadlineTimer?.cancel();
    // also when only [gone] put this response in `watched`
    _request.server.watched.remove(_request.id);
    Completer<HttpResponse>? done = _done;
    if (done == null || done.isCompleted) return;
    done.complete(this);
  }

  /// Marks the response as sent: a WebSocket accept answers the request.
  void upgraded() {
    _closed = true;
    NativeHttpServer server = _request.server;
    if (server.goneIds.isNotEmpty) server.goneIds.remove(_request.id);
    _complete();
  }

  /// true when a cookie was added
  bool get hasCookies => _cookies?.isNotEmpty ?? false;

  @override
  int get contentLength => headers.contentLength;

  @override
  set contentLength(int length) => headers.contentLength = length;

  /// Starts as the one of the request, like dart:io (Rust closes after a
  /// request with `Connection: close` either way).
  @override
  bool get persistentConnection =>
      _persistent ??
      (headers[HttpHeaders.connectionHeader] == null
          ? _request.persistentConnection
          : headers.persistentConnection);

  bool? _persistent;

  @override
  set persistentConnection(bool keep) {
    headers.persistentConnection = keep;
    // after the head is out the change is ignored (see headers.sent)
    if (!headers.sent) _persistent = keep;
  }

  @override
  HttpConnectionInfo? get connectionInfo => _request.connectionInfo;

  @override
  Encoding get encoding {
    Encoding? set = _encoding;
    if (set != null) return set;
    if (headers.isShared) return utf8; // default text/plain; charset=utf-8
    String? charset = headers.contentType?.charset;
    if (charset == null) return latin1;
    return Encoding.getByName(charset) ?? latin1;
  }

  @override
  set encoding(Encoding value) => _encoding = value;

  @override
  void add(List<int> data) {
    if (_closed) {
      // the deadline cut the answer: dropped, like for a gone client
      if (_cut) return;
      throw StateError('StreamSink is closed');
    }
    // the client is gone: drop it, like the bytes of a closed socket
    if (data.isEmpty || _gone) return;
    checkBytes(data);
    int? stream = _stream;
    if (stream != null) {
      if (_length >= 0) {
        // like dart:io: more bytes than the content length is an error
        if (data.length > _left) {
          throw HttpException(
            'Content size exceeds specified contentLength. '
            '${_length - _left + data.length} bytes written while expected '
            '$_length.',
          );
        }
        _left -= data.length;
      }
      _request.server.sendPart(stream, data);
      _unsent += data.length;
      return;
    }
    _size += data.length;
    if (_first == null) {
      _first = data;
    } else {
      BytesBuilder more = _more ??= (BytesBuilder(copy: false)..add(_first!));
      more.add(data);
    }
    // like dart:io: with bufferOutput false each part goes out now
    if (!bufferOutput) _startStream();
  }

  @override
  void write(Object? object) {
    String text = '$object';
    if (text.isNotEmpty) add(encoding.encode(text));
  }

  @override
  void writeAll(Iterable<Object?> objects, [String separator = '']) {
    write(objects.join(separator));
  }

  @override
  void writeln([Object? object = '']) => write('$object\n');

  @override
  void writeCharCode(int charCode) => write(String.fromCharCode(charCode));

  @override
  void addError(Object error, [StackTrace? stackTrace]) {
    Completer<HttpResponse>? done = _done;
    if (done == null || done.isCompleted) return;
    _request.server.watched.remove(_request.id);
    done.completeError(error, stackTrace);
  }

  /// Completes with this response, like dart:io. The future is a
  /// `Future<Object?>`, so a `catchError` handler that returns nothing works.
  @override
  Future<void> addStream(Stream<List<int>> stream) =>
      _addStream(stream).then<Object?>(_self);

  Future<void> _addStream(Stream<List<int>> stream) async {
    StreamIterator<List<int>> source = _source = StreamIterator<List<int>>(
      stream,
    );
    _zone = Zone.current;
    try {
      while (!_gone && await source.moveNext()) {
        // the client left while the next chunk came: it was cancelled
        if (_gone) break;
        List<int> chunk = source.current;
        add(chunk);
        if (_stream == null && _size >= streamAt) _startStream();
        // wait while Rust holds a full window, so memory stays small
        if (_unsent > window) await (_room ??= Completer<void>()).future;
        if (_gone) break; // the client left: stop reading the source
      }
    } catch (_) {
      // the client left: nobody gets this answer any more
      if (_gone) return;
      int? id = _stream;
      if (id != null && !_closed) {
        // the head is sent: cut the connection, the body is not whole
        _closed = true;
        _request.server.endStream(id, ok: false);
        _complete();
      } else if (!_closed) {
        // nothing is sent yet: answer 500 now. Else the request waits for
        // an answer, or a later close sends a short body as a 200.
        takeBody();
        statusCode = HttpStatus.internalServerError;
        headers.contentLength = -1;
        headers.removeAll(HttpHeaders.contentTypeHeader);
        end();
      }
      rethrow;
    } finally {
      _source = null;
      Future<void>? cancel = _cancel;
      _cancel = null;
      await (cancel ?? source.cancel());
    }
  }

  /// Sends the head and the body so far. Later parts go out at once.
  void _startStream() {
    _checkCookies();
    int length = headers.contentLength;
    if (length >= 0 && _size > length) {
      throw HttpException(
        'Content size exceeds specified contentLength. '
        '$_size bytes written while expected $length.',
      );
    }
    _length = length;
    _left = length - _size;
    List<int> first = takeBody();
    // from now on Rust tells [streamed] when the client is gone
    _request.server.watched.remove(_request.id);
    _no101();
    _stream = _request.server.startStream(_request, this, first);
    _unsent += first.length;
    // the head is out: later header and status changes are ignored
    headers.sent = true;
    // the server is closed: nothing goes out, so no wait for room
    if (!_request.server.isOpen) markGone();
  }

  /// the app asked for chunked (shelf sets `transfer-encoding: chunked`):
  /// a body with no length then goes chunked, like dart:io, not with a
  /// content-length. HTTP/1.1 only, not for an answer with no body. An
  /// empty body keeps `content-length: 0`, like dart:io.
  bool _chunkedAsked() =>
      headers.chunkedTransferEncoding &&
      _size > 0 &&
      headers.contentLength < 0 &&
      _request.protocolVersion == '1.1' &&
      _request.method != 'HEAD' &&
      _statusCode >= 200 &&
      _statusCode != 204 &&
      _statusCode != 304;

  /// Cookie does not check its domain, so a line break there would add a
  /// header. Check before the head is sent.
  void _checkCookies() {
    if (!hasCookies) return;
    for (Cookie cookie in cookies) {
      checkHeaderValue(cookie.toString());
    }
  }

  /// true when [flush] would complete at once and do nothing: a streamed
  /// answer started and Rust has room for more (at most [window] bytes
  /// wait there). false before the stream starts, because [flush] starts it.
  /// Use it to skip a [flush] that would only wait for nothing.
  bool get hasRoom {
    if (_closed || _gone || _source != null) return true;
    return _stream != null && _unsent <= window;
  }

  /// Sends [length] bytes of the file at [path], from byte [start], as the
  /// body, and ends the response. Rust opens and reads the file itself,
  /// so no file byte goes through Dart. It reads a part only when the
  /// connection can take it, so a big file, or many files on one HTTP/2
  /// connection, keep little memory. Works on HTTP/1.1 and HTTP/2, with
  /// and without TLS.
  ///
  /// The status and the headers are the ones set on this response (eg.
  /// the content type, an ETag, `content-range` for a 206, cookies). The
  /// `content-length` is always [length]: a [contentLength] set here is
  /// not used. A HEAD request gets the head only, with that length. A
  /// response with a body added before, or whose head went out (a
  /// [flush]), throws a [StateError]. No [trailers] are sent.
  ///
  /// The Future completes when all bytes went out, or with an error:
  /// - an [HttpException] when the client left before the end,
  /// - a [FileSystemException] when the file could not be opened (the
  ///   client then gets 404 with no body and none of the headers set
  ///   here), or when it has fewer bytes than `start + length` (the head
  ///   is out: HTTP/1.1 closes the connection, HTTP/2 resets the stream,
  ///   so the client sees the body is not whole).
  ///
  /// Await it, or catch its error: an error with no listener is an
  /// uncaught error. [done] completes with no error in all these cases.
  ///
  /// With `autoCompress`, the server gzips the file under the rules of a
  /// buffered body: a file of more than 256 bytes and less than
  /// [streamAt] bytes, a type that is not compressed already, a client
  /// that takes gzip, and not a part of a body (206 or `content-range`). Then Rust reads the whole file and the client gets
  /// the same bytes as when the file is added with [addStream] (a small
  /// body is buffered and gzipped, a bigger one is streamed as is). So
  /// replacing `addStream(file.openRead(...))` with this keeps the bytes
  /// on the wire.
  ///
  /// The server thread opens [path] itself, and waits when the disk is
  /// slow. For a file that can be on a slow disk, open it with
  /// [NativeFile.open] and send it with [addOpened]: the file pool opens it.
  Future<void> addFile(String path, {int start = 0, required int length}) =>
      _addFile(path, start, length);

  /// Like [addFile], with a file that is open already.
  Future<void> addOpened(NativeFile file, {int start = 0, int? length}) =>
      _addFile(file.path, start, length ?? file.length - start, file);

  Future<void> _addFile(
    String path,
    int start,
    int length, [
    NativeFile? opened,
  ]) {
    if (_closed) {
      if (_cut) return Future<void>.value();
      throw StateError('StreamSink is closed');
    }
    if (headers.sent || _size > 0 || _source != null) {
      throw StateError('addFile: the response has a body already');
    }
    RangeError.checkNotNegative(start, 'start');
    RangeError.checkNotNegative(length, 'length');
    _checkCookies();
    // first: a file that is sent or closed throws before any record
    int ptr = opened?.take() ?? 0;
    _closed = true;
    NativeHttpServer server = _request.server;
    if (server.goneIds.isNotEmpty) server.goneIds.remove(_request.id);
    // from now on Rust tells the end by the stream id
    server.watched.remove(_request.id);
    Completer<void> file = _file = Completer<void>();
    _filePath = path;
    // also when the client is gone: each answer goes to Rust (it frees an
    // HTTP/2 stream slot), and Rust says it is gone (STREAM_GONE 0)
    _no101();
    server.sendFile(_request, this, path, start, length, opened, ptr);
    headers.sent = true;
    return file.future;
  }

  /// Sends what was added so far, like dart:io. The first flush sends the
  /// head: the body then goes out in parts (chunked, or up to the content
  /// length when one is set), and later [add] calls go out at once. A
  /// header or status change after it is ignored (a warning is logged
  /// once). An error (eg. more bytes than the content length) fails the
  /// Future.
  ///
  /// Completes when Rust has room for more (at most [window] bytes wait
  /// there), so a fast writer that awaits it keeps memory small. After
  /// [close], when the client is gone, or while [addStream] runs it does
  /// nothing. A response that never calls flush is sent as before.
  /// Completes with this response, like dart:io (see [addStream]).
  @override
  Future<void> flush() {
    if (_closed || _gone || _source != null) {
      return Future<Object?>.value(this);
    }
    if (_stream == null) {
      try {
        _startStream();
      } catch (e, s) {
        return Future<Object?>.error(e, s);
      }
    }
    if (_gone || _unsent <= window) return Future<Object?>.value(this);
    return (_room ??= Completer<void>()).future.then<Object?>(_self);
  }

  Object? _self(void _) => this;

  @override
  Future<HttpResponse> close() {
    end();
    return done;
  }

  /// Sends the response, like [close], but makes no Future. Use it when the
  /// result of [close] is not used: a Future per response keeps the request
  /// alive until the microtasks run, so the heap grows under load. An error
  /// (fewer bytes than the content length) still goes to [done].
  void end() {
    if (!_closed) {
      _deadlineTimer?.cancel();
      if (_cut) {
        _closed = true;
        return;
      }
      int? stream = _stream;
      // checked before the response is marked closed
      if (stream == null) _checkCookies();
      if (stream == null) _no101();
      _closed = true;
      NativeHttpServer server = _request.server;
      if (server.goneIds.isNotEmpty) server.goneIds.remove(_request.id);
      // nothing more is sent: a waiting flush or addStream goes on (Rust
      // tells no more sent bytes once the stream ended)
      _unsent = 0;
      _wake();
      bool trailing = _hasTrailers;
      if (stream == null && !trailing && _chunkedAsked()) {
        // no throw: cookies are checked above, and there is no length
        _startStream();
        stream = _stream;
      }
      if (stream == null && trailing) {
        // only the end of a streamed answer (kind 8) carries trailers: the
        // whole body goes as its first part
        List<int> body = takeBody();
        // the whole body is known, so the client gets its length
        if (headers.contentLength < 0) headers.contentLength = body.length;
        stream = _stream = server.startStream(_request, this, body);
        headers.sent = true;
      }
      if (stream == null) {
        _request.server.send(_request, this);
      } else if (_length >= 0 && _left > 0 && !_gone) {
        // like dart:io: fewer bytes than the content length is an error.
        // Rust cuts the connection, so the client sees it.
        _request.server.endStream(stream, ok: false);
        HttpException error = HttpException(
          'Content size below specified contentLength. '
          '${_length - _left} bytes written but expected $_length.',
        );
        _fail(error);
        return;
      } else {
        _request.server.endStream(
          stream,
          trailers: trailing ? _trailers : null,
          lines: trailing ? trailerLines : null,
        );
      }
      _complete();
    }
  }

  /// Completes when the response is sent, or when the client is gone
  /// (with no error, also when the handler never closes the response).
  /// So a handler that writes from its own timer (eg. server-sent events)
  /// can stop it: `response.done.then((_) => timer.cancel())`.
  @override
  Future<HttpResponse> get done {
    Completer<HttpResponse>? done = _done;
    if (done == null) {
      // the client left before anyone read done (see `goneIds`)
      NativeHttpServer server = _request.server;
      if (server.goneIds.isNotEmpty && server.goneIds.remove(_request.id)) {
        markGone();
      }
      if (_closed || _gone) return Future<HttpResponse>.value(this);
      done = _done = Completer<HttpResponse>();
      // only an open response that someone waits on hears that its
      // client left (see `NativeHttpServer.watched`)
      if (_stream == null) _request.server.watched[_request.id] = this;
    }
    return done.future;
  }

  @override
  Future<void> redirect(
    Uri location, {
    int status = HttpStatus.movedTemporarily,
  }) {
    statusCode = status;
    headers.set(HttpHeaders.locationHeader, location.toString());
    return close();
  }

  /// The app takes the connection: see [NativeDetachedSocket]. A buffered
  /// body that was not sent is dropped.
  @override
  Future<Socket> detachSocket({bool writeHeaders = true}) =>
      NativeDetachedSocket.detach(
        this,
        _request.server,
        _request.id,
        _request.connectionInfo,
        writeHeaders: writeHeaders,
        http2: _request.protocolVersion == '2.0',
      );
}
