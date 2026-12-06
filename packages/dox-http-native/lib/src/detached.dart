import 'dart:async';
import 'dart:collection';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:dox_http_native/src/headers.dart' show checkBytes;
import 'package:dox_http_native/src/response.dart';
import 'package:dox_http_native/src/server.dart';

/// The socket of a connection after [HttpResponse.detachSocket]: Rust
/// parses no more HTTP on it, the app reads and writes raw bytes. Bytes
/// that came after the request head are the first bytes of the stream.
/// TLS stays on in Rust: the bytes are plain.
///
/// Limits of the native server:
/// - A detach after requests that the client pipelined behind this one
///   (Rust parsed them already), or while the request body still comes,
///   closes the connection: those bytes can not go to the socket.
/// - A graceful close of the server sends the bytes that wait, then
///   closes the socket (Rust stops with the server).
/// - A `content-length` of the app is not in the head of `writeHeaders`.
/// - [close] closes the whole connection once the bytes are sent; bytes
///   the client sends after it are dropped.
///
/// [flush] and [addStream] wait while more than [window] bytes are not
/// sent to the client yet.
class NativeDetachedSocket extends Stream<Uint8List> implements Socket {
  NativeDetachedSocket._(this._server, this._id, this._info) {
    _in
      ..onListen = _resumed
      ..onResume = _resumed
      ..onCancel = _cancelled;
  }

  /// Raw socket ids: this bit set, so they never meet a WebSocket id
  static const int idBit = 1 << 62;

  /// Record kinds from Dart to Rust (the kind field of a response record)
  static const int kindDetach = 12;
  static const int kindHold = 13;

  /// Record kind from Rust: the client closed its side
  static const int kindEnd = 9;

  /// over this many bytes the app did not take, Rust stops reading
  static const int hold = 1024 * 1024;

  /// most bytes not sent yet before [flush] waits
  static const int window = 1024 * 1024;

  /// Record kind from Rust: bytes reached the socket (u64 body)
  static const int kindSent = 4;

  /// Takes the connection of [res]: see [NativeDetachedSocket].
  static Future<Socket> detach(
    NativeResponse res,
    NativeHttpServer server,
    int requestId,
    HttpConnectionInfo? info, {
    required bool writeHeaders,
    required bool http2,
  }) {
    if (res.headSent) throw StateError('Headers already sent');
    if (res.isClosed) throw StateError('Response is closed');
    if (http2) throw UnsupportedError('HTTP/2 has no socket to detach');
    NativeDetachedSocket socket = NativeDetachedSocket._(
      server,
      server.nextSocketId++ | idBit,
      info,
    );
    server.raws[socket._id] = socket;
    res.upgraded();
    server.sendDetach(requestId, socket._id, writeHeaders ? res : null);
    return Future<Socket>.value(socket);
  }

  final NativeHttpServer _server;
  final int _id;
  final HttpConnectionInfo? _info;

  /// sync: [_deliver] gives the parts only while the app takes them, so
  /// the controller never buffers and [_held] is exact
  final StreamController<Uint8List> _in = StreamController<Uint8List>(
    sync: true,
  );
  final Completer<void> _done = Completer<void>();
  bool _closed = false;
  bool _gone = false;

  final ListQueue<Uint8List> _inbox = ListQueue<Uint8List>();
  bool _delivering = false;
  bool _ended = false;
  bool _dropping = false;
  int _held = 0;

  /// Rust was told to stop reading
  bool _holding = false;

  // ---- from the server ----

  /// bytes written and not sent to the client yet
  int _unsent = 0;
  Completer<void>? _room;

  void _wakeRoom() {
    Completer<void>? room = _room;
    if (room != null && (_gone || _unsent <= window)) {
      _room = null;
      room.complete();
    }
  }

  /// A record of Rust for this socket. [body] is only valid in the batch.
  void record(int kind, Uint8List body) {
    if (kind == kindSent) {
      _unsent -= ByteData.sublistView(body).getUint64(0, Endian.little);
      return _wakeRoom();
    }
    if (kind == kindEnd) return _end();
    if (kind == 3) return gone();
    if (_dropping || _ended || body.isEmpty) return;
    _inbox.add(Uint8List.fromList(body));
    _held += body.length;
    if (_held > hold && !_holding) _hold(true);
    if (_inbox.length == 1) scheduleMicrotask(_deliver);
  }

  /// The connection is gone (or the server stopped): the parts that wait
  /// still go to the app.
  void gone() {
    if (_gone) return;
    _gone = true;
    _closed = true;
    _server.raws.remove(_id);
    _wakeRoom();
    _end();
    if (!_done.isCompleted) _done.complete();
  }

  void _end() {
    if (_ended) return;
    _ended = true;
    scheduleMicrotask(_deliver);
  }

  void _hold(bool on) {
    _holding = on;
    if (_gone) return;
    _server.sendWebSocket(_id, kindHold, on ? 1 : 0, const <int>[]);
  }

  void _resumed() {
    if (_inbox.isNotEmpty || _ended) scheduleMicrotask(_deliver);
  }

  void _cancelled() {
    _dropping = true;
    _inbox.clear();
    _held = 0;
    if (_holding) _hold(false);
  }

  void _deliver() {
    if (_delivering) return;
    _delivering = true;
    while (_inbox.isNotEmpty &&
        _in.hasListener &&
        !_in.isPaused &&
        !_in.isClosed) {
      Uint8List part = _inbox.removeFirst();
      _held -= part.length;
      _in.add(part);
    }
    _delivering = false;
    if (_ended && _inbox.isEmpty && !_in.isClosed) unawaited(_in.close());
    if (_holding && _held <= hold) _hold(false);
  }

  // ---- Stream ----

  @override
  StreamSubscription<Uint8List> listen(
    void Function(Uint8List event)? onData, {
    Function? onError,
    void Function()? onDone,
    bool? cancelOnError,
  }) => _in.stream.listen(
    onData,
    onError: onError,
    onDone: onDone,
    cancelOnError: cancelOnError,
  );

  // ---- IOSink ----

  @override
  Encoding encoding = utf8;

  @override
  void add(List<int> data) {
    if (_closed && !_gone) throw StateError('StreamSink is closed');
    if (data.isEmpty || _gone) return;
    checkBytes(data);
    // like dart:io, add never waits: [flush] and [addStream] do
    _unsent += data.length;
    _server.sendWebSocket(_id, _binary, 0, data);
  }

  static const int _binary = 3;
  static const int _close = 4;

  @override
  void write(Object? object) {
    String text = '$object';
    if (text.isNotEmpty) add(encoding.encode(text));
  }

  @override
  void writeAll(Iterable<Object?> objects, [String separator = '']) =>
      write(objects.join(separator));

  @override
  void writeln([Object? object = '']) => write('$object\n');

  @override
  void writeCharCode(int charCode) => write(String.fromCharCode(charCode));

  @override
  void addError(Object error, [StackTrace? stackTrace]) {
    if (!_done.isCompleted) _done.completeError(error, stackTrace);
    destroy();
  }

  @override
  Future<void> addStream(Stream<List<int>> stream) async {
    await for (List<int> part in stream) {
      if (_gone) return;
      add(part);
      if (_unsent > window) await flush();
    }
  }

  @override
  Future<void> flush() {
    if (_gone || _unsent <= window) return Future<void>.value();
    return (_room ??= Completer<void>()).future;
  }

  /// Sends what waits, then closes the connection.
  @override
  Future<void> close() {
    if (!_closed) {
      _closed = true;
      _server.sendWebSocket(_id, _close, 0, const <int>[]);
    }
    return done;
  }

  @override
  Future<void> get done => _done.future;

  /// Closes now: the bytes that wait are dropped.
  @override
  void destroy() {
    _dropping = true;
    _closed = true;
    if (!_gone) _server.sendWebSocket(_id, kindHold, 2, const <int>[]);
  }

  // ---- Socket ----

  @override
  InternetAddress get address => _server.address;

  @override
  int get port => _info?.localPort ?? _server.port;

  @override
  InternetAddress get remoteAddress =>
      _info?.remoteAddress ?? InternetAddress.anyIPv4;

  @override
  int get remotePort => _info?.remotePort ?? 0;

  /// TCP_NODELAY is always on in Rust; other options are not supported.
  @override
  bool setOption(SocketOption option, bool enabled) =>
      option == SocketOption.tcpNoDelay && enabled;

  @override
  Uint8List getRawOption(RawSocketOption option) =>
      throw UnsupportedError('dox_http_native has no raw socket options');

  @override
  void setRawOption(RawSocketOption option) =>
      throw UnsupportedError('dox_http_native has no raw socket options');
}
