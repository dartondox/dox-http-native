import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:dox_http_native/dox_http_native.dart';
import 'package:test/test.dart';

/// `/ws` echoes every message, `/proto` answers with the subprotocol
/// `chat`, `/bye` closes at once with 4000, `/no` refuses with 403,
/// `/flood` sends 16 MiB at once.
/// Anything else upgrades a request that may not be one.
void main() {
  late NativeHttpServer server;
  List<WebSocket> accepted = <WebSocket>[];

  /// what `/record` and `/stop` got: the messages, then `done <code>`
  List<String> got = <String>[];
  Completer<void> gotDone = Completer<void>();

  String url(String path) => 'ws://127.0.0.1:${server.port}$path';

  Future<void> handle(HttpRequest req) async {
    switch (req.uri.path) {
      case '/no':
        req.response.statusCode = HttpStatus.forbidden;
        await req.response.close();
      case '/bye':
        WebSocket ws = await NativeWebSocket.upgrade(req);
        accepted.add(ws);
        await ws.close(4000, 'bye');
      case '/ping':
        WebSocket ws = await NativeWebSocket.upgrade(req);
        ws.pingInterval = const Duration(milliseconds: 200);
        accepted.add(ws);
        ws.listen(null);
      case '/flood':
        WebSocket ws = await NativeWebSocket.upgrade(req, maxMessageSize: 10);
        accepted.add(ws);
        for (int i = 0; i < 256; i++) {
          ws.add(Uint8List(64 * 1024));
        }
      case '/record':
      case '/stop':
        WebSocket ws = await NativeWebSocket.upgrade(req);
        accepted.add(ws);
        bool stop = req.uri.path == '/stop';
        ws.listen(
          (dynamic message) {
            got.add('$message');
            // the server stops while more messages of the batch wait
            if (stop && got.length == 1) server.close(force: true);
          },
          onDone: () {
            got.add('done ${ws.closeCode}');
            gotDone.complete();
          },
        );
      case '/later':
        // like a handler that asks a database before it answers
        WebSocket ws = await NativeWebSocket.upgrade(req);
        accepted.add(ws);
        ws.listen((dynamic message) async {
          await Future<void>.delayed(Duration.zero);
          ws.add(message);
        });
      default:
        WebSocket ws = await NativeWebSocket.upgrade(
          req,
          protocol: req.uri.path == '/proto' ? 'chat' : null,
          maxMessageSize: 10,
        );
        accepted.add(ws);
        ws.listen(ws.add);
    }
  }

  setUp(() async {
    accepted.clear();
    got = <String>[];
    gotDone = Completer<void>();
    server = await NativeHttpServer.bind(0, address: '127.0.0.1');
    server.listen((HttpRequest req) {
      handle(req).catchError((Object _) {});
    });
  });

  tearDown(() => server.close(force: true));

  test('an answer that comes one event-loop turn later is not held', () async {
    WebSocket ws = await WebSocket.connect(url('/later'));
    StreamIterator<dynamic> answers = StreamIterator<dynamic>(ws);
    // A wait for requests after each message would cost 1 ms each: 60 ms
    // for a run. The best of 5 runs: one stall does not fail the test.
    int best = 1 << 30;
    for (int run = 0; run < 5; run++) {
      Stopwatch clock = Stopwatch()..start();
      for (int i = 0; i < 60; i++) {
        ws.add('m$i');
        expect(await answers.moveNext(), isTrue);
        expect(answers.current, 'm$i');
      }
      if (clock.elapsedMilliseconds < best) best = clock.elapsedMilliseconds;
    }
    expect(best, lessThan(40), reason: 'the best run took $best ms');
    await ws.close();
  });

  test('messages and a close in one write come in order', () async {
    Socket raw = (await _RawWs.connect(server.port, '/record')).$1;
    BytesBuilder all = BytesBuilder();
    for (int i = 0; i < 20; i++) {
      all.add(_RawWs.text('m$i'));
    }
    all.add(_RawWs.close(4001));
    raw.add(all.takeBytes());
    await gotDone.future.timeout(const Duration(seconds: 5));
    expect(got, <String>[for (int i = 0; i < 20; i++) 'm$i', 'done 4001']);
    raw.destroy();
  });

  test('a server that stops in a listener still gives the waiting '
      'messages', () async {
    Socket raw = (await _RawWs.connect(server.port, '/stop')).$1;
    BytesBuilder all = BytesBuilder();
    for (int i = 0; i < 5; i++) {
      all.add(_RawWs.text('m$i'));
    }
    raw.add(all.takeBytes());
    await gotDone.future.timeout(const Duration(seconds: 5));
    // the frames that came in the same read as m0 all come (in order),
    // then the close. Rust may read the rest later: then they are gone.
    expect(got.first, 'm0');
    expect(got.last, 'done ${WebSocketStatus.abnormalClosure}');
    List<String> messages = got.sublist(0, got.length - 1);
    expect(messages, <String>[for (int i = 0; i < messages.length; i++) 'm$i']);
    raw.destroy();
  });

  test('a frame in two writes is echoed', () async {
    (Socket, Stream<Uint8List>) ws = await _RawWs.connect(server.port, '/ws');
    Socket raw = ws.$1;
    Stream<Uint8List> rest = ws.$2;
    StreamIterator<Uint8List> reads = StreamIterator<Uint8List>(rest);
    Uint8List frame = _RawWs.text('hello');
    // the first part is a short read for the server: the rest must still
    // give a new read
    raw.add(frame.sublist(0, 4));
    await raw.flush();
    await Future<void>.delayed(const Duration(milliseconds: 50));
    raw.add(frame.sublist(4));
    BytesBuilder answer = BytesBuilder();
    while (answer.length < 7) {
      expect(await reads.moveNext().timeout(const Duration(seconds: 5)), true);
      answer.add(reads.current);
    }
    // an unmasked text frame of 5 bytes
    expect(answer.takeBytes(), <int>[0x81, 5, ...'hello'.codeUnits]);
    raw.destroy();
  });

  test('echoes text and binary', () async {
    WebSocket ws = await WebSocket.connect(url('/ws'));
    StreamIterator<dynamic> got = StreamIterator<dynamic>(ws);
    ws.add('hello');
    expect(await got.moveNext(), isTrue);
    expect(got.current, 'hello');
    ws.add(<int>[1, 2, 3]);
    expect(await got.moveNext(), isTrue);
    expect(got.current, isA<Uint8List>());
    expect(got.current, <int>[1, 2, 3]);
    await ws.close(WebSocketStatus.normalClosure, 'done');
    await accepted.single.done;
    expect(accepted.single.closeCode, WebSocketStatus.normalClosure);
    expect(accepted.single.closeReason, 'done');
    expect(accepted.single.readyState, WebSocket.closed);
  });

  test('a message over maxMessageSize closes with 1009', () async {
    WebSocket ws = await WebSocket.connect(url('/ws'));
    ws.add('12345678901');
    await ws.drain<void>();
    expect(ws.closeCode, WebSocketStatus.messageTooBig);
    await accepted.single.done;
    expect(accepted.single.closeCode, WebSocketStatus.messageTooBig);
  });

  test('answers with the subprotocol and never with compression', () async {
    // the dart:io client asks for permessage-deflate by default
    WebSocket ws = await WebSocket.connect(
      url('/proto'),
      protocols: <String>['chat'],
    );
    expect(ws.protocol, 'chat');
    expect(ws.extensions, isEmpty);
    await ws.close();
  });

  test('the server closes with a code and reason', () async {
    WebSocket ws = await WebSocket.connect(url('/bye'));
    await ws.drain<void>();
    expect(ws.closeCode, 4000);
    expect(ws.closeReason, 'bye');
    await accepted.single.done;
    expect(accepted.single.closeCode, 4000);
  });

  test('a refused upgrade is a normal answer', () async {
    await expectLater(
      WebSocket.connect(url('/no')),
      throwsA(isA<WebSocketException>()),
    );
    HttpClient client = HttpClient();
    HttpClientResponse res = await (await client.get(
      '127.0.0.1',
      server.port,
      '/no',
    )).close();
    expect(res.statusCode, HttpStatus.forbidden);
    client.close(force: true);
  });

  test('a request that is no upgrade gets 400', () async {
    HttpClient client = HttpClient();
    HttpClientResponse res = await (await client.get(
      '127.0.0.1',
      server.port,
      '/ws',
    )).close();
    expect(res.statusCode, HttpStatus.badRequest);
    client.close(force: true);
  });

  test('a graceful close sends 1001 to open sockets', () async {
    WebSocket ws = await WebSocket.connect(url('/ws'));
    StreamIterator<dynamic> got = StreamIterator<dynamic>(ws);
    ws.add('ping');
    expect(await got.moveNext(), isTrue);
    Future<void> closing = server.close();
    expect(await got.moveNext(), isFalse);
    await closing;
    expect(ws.closeCode, WebSocketStatus.goingAway);
    expect(accepted.single.closeCode, WebSocketStatus.goingAway);
  });

  test('a client that does not read closes with 1008', () async {
    // a raw client: it sends the upgrade and then never reads
    Socket client = await Socket.connect('127.0.0.1', server.port);
    client.write(
      'GET /flood HTTP/1.1\r\n'
      'Host: 127.0.0.1\r\n'
      'Connection: Upgrade\r\n'
      'Upgrade: websocket\r\n'
      'Sec-WebSocket-Version: 13\r\n'
      'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n',
    );
    await client.flush();
    while (accepted.isEmpty) {
      await Future<void>.delayed(const Duration(milliseconds: 10));
    }
    // 16 MiB is over the queue cap (1 MiB here)
    await accepted.single.done.timeout(const Duration(seconds: 10));
    expect(accepted.single.closeCode, WebSocketStatus.policyViolation);
    client.destroy();
  });

  test(
    'pingInterval closes a client that does not answer, with 1001',
    () async {
      // a raw client: it upgrades and then never answers a ping
      Socket client = await Socket.connect('127.0.0.1', server.port);
      client.listen(null);
      client.write(
        'GET /ping HTTP/1.1\r\n'
        'Host: 127.0.0.1\r\n'
        'Connection: Upgrade\r\n'
        'Upgrade: websocket\r\n'
        'Sec-WebSocket-Version: 13\r\n'
        'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n',
      );
      await client.flush();
      while (accepted.isEmpty) {
        await Future<void>.delayed(const Duration(milliseconds: 10));
      }
      await accepted.single.done.timeout(const Duration(seconds: 5));
      expect(accepted.single.closeCode, WebSocketStatus.goingAway);
      client.destroy();
    },
  );

  test('pingInterval keeps a client that answers', () async {
    // dart:io answers pings
    WebSocket ws = await WebSocket.connect(url('/ping'));
    ws.listen(null);
    await Future<void>.delayed(const Duration(seconds: 1));
    expect(accepted.single.readyState, WebSocket.open);
    expect(accepted.single.pingInterval, const Duration(milliseconds: 200));
    await ws.close();
  });
}

/// A WebSocket client on a raw socket, to send frames in exact writes.
class _RawWs {
  /// connects and does the upgrade. Gives the socket for the frames to
  /// send, and the bytes that come after the 101 answer.
  static Future<(Socket, Stream<Uint8List>)> connect(
    int port,
    String path,
  ) async {
    Socket raw = await Socket.connect('127.0.0.1', port);
    raw.setOption(SocketOption.tcpNoDelay, true);
    raw.write(
      'GET $path HTTP/1.1\r\n'
      'Host: 127.0.0.1:$port\r\n'
      'Upgrade: websocket\r\n'
      'Connection: Upgrade\r\n'
      'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n'
      'Sec-WebSocket-Version: 13\r\n\r\n',
    );
    StreamController<Uint8List> rest = StreamController<Uint8List>();
    Completer<String> upgraded = Completer<String>();
    List<int> head = <int>[];
    raw.listen(
      (Uint8List data) {
        if (upgraded.isCompleted) return rest.add(data);
        head.addAll(data);
        String text = String.fromCharCodes(head);
        int end = text.indexOf('\r\n\r\n');
        if (end < 0) return;
        upgraded.complete(text.substring(0, end));
        if (head.length > end + 4) {
          rest.add(Uint8List.fromList(head.sublist(end + 4)));
        }
      },
      onDone: rest.close,
      onError: (Object _) {},
    );
    expect(await upgraded.future, startsWith('HTTP/1.1 101'));
    return (raw, rest.stream);
  }

  /// a masked text frame (client frames must be masked)
  static Uint8List text(String message) => _frame(0x81, message.codeUnits);

  /// a masked close frame with [code]
  static Uint8List close(int code) =>
      _frame(0x88, <int>[code >> 8, code & 255]);

  static Uint8List _frame(int first, List<int> payload) {
    const List<int> mask = <int>[1, 2, 3, 4];
    return Uint8List.fromList(<int>[
      first,
      0x80 | payload.length,
      ...mask,
      for (int i = 0; i < payload.length; i++) payload[i] ^ mask[i % 4],
    ]);
  }
}
