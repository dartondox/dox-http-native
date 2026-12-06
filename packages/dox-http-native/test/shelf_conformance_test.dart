// What shelf's adapter conformance tests need: dart:io behavior.
import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:dox_http_native/dox_http_native.dart';
import 'package:test/test.dart';

import 'dart_io/util.dart';

/// the head of [answer], lower case
String head(String answer) => answer.split('\r\n\r\n').first.toLowerCase();

void main() {
  test(
    'repeated values fold into one line, not set-cookie or noFolding',
    () async {
      NativeHttpServer server = await serve((HttpRequest req) {
        req.response.headers
          ..add('x-a', 'a')
          ..add('x-a', 'b')
          ..add('set-cookie', 'c=1')
          ..add('set-cookie', 'd=2')
          ..noFolding('x-n')
          ..add('x-n', 'e')
          ..add('x-n', 'f');
        req.response.close();
      });
      String h = head(
        await raw(server.port, 'GET / HTTP/1.1\r\nHost: x\r\n\r\n'),
      );
      expect(h, contains('x-a: a, b\r\n'));
      expect(h, contains('set-cookie: c=1\r\nset-cookie: d=2\r\n'));
      expect(h, contains('x-n: e\r\nx-n: f\r\n'));
    },
  );

  test('the app date wins over the server date', () async {
    DateTime date = DateTime.utc(1981, 6, 5);
    NativeHttpServer server = await serve((HttpRequest req) {
      req.response.headers.date = date;
      if (req.uri.path == '/stream') {
        req.response.write('x');
        req.response.flush();
      }
      req.response.close();
    });
    for (String path in <String>['/', '/stream']) {
      String h = head(
        await raw(server.port, 'GET $path HTTP/1.1\r\nHost: x\r\n\r\n'),
      );
      expect('date:'.allMatches(h).length, 1, reason: path);
      expect(h, contains('date: ${HttpDate.format(date).toLowerCase()}'));
    }
  });

  test('transfer-encoding chunked turns chunked coding on', () async {
    NativeHttpServer server = await serve((HttpRequest req) {
      req.response.headers.chunkedTransferEncoding = false;
      if (req.uri.path != '/plain') {
        req.response.headers.set('transfer-encoding', 'chunked');
      }
      req.response.add(<int>[49, 50, 51, 52]);
      req.response.close();
    });
    String a = await raw(server.port, 'GET / HTTP/1.1\r\nHost: x\r\n\r\n');
    expect(head(a), contains('transfer-encoding: chunked'));
    expect(head(a), isNot(contains('content-length')));
    expect(a, endsWith('\r\n\r\n4\r\n1234\r\n0\r\n\r\n'));
    // without the header: a content-length, as before
    String p = await raw(server.port, 'GET /plain HTTP/1.1\r\nHost: x\r\n\r\n');
    expect(head(p), contains('content-length: 4'));
    // HTTP/1.0 has no chunked coding
    String old = await raw(server.port, 'GET / HTTP/1.0\r\n\r\n');
    expect(head(old), isNot(contains('chunked')));
    expect(old, endsWith('1234'));
  });

  test('bufferOutput false sends each part at once', () async {
    StreamController<List<int>> body = StreamController<List<int>>();
    NativeHttpServer server = await serve((HttpRequest req) {
      req.response.bufferOutput = false;
      body.add(utf8.encode('Hello, '));
      req.response.addStream(body.stream).then((_) => req.response.close());
    });
    HttpClient client = newClient();
    HttpClientResponse res = await (await client.get(
      '127.0.0.1',
      server.port,
      '/',
    )).close();
    StreamIterator<String> parts = StreamIterator<String>(
      utf8.decoder.bind(res),
    );
    expect(await parts.moveNext(), isTrue);
    expect(parts.current, 'Hello, ');
    body.add(utf8.encode('world!'));
    expect(await parts.moveNext(), isTrue);
    expect(parts.current, 'world!');
    await body.close();
    expect(await parts.moveNext(), isFalse);
  });

  test('a 1xx answer closes the connection', () async {
    NativeHttpServer server = await serve((HttpRequest req) {
      req.response.statusCode = 123;
      req.response.close();
    });
    // keep-alive request: the server closes, so raw() ends on the close
    String a = await raw(server.port, 'GET / HTTP/1.1\r\nHost: x\r\n\r\n');
    expect(head(a), startsWith('http/1.1 123'));
    expect(head(a), contains('connection: close'));
    expect(head(a), isNot(contains('transfer-encoding')));
  });

  test('101 goes out only with detachSocket: else as 500', () async {
    NativeHttpServer server = await serve((HttpRequest req) {
      req.response.statusCode = 101;
      req.response.close();
    });
    String a = await raw(
      server.port,
      'GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n',
    );
    expect(head(a), startsWith('http/1.1 500'));
  });
}
