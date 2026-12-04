import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:dox_http_native/dox_http_native.dart';
import 'package:http2/http2.dart';
import 'package:test/test.dart';

/// the test files
late Directory dir;

/// 3 MB that differ from one another, so a part at the wrong place shows
late Uint8List big;

/// bytes of `wide.bin`: more than the socket buffers of both sides hold
/// (on Linux some 3 MB at once, 10 MB at most), so a file to a client that
/// does not read stays unsent
const int wide = 32 << 20;

/// how each [NativeResponse.addFile] ended: 'sent' or the error type
final List<String> ends = <String>[];

/// the requests of `/held`, kept by the test
final List<NativeRequest> held = <NativeRequest>[];

/// `/file?name=&start=&length=` sends that part of the file with
/// [NativeResponse.addFile] (206 with `content-range` when `start` is
/// given), `/late?...` the same after the client reset the stream,
/// `/buffered206?name=` the first 1000 bytes as a buffered 206, `/stream?name=`
/// the whole file with `addStream` (the same headers), anything else
/// its path.
Future<void> handle(HttpRequest req) async {
  NativeResponse res = req.response as NativeResponse;
  Map<String, String> q = req.uri.queryParameters;
  String? name = q['name'];
  if (name == null) {
    res.write(req.uri.path);
    return res.end();
  }
  String path = '${dir.path}/$name';
  if (req.uri.path == '/held') held.add(req as NativeRequest);
  if (req.uri.path == '/late') {
    // the client resets the stream first, then the file goes
    await res.gone.timeout(const Duration(seconds: 5));
  }
  if (req.uri.path == '/buffered206') {
    // the old path: a part of the file as a buffered body
    res.headers.contentType = ContentType.text;
    res.statusCode = HttpStatus.partialContent;
    res.headers.set(HttpHeaders.contentRangeHeader, 'bytes 0-999/3300');
    res.add(File(path).readAsBytesSync().sublist(0, 1000));
    return res.end();
  }
  if (req.uri.path == '/stream') {
    res.headers.contentType = ContentType.text;
    res.headers.set(HttpHeaders.etagHeader, '"v1"');
    res.contentLength = File(path).lengthSync();
    await res.addStream(File(path).openRead());
    return res.end();
  }
  int start = int.parse(q['start'] ?? '0');
  int length = int.parse(q['length']!);
  res.headers.contentType = ContentType.text;
  res.headers.set(HttpHeaders.etagHeader, '"v1"');
  if (q.containsKey('start')) {
    res.statusCode = HttpStatus.partialContent;
    res.headers.set(
      HttpHeaders.contentRangeHeader,
      'bytes $start-${start + length - 1}/${big.length}',
    );
  }
  res.contentLength = length;
  try {
    await res.addFile(path, start: start, length: length);
    ends.add('sent');
  } catch (e) {
    ends.add('${e.runtimeType}');
  }
}

/// Reads one HTTP/1.1 answer with a content length from [input]: (head,
/// body). [head] true: a HEAD answer, no body.
Future<(String, List<int>)> readAnswer(
  StreamIterator<List<int>> input,
  List<int> rest, {
  bool head = false,
}) async {
  int end;
  while ((end = _find(rest)) < 0) {
    if (!await input.moveNext()) throw StateError('closed');
    rest.addAll(input.current);
  }
  String text = latin1.decode(rest.sublist(0, end));
  rest.removeRange(0, end + 4);
  RegExpMatch? m = RegExp(r'content-length: (\d+)').firstMatch(text);
  int len = head || m == null ? 0 : int.parse(m[1]!);
  while (rest.length < len) {
    if (!await input.moveNext()) throw StateError('closed');
    rest.addAll(input.current);
  }
  List<int> body = rest.sublist(0, len);
  rest.removeRange(0, len);
  return (text, body);
}

int _find(List<int> b) {
  for (int i = 0; i + 3 < b.length; i++) {
    if (b[i] == 13 && b[i + 1] == 10 && b[i + 2] == 13 && b[i + 3] == 10) {
      return i;
    }
  }
  return -1;
}

/// The answer of [path] on a new HTTP/1.1 socket: (head, body).
Future<(String, List<int>)> raw(
  int port,
  String path, {
  String extra = '',
}) async {
  Socket s = await Socket.connect('127.0.0.1', port);
  s.write('GET $path HTTP/1.1\r\nhost: a\r\n$extra\r\n');
  StreamIterator<List<int>> input = StreamIterator<List<int>>(s);
  (String, List<int>) got = await readAnswer(input, <int>[]);
  await input.cancel();
  s.destroy();
  return got;
}

Future<List<int>> h2get(
  ClientTransportConnection c,
  String path, {
  String scheme = 'http',
}) async {
  ClientTransportStream s = c.makeRequest(<Header>[
    Header.ascii(':method', 'GET'),
    Header.ascii(':scheme', scheme),
    Header.ascii(':path', path),
    Header.ascii(':authority', 'a'),
  ], endStream: true);
  BytesBuilder data = BytesBuilder(copy: false);
  await for (StreamMessage m in s.incomingMessages) {
    if (m is DataStreamMessage) data.add(m.bytes);
  }
  return data.takeBytes();
}

/// All bytes of [s], in one list.
Future<Uint8List> bytesOf(Stream<List<int>> s) async {
  BytesBuilder b = BytesBuilder(copy: false);
  await for (List<int> c in s) {
    b.add(c);
  }
  return b.takeBytes();
}

/// [got] is [want]. Faster than `expect(got, want)` for megabytes (the
/// matcher compares item by item): on a failure it names the first
/// different byte.
void expectBytes(List<int> got, List<int> want) {
  expect(got.length, want.length, reason: 'the length');
  for (int i = 0; i < want.length; i++) {
    if (got[i] != want[i]) fail('byte $i is ${got[i]}, not ${want[i]}');
  }
}

/// Waits until [ends] has [n] entries.
Future<void> endsReach(int n) async {
  for (int i = 0; i < 500 && ends.length < n; i++) {
    await Future<void>.delayed(const Duration(milliseconds: 10));
  }
  expect(ends.length, n, reason: '$ends');
}

void main() {
  late NativeHttpServer server;
  late NativeHttpServer tls;
  String certs = '${Directory.current.path}/test/certs';

  setUpAll(() async {
    expect(NativeHttpServer.loadError, isNull);
    dir = await Directory.systemTemp.createTemp('dox_file_');
    big = Uint8List(3000000);
    for (int i = 0; i < big.length; i++) {
      big[i] = (i * 2654435761) >> 24 & 0xff;
    }
    File('${dir.path}/big.bin').writeAsBytesSync(big);
    File('${dir.path}/wide.bin').openSync(mode: FileMode.write)
      ..truncateSync(wide)
      ..closeSync();
    File('${dir.path}/small.txt').writeAsStringSync('hello file ' * 300);
    File('${dir.path}/short.bin').writeAsBytesSync(big.sublist(0, 100000));
    server = await NativeHttpServer.bind(0, address: '127.0.0.1', http2: true);
    server.listen(handle);
    tls = await NativeHttpServer.bind(
      0,
      address: '127.0.0.1',
      http2: true,
      tls: TlsOptions(
        certificatePath: '$certs/cert1.pem',
        keyPath: '$certs/key1.pem',
      ),
    );
    tls.listen(handle);
  });

  tearDownAll(() async {
    await server.close(force: true);
    await tls.close(force: true);
    await dir.delete(recursive: true);
  });

  setUp(ends.clear);

  test('HTTP/1.1: a whole file and a range, plain and TLS', () async {
    for (NativeHttpServer s in <NativeHttpServer>[server, tls]) {
      HttpClient client = HttpClient()
        ..badCertificateCallback = (_, _, _) => true;
      String scheme = s.tls == null ? 'http' : 'https';
      Uri base = Uri.parse('$scheme://localhost:${s.port}');
      HttpClientResponse res = await (await client.getUrl(
        base.replace(path: '/file', query: 'name=big.bin&length=3000000'),
      )).close();
      expect(res.statusCode, 200);
      expect(res.contentLength, 3000000);
      expect(res.headers.value('etag'), '"v1"');
      expect(res.headers.contentType?.mimeType, 'text/plain');
      List<int> body = await bytesOf(res);
      expectBytes(body, big);
      res = await (await client.getUrl(
        base.replace(
          path: '/file',
          query: 'name=big.bin&start=1000&length=70000',
        ),
      )).close();
      expect(res.statusCode, 206);
      expect(res.headers.value('content-range'), 'bytes 1000-70999/3000000');
      body = await bytesOf(res);
      expectBytes(body, big.sublist(1000, 71000));
      client.close(force: true);
    }
    await endsReach(4);
    expect(ends, everyElement('sent'));
  });

  test('HTTP/2: a whole file and a range, h2c and TLS', () async {
    for (NativeHttpServer s in <NativeHttpServer>[server, tls]) {
      Socket socket = s.tls == null
          ? await Socket.connect('127.0.0.1', s.port)
          : await SecureSocket.connect(
              '127.0.0.1',
              s.port,
              onBadCertificate: (_) => true,
              supportedProtocols: <String>['h2'],
            );
      ClientTransportConnection c = ClientTransportConnection.viaSocket(socket);
      String scheme = s.tls == null ? 'http' : 'https';
      List<List<int>> got = await Future.wait(<Future<List<int>>>[
        for (int i = 0; i < 8; i++)
          h2get(c, '/file?name=big.bin&length=3000000', scheme: scheme),
        h2get(c, '/file?name=big.bin&start=5&length=70000', scheme: scheme),
      ]);
      for (int i = 0; i < 8; i++) {
        expectBytes(got[i], big);
      }
      expectBytes(got[8], big.sublist(5, 70005));
      await c.finish();
    }
    await endsReach(18);
    expect(ends, everyElement('sent'));
  });

  test('HEAD gets the head only, with the length', () async {
    HttpClient client = HttpClient();
    HttpClientResponse res = await (await client.headUrl(
      Uri.parse(
        'http://127.0.0.1:${server.port}/file?name=big.bin&length=3000000',
      ),
    )).close();
    expect(res.statusCode, 200);
    expect(res.headers.value('content-length'), '3000000');
    expect(await res.toList(), isEmpty);
    client.close(force: true);
    await endsReach(1);
    expect(ends, <String>['sent']);
  });

  test('a missing file gets 404 and the Future fails', () async {
    (String, List<int>) got = await raw(
      server.port,
      '/file?name=none.bin&length=10',
    );
    expect(got.$1, startsWith('HTTP/1.1 404'));
    expect(got.$1, isNot(contains('etag')));
    expect(got.$2, isEmpty);
    await endsReach(1);
    expect(ends, <String>['FileSystemException']);
  });

  test('a file shorter than its length cuts the connection', () async {
    Socket s = await Socket.connect('127.0.0.1', server.port);
    s.write('GET /file?name=short.bin&length=150000 HTTP/1.1\r\n\r\n');
    List<int> all = <int>[for (List<int> c in await s.toList()) ...c];
    int at = _find(all) + 4;
    expect(
      latin1.decode(all.sublist(0, at)),
      contains('content-length: 150000'),
    );
    expect(all.length - at, 100000);
    s.destroy();
    await endsReach(1);
    expect(ends, <String>['FileSystemException']);
  });

  test('a client that leaves mid-file fails the Future', () async {
    Socket s = await Socket.connect('127.0.0.1', server.port);
    s.write('GET /file?name=wide.bin&length=$wide HTTP/1.1\r\n\r\n');
    StreamIterator<List<int>> input = StreamIterator<List<int>>(s);
    await input.moveNext();
    s.destroy();
    await endsReach(1);
    expect(ends, <String>['HttpException']);
  });

  test('keep-alive and pipelined requests keep their order', () async {
    Socket s = await Socket.connect('127.0.0.1', server.port);
    StreamIterator<List<int>> input = StreamIterator<List<int>>(s);
    List<int> rest = <int>[];
    s.write('GET /file?name=big.bin&length=3000000 HTTP/1.1\r\n\r\n');
    expect((await readAnswer(input, rest)).$2, big);
    // the same connection: a second request after the file
    s.write('GET /next HTTP/1.1\r\n\r\n');
    expect(utf8.decode((await readAnswer(input, rest)).$2), '/next');
    // pipelined in one write
    s.write(
      'GET /file?name=big.bin&length=3000000 HTTP/1.1\r\n\r\n'
      'GET /plain HTTP/1.1\r\n\r\n'
      'GET /file?name=big.bin&start=9&length=11 HTTP/1.1\r\n\r\n',
    );
    expect((await readAnswer(input, rest)).$2, big);
    expect(utf8.decode((await readAnswer(input, rest)).$2), '/plain');
    expect((await readAnswer(input, rest)).$2, big.sublist(9, 20));
    await input.cancel();
    s.destroy();
  });

  test('autoCompress: the same bytes as addStream of the file', () async {
    server.autoCompress = true;
    try {
      for (String name in <String>['small.txt', 'big.bin']) {
        int len = File('${dir.path}/$name').lengthSync();
        for (String accept in <String>['accept-encoding: gzip\r\n', '']) {
          (String, List<int>) file = await raw(
            server.port,
            '/file?name=$name&length=$len',
            extra: accept,
          );
          (String, List<int>) stream = await raw(
            server.port,
            '/stream?name=$name',
            extra: accept,
          );
          String strip(String h) => h
              .split('\r\n')
              .where((String l) => !l.startsWith('date:'))
              .join('\r\n');
          expect(strip(file.$1), strip(stream.$1), reason: '$name $accept');
          expect(file.$2, stream.$2, reason: '$name $accept');
          bool zipped = file.$1.contains('content-encoding: gzip');
          expect(zipped, name == 'small.txt' && accept.isNotEmpty);
        }
      }
    } finally {
      server.autoCompress = false;
    }
  });

  test('206 is never gzipped: file and buffered answers', () async {
    server.autoCompress = true;
    try {
      String accept = 'accept-encoding: gzip\r\n';
      List<int> want = File('${dir.path}/small.txt').readAsBytesSync();
      for (String path in <String>[
        '/file?name=small.txt&start=0&length=1000',
        '/buffered206?name=small.txt',
      ]) {
        (String, List<int>) got = await raw(server.port, path, extra: accept);
        expect(got.$1, startsWith('HTTP/1.1 206'));
        expect(got.$1, isNot(contains('content-encoding')), reason: path);
        expect(got.$2, want.sublist(0, 1000), reason: path);
      }
    } finally {
      server.autoCompress = false;
    }
  });

  test('HTTP/2: a reset before addFile frees the stream slot', () async {
    NativeHttpServer one = await NativeHttpServer.bind(
      0,
      address: '127.0.0.1',
      http2: true,
      maxConcurrentStreams: 1,
    );
    one.listen(handle);
    ClientTransportConnection c = ClientTransportConnection.viaSocket(
      await Socket.connect('127.0.0.1', one.port),
    );
    ClientTransportStream s = c.makeRequest(<Header>[
      Header.ascii(':method', 'GET'),
      Header.ascii(':scheme', 'http'),
      Header.ascii(':path', '/late?name=big.bin&length=3000000'),
      Header.ascii(':authority', 'a'),
    ], endStream: true);
    s.incomingMessages.listen(null, onError: (_) {});
    await Future<void>.delayed(const Duration(milliseconds: 100));
    s.terminate();
    await endsReach(1);
    expect(ends, <String>['HttpException']);
    // the only slot is free again: a new request on the same connection
    expect(await h2get(c, '/again'), utf8.encode('/again'));
    await c.finish();
    await one.close(force: true);
  });

  test('HTTP/2: a reset mid-file fails the Future', () async {
    ClientTransportConnection c = ClientTransportConnection.viaSocket(
      await Socket.connect('127.0.0.1', server.port),
    );
    ClientTransportStream s = c.makeRequest(<Header>[
      Header.ascii(':method', 'GET'),
      Header.ascii(':scheme', 'http'),
      Header.ascii(':path', '/file?name=big.bin&length=3000000'),
      Header.ascii(':authority', 'a'),
    ], endStream: true);
    Completer<void> data = Completer<void>();
    s.incomingMessages.listen((StreamMessage m) {
      if (m is DataStreamMessage && !data.isCompleted) data.complete();
    }, onError: (_) {});
    await data.future;
    s.terminate();
    await endsReach(1);
    expect(ends, <String>['HttpException']);
    await c.finish();
  });

  test('a server closed mid-file fails the Future', () async {
    NativeHttpServer other = await NativeHttpServer.bind(
      0,
      address: '127.0.0.1',
    );
    other.listen(handle);
    Socket s = await Socket.connect('127.0.0.1', other.port);
    // a big file to a client that does not read: it waits mid-file
    s.write('GET /file?name=wide.bin&length=$wide HTTP/1.1\r\n\r\n');
    StreamIterator<List<int>> input = StreamIterator<List<int>>(s);
    await input.moveNext();
    await other.close(force: true);
    await endsReach(1);
    expect(ends, <String>['HttpException']);
    s.destroy();
  });

  test('a request whose file still goes out is not answered yet', () async {
    held.clear();
    Socket s = await Socket.connect('127.0.0.1', server.port);
    // a big file to a client that does not read yet
    s.write('GET /held?name=wide.bin&length=$wide HTTP/1.1\r\n\r\n');
    StreamIterator<List<int>> input = StreamIterator<List<int>>(s);
    await input.moveNext();
    await Future<void>.delayed(const Duration(milliseconds: 100));
    // the batch is over: the request is detached, not answered
    expect(held.single.response.isClosed, isTrue);
    expect(held.single.isAnswered, isFalse);
    int got = input.current.length - _find(input.current) - 4;
    while (got < wide && await input.moveNext()) {
      got += input.current.length;
    }
    expect(got, wide);
    await endsReach(1);
    expect(held.single.isAnswered, isTrue);
    await input.cancel();
    s.destroy();
  });

  test('addFile after a body or a flush throws', () async {
    Completer<Object> error = Completer<Object>();
    NativeHttpServer s = await NativeHttpServer.bind(0, address: '127.0.0.1');
    s.listen((HttpRequest req) async {
      NativeResponse res = req.response as NativeResponse;
      res.write('x');
      try {
        await res.addFile('${dir.path}/big.bin', length: 1);
      } catch (e) {
        error.complete(e);
      }
      await res.close();
    });
    await raw(s.port, '/');
    expect(await error.future, isA<StateError>());
    await s.close(force: true);
  });

  group('NativeFile', () {
    Future<(String, List<int>)> send(
      Future<void> Function(NativeResponse res) answer, {
      String headers = '',
      bool gzip = false,
    }) async {
      NativeHttpServer s = await NativeHttpServer.bind(0, address: '127.0.0.1');
      s.autoCompress = gzip;
      s.listen((HttpRequest req) => answer(req.response as NativeResponse));
      Socket c = await Socket.connect('127.0.0.1', s.port);
      c.write('GET / HTTP/1.1\r\nHost: a\r\nConnection: close\r\n$headers\r\n');
      List<int> all = <int>[for (List<int> part in await c.toList()) ...part];
      await s.close(force: true);
      int at = latin1.decode(all).indexOf('\r\n\r\n');
      return (latin1.decode(all.sublist(0, at)), all.sublist(at + 4));
    }

    test('opens a file with its size and change time', () async {
      File f = File('${dir.path}/opened.txt')..writeAsStringSync('hello');
      NativeFile file = (await NativeFile.open(<String>[f.path]))!;
      expect(file.length, 5);
      expect(
        file.modified.difference(f.lastModifiedSync()).inSeconds.abs(),
        lessThan(2),
      );
      expect(file.path, f.path);
      file.close();
      file.close(); // twice is fine
      expect(file.take, throwsStateError);
    });

    test('a missing file, a folder and a NUL give null', () async {
      expect(await NativeFile.open(<String>['${dir.path}/no.txt']), isNull);
      expect(await NativeFile.open(<String>[dir.path]), isNull);
      expect(await NativeFile.open(<String>['${dir.path}/a\x00b']), isNull);
    });

    test('opens the first of the other paths that is there', () async {
      String a = '${dir.path}/pick.js';
      File(a).writeAsStringSync('plain');
      File('$a.gz').writeAsStringSync('packed');
      NativeFile f = (await NativeFile.open(<String>[a, '$a.br', '$a.gz']))!;
      expect((f.path, f.length), ('$a.gz', 6));
      f.close();
      // the first path must be there
      File(a).deleteSync();
      expect(await NativeFile.open(<String>[a, '$a.gz']), isNull);
    });

    test('a file that can not be opened throws', () async {
      File f = File('${dir.path}/denied.txt')..writeAsStringSync('x');
      Process.runSync('chmod', <String>['000', f.path]);
      await expectLater(
        () async => NativeFile.open(<String>[f.path]),
        throwsA(isA<FileSystemException>()),
      );
    }, skip: Platform.isWindows || Platform.environment['USER'] == 'root');

    for (int size in <int>[0, 10, 65536, 65537, 3000000]) {
      test('sends $size bytes, whole and in part', () async {
        List<int> data = List<int>.generate(size, (int i) => (i * 7) & 255);
        File f = File('${dir.path}/send-$size')..writeAsBytesSync(data);
        for (bool read in <bool>[true, false]) {
          var (_, List<int> whole) = await send((NativeResponse res) async {
            await res.addOpened(
              (await NativeFile.open(<String>[f.path], read: read))!,
            );
          });
          expect(whole, data);
        }
        if (size < 10) return;
        var (_, List<int> part) = await send((NativeResponse res) async {
          NativeFile file = (await NativeFile.open(<String>[f.path]))!;
          await res.addOpened(file, start: 3, length: size - 5);
        });
        expect(part, data.sublist(3, size - 2));
      });
    }

    test('gzip of an opened file', () async {
      List<int> data = utf8.encode('hello ' * 500);
      File f = File('${dir.path}/zip.txt')..writeAsBytesSync(data);
      var (String head, List<int> body) = await send(
        (NativeResponse res) async {
          res.headers.contentType = ContentType.text;
          await res.addOpened((await NativeFile.open(<String>[f.path]))!);
        },
        headers: 'Accept-Encoding: gzip\r\n',
        gzip: true,
      );
      expect(head.toLowerCase(), contains('content-encoding: gzip'));
      expect(gzip.decode(body), data);
      // not read with the open: sent as it is, with no gzip
      (head, body) = await send(
        (NativeResponse res) async {
          res.headers.contentType = ContentType.text;
          NativeFile file = (await NativeFile.open(<String>[
            f.path,
          ], read: false))!;
          await res.addOpened(file);
        },
        headers: 'Accept-Encoding: gzip\r\n',
        gzip: true,
      );
      expect(head.toLowerCase(), isNot(contains('content-encoding')));
      // the same `vary` as the answers with gzip
      expect(head.toLowerCase(), contains('vary: accept-encoding'));
      expect(body, data);
    });

    test('a closed or sent file throws, and the answer still works', () async {
      File f = File('${dir.path}/again.txt')..writeAsStringSync('again');
      var (String head, List<int> body) = await send((
        NativeResponse res,
      ) async {
        NativeFile file = (await NativeFile.open(<String>[f.path]))!;
        file.close();
        expect(() => res.addOpened(file), throwsStateError);
        await res.addOpened((await NativeFile.open(<String>[f.path]))!);
      });
      expect(head, startsWith('HTTP/1.1 200'));
      expect(utf8.decode(body), 'again');
    });

    test('many opens at once', () async {
      for (int i = 0; i < 300; i++) {
        File('${dir.path}/m$i').writeAsStringSync('$i');
      }
      List<NativeFile?> all = await Future.wait(<Future<NativeFile?>>[
        for (int i = 0; i < 300; i++)
          Future<NativeFile?>.value(
            NativeFile.open(<String>['${dir.path}/m$i'], folder: dir.path),
          ),
      ]);
      for (int i = 0; i < 300; i++) {
        expect(all[i]!.length, '$i'.length);
        all[i]!.close();
      }
    });

    test('the number of threads is checked', () {
      expect(() => NativeFile.threads = 0, throwsRangeError);
      expect(() => NativeFile.threads = 65, throwsRangeError);
      NativeFile.threads = 4;
    });
  });
}
