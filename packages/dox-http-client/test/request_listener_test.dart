import 'dart:io';

import 'package:dox_http_client/dox_http_client.dart';
import 'package:test/test.dart';

void main() {
  tearDown(() => DoxHttpClient.requestListener = null);

  test('requestListener gets each request with its status', () async {
    HttpServer server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    server.listen((HttpRequest req) {
      req.response.statusCode = req.uri.path == '/missing' ? 404 : 200;
      req.response.close();
    });
    addTearDown(server.close);
    List<String> seen = <String>[];
    DoxHttpClient.requestListener = (
      String method,
      Uri url,
      int? status,
      Duration elapsed,
    ) => seen.add('$method ${url.path} $status');
    DoxHttpClient client = DoxHttpClient();
    addTearDown(client.close);
    Uri base = Uri.parse('http://127.0.0.1:${server.port}');
    expect((await client.get(base.resolve('/a'))).statusCode, 200);
    expect((await client.post(base.resolve('/missing'))).statusCode, 404);
    expect(seen, <String>['GET /a 200', 'POST /missing 404']);
  });
}
