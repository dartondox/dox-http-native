// A WebSocket echo server for the Autobahn test suite in CI (see
// .github/workflows/ci.yaml and tool/autobahn/).
// Run: dart run tool/autobahn_server.dart <port>
import 'dart:io';

import 'package:dox_http_native/dox_http_native.dart';

Future<void> main(List<String> args) async {
  NativeHttpServer server = await NativeHttpServer.bind(int.parse(args.first));
  server.listen((HttpRequest req) async {
    WebSocket ws = await NativeWebSocket.upgrade(req);
    ws.listen(ws.add);
  });
  stdout.writeln('listening on ${server.port}');
}
