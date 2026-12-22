// PROTOTYPE load: <url> <loops> <seconds> <isolates> <body bytes expected>
import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:dox_http_client/dox_http_client.dart';

Future<void> main(List<String> a) async {
  int isolates = int.parse(a[3]);
  List<List<Object>> all = await Future.wait(<Future<List<Object>>>[
    for (int i = 0; i < isolates; i++) Isolate.run(() => work(a)),
  ]);
  int count = 0;
  double secs = 0;
  List<int> times = <int>[];
  for (List<Object> r in all) {
    count += r[0] as int;
    secs = r[1] as double;
    times.addAll(r[2] as Uint32List);
  }
  times.sort();
  int at(double q) => times[(times.length * q).floor()];
  int peak = 0;
  for (String line in File('/proc/self/status').readAsLinesSync()) {
    if (line.startsWith('VmHWM')) {
      peak = int.parse(line.split(RegExp(r'\s+'))[1]);
    }
  }
  ProcessResult cpu = Process.runSync('cat', <String>['/proc/$pid/stat']);
  List<String> f = (cpu.stdout as String).split(' ');
  double used = (int.parse(f[13]) + int.parse(f[14])) / 100;
  print(
    '${(count / secs).round()} req/s  p50 ${at(.5)} us  p99 ${at(.99)} us  '
    'peak ${(peak / 1024).round()} MB  cpu/req ${(used * 1e6 / count).toStringAsFixed(1)} us',
  );
  exit(0);
}

Future<List<Object>> work(List<String> a) async {
  Uri url = Uri.parse(a[0]);
  int loops = int.parse(a[1]) ~/ int.parse(a[3]);
  if (loops == 0) loops = 1;
  int size = int.parse(a[4]);
  String? ca = Platform.environment['CA'];
  DoxHttpClient client = DoxHttpClient(
    http2: Platform.environment['H2'] == '1',
    trustedCertificates: ca == null ? null : File(ca).readAsStringSync(),
  );
  Stopwatch w = Stopwatch()..start();
  // warm up 1 s, then measure
  int start = 1000000;
  int end = start + int.parse(a[2]) * 1000000;
  List<int> times = <int>[];
  int count = 0;
  Future<void> loop() async {
    while (true) {
      int t = w.elapsedMicroseconds;
      if (t >= end) return;
      DoxHttpClientResponse r = await client.get(url);
      if (r.statusCode != 200 || r.bodyBytes.length != size) {
        throw StateError('bad answer ${r.statusCode} ${r.bodyBytes.length}');
      }
      if (t >= start) {
        count++;
        if (count & 7 == 0) times.add(w.elapsedMicroseconds - t);
      }
    }
  }

  await Future.wait(<Future<void>>[for (int i = 0; i < loops; i++) loop()]);
  double secs = (w.elapsedMicroseconds - start) / 1e6;
  client.close();
  return <Object>[count, secs, Uint32List.fromList(times)];
}
