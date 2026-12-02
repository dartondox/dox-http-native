import 'dart:io';

import 'package:dox_http_native/dox_http_native.dart';
import 'package:test/test.dart';

/// No server is bound in this file: the answer of the pool still comes.
void main() {
  test('NativeFile.open works before any server is bound', () async {
    Directory dir = await Directory.systemTemp.createTemp('dox_first_');
    try {
      File f = File('${dir.path}/a.txt')..writeAsStringSync('first');
      NativeFile file = (await NativeFile.open(<String>[f.path]))!;
      expect(file.length, 5);
      file.close();
      expect(await NativeFile.open(<String>['${dir.path}/no.txt']), isNull);
    } finally {
      await dir.delete(recursive: true);
    }
  });
}
