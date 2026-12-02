import 'dart:async';
import 'dart:convert';
import 'dart:ffi';
import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:dox_http_native/src/bindings.dart';
import 'package:dox_http_native/src/request.dart';

/// A file that is open, with its size and change time, ready for
/// `NativeResponse.addOpened`. No disk call runs on the isolate: what
/// the OS does not have in memory is opened by the file pool of Rust.
final class NativeFile implements Finalizable {
  NativeFile._(this.path, this._ptr, this.length, this._changed, this.loaded) {
    _finalizer.attach(this, Pointer<Void>.fromAddress(_ptr), detach: this);
  }

  static final NativeFinalizer _finalizer = NativeFinalizer(
    Native.addressOf<NativeFunction<Void Function(Pointer<Void>)>>(
      doxFileClose,
    ),
  );

  final String path;
  final int length;

  /// all bytes were read with the open. Only such a file can get gzip.
  final bool loaded;
  final int _changed;
  int _ptr;

  DateTime get modified => DateTime.fromMillisecondsSinceEpoch(_changed);

  /// Closes the file when it is not sent.
  void close() {
    if (_ptr == 0) return;
    doxFileClose(Pointer<Void>.fromAddress(take()));
  }

  /// The file for Rust, which closes it.
  int take() {
    int ptr = _ptr;
    if (ptr == 0) throw StateError('The file is closed or sent');
    _ptr = 0;
    _finalizer.detach(this);
    return ptr;
  }

  static final Map<int, (List<String>, Completer<NativeFile?>)> _open =
      <int, (List<String>, Completer<NativeFile?>)>{};
  static int _token = 0;

  /// The pool answers through `Dart_PostCObject`: also before a server
  /// is bound.
  static final bool _ready = doxInit(NativeApi.initializeApiDLData) == 0;
  static final RawReceivePort _port = RawReceivePort(_answered, 'dox_file')
    ..keepIsolateAlive = false;

  /// Most threads of the file pool for one folder, 1 to 64. The pool is
  /// one for the whole process. Default 4.
  static set threads(int n) {
    RangeError.checkValueInInterval(n, 1, 64, 'threads');
    doxFileThreads(n);
  }

  static void _answered(Object? msg) {
    if (msg is! Uint8List || msg.length != 48) return;
    ByteData d = ByteData.sublistView(msg);
    (List<String>, Completer<NativeFile?>)? one = _open.remove(
      d.getInt64(0, Endian.little),
    );
    int ptr = d.getInt64(8, Endian.little);
    if (one == null) {
      if (ptr > 0) doxFileClose(Pointer<Void>.fromAddress(ptr));
      return;
    }
    try {
      one.$2.complete(
        _made(
          one.$1,
          ptr,
          d.getInt64(16, Endian.little),
          d.getInt64(24, Endian.little),
          d.getInt64(32, Endian.little),
          d.getInt64(40, Endian.little),
        ),
      );
    } on FileSystemException catch (e) {
      one.$2.completeError(e);
    }
  }

  static NativeFile? _made(
    List<String> paths,
    int ptr,
    int size,
    int changed,
    int which,
    int loaded,
  ) {
    if (ptr == 0) return null;
    if (ptr < 0) throw FileSystemException('Can not open the file', paths[0]);
    return NativeFile._(paths[which], ptr, size, changed, loaded == 1);
  }

  /// Opens the first of `paths[1..]` that is there, else `paths[0]`.
  /// `paths[0]` must be there: null when it is not (or is no regular
  /// file), a [FileSystemException] when it can not be opened. With [read],
  /// a small file is read with the open.
  /// [folder] starts `paths[0]`: the files of a folder share threads.
  static FutureOr<NativeFile?> open(
    List<String> paths, {
    bool read = true,
    String folder = '',
    NativeRequest? request,
  }) {
    if (!_ready) throw StateError('dox_init failed');
    for (String path in paths) {
      if (path.contains('\x00')) return null;
    }
    Uint8List names = utf8.encode(paths.join('\x00'));
    int token = ++_token;
    Int64List out = Int64List(5);
    if (doxFileOpen(
      names.address,
      names.length,
      read,
      _port.sendPort.nativePort,
      token,
      folder.isEmpty ? 0 : utf8.encode(folder).length,
      request == null ? 0 : request.id >> 32,
      out.address,
    )) {
      return _made(paths, out[0], out[1], out[2], out[3], out[4]);
    }
    Completer<NativeFile?> c = Completer<NativeFile?>();
    _open[token] = (paths, c);
    return c.future;
  }
}
