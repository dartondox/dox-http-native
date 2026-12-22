// The socket calls of the OS through dart:ffi, only what the client needs:
// Linux and macOS (libc), Windows (Winsock).
//
// Leaf calls (isLeaf: true) never block: the sockets are non-blocking. They
// take Dart typed data (`Uint8List.address`), so the kernel reads and
// writes Dart memory during the one call, and no byte is copied to native
// memory. The calls that wait are in waker.dart.
import 'dart:ffi';
import 'dart:typed_data';

final bool isWindows =
    Abi.current() == Abi.windowsX64 || Abi.current() == Abi.windowsArm64;
final bool isMac =
    Abi.current() == Abi.macosArm64 || Abi.current() == Abi.macosX64;

const int _inet = 2;
final int _inet6 = isWindows ? 23 : (isMac ? 30 : 10);

/// SOCK_STREAM. Linux sets non-blocking and close-on-exec here too, macOS
/// sets them with fcntl.
final int _stream = isMac || isWindows ? 1 : 1 | 0x800 | 0x80000;

final int _solSocket = isMac || isWindows ? 0xffff : 1;
final int _soError = isMac || isWindows ? 0x1007 : 4;

/// macOS has no MSG_NOSIGNAL: SO_NOSIGPIPE is set on each socket
final int _noSignal = isMac || isWindows ? 0 : 0x4000;

final int eIntr = isWindows ? 10004 : 4;
final int eAgain = isWindows ? 10035 : (isMac ? 35 : 11);

/// The errors of a connect that goes on: in progress, already, is connected.
final Set<int> _dialing = isWindows
    // also WSAEINVAL: an old answer for "already"
    ? <int>{10035, 10036, 10037, 10056, 10022}
    : isMac
    ? <int>{36, 37, 56, 35, 4}
    : <int>{115, 114, 106, 11, 4};

/// True for an error that says "not now".
bool isWait(int error) => error == eAgain || error == eIntr;

// ---- the calls of the client, for each OS ----

/// A new TCP socket for an address of [length] bytes (4 or 16),
/// non-blocking and with no delay for small writes: its fd (a SOCKET on
/// Windows), or -1.
int socket(int length) {
  int family = length == 16 ? _inet6 : _inet;
  int fd;
  if (isWindows) {
    _wsStartup();
    fd = _wsSocket(family, _stream, 0);
    if (fd == -1) return -1;
    Uint32List on = Uint32List(1)..[0] = 1;
    _ioctlsocket(fd, 0x8004667e, on.address); // FIONBIO
    _wsSetsockopt(fd, 6, 1, _one.address, 4); // TCP_NODELAY
    return fd;
  }
  fd = _socket(family, _stream, 0);
  if (fd < 0) return -1;
  if (isMac) {
    setFlags(fd);
    _setsockopt(fd, _solSocket, 0x1022, _one.address, 4); // SO_NOSIGPIPE
  }
  _setsockopt(fd, 6, 1, _one.address, 4);
  return fd;
}

/// macOS: O_NONBLOCK and FD_CLOEXEC on [fd]
void setFlags(int fd) {
  _fcntl(fd, 4, 0x4);
  _fcntl(fd, 2, 1);
}

/// Starts a connect to [raw] (the 4 or 16 bytes of an address) at [port].
/// False: it failed at once.
bool connect(int fd, Uint8List raw, int port) {
  int size = raw.length == 16 ? 28 : 16;
  int family = raw.length == 16 ? _inet6 : _inet;
  Uint8List a = _address..fillRange(0, 28, 0);
  if (isMac) {
    a[0] = size;
    a[1] = family;
  } else {
    a[0] = family;
  }
  a[2] = port >> 8;
  a[3] = port & 0xff;
  a.setAll(raw.length == 16 ? 8 : 4, raw);
  // VM code between the call and the read can change the error. A second
  // call says the same.
  if (isWindows) {
    // Only a Winsock code is an answer. With none after some calls, the
    // connect goes on: [dial] finds one that failed.
    for (int i = 0; i < 4; i++) {
      if (_wsConnect(fd, a.address, size) == 0) return true;
      int error = _wsaGetLastError();
      if (_dialing.contains(error)) return true;
      if (error >= 10000 && error <= 11999) return false;
    }
    return true;
  }
  for (int i = 0; i < 2; i++) {
    if (_connect(fd, a.address, size) == 0) return true;
    if (_dialing.contains(lastError())) return true;
  }
  return false;
}

final Uint8List _address = Uint8List(28);
final Uint8List _one = Uint8List(4)..[0] = 1;
final Uint8List _name = Uint8List(128);
final Uint32List _size = Uint32List(1);

/// How the connect of [fd] is going: 1 it is up, -1 it failed, 0 it goes on.
/// [ended]: the poller said that the socket has an error or a hang-up.
int dial(int fd, bool ended) {
  _size[0] = 4;
  int rc = isWindows
      ? _wsGetsockopt(fd, _solSocket, _soError, _name.address, _size.address)
      : _getsockopt(fd, _solSocket, _soError, _name.address, _size.address);
  if (rc != 0 || _name[0] | _name[1] | _name[2] | _name[3] != 0) return -1;
  _size[0] = _name.length;
  rc = isWindows
      ? _wsGetpeername(fd, _name.address, _size.address)
      : _getpeername(fd, _name.address, _size.address);
  if (rc == 0) return 1;
  return ended ? -1 : 0;
}

/// Bytes read into buf[0, n) (0: end of stream), or -1 and [errno]. [n] must
/// not be over the length of [buf].
int recv(int fd, Uint8List buf, int n) {
  if (isWindows) {
    int got = _wsRecv(fd, buf.address, n, 0);
    if (got < 0) _wsFailed(fd);
    return got;
  }
  int got = _recv(fd, buf.address, n, 0);
  if (got < 0 && _odd()) {
    got = _recv(fd, buf.address, n, 0);
    if (got < 0) _odd(again: true);
  }
  return got;
}

/// Windows takes all bytes of a send while its buffer has any room, also 100
/// MB. Then nobody knows what the server did not read yet, and an upload has
/// no backpressure. So one call gives it at most this many.
const int _wsSendMax = 64 * 1024;

/// Bytes of [data] sent, or -1 and [errno].
int send(int fd, Uint8List data) {
  if (isWindows) {
    int length = data.length < _wsSendMax ? data.length : _wsSendMax;
    int sent = _wsSend(fd, data.address, length, 0);
    if (sent < 0) _wsFailed(fd);
    return sent;
  }
  int sent = _send(fd, data.address, data.length, _noSignal);
  if (sent < 0 && _odd()) {
    sent = _send(fd, data.address, data.length, _noSignal);
    if (sent < 0) _odd(again: true);
  }
  return sent;
}

/// The error of the last [recv] or [send] that failed.
int errno() => _saved;
int _saved = 0;

/// The error of the last call on this thread. VM code can change it, so
/// use it only where a wrong value does no harm. Not cached: an isolate may
/// move to another thread.
int lastError() => isWindows
    ? _wsaGetLastError()
    : (isMac ? _errorMac() : _errnoLocation()).value;

/// Linux and macOS: a call that can say "not now" failed. True when the
/// error is another one: do the call again and ask with [again].
///
/// The VM does not keep errno: a symbol lookup or a safepoint between the
/// call and the read can change it. A second call gives the same answer:
/// "not now", or the socket is still broken.
bool _odd({bool again = false}) {
  int err = lastError();
  if (!again && !isWait(err)) return true;
  _saved = err;
  return false;
}

/// Closes a file: a socket, a poller or a pipe (Windows: a socket).
/// [closer] is the same for a finalizer.
int close(int fd) => isWindows ? _wsClose(fd) : _close(fd);

/// Closes the socket (Windows) or the file whose number is the token.
final NativeFinalizer closer = NativeFinalizer(
  isWindows
      ? Native.addressOf<NativeFinalizerFunction>(_wsCloseToken)
      : Native.addressOf<NativeFinalizerFunction>(_closeToken),
);

Pointer<Void> token(int fd) => Pointer<Void>.fromAddress(fd);

// ---- native memory ----

/// [bytes] of native memory. Throws when there is none.
Pointer<Uint8> malloc(int bytes) {
  Pointer<Uint8> p = isWindows ? _coAlloc(bytes) : _malloc(bytes);
  if (p == nullptr) throw StateError('dox_http_client: no native memory');
  return p;
}

void free(Pointer<Uint8> p) => isWindows ? _coFree(p) : _free(p);

@Native<Pointer<Uint8> Function(Size)>(symbol: 'malloc', isLeaf: true)
external Pointer<Uint8> _malloc(int size);

@Native<Void Function(Pointer<Uint8>)>(symbol: 'free', isLeaf: true)
external void _free(Pointer<Uint8> p);

@Native<Pointer<Uint8> Function(Size)>(symbol: 'CoTaskMemAlloc', isLeaf: true)
external Pointer<Uint8> _coAlloc(int size);

@Native<Void Function(Pointer<Uint8>)>(symbol: 'CoTaskMemFree', isLeaf: true)
external void _coFree(Pointer<Uint8> p);

// ---- libc ----

@Native<Int32 Function(Int32, Int32, Int32)>(symbol: 'socket', isLeaf: true)
external int _socket(int domain, int type, int protocol);

@Native<Int32 Function(Int32, Pointer<Uint8>, Uint32)>(
  symbol: 'connect',
  isLeaf: true,
)
external int _connect(int fd, Pointer<Uint8> address, int length);

@Native<Int32 Function(Int32, Int32, Int32, Pointer<Uint8>, Uint32)>(
  symbol: 'setsockopt',
  isLeaf: true,
)
external int _setsockopt(
  int fd,
  int level,
  int name,
  Pointer<Uint8> value,
  int length,
);

@Native<Int32 Function(Int32, Int32, Int32, Pointer<Uint8>, Pointer<Uint32>)>(
  symbol: 'getsockopt',
  isLeaf: true,
)
external int _getsockopt(
  int fd,
  int level,
  int name,
  Pointer<Uint8> value,
  Pointer<Uint32> length,
);

@Native<Int32 Function(Int32, Pointer<Uint8>, Pointer<Uint32>)>(
  symbol: 'getpeername',
  isLeaf: true,
)
external int _getpeername(int fd, Pointer<Uint8> address, Pointer<Uint32> len);

@Native<IntPtr Function(Int32, Pointer<Uint8>, Size, Int32)>(
  symbol: 'recv',
  isLeaf: true,
)
external int _recv(int fd, Pointer<Uint8> buf, int length, int flags);

@Native<IntPtr Function(Int32, Pointer<Uint8>, Size, Int32)>(
  symbol: 'send',
  isLeaf: true,
)
external int _send(int fd, Pointer<Uint8> buf, int length, int flags);

/// A socket closes at once (no SO_LINGER is set), so a leaf call is fine.
@Native<Int32 Function(Int32)>(symbol: 'close', isLeaf: true)
external int _close(int fd);

@Native<Void Function(Pointer<Void>)>(symbol: 'close')
external void _closeToken(Pointer<Void> fd);

@Native<Int32 Function(Int32, Int32, VarArgs<(Int32,)>)>(
  symbol: 'fcntl',
  isLeaf: true,
)
external int _fcntl(int fd, int cmd, int arg);

@Native<Pointer<Int32> Function()>(symbol: '__errno_location', isLeaf: true)
external Pointer<Int32> _errnoLocation();

@Native<Pointer<Int32> Function()>(symbol: '__error', isLeaf: true)
external Pointer<Int32> _errorMac();

// ---- Winsock (ws2_32) and Win32 (kernel32) ----

bool _wsStarted = false;

void _wsStartup() {
  if (_wsStarted) return;
  _wsStarted = true;
  Uint8List data = Uint8List(512); // WSADATA
  _wsaStartup(0x0202, data.address);
  _wsaGetLastError();
}

/// A function pointer, looked up once: the lookup of an `@Native` symbol can
/// set the last error, and a new copy of the call (the JIT makes some) looks
/// it up again.
final int Function() _wsaGetLastError = DynamicLibrary.open('ws2_32.dll')
    .lookupFunction<Int32 Function(), int Function()>(
      'WSAGetLastError',
      isLeaf: true,
    );

/// WSAPOLLFD for [_wsFailed]
final Uint8List _probe = Uint8List(16);

/// Windows: a call on [fd] failed: keeps its error for [errno].
///
/// VM code between the call and the read can change the thread's last error
/// (TlsGetValue sets it to 0). So a value that is no Winsock code is
/// believed only when the socket shows an error. Else it is "not now".
void _wsFailed(int fd) {
  int err = _wsaGetLastError();
  if (err < 10000 || err > 11999) {
    ByteData p = ByteData.sublistView(_probe);
    p.setInt64(0, fd, Endian.host);
    p.setInt16(8, 0x100, Endian.host); // POLLRDNORM
    p.setInt16(10, 0, Endian.host);
    int n = wsaPoll(_probe.address, 1, 0);
    // POLLERR, POLLHUP, POLLNVAL
    bool broken = n < 0 || p.getInt16(10, Endian.host) & 0x7 != 0;
    err = broken ? 10054 : eAgain;
  }
  _saved = err;
}

@Native<Int32 Function(Uint16, Pointer<Uint8>)>(
  symbol: 'WSAStartup',
  isLeaf: true,
)
external int _wsaStartup(int version, Pointer<Uint8> data);

@Native<IntPtr Function(Int32, Int32, Int32)>(symbol: 'socket', isLeaf: true)
external int _wsSocket(int family, int type, int protocol);

@Native<Int32 Function(IntPtr, Int32, Pointer<Uint32>)>(
  symbol: 'ioctlsocket',
  isLeaf: true,
)
external int _ioctlsocket(int fd, int cmd, Pointer<Uint32> arg);

@Native<Int32 Function(IntPtr, Pointer<Uint8>, Int32)>(
  symbol: 'connect',
  isLeaf: true,
)
external int _wsConnect(int fd, Pointer<Uint8> address, int length);

@Native<Int32 Function(IntPtr, Int32, Int32, Pointer<Uint8>, Int32)>(
  symbol: 'setsockopt',
  isLeaf: true,
)
external int _wsSetsockopt(
  int fd,
  int level,
  int name,
  Pointer<Uint8> value,
  int length,
);

@Native<Int32 Function(IntPtr, Int32, Int32, Pointer<Uint8>, Pointer<Uint32>)>(
  symbol: 'getsockopt',
  isLeaf: true,
)
external int _wsGetsockopt(
  int fd,
  int level,
  int name,
  Pointer<Uint8> value,
  Pointer<Uint32> length,
);

@Native<Int32 Function(IntPtr, Pointer<Uint8>, Pointer<Uint32>)>(
  symbol: 'getpeername',
  isLeaf: true,
)
external int _wsGetpeername(
  int fd,
  Pointer<Uint8> address,
  Pointer<Uint32> len,
);

@Native<Int32 Function(IntPtr, Pointer<Uint8>, Int32, Int32)>(
  symbol: 'recv',
  isLeaf: true,
)
external int _wsRecv(int fd, Pointer<Uint8> buf, int length, int flags);

@Native<Int32 Function(IntPtr, Pointer<Uint8>, Int32, Int32)>(
  symbol: 'send',
  isLeaf: true,
)
external int _wsSend(int fd, Pointer<Uint8> buf, int length, int flags);

@Native<Int32 Function(IntPtr)>(symbol: 'closesocket', isLeaf: true)
external int _wsClose(int fd);

@Native<Void Function(Pointer<Void>)>(symbol: 'closesocket')
external void _wsCloseToken(Pointer<Void> fd);

/// WSAPoll with a timeout of 0 only: it never blocks
@Native<Int32 Function(Pointer<Uint8>, Uint32, Int32)>(
  symbol: 'WSAPoll',
  isLeaf: true,
)
external int wsaPoll(Pointer<Uint8> fds, int n, int ms);

@Native<Int32 Function(IntPtr, IntPtr, Int32)>(
  symbol: 'WSAEventSelect',
  isLeaf: true,
)
external int wsaEventSelect(int fd, int event, int mask);
