//! Native HTTP/1.1 server for Dart (dox_http_native).
//!
//! Rust only owns the sockets and parses HTTP (httparse). All app code
//! stays in Dart. One Dart isolate starts one server.
//!
//! One thread per isolate: the socket work runs on the thread of the Dart
//! isolate itself. Dart calls `dox_run` (a non-leaf FFI call) in
//! a loop. One call writes the answers Dart gives, then accepts, reads and
//! parses new requests into a buffer of Dart. There is no hand off between
//! a Rust thread and the Dart thread under load. A small helper thread
//! only watches the sockets while Dart is idle, and wakes Dart with one
//! byte on its port. See `run.rs` for the loop, the helper and the limits.
//!
//! A connection belongs to the server (isolate) whose socket accepted it,
//! so its requests stay in order on one isolate. Linux spreads connections
//! over SO_REUSEPORT sockets, one per isolate. macOS gives all of them to
//! one such socket, so there all isolates share one socket (see [bind]).
//!
//! Request record (little endian, 44 byte head): u64 id, u32 flags
//! (bit 0: HTTP/1.0, bit 1: can upgrade to a WebSocket, bit 2: the body is
//! external, see below, bit 3: HTTP/2, bit 4: the body comes in parts, see
//! below. Bits 8 to 15: a message kind, see below), u16
//! method_len, u16 target_len, u32 headers_len, u32 body_len, u16
//! remote_port, u16 reserved, 16 bytes remote ip (IPv6, IPv4 is mapped).
//! Then method, target, headers, body. Each header is u16 name_len, u16
//! value_len, name (lowercase), value. With the lengths Dart finds one
//! header without reading every byte.
//!
//! A body of [EXTERNAL_MIN] bytes or more is not copied into the buffer of
//! Dart. Its record has flag bit 2 and a 24 byte body: u64 address, u64
//! token, u64 length. Dart wraps the bytes as a typed list with the
//! finalizer `dox_free_body(token)`, so Rust frees them when Dart is done.
//!
//! Response record (20 byte head): u64 id, u16 status, u16 kind, u32
//! headers_len, u32 body_len. Then header lines, body. Kind 0 is an HTTP
//! answer. Kind bit 8 (0x100) on it: Rust gzips the body, on a helper
//! thread (Dart sets `content-encoding`). Kind bit 9 (0x200): the header
//! lines hold `connection: close`. Kind bit 11 (0x800, also on kinds 6
//! and 11): the header lines hold the app's `date`, Rust adds none. A
//! first line `:<phrase>` (no name) is a custom reason phrase of the
//! status line (HTTP/2 drops it). A 1xx answer closes the connection after it. Kinds 1 to 5 and 9 are for WebSockets, see
//! below. Kind 11 is a file answer, see below.
//!
//! Streamed body: kind 6 is an HTTP answer whose body comes in parts. Its
//! body is u64 stream id (Dart picks it), then the first part. Then kind 7
//! records (id: the stream id, body: a part) and one kind 8 (status 0: the
//! end, else: failed, the connection is cut). Rust tells Dart how many
//! bytes reached the socket: a record with kind 4 ([STREAM_SENT]), the
//! stream id and a u64 body. Dart keeps at most a window of bytes not sent
//! yet, so memory stays small and the client gets the first bytes early.
//! Kind 5 ([STREAM_GONE]): the client is gone, stop sending. Kind 6
//! ([REQUEST_GONE]): the connection closed while this request (the id) had
//! no answer yet. Dart then completes `done` of its response.
//!
//! Streamed request body: the request record comes before the body, with
//! flag bit 4 and no body. Then records of kind 7 ([BODY_PART], id: the
//! request id, body: the bytes) and one of kind 8 ([BODY_END], the
//! remote_port field is the status). Parts that wait for Dart may be
//! joined: a part can hold the bytes of many reads or DATA frames. Two
//! kinds of request stream their body:
//! - A big body, HTTP/1.1 and HTTP/2, only after `dox_stream_bodies` (off
//!   by default: then the body is read whole first): a `Content-Length` over
//!   [STREAM_MIN], or a body with no length (chunked) once more than
//!   [STREAM_MIN] bytes came. So Dart routes the request before its body
//!   is read: an unknown route or a failed auth check costs no body
//!   buffer. The body limits and the body timeout stay as for a buffered
//!   body. A smaller body comes whole in the record, as before.
//! - gRPC (HTTP/2 only, `content-type: application/grpc`, also
//!   `application/grpc+proto` or `application/grpc;...`): the record comes
//!   as soon as the HEADERS do. No size limit and no body timeout.
//!
//! BODY_END status:
//! - 0: the client ended the body cleanly.
//! - 1: the body failed: the client reset the stream, closed its side
//!   early, the connection died, the body went over its limit or got no
//!   bytes for the body timeout. This is a real failure.
//! - 2: Dart's answer was all sent (not only its head) before the body
//!   ended. HTTP/2 resets the stream with NO_ERROR. HTTP/1.1 drops the
//!   rest of the body as it comes, and the connection stays usable. Dart
//!   gives a listener that still reads an error (the body is cut), but
//!   ends a gRPC request stream cleanly.
//!
//! A request whose HEADERS end the stream has no body: it comes as a
//! normal record, without bit 4. Dart answers bytes it consumed with
//! response kind 10 (id: the request id, body: u64 bytes). Only then does
//! the client get them back in its stream window and in the connection
//! window (WINDOW_UPDATE). So the stream window (1 MiB) bounds the bytes
//! that wait for Dart per stream, and the connection window (16 MiB) per
//! connection. HTTP/1.1 has no window: Rust stops reading the socket while
//! Dart has 1 MiB of the body not acked (`BODY_WINDOW` in run.rs).
//! The header lines of a kind 8 are trailers (HTTP/2 only): they go out in
//! a last HEADERS frame.
//!
//! File answer: kind 11 is an HTTP answer whose body Rust reads from a
//! file, so no file byte goes through Dart. Its body is u64 stream id
//! (Dart picks it, from the same counter as kind 6), u64 start, u64
//! length, then the path (UTF-8). Rust sets `content-length` to the
//! length. Kind bits 8 (gzip, level in bits 12 to 15) and 9 (`connection:
//! close`) mean the same as on kind 0. With gzip, Rust reads the whole
//! file at once and sends it as a kind 0 answer, so the bytes are the same
//! as for a buffered body (Dart sets gzip only for a small file). Else
//! Rust reads one part of the file at a time, only when the connection can
//! take it (see `FileSrc` in run.rs). The end goes to Dart as a
//! [STREAM_GONE] record of the stream id, with a code in the remote_port
//! field: 0 the client is gone, [FILE_SENT] all bytes went out (into the
//! write buffer), [FILE_FAILED] the file could not be opened (the client
//! got 404 with no body) or it ended before `start + length` (the
//! connection is cut, HTTP/2: the stream is reset). No [STREAM_SENT]
//! records come for a file.
//!
//! WebSocket: a request that can upgrade (GET, HTTP/1.1, `Connection:
//! upgrade`, `Upgrade: websocket`, version 13, a key) gets flag bit 1. Dart
//! runs routing, middleware and the Origin check like for any request.
//! - Dart says no with a normal answer (eg. 403). There is no upgrade.
//! - Dart says yes with kind 1. The body is u64 ws id (Dart picks it) and
//!   u64 max message size. Its header lines (eg. `sec-websocket-protocol`)
//!   go on the `101` answer. Rust adds the upgrade headers.
//!
//! Then Rust speaks the WebSocket protocol (`wsframe.rs`, on the
//! non-blocking socket): ping and pong, the close handshake, the UTF-8
//! check of text and the size limit (a bigger message or frame closes with
//! 1009). It never agrees to compression (permessage-deflate). Messages to
//! Dart are records with a kind in flags bits 8 to 15: 1 text, 2 binary, 3
//! closed. Their id is the ws id and their body the payload. For 3 the
//! remote_port field is the close code (1005: no code, 1006: no close
//! frame) and the body the reason. Rust sends exactly one kind 3 record per
//! ws, when it ended. Messages from Dart are response records: kind 2
//! text, 3 binary, 4 close (status: the close code, 0 for none. body: the
//! reason). Kind 5: Dart handled this many bytes (the id field) of client
//! messages. Kind 9: `pingInterval` of the WebSocket (id: the ws id, body:
//! u64 milliseconds, 0 for off). Rust then pings a client that sent
//! nothing for that long, and closes it (1001) when it stays quiet one
//! more interval.
//!
//! Detached socket (`HttpResponse.detachSocket` of Dart): response kind
//! 12 for an HTTP/1.1 request. The body is u64 raw id (Dart picks it, with
//! bit 62 set, so it never meets a ws id). Status 0: no head. Else Rust
//! writes the head with that status and the header lines, with no
//! framing (no length, no `transfer-encoding`). Then the connection is
//! raw: no frames, no codec. Bytes after the request head go to Dart
//! first. Rust sends the bytes to Dart as WS_BINARY records (id: the raw
//! id), the end of the client (a half close) as one [RAW_END] record, and
//! one WS_CLOSED when the connection is gone. They do not count for
//! [WS_UNACKED]: Dart sends kind 13 (id: the raw id, status 1: stop
//! reading, 0: read on, 2: close now and drop what waits) for its own
//! hold. Dart writes with kind 3 (the bytes go out as they are; a
//! [STREAM_SENT] record with the raw id tells when they reached the
//! socket, for Dart's write window) and closes with kind 4 (once all is
//! sent, then a lingering close like HTTP). A `connection: close` or
//! HTTP/1.0 request does not close a detached socket. Bytes after a
//! request head that are no HTTP wait (no 400) until its answer: they may
//! be the socket's. A detach while requests that came after it were
//! parsed already, while its body still comes, or during a shutdown,
//! closes the connection: those bytes can not go to Dart. A graceful
//! shutdown closes a detached socket once its bytes are sent.
//!
//! Limits, so a slow side can not make memory grow forever:
//! - Dart to client: each socket has a queue of messages that Rust did not
//!   send yet. Over 4 times the max message size (at least 1 MiB) the socket
//!   closes with 1008 (policy violation). The client reads too slowly.
//! - Client to Dart: while Dart has more than [WS_UNACKED] bytes of client
//!   messages not acknowledged (kind 5), Rust stops reading WebSocket
//!   frames. No data is dropped. HTTP is not paused.
//! - A send to the client may make no progress for [SEND_WAIT], a close
//!   handshake may take [CLOSE_WAIT]. Then the socket is dropped (1006).
//!   The same send limit holds for HTTP answers.
//! - One `dox_run` call reads at most 256 KB of one WebSocket. While more
//!   than 256 KB (eg. pongs) waits to be written, Rust reads no frames of it.
//! - HTTP: while 1 MB of answers waits to be written, Rust reads no new
//!   requests of that connection. See `run.rs` for the other limits.
mod aead;
mod filepool;
mod h2;
mod run;
mod tls;
mod wsframe;

#[cfg(fuzzing)]
#[doc(hidden)]
pub use run::fuzz;

use std::ffi::{CStr, c_char, c_int, c_void};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener as StdListener};
#[cfg(not(any(target_os = "linux", target_os = "android")))]
use std::sync::Mutex;
use std::sync::OnceLock;
use std::time::Duration;

use socket2::{Domain, Protocol, Socket, Type};

/// Bump when the FFI functions or the record layout change.
const ABI_VERSION: i32 = 14;
/// Max size of the request line plus headers. Bigger gets 431.
const MAX_HEAD: usize = 16 * 1024;
const RES_HEAD: usize = 20;
/// Request record head: 28 bytes, then 16 bytes remote ip.
const REQ_HEAD: usize = 44;
/// Bytes a too big body may still send before the connection is closed.
const DRAIN_MAX: usize = 64 * 1024 * 1024;
/// Most memory we reserve up front for a body. `Content-Length` comes from
/// the client, so a bigger body grows the buffer only as bytes arrive.
const MAX_RESERVE: usize = 64 * 1024;
/// WebSocket message kinds to Dart (flags bits 8 to 15 of a record)
const WS_TEXT: u32 = 1;
const WS_BINARY: u32 = 2;
const WS_CLOSED: u32 = 3;
/// A detached socket: the client closed its side (flags bits 8 to 15)
const RAW_END: u32 = 9;
/// Stream messages to Dart (flags bits 8 to 15): bytes sent, client gone
const STREAM_SENT: u32 = 4;
const STREAM_GONE: u32 = 5;
/// The code of a [STREAM_GONE] record of a file answer (kind 11): all
/// bytes went out, or the file could not be sent. 0: the client is gone.
const FILE_SENT: u16 = 1;
const FILE_FAILED: u16 = 2;
/// The connection of a request that has no answer yet is gone (id: the
/// request id). Dart completes `response.done`.
const REQUEST_GONE: u32 = 6;
/// Streamed request body to Dart (flags bits 8 to 15): a part of
/// the body, and its end (see "Streamed request body" above)
const BODY_PART: u32 = 7;
const BODY_END: u32 = 8;
/// A request body over this many bytes streams to Dart (see "Streamed
/// request body" above). A smaller one comes whole in the record: the
/// usual JSON body, with no extra record. Same as the body window of a
/// streamed body: Rust may hold that much of it anyway, so a smaller body
/// saves no memory by streaming, and whole it costs Dart no join of parts
/// (64 KiB made 100 KiB bodies 9x slower).
const STREAM_MIN: usize = 1 << 20;
/// A body this big or bigger goes to Dart without a copy (external typed
/// data). A smaller one is copied: for a few bytes a copy is cheaper than
/// a finalizer.
const EXTERNAL_MIN: usize = 64 * 1024;
/// How long a closing WebSocket waits for the close frame of the peer.
/// Same as dart:io.
const CLOSE_WAIT: Duration = Duration::from_secs(5);
/// How long a send to a WebSocket client may make no progress. After that
/// the client counts as gone: the socket is dropped and Dart gets 1006.
const SEND_WAIT: Duration = Duration::from_secs(30);
/// The queue from Dart to one WebSocket holds at least this many bytes.
const MIN_QUEUE: usize = 1 << 20;
/// Client message bytes Dart may have unacknowledged before Rust stops
/// reading WebSocket frames, for all sockets of the server together.
const WS_UNACKED: usize = 8 << 20;

// ---- Dart API DL -------------------------------------------------------
// `NativeApi.initializeApiDLData` points to this table. We only need
// `Dart_PostCObject`, so we read it here instead of compiling dart_api_dl.c.

#[repr(C)]
struct ApiEntry {
    name: *const c_char,
    function: *const c_void,
}

#[repr(C)]
struct DartApi {
    major: c_int,
    minor: c_int,
    functions: *const ApiEntry,
}

/// `Dart_CObject` for a `kTypedData` (Uint8) value. 64-bit layout.
#[repr(C)]
struct DartCObject {
    ty: i32,
    _pad: i32,
    td_type: i32,
    _pad2: i32,
    length: isize,
    values: *const u8,
    _rest: [u64; 2],
}

type PostFn = unsafe extern "C" fn(i64, *mut DartCObject) -> bool;
static POST: OnceLock<PostFn> = OnceLock::new();

/// Posts bytes to a Dart port. Dart copies them. False when the port is
/// closed (the isolate is gone).
fn post(port: i64, data: &[u8]) -> bool {
    let Some(f) = POST.get() else { return false };
    let mut obj = DartCObject {
        ty: 7, // Dart_CObject_kTypedData
        _pad: 0,
        td_type: 2, // Dart_TypedData_kUint8
        _pad2: 0,
        length: data.len() as isize,
        values: data.as_ptr(),
        _rest: [0; 2],
    };
    unsafe { f(port, &mut obj) }
}

// ---- listening sockets -------------------------------------------------

/// The address to listen on: (family, high 64 bits, low 64 bits, port).
/// family 0: all interfaces, IPv6 and IPv4 (dual stack, like dart:io
/// `anyIPv6`). 4: the IPv4 address in the low 32 bits. 6: an IPv6 address.
type Key = (i32, u64, u64, u16);

fn socket_addr(key: Key) -> Option<SocketAddr> {
    let (family, hi, lo, port) = key;
    match family {
        4 => Some(SocketAddr::from((Ipv4Addr::from(lo as u32), port))),
        6 => Some(SocketAddr::from((
            Ipv6Addr::from((u128::from(hi) << 64) | u128::from(lo)),
            port,
        ))),
        _ => None,
    }
}

fn bind_new(key: Key) -> std::io::Result<StdListener> {
    let port = key.3;
    let (socket, addr) = match socket_addr(key) {
        Some(addr) => {
            let s = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
            if addr.is_ipv6() {
                let _ = s.set_only_v6(false); // `::` also takes IPv4, like dart:io
            }
            (s, addr)
        }
        // dual stack like dart:io `anyIPv6`. IPv4 only when there is no IPv6.
        None => match Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP)) {
            Ok(s) if s.set_only_v6(false).is_ok() => (s, SocketAddr::from(([0u16; 8], port))),
            _ => (
                Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))?,
                SocketAddr::from(([0, 0, 0, 0], port)),
            ),
        },
    };
    #[cfg(unix)]
    socket.set_reuse_address(true)?;
    // Linux spreads connections over SO_REUSEPORT sockets: one per isolate.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    socket.set_reuse_port(true)?;
    socket.bind(&addr.into())?;
    // the queue of new clients not accepted yet; the system cuts it to its
    // own limit (`net.core.somaxconn` on Linux). Too small drops new clients
    // in a burst, and they wait seconds for their TCP retry.
    socket.listen(2048)?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

/// Listening sockets of this process by address, with a user count.
/// macOS does not spread connections over SO_REUSEPORT sockets (one gets
/// all), so there every isolate gets a copy (dup) of one socket and they
/// all accept from the same queue. Windows runs one isolate (see DoxServer).
#[cfg(not(any(target_os = "linux", target_os = "android")))]
static LISTENERS: Mutex<Vec<(Key, StdListener, usize)>> = Mutex::new(Vec::new());

/// Binds `key`. Returns the listener and the key with the real port.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn bind(key: Key) -> std::io::Result<(StdListener, Key)> {
    let listener = bind_new(key)?;
    let port = listener.local_addr()?.port();
    Ok((listener, (key.0, key.1, key.2, port)))
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn unbind(_key: Key) {}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn bind(key: Key) -> std::io::Result<(StdListener, Key)> {
    let mut all = LISTENERS.lock().unwrap();
    if key.3 != 0
        && let Some(entry) = all.iter_mut().find(|e| e.0 == key)
    {
        entry.2 += 1;
        return Ok((entry.1.try_clone()?, key));
    }
    let listener = bind_new(key)?;
    let real = (key.0, key.1, key.2, listener.local_addr()?.port());
    all.push((real, listener.try_clone()?, 1));
    Ok((listener, real))
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn unbind(key: Key) {
    let mut all = LISTENERS.lock().unwrap();
    if let Some(i) = all.iter().position(|e| e.0 == key) {
        all[i].2 -= 1;
        if all[i].2 == 0 {
            all.swap_remove(i); // closes the last copy: the port is free
        }
    }
}

/// The peer as 16 bytes ip (IPv4 mapped) and a port.
fn peer_bytes(addr: SocketAddr) -> [u8; 18] {
    let ip = match addr.ip() {
        IpAddr::V4(v4) => v4.to_ipv6_mapped(),
        IpAddr::V6(v6) => v6,
    };
    let mut out = [0u8; 18];
    out[..16].copy_from_slice(&ip.octets());
    out[16..].copy_from_slice(&addr.port().to_le_bytes());
    out
}

/// The gzip compressors of one thread, one for each level, each made on
/// first use. A compressor holds its tables, so it is made once and not
/// for each answer.
///
/// libdeflate compresses a whole body in one call. It is faster than a
/// stream compressor: a 6.7 kB JSON body takes 13.5 us at level 1, where
/// flate2 took 35.7 us at its default level 6.
///
/// A compressor takes 203 kB at level 1, 668 kB at levels 2 to 9 and
/// 9 MB at levels 10 to 12.
#[derive(Default)]
struct Zippers([Option<libdeflater::Compressor>; 13]);

impl Zippers {
    /// Gzips `data` at `level`, 1 (fast) to 12 (small). Any other level
    /// is 1.
    fn gzip(&mut self, data: &[u8], level: u8) -> Vec<u8> {
        let level = if (1..=12).contains(&level) { level } else { 1 };
        let z = self.0[level as usize].get_or_insert_with(|| {
            // 1 to 12 are valid levels
            libdeflater::Compressor::new(libdeflater::CompressionLvl::new(level as i32).unwrap())
        });
        let mut out = vec![0u8; z.gzip_compress_bound(data.len())];
        // the bound is always enough room
        let n = z.gzip_compress(data, &mut out).unwrap_or(0);
        out.truncate(n);
        // the room was the size of the body: HTTP/2 keeps this Vec until
        // it is sent
        out.shrink_to_fit();
        out
    }
}

fn rd16(b: &[u8], p: usize) -> u16 {
    u16::from_le_bytes([b[p], b[p + 1]])
}

fn rd32(b: &[u8], p: usize) -> usize {
    u32::from_le_bytes(b[p..p + 4].try_into().unwrap()) as usize
}

// ---- FFI ---------------------------------------------------------------

/// ABI version of this library. Dart checks it at load.
#[unsafe(no_mangle)]
pub extern "C" fn dox_version() -> i32 {
    ABI_VERSION
}

/// Reads `Dart_PostCObject` from `NativeApi.initializeApiDLData`.
/// Returns 0 on success.
///
/// # Safety
/// `data` must be `NativeApi.initializeApiDLData`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dox_init(data: *mut c_void) -> i32 {
    if data.is_null() {
        return -1;
    }
    let api = unsafe { &*(data as *const DartApi) };
    if api.major != 2 {
        return -2; // DART_API_DL_MAJOR_VERSION
    }
    let mut entry = api.functions;
    unsafe {
        while !(*entry).name.is_null() {
            if CStr::from_ptr((*entry).name).to_bytes() == b"Dart_PostCObject" {
                let f: PostFn = std::mem::transmute((*entry).function);
                let _ = POST.set(f);
                return 0;
            }
            entry = entry.add(1);
        }
    }
    -3
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binds_one_host_only() {
        let lo = u64::from(u32::from(Ipv4Addr::LOCALHOST));
        let (listener, key) = bind((4, 0, lo, 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        assert_eq!(addr.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert_eq!(key.3, addr.port());
        unbind(key);
    }

    #[test]
    fn peer_is_mapped_ipv6() {
        let p = peer_bytes("1.2.3.4:513".parse().unwrap());
        assert_eq!(&p[10..16], &[0xff, 0xff, 1, 2, 3, 4]);
        assert_eq!(u16::from_le_bytes([p[16], p[17]]), 513);
    }

    #[test]
    fn gzip_round_trip() {
        use std::io::Read;
        let mut z = Zippers::default();
        let texts: [Vec<u8>; 4] = [
            b"hello hello hello hello".repeat(50),
            Vec::new(),
            vec![7],
            (0..200_000u32)
                .map(|i| (i.wrapping_mul(2654435761) >> 24) as u8)
                .collect(),
        ];
        // 0, 13 and 15 are not levels: they gzip at level 1
        for level in 0..=15u8 {
            for data in &texts {
                let zipped = z.gzip(data, level);
                let mut back = Vec::new();
                flate2::read::GzDecoder::new(&zipped[..])
                    .read_to_end(&mut back)
                    .unwrap();
                assert_eq!(&back, data, "level {level}");
            }
        }
        let text = &texts[0];
        assert!(z.gzip(text, 1).len() < text.len());
        assert_eq!(z.gzip(text, 0), z.gzip(text, 1));
        assert_eq!(z.gzip(text, 15), z.gzip(text, 1));
    }
}
