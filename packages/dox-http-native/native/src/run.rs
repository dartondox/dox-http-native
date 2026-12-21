//! The server loop. It runs on the thread of the Dart isolate.
//!
//! Dart calls `dox_run` (a non-leaf FFI call) in a loop. One call:
//! 1. writes the answers Dart gives (response records, see lib.rs),
//! 2. runs the timers that are due (408, lingering close, WebSocket waits),
//! 3. accepts, reads and parses new requests into Dart's buffer (request
//!    records), plus the WebSocket and stream messages for Dart.
//!
//! It returns the bytes it wrote there. Dart may pass a budget: then the
//! call waits up to that long for new requests when there are none. Dart
//! passes a budget only when the call sends a whole answer and Dart has
//! no open request and no streamed answer. Else Dart may have other work
//! (timers, database replies, other ports), and a wait here would hold it
//! up.
//!
//! When a call finds nothing, it returns 0 and the idle helper takes over:
//! one small thread per server. It sleeps while Dart runs. Then it waits
//! until the poll file (epoll or kqueue) has an event, or until the next
//! timer is due. It never takes the `core` mutex for that: it only checks
//! that the poll file is readable, it does not read the events. So Dart
//! never waits for the helper. When there is something, the helper posts
//! one byte to the Dart port and goes back to sleep. Dart then calls
//! `dox_run` again, which reads the events and does the work. The flag
//! `armed` makes sure only one side tells Dart: the one that clears it.
//!
//! A Dart isolate may move to another OS thread between two event loop
//! turns. So all state here is `Send` and lives behind the mutex. Nothing
//! uses thread locals.
//!
//! The helper also checks every [PROBE] that the isolate is alive (an empty
//! post), also while Dart owns the sockets. When the post fails, the
//! isolate is gone and the server closes: the port is free.
//!
//! Request ids: (connection index << 32) | sequence number. The sequence
//! number comes from one counter per server, so a late answer for a closed
//! connection never goes to a new connection in the same slot.
//!
//! Per connection:
//! - Answers go out in the order of the requests, also when Dart answers
//!   them in another order. At most [MAX_INFLIGHT] requests may wait for an
//!   answer, and at most [MAX_PENDING] answer bytes may wait to be written.
//!   Then Rust stops reading that connection until answers go out.
//! - A write that makes no progress for [SEND_WAIT] closes the connection:
//!   the client does not read.
//! - Each connection gets one turn per `dox_run` call. A WebSocket reads at
//!   most [WS_READ] bytes in one turn, so one busy client can not hold the
//!   isolate.
//! - A body that is not whole in the first read is read apart (a length or
//!   chunked). Too big: 413. With `Expect: 100-continue` the 413 comes at
//!   once, else the body is read and dropped first (up to [DRAIN_MAX]), so
//!   the client sees the 413 and not a reset. No body bytes for the body
//!   timeout: 408.
//! - With `dox_stream_bodies`, a big body ([STREAM_MIN]) streams: Dart gets the request record at
//!   once and the bytes as BODY_PART records. Rust holds at most
//!   [BODY_WINDOW] of it: then it stops reading the socket until Dart acks
//!   (BODY_ACK). When Dart's answer is done before the body ended, Rust drops the
//!   rest of the body as it comes (BODY_END 2). So no route, and no client,
//!   makes Rust hold a whole upload. A request head must be whole in the idle timeout
//!   (Dart's `idleTimeout`, 30 seconds by default), and an idle
//!   connection closes after it.
//! - When Rust closes a connection after an answer, it first closes its
//!   own side, then reads and drops what is left for up to [LINGER]
//!   ("lingering close"). Else the OS could send a reset and the client
//!   could lose the last answer (eg. a 413).
//! - gzip (kind bit 0x100, the level in kind bits 12 to 15) runs on one helper thread per server, so the
//!   isolate does not wait for it.
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::ffi::c_void;
use std::io::{ErrorKind, Read, Write};
use std::mem::MaybeUninit;
use std::net::Shutdown;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Token, Waker};
use slab::Slab;
use tungstenite::protocol::frame::coding::{CloseCode, Control, Data, OpCode};

use crate::wsframe::{Codec, Fail, Got, write_frame};

use crate::filepool;
use crate::h2::{H2, PREFACE};
use crate::tls::{self, Certs, Tls};
use crate::{
    BODY_END, BODY_PART, CLOSE_WAIT, DRAIN_MAX, EXTERNAL_MIN, FILE_FAILED, FILE_SENT, Key,
    MAX_HEAD, MAX_RESERVE, MIN_QUEUE, POST, RAW_END, REQ_HEAD, REQUEST_GONE, RES_HEAD, SEND_WAIT,
    STREAM_GONE, STREAM_MIN, STREAM_SENT, WS_BINARY, WS_CLOSED, WS_TEXT, WS_UNACKED, Zippers, bind,
    peer_bytes, post, rd16, rd32, unbind,
};

const LISTENER: Token = Token(0);
const WAKER: Token = Token(usize::MAX);
/// Smallest free room in a read buffer before a read.
const READ_ROOM: usize = 16 * 1024;
/// How often the helper checks that the isolate is alive.
const PROBE: Duration = Duration::from_millis(100);
/// Most requests of one connection that wait for an answer. Then Rust
/// stops reading that connection until answers go out.
const MAX_INFLIGHT: usize = 64;
/// Lingering close: how long, and how many bytes, Rust drops.
const LINGER: Duration = Duration::from_secs(1);
const LINGER_MAX: usize = 1 << 20;
/// A graceful shutdown closes a connection with no request this long after
/// its connect or its last answer: the next request may be on its way.
const LAST_READ: Duration = Duration::from_millis(100);
/// No traffic for this long and the OS checks that the client is still
/// there (TCP keep-alive, see `keepalive`).
const KEEPALIVE: Duration = Duration::from_secs(60);
/// Wait before the next accept after an error (eg. too many open files).
const ACCEPT_RETRY: Duration = Duration::from_millis(10);
/// Bytes not written yet before the next queued message goes in.
const WS_HOLD: usize = 64 * 1024;
/// Most bytes one `ws_read` call takes from a socket. Then the socket
/// waits for the next turn, so a client that sends many small frames (eg.
/// pings) can not hold the isolate.
const WS_READ: usize = 256 * 1024;
/// Over this many bytes not written yet (eg. pongs to a client that does
/// not read), Rust stops reading the frames of that WebSocket. It reads on
/// once less than [WS_HOLD] waits.
const WS_OUT_MAX: usize = 4 * WS_HOLD;
/// Over this many answer bytes not written yet, Rust stops reading new
/// requests of that connection (pipelining by a client that does not read
/// the answers). It reads on once they are written.
const MAX_PENDING: usize = 1 << 20;
/// Over this many bytes written, a write buffer drops what is written.
const BIG_BUF: usize = 1 << 20;
/// A write buffer bigger than this is freed once it is empty, not kept
/// in the core's spare buffers (see [WPool]).
const KEEP_WBUF: usize = 64 * 1024;
/// Most bytes of spare write buffers one core keeps (see [WPool]).
const WPOOL_BYTES: usize = 1 << 20;
/// HTTP/1.1 streamed body (see [STREAM_MIN]): most bytes given to Dart and
/// not acked. Then Rust stops reading the socket, so a connection holds at
/// most this much of a body. Same as the HTTP/2 stream window.
const BODY_WINDOW: usize = 1 << 20;
/// Request flag bit 4: the body comes in parts (BODY_PART, BODY_END).
const FLAG_STREAMED: u32 = 16;
/// A streamed body part of this size or more goes to Dart as native
/// memory (see [Msgs::push_owned]). Smaller parts are copied: a native
/// buffer costs Dart a finalizer.
const PART_EXTERNAL_MIN: usize = 4 * 1024;
/// The longest body or idle timeout (a year). Longer is cut to this.
const MAX_TIMEOUT: Duration = Duration::from_secs(365 * 24 * 3600);
/// Most headers of one request. More gets 431.
pub(crate) const MAX_HEADERS: usize = 100;
/// most bytes of a chunk size line, with its extensions
const CHUNK_LINE: usize = 1024;
/// HTTP/1.1 file answer: the most file bytes one read puts in the write
/// buffer. The next read comes only once they are all written.
const FILE_CHUNK: usize = 64 * 1024;
/// Most new TLS connections whose signing handshake step runs in one
/// `dox_run` call (see `Tls::may_sign`). That step signs with the private key:
/// about 1 ms of CPU for RSA 2048. With no limit, a burst of new TLS
/// connections (eg. 4,096 at once) did all of them in one call of seconds.
/// The first request of each connection comes with the client's Finished,
/// one turn later, so it waited for the whole burst, and the requests of
/// open connections waited too. The rest stay queued (in order) for the
/// next call, which comes at once (see `dox_run`), so a handshake waits
/// at most some calls, never for ever. 16 is about 16 ms of RSA work per
/// call. Plain connections, the later handshake steps (the client's
/// Finished) and TLS connections after their handshake do not count.
const HANDSHAKES_PER_CALL: usize = 16;
/// Most file bytes one connection reads in one `dox_run` call. A client
/// that reads as fast as the loop writes (eg. a proxy on the same host)
/// never fills its socket, so without it one big file would hold the loop
/// until its end. Past it, the connection goes on in the next `dox_run`
/// call (see `Core::again`), after the others had their turn.
/// Only what the OS has in memory counts here: the rest is read by the pool
/// (see filepool.rs), which the loop does not wait for.
const FILE_TURN: u64 = 1 << 20;
/// Bytes the kernel holds unsent per connection that sends files.
#[cfg(target_os = "linux")]
const UNSENT: u32 = 128 << 10;
/// A file answer with gzip is read whole (Dart asks for it only below
/// 64 KiB, see `NativeResponse.addFile`). A bigger one gets 404.
const ZIP_FILE_MAX: u64 = 1 << 20;

/// A chunk size line or a trailer block has a control byte that is not a
/// tab or a `\r\n` pair. A lone `\n` (or `\r`) ends a line for some proxies,
/// so they would see another end of the body (request smuggling).
fn bad_line_bytes(s: &[u8]) -> bool {
    s.iter().enumerate().any(|(i, &c)| match c {
        b'\t' => false,
        b'\r' => s.get(i + 1) != Some(&b'\n'),
        b'\n' => i == 0 || s[i - 1] != b'\r',
        _ => c < 0x20 || c == 0x7f,
    })
}

/// True when a chunk size line has spaces or tabs after the size and no
/// extension after them (`3 \r\n`). RFC 9112 allows that whitespace only
/// before a `;`. httparse takes it, other servers and proxies refuse it: a
/// difference in where the body ends is request smuggling.
fn space_without_ext(line: &[u8]) -> bool {
    let size = line.iter().take_while(|c| c.is_ascii_hexdigit()).count();
    let rest = &line[size..];
    if !rest.first().is_some_and(|&c| c == b' ' || c == b'\t') {
        return false;
    }
    rest.iter().find(|&&c| c != b' ' && c != b'\t') != Some(&b';')
}

/// One request that waits for its answer, in the order of the connection.
#[derive(Default)]
struct Slot {
    seq: u32,
    /// answer bytes, when they came before the answers in front of it
    out: Vec<u8>,
    /// the answer is whole: the slot can go once `out` is written
    done: bool,
    /// an answer came (maybe not whole yet: a stream or a gzip job)
    answered: bool,
    /// close the connection after this answer
    close: bool,
    head: bool,
    http10: bool,
    /// `Sec-WebSocket-Key` of a request that can upgrade
    key: Option<Box<[u8]>>,
    /// Dart accepted the upgrade: the connection is a WebSocket after it
    upgrade: bool,
    /// a streamed body: (stream id, how it ends)
    stream: Option<(u64, Tail)>,
    /// stream body bytes in `out`, told to Dart once they are written
    unsent: u64,
    /// a file answer (kind 11): read into `wbuf` once this slot is in
    /// front and `wbuf` is written (see `Conn::fill_file`)
    file: Option<Box<FileSrc>>,
}

/// The file of a file answer (kind 11). Rust opens it when the record
/// comes and reads it a part at a time, only when the connection can take
/// the part: HTTP/1.1 when the write buffer is all written, HTTP/2 when
/// the stream has its turn, the windows allow and less than `HOLD` waits
/// to be written. So the file bytes in memory stay at about one part per
/// connection, not one per answer.
///
/// A read on the loop takes only what the OS has in memory (Linux:
/// `RWF_NOWAIT`, or `mincore` where a file system has no `RWF_NOWAIT`). All
/// else, and all reads on other systems, go to the pool (filepool.rs): the
/// loop goes on, and the connection when the bytes are there. No
/// sendfile(2): TLS and HTTP/2 can not use it, and one
/// path for all is simpler. Dropping it closes the file: the connection,
/// the slot or the stream that holds it owns it, so a close, a shutdown
/// or a stream reset never leaks the file descriptor.
pub(crate) struct FileSrc {
    file: Arc<std::fs::File>,
    now: filepool::Now,
    at: u64,
    /// bytes still to send
    pub(crate) left: u64,
    /// Dart's stream id: the end goes to Dart as STREAM_GONE with a code
    pub(crate) sid: u64,
    /// a read of the pool is in progress
    pub(crate) waits: bool,
    /// bytes the pool read, `data[used..]` is not taken yet
    data: filepool::Held,
    used: usize,
    group: u64,
    /// no read of the pool yet
    first: bool,
    /// the pool found the end of the file or an error
    bad: bool,
    idx: usize,
    home: Option<Arc<filepool::Home>>,
}

/// What [FileSrc::take] gave.
pub(crate) enum Took {
    /// this many bytes (maybe fewer than asked for)
    Some(usize),
    /// not in memory: the pool reads it, and the connection goes on then
    Wait,
    /// the file is shorter than it was, or a read failed
    Fail,
}

impl FileSrc {
    /// Opens `path` (UTF-8) at `start`. None when it can not be opened or
    /// is not a file.
    fn open(path: &[u8], start: u64, len: u64, sid: u64) -> Option<Box<Self>> {
        let file = Self::raw_open(path).ok()?;
        let meta = file.metadata().ok()?;
        if !meta.is_file() {
            return None; // eg. a folder or a FIFO
        }
        Some(Box::new(FileSrc {
            file: Arc::new(file),
            now: filepool::Now::new(&meta),
            at: start,
            left: len,
            sid,
            waits: false,
            data: filepool::Held::default(),
            used: 0,
            group: 0,
            first: true,
            bad: false,
            idx: 0,
            home: None,
        }))
    }

    fn raw_open(path: &[u8]) -> std::io::Result<std::fs::File> {
        #[cfg(unix)]
        let path = std::path::Path::new(
            <std::ffi::OsStr as std::os::unix::ffi::OsStrExt>::from_bytes(path),
        );
        #[cfg(not(unix))]
        let path =
            std::path::Path::new(std::str::from_utf8(path).map_err(|_| ErrorKind::InvalidInput)?);
        let mut open = std::fs::OpenOptions::new();
        open.read(true);
        // a FIFO would block the open until a writer comes: O_NONBLOCK
        // opens it at once, and the check below refuses it. A regular
        // file reads the same with it. O_NOCTTY: a terminal never becomes
        // the controlling terminal of the process.
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::custom_flags(
            &mut open,
            libc::O_NONBLOCK | libc::O_NOCTTY,
        );
        open.open(path)
    }

    /// A file answer of a file Dart opened before (`dox_file_open`).
    fn opened(o: Opened, start: u64, len: u64, sid: u64) -> Box<Self> {
        let mut data = o.data;
        if start > 0 {
            data = filepool::Held::default();
        }
        data.v.truncate(len.min(usize::MAX as u64) as usize);
        Box::new(FileSrc {
            file: Arc::new(o.file),
            now: o.now,
            at: start,
            left: len,
            sid,
            waits: false,
            data,
            used: 0,
            group: o.group,
            first: true,
            bad: false,
            idx: 0,
            home: None,
        })
    }

    /// Frees the bytes that the open read: the answer reads them again
    /// when it is its turn. Only before the first [take].
    fn unload(&mut self) {
        debug_assert_eq!(self.used, 0);
        self.data = filepool::Held::default();
    }

    /// Appends up to `k` bytes (at most `left`) to `out`. Never waits for
    /// the disk: what is not in memory is read by the pool, at most `room`.
    pub(crate) fn take(&mut self, out: &mut Vec<u8>, k: usize, room: usize) -> Took {
        if self.waits {
            return Took::Wait;
        }
        let have = self.data.v.len() - self.used;
        if have > 0 {
            let n = k.min(have);
            out.extend_from_slice(&self.data.v[self.used..self.used + n]);
            self.used += n;
            if n == have {
                self.data = filepool::Held::default();
                self.used = 0;
            }
            self.at += n as u64;
            self.left -= n as u64;
            return Took::Some(n);
        }
        if self.bad {
            return Took::Fail;
        }
        let Some(home) = &self.home else {
            // tests and fuzz: no pool
            let at = self.left;
            return if self.read(out, k) {
                Took::Some((at - self.left) as usize)
            } else {
                Took::Fail
            };
        };
        let at = out.len();
        out.resize(at + k, 0);
        match self
            .now
            .read(&self.file, &mut out[at..], self.at, self.left)
        {
            Some(Ok(0)) | Some(Err(_)) => {
                out.truncate(at);
                Took::Fail
            }
            Some(Ok(n)) => {
                out.truncate(at + n);
                self.at += n as u64;
                self.left -= n as u64;
                Took::Some(n)
            }
            None => {
                out.truncate(at);
                self.waits = true;
                filepool::submit(filepool::Work::Read(filepool::Job {
                    home: home.clone(),
                    idx: self.idx,
                    sid: self.sid,
                    file: self.file.clone(),
                    at: self.at,
                    len: self
                        .left
                        .min(FILE_CHUNK as u64)
                        .min(room.max(filepool::SMALL) as u64) as usize,
                    group: self.group,
                    first: std::mem::take(&mut self.first),
                }));
                Took::Wait
            }
        }
    }

    /// The pool's read is done.
    fn got(&mut self, data: Option<filepool::Held>) {
        self.waits = false;
        match data {
            Some(d) if !d.v.is_empty() => self.data = d,
            _ => self.bad = true,
        }
    }

    /// Appends the next `k` bytes (at most `left`) of the file to `out`.
    /// False when the file ends before them (it is shorter than it was)
    /// or a read fails: `out` then has only the bytes read.
    pub(crate) fn read(&mut self, out: &mut Vec<u8>, k: usize) -> bool {
        let at = out.len();
        out.resize(at + k, 0);
        let got = filepool::read_at(&self.file, &mut out[at..], self.at).unwrap_or(0);
        out.truncate(at + got);
        self.at += got as u64;
        self.left -= got as u64;
        got == k
    }
}

/// Answers of one connection, in line, that keep the bytes that their open
/// read (up to 64 KiB each). The ones after them read again at their turn.
const PRELOADS: usize = 4;

/// A file that Dart opened, see `dox_file_open`.
pub(crate) struct Opened {
    file: std::fs::File,
    now: filepool::Now,
    /// the first bytes: the whole file when it is small, else none
    data: filepool::Held,
    group: u64,
    size: u64,
    /// milliseconds since 1970
    changed: i64,
    /// its place in the list of paths
    which: i64,
}

/// A file up to this size is read with its open.
const READ_WITH_OPEN: u64 = 64 << 10;

/// A regular file, or the error kind. `cached`: only when no disk is
/// needed (Linux `openat2`), else `WouldBlock`.
fn open_one(path: &[u8], cached: bool) -> std::io::Result<(std::fs::File, std::fs::Metadata)> {
    #[cfg(target_os = "linux")]
    let opened = if cached {
        use std::os::fd::FromRawFd;
        let name = std::ffi::CString::new(path)?;
        // SAFETY: all zero is a valid open_how
        let mut how: libc::open_how = unsafe { std::mem::zeroed() };
        how.flags = (libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NONBLOCK | libc::O_NOCTTY) as u64;
        how.resolve = libc::RESOLVE_CACHED;
        // SAFETY: `name` and `how` live until the call returns
        let fd = unsafe {
            libc::syscall(
                libc::SYS_openat2,
                libc::AT_FDCWD,
                name.as_ptr(),
                &how,
                std::mem::size_of::<libc::open_how>(),
            )
        };
        if fd < 0 {
            let e = std::io::Error::last_os_error();
            // These are the answer, also without the cache. All else (EAGAIN:
            // the disk is needed, an old kernel, seccomp, a rare error): the
            // pool finds out.
            return Err(match e.raw_os_error() {
                Some(
                    libc::ENOENT | libc::ENOTDIR | libc::ENAMETOOLONG | libc::EACCES | libc::ELOOP,
                ) => e,
                _ => ErrorKind::WouldBlock.into(),
            });
        }
        // SAFETY: a new fd that only we have
        Ok(unsafe { std::fs::File::from_raw_fd(fd as i32) })
    } else {
        FileSrc::raw_open(path)
    };
    #[cfg(not(target_os = "linux"))]
    let opened = if cached {
        Err(ErrorKind::WouldBlock.into())
    } else {
        FileSrc::raw_open(path)
    };
    // Windows can not open a folder: it is "not there", as elsewhere
    #[cfg(not(unix))]
    if opened.is_err() && std::str::from_utf8(path).is_ok_and(|p| std::path::Path::new(p).is_dir())
    {
        return Err(ErrorKind::NotFound.into());
    }
    let file = opened?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(ErrorKind::NotFound.into());
    }
    Ok((file, meta))
}

/// `paths`: NUL between them. The first one must open. The file is the
/// first of the others that opens, else the first one.
fn open_paths(paths: &[u8], read: bool, cached: bool, group: u64) -> std::io::Result<Box<Opened>> {
    let mut list = paths.split(|b| *b == 0);
    let mut got = open_one(list.next().unwrap_or(b""), cached)?;
    let mut which = 0;
    for (i, path) in list.enumerate() {
        match open_one(path, cached) {
            Ok(one) => {
                got = one;
                which = i as i64 + 1;
                break;
            }
            Err(e) if cached && e.kind() == ErrorKind::WouldBlock => return Err(e),
            Err(_) => {}
        }
    }
    let (file, meta) = got;
    let size = meta.len();
    let changed = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_millis() as i64);
    let mut now = filepool::Now::new(&meta);
    let mut data = filepool::Held::default();
    if read && size > 0 && size <= READ_WITH_OPEN && !filepool::full() {
        data = filepool::Held::new(size as usize);
        let n = if cached {
            match now.read(&file, &mut data.v, 0, size) {
                Some(Ok(n)) if n as u64 == size => n,
                _ => return Err(ErrorKind::WouldBlock.into()),
            }
        } else {
            filepool::read_at(&file, &mut data.v, 0)?
        };
        data.v.truncate(n);
    }
    Ok(Box::new(Opened {
        group,
        file,
        now,
        data,
        size,
        changed,
        which,
    }))
}

/// The answer for Dart: pointer (0: not there, -1: can not be opened),
/// size, change time, which path, 1 when all its bytes are read.
fn open_answer(r: std::io::Result<Box<Opened>>) -> [i64; 5] {
    match r {
        Ok(o) => {
            let (size, changed, which) = (o.size as i64, o.changed, o.which);
            let loaded = i64::from(size > 0 && o.data.v.len() as i64 == size);
            [Box::into_raw(o) as i64, size, changed, which, loaded]
        }
        // a name that can not be a file (too long, bad on Windows) is not
        // there either
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::NotFound | ErrorKind::NotADirectory | ErrorKind::InvalidFilename
            ) =>
        {
            [0; 5]
        }
        Err(_) => [-1, 0, 0, 0, 0],
    }
}

/// On a pool thread: opens, and posts the answer to Dart.
pub(crate) fn open_done(o: filepool::Open) {
    let a = open_answer(open_paths(&o.paths, o.read, false, o.group));
    let mut msg = [0u8; 48];
    msg[..8].copy_from_slice(&o.token.to_le_bytes());
    for (i, v) in a.iter().enumerate() {
        msg[8 + i * 8..16 + i * 8].copy_from_slice(&v.to_le_bytes());
    }
    if !post(o.port, &msg) && a[0] > 0 {
        // the isolate is gone
        // SAFETY: made by `open_answer`, Dart never saw it
        drop(unsafe { Box::from_raw(a[0] as *mut Opened) });
    }
}

/// Opens a file for Dart (see `open_paths`). True: `out` (5 x i64) has the
/// answer, no disk was needed. False: the pool opens it, and the answer
/// comes to `port` as `token` and the same 5 values.
///
/// # Safety
/// `paths` has `len` bytes, `out` has room for 5 x i64.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dox_file_open(
    paths: *const u8,
    len: i64,
    read: bool,
    port: i64,
    token: i64,
    root: i64,
    conn: i64,
    out: *mut i64,
) -> bool {
    let paths = unsafe { std::slice::from_raw_parts(paths, len as usize) };
    // the start of the path that names the folder (FNV-1a)
    let mut group = 0u64;
    for b in &paths[..(root as usize).min(paths.len())] {
        group = (group ^ u64::from(*b))
            .wrapping_mul(0x100_0000_01b3)
            .wrapping_add(1);
    }
    match open_paths(paths, read, true, group) {
        Err(e) if e.kind() == ErrorKind::WouldBlock => {
            filepool::submit(filepool::Work::Open(filepool::Open {
                paths: paths.to_vec(),
                read,
                port,
                token,
                group,
                conn: conn as u64,
            }));
            false
        }
        r => {
            let a = open_answer(r);
            unsafe { std::ptr::copy_nonoverlapping(a.as_ptr(), out, 5) };
            true
        }
    }
}

/// Most file pool threads of one folder, 1 to 64. For the whole process.
#[unsafe(no_mangle)]
pub extern "C" fn dox_file_threads(n: i64) {
    filepool::set_threads(n.max(1) as usize);
}

/// Closes a file of `dox_file_open` that was not sent.
///
/// # Safety
/// `file` is from `dox_file_open` and was not sent or closed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dox_file_close(file: *mut std::ffi::c_void) {
    drop(unsafe { Box::from_raw(file as *mut Opened) });
}

/// How a streamed body is framed and how it ends.
#[derive(Clone, Copy, PartialEq)]
enum Tail {
    /// in chunks, then `0\r\n\r\n`
    Chunked,
    /// the connection closes after it
    Close,
    /// Dart sent `content-length`: this many bytes are still due
    Left(u64),
}

/// A request body that is read apart from its head.
struct BodyRead {
    /// the record head, method, target and headers. Id and body length
    /// are set when the body is whole.
    rec: Vec<u8>,
    data: Vec<u8>,
    /// length mode: bytes still to come. Chunked: see `chunk`.
    left: usize,
    chunk: Option<Chunk>,
    max: usize,
    /// all body bytes, also the dropped ones
    seen: usize,
    /// over `max`: drop the bytes and answer 413 at the end
    too_big: bool,
    /// the body is whole, the record waits for room in Dart's buffer
    whole: bool,
    /// when the last body bytes came
    last: Instant,
    slot: Slot,
    /// a big body: it streams once its record is in Dart's buffer
    big: bool,
    /// it streams: the request id. Dart has the record, `data` holds the
    /// bytes not given to Dart yet.
    id: Option<u64>,
    /// streamed bytes Dart has not acked
    owed: usize,
    /// BODY_END went to Dart: the rest of the body is dropped
    told: bool,
    /// the client waits for `100 Continue` and the body streams: it goes
    /// out when Dart first reads the body (its first BODY_ACK)
    cont: bool,
}

impl BodyRead {
    /// It streams and Dart has [BODY_WINDOW] not acked: read no more now.
    fn full(&self) -> bool {
        self.id.is_some() && !self.told && self.owed + self.data.len() >= BODY_WINDOW
    }

    /// Takes the body bytes of `buf[*pos..]` and moves `*pos` past them.
    /// `buf` is the read buffer, so parts of it may come in many calls.
    fn feed(&mut self, buf: &[u8], pos: &mut usize) -> Feed {
        let b = self;
        if b.whole {
            return Feed::Whole;
        }
        loop {
            let avail = &buf[*pos..];
            match b.chunk {
                None | Some(Chunk::Data(_)) => {
                    let want = match b.chunk {
                        Some(Chunk::Data(n)) => n,
                        _ => b.left,
                    };
                    let mut k = want.min(avail.len());
                    if b.id.is_some() && !b.told {
                        // a streamed body: only what fits in the window
                        k = k.min(BODY_WINDOW.saturating_sub(b.owed + b.data.len()));
                        if k == 0 && want > 0 && !avail.is_empty() {
                            return Feed::More;
                        }
                    }
                    if k > 0 {
                        b.seen += k;
                        if b.seen > b.max {
                            // Dart has a streamed body: it fails now
                            if b.id.is_some() || b.seen > b.max.saturating_add(DRAIN_MAX) {
                                return Feed::Fail(413);
                            }
                            if !b.too_big {
                                b.too_big = true;
                                b.data = Vec::new(); // dropped, so free it now
                            }
                        }
                        if !b.too_big && !b.told {
                            b.data.extend_from_slice(&avail[..k]);
                        }
                        *pos += k;
                    }
                    match b.chunk {
                        Some(Chunk::Data(n)) if n == k => b.chunk = Some(Chunk::DataEnd),
                        Some(Chunk::Data(n)) => {
                            b.chunk = Some(Chunk::Data(n - k));
                            return Feed::More;
                        }
                        _ => {
                            b.left -= k;
                            if b.left > 0 {
                                return Feed::More;
                            }
                            break;
                        }
                    }
                }
                // a size line starts with a hex digit. httparse reads an empty
                // size (`\r\n` or `;ext`) as 0: the last chunk. A proxy that
                // reads it as an error or skips it would see another body end.
                Some(Chunk::Size) if avail.first().is_some_and(|c| !c.is_ascii_hexdigit()) => {
                    return Feed::Fail(400);
                }
                Some(Chunk::Size) => match httparse::parse_chunk_size(avail) {
                    // a longer line is refused also when it came whole, so
                    // the answer does not hang on how the bytes were split
                    Ok(httparse::Status::Complete((used, _))) if used > CHUNK_LINE => {
                        return Feed::Fail(400);
                    }
                    // httparse takes any byte in an extension, also a lone
                    // `\n`. A proxy that ends the line there sees another
                    // body end (request smuggling, as CVE-2025-55315).
                    Ok(httparse::Status::Complete((used, _)))
                        if bad_line_bytes(&avail[..used - 2])
                            || space_without_ext(&avail[..used - 2]) =>
                    {
                        return Feed::Fail(400);
                    }
                    Ok(httparse::Status::Complete((used, size))) => {
                        *pos += used;
                        b.chunk = Some(if size == 0 {
                            Chunk::Trailer
                        } else {
                            match usize::try_from(size) {
                                Ok(n) => Chunk::Data(n),
                                Err(_) => return Feed::Fail(413),
                            }
                        });
                    }
                    Ok(httparse::Status::Partial) if avail.len() < CHUNK_LINE => return Feed::More,
                    _ => return Feed::Fail(400),
                },
                Some(Chunk::DataEnd) => {
                    if avail.len() < 2 {
                        return Feed::More;
                    }
                    if &avail[..2] != b"\r\n" {
                        return Feed::Fail(400);
                    }
                    *pos += 2;
                    b.chunk = Some(Chunk::Size);
                }
                Some(Chunk::Trailer) => {
                    // no trailer: an empty line. Else lines up to an empty one.
                    if avail.len() >= 2 && &avail[..2] == b"\r\n" {
                        *pos += 2;
                        break;
                    }
                    match avail.windows(4).position(|w| w == b"\r\n\r\n") {
                        // too long also when it came whole (see above)
                        Some(at) if at + 4 > MAX_HEAD => return Feed::Fail(431),
                        // a lone `\n` in a trailer: a proxy can end the body there
                        Some(at) if bad_line_bytes(&avail[..at + 4]) => return Feed::Fail(400),
                        Some(at) => {
                            *pos += at + 4;
                            break;
                        }
                        None if avail.len() > MAX_HEAD => return Feed::Fail(431),
                        None => return Feed::More,
                    }
                }
            }
        }
        if b.too_big {
            return Feed::Fail(413);
        }
        b.whole = true;
        Feed::Whole
    }
}

/// Where a chunked body is.
#[derive(Clone, Copy, PartialEq)]
enum Chunk {
    Size,
    Data(usize),
    DataEnd,
    Trailer,
}

/// A WebSocket of a connection.
struct Ws {
    codec: Codec,
    id: u64,
    max: usize,
    /// messages from Dart that wait for room in the write buffer
    queue: VecDeque<Out>,
    bytes: usize,
    cap: usize,
    /// the 101 answer is written: frames flow
    live: bool,
    /// the close code and reason for Dart, once known
    code: Option<(u16, Vec<u8>)>,
    /// the closed record went to Dart
    told: bool,
    /// we sent a close frame at this time
    closing: Option<Instant>,
    /// Dart is behind: no frames are read
    paused: bool,
    /// `pingInterval` of Dart: send a ping when the client was quiet this
    /// long, close when it stays quiet one more interval. None: off.
    ping: Option<Duration>,
    /// when the client last sent bytes (or the ping timer started)
    heard: Instant,
    /// a ping went out at this time and the client was quiet since
    pinged: Option<Instant>,
    /// a detached socket (`detachSocket` of Dart): plain bytes both ways,
    /// no frames, no codec
    raw: bool,
    /// raw: Dart has too many bytes the app did not take, no reads (DETACH_HOLD)
    held: bool,
}

struct Conn {
    sock: TcpStream,
    /// HTTPS: all socket bytes go through rustls (see tls.rs). None: plain
    tls: Option<Box<Tls>>,
    peer: [u8; 18],
    /// read bytes: `rpos..rlen` is not parsed yet. All of it is initialized.
    /// Empty while nothing waits: then a read uses the core's shared buffer
    /// (see `lend`).
    rbuf: Vec<u8>,
    rpos: usize,
    rlen: usize,
    /// `wpos..` is not written yet
    wbuf: Vec<u8>,
    wpos: usize,
    /// the first `ready` slots have their whole answer in `wbuf`, in
    /// order. An answer for slot `ready` can then go straight into `wbuf`
    /// too, with no buffer of its own. `pump` sets it back to 0.
    ready: usize,
    /// bytes written to the socket so far
    written: u64,
    /// stream bytes to tell Dart once `written` gets to the first value:
    /// (end, stream id, bytes)
    marks: VecDeque<(u64, u64, u64)>,
    slots: VecDeque<Slot>,
    body: Option<Box<BodyRead>>,
    ws: Option<Box<Ws>>,
    /// HTTP/2: all bytes go here (see h2/mod.rs)
    h2: Option<Box<H2>>,
    /// HTTP/2 is on and no bytes were parsed yet: the first ones pick
    /// HTTP/1.1 or HTTP/2
    sniff: bool,
    /// in the ready queue
    queued: bool,
    /// A graceful shutdown waits until this time for one more request, see
    /// `Core::start_drain`
    last_read: Option<Instant>,
    /// in the touched list of `respond`
    dirty: bool,
    /// parse no more requests (a close, an error or a shutdown)
    closing: bool,
    /// a request that can upgrade waits for its answer: parse no more now
    upgrading: bool,
    /// reading stopped (too many open requests, or Dart is behind on a
    /// WebSocket). Rust queues the connection again when it can go on.
    paused: bool,
    /// the 101 answer went out: switch to the WebSocket
    switch: bool,
    /// close once `wbuf` is written
    shut: bool,
    /// the client closed its side
    eof: bool,
    /// the poll saw the client close its side. A short read must then go on
    /// until the 0: on Linux the close comes in the same event as the last
    /// bytes, and no new event follows.
    hup: bool,
    /// lingering close: (started, bytes dropped)
    linger: Option<(Instant, usize)>,
    /// when the last request came or the last answer went out (or the
    /// accept): the idle time counts from here
    since: Instant,
    /// the time of the one timer entry this connection relies on
    timer: Option<Instant>,
    /// writes that wait: when they last made progress. No progress for
    /// [SEND_WAIT] closes the connection (HTTP and WebSocket).
    stuck: Option<Instant>,
    /// bytes in `wbuf` of a connection that sends files
    held: filepool::Count,
    /// [UNSENT] is set
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    low: bool,
    /// HTTP/1.1 file bytes read so far (see [FILE_TURN])
    file_read: u64,
    /// the `Core::turn` of `turn_read`, and the file bytes read (both
    /// protocols) when that turn began for this connection
    turn: u64,
    turn_read: u64,
    /// the `Core::turn` that put it in `Core::again`, 0: not in it
    again: u64,
}

/// What parsing the next request gave.
enum Step {
    /// the request is not complete yet
    More,
    /// a bad request: answer with this status and close
    Fail(u16),
    /// the record does not fit in the room left: needs this many bytes
    NoRoom(usize),
    /// a record was written: (bytes used of the read buffer, its slot)
    Done(usize, Slot),
    /// the head is read, the body comes apart: (bytes used, its state,
    /// send `100 Continue`)
    Body(usize, Box<BodyRead>, bool),
}

/// What happens to a body when new bytes came.
#[derive(Debug, PartialEq)]
enum Feed {
    More,
    Fail(u16),
    Whole,
}

/// A due timer of a connection.
#[derive(PartialEq)]
enum Due {
    Linger,
    Body,
    /// HTTP/2: a request body got no bytes for the body timeout
    H2Body,
    Head,
    Ws,
    Send,
    /// the client closed its side, answers wait and nothing was written
    /// for the idle time: it is gone
    Gone,
    /// a WebSocket ping is due
    Ping,
    /// the client did not answer the ping in time
    Pong,
}

/// Body limits of one server.
#[derive(Clone, Copy)]
struct Limits {
    /// max bytes of a body that is not a multipart form
    body: usize,
    /// max bytes of a multipart form (file uploads)
    multipart: usize,
    /// max idle time with no body bytes. Longer gets 408.
    timeout: Duration,
    /// keep-alive: a connection with no request closes after this. A
    /// request head must also come whole in this time.
    idle: Duration,
    /// most open connections (0: no limit). At the limit Rust stops
    /// accepting until one closes. New clients wait in the listen queue.
    conns: usize,
    /// a connection that starts with the HTTP/2 preface speaks HTTP/2
    http2: bool,
    /// HTTP/2: most open streams of one connection
    max_streams: u32,
    /// HTTP/2: the reset bucket of one connection, its burst (0: the
    /// default) and its tokens back per second (see h2/mod.rs)
    reset_burst: u32,
    reset_rate: f64,
    /// a big body streams to Dart (see [STREAM_MIN]). Off: it is read
    /// whole first, as before (see `dox_stream_bodies`)
    stream: bool,
}

/// How to write the head of an answer.
#[derive(Clone, Copy)]
struct Way {
    http10: bool,
    head: bool,
    close: bool,
    /// Dart's header lines already hold `connection: close`
    said: bool,
}

impl Way {
    fn of(s: &Slot) -> Self {
        Way {
            http10: s.http10,
            head: s.head,
            close: s.close,
            said: false,
        }
    }
}

/// The body framing of an answer.
#[derive(Clone, Copy, PartialEq)]
enum Len {
    Exact(usize),
    Chunked,
    /// the body ends when the connection closes (HTTP/1.0 streams), or
    /// Dart sent `content-length` itself
    Open,
    /// no body and no length (101)
    None,
}

/// Writes the head of an answer. `lines` are header lines from Dart.
fn render_head(
    buf: &mut Vec<u8>,
    status: u16,
    lines: &[u8],
    extra: &[u8],
    date: &[u8],
    w: Way,
    len: Len,
) {
    let status = if (100..=999).contains(&status) {
        status
    } else {
        500
    };
    buf.extend_from_slice(if w.http10 { b"HTTP/1.0 " } else { b"HTTP/1.1 " });
    buf.extend_from_slice(&[
        b'0' + (status / 100) as u8,
        b'0' + (status / 10 % 10) as u8,
        b'0' + (status % 10) as u8,
        b' ',
    ]);
    let (reason, lines) = reason_line(lines);
    match reason {
        Some(r) => buf.extend_from_slice(r),
        None => buf.extend_from_slice(
            tungstenite::http::StatusCode::from_u16(status)
                .ok()
                .and_then(|s| s.canonical_reason())
                .unwrap_or("")
                .as_bytes(),
        ),
    }
    buf.extend_from_slice(b"\r\n");
    buf.extend_from_slice(lines);
    buf.extend_from_slice(extra);
    let no_body = status < 200 || status == 204 || status == 304;
    match len {
        Len::Exact(n) if !no_body => {
            buf.extend_from_slice(b"content-length: ");
            push_dec(buf, n as u64);
            buf.extend_from_slice(b"\r\n");
        }
        Len::Chunked if !no_body => buf.extend_from_slice(b"transfer-encoding: chunked\r\n"),
        _ => {}
    }
    buf.extend_from_slice(date);
    if w.close && !w.said {
        buf.extend_from_slice(b"connection: close\r\n");
    } else if w.http10 && !w.close {
        buf.extend_from_slice(b"connection: keep-alive\r\n");
    }
    buf.extend_from_slice(b"\r\n");
}

/// Splits a custom reason phrase from the header lines: a first line
/// `:<phrase>\r\n` (no header name starts with `:`). HTTP/2 drops it.
fn reason_line(lines: &[u8]) -> (Option<&[u8]>, &[u8]) {
    if lines.first() != Some(&b':') {
        return (None, lines);
    }
    let end = lines
        .iter()
        .position(|&c| c == b'\n')
        .unwrap_or(lines.len());
    let rest = &lines[(end + 1).min(lines.len())..];
    (Some(lines[1..end].trim_ascii_end()), rest)
}

/// Writes `n` in decimal, like `write!(buf, "{n}")` with no formatter.
fn push_dec(buf: &mut Vec<u8>, mut n: u64) {
    let mut d = [0u8; 20];
    let mut at = d.len();
    loop {
        at -= 1;
        d[at] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    buf.extend_from_slice(&d[at..]);
}

/// A status whose answer never has a body: 1xx, 204 and 304. A status
/// out of range is sent as 500, which has one.
fn no_body(status: u16) -> bool {
    (100..200).contains(&status) || status == 204 || status == 304
}

/// Writes a whole answer with this body.
fn render(buf: &mut Vec<u8>, status: u16, lines: &[u8], body: &[u8], date: &[u8], w: Way) {
    // a HEAD answer with no body keeps the length that Dart set (the length
    // a GET would have). Dart then put the content-length line in `lines`.
    // only a HEAD answer reads the lines: the others need no scan
    let len = if w.head && body.is_empty() && matches!(length_line(lines), Some(Some(_))) {
        Len::Open
    } else {
        Len::Exact(body.len())
    };
    render_head(buf, status, lines, b"", date, w, len);
    let no_body = status < 200 || status == 204 || status == 304;
    if !no_body && !w.head {
        buf.extend_from_slice(body);
    }
}

/// One part of a streamed body, chunk framed when `chunked`.
fn frame_part(buf: &mut Vec<u8>, part: &[u8], chunked: bool) {
    if part.is_empty() {
        return;
    }
    if chunked {
        let _ = write!(buf, "{:x}\r\n", part.len());
    }
    buf.extend_from_slice(part);
    if chunked {
        buf.extend_from_slice(b"\r\n");
    }
}

/// Moves `data` to Dart without a copy: the 24 byte body of an external
/// record (address, token, length). `dox_free_body(token)` frees it.
fn external(data: Vec<u8>) -> [u8; 24] {
    let len = data.len() as u64;
    let boxed = Box::new(data);
    let addr = boxed.as_ptr() as u64;
    let token = Box::into_raw(boxed) as u64;
    let mut out = [0u8; 24];
    out[..8].copy_from_slice(&addr.to_le_bytes());
    out[8..16].copy_from_slice(&token.to_le_bytes());
    out[16..].copy_from_slice(&len.to_le_bytes());
    out
}

/// Hash of the ids that Dart picks (stream and WebSocket ids): they count
/// up, and no client chooses them, so no SipHash (HashDoS) is needed. A
/// lookup runs for each WebSocket message. The multiply spreads the counter
/// over the high bits, which the table uses.
#[derive(Default, Clone, Copy)]
struct IdHash;

impl std::hash::BuildHasher for IdHash {
    type Hasher = IdHasher;
    fn build_hasher(&self) -> IdHasher {
        IdHasher(0)
    }
}

#[derive(Default)]
struct IdHasher(u64);

impl std::hash::Hasher for IdHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.write_u64(u64::from(b));
        }
    }
    fn write_u64(&mut self, n: u64) {
        self.0 = (self.0.rotate_left(5) ^ n).wrapping_mul(0x517c_c1b7_2722_0a95);
    }
}

/// The size of a record whose body was read apart from its head (see
/// [put_body]).
fn body_size(rec: usize, body: usize) -> usize {
    rec + if body >= EXTERNAL_MIN { 24 } else { body }
}

/// Writes a record whose body was read apart: `rec` (head, method,
/// target, headers) with the id and the body. A big body goes to Dart
/// without a copy (see [external]). `out` is [body_size] bytes.
fn put_body(out: &mut [u8], rec: &[u8], body: Vec<u8>, id: u64) {
    let rl = rec.len();
    out[..rl].copy_from_slice(rec);
    out[0..8].copy_from_slice(&id.to_le_bytes());
    if body.len() >= EXTERNAL_MIN {
        let flags = rd32(out, 8) as u32 | 4;
        out[8..12].copy_from_slice(&flags.to_le_bytes());
        out[20..24].copy_from_slice(&24u32.to_le_bytes());
        out[rl..].copy_from_slice(&external(body));
    } else {
        out[20..24].copy_from_slice(&(body.len() as u32).to_le_bytes());
        out[rl..].copy_from_slice(&body);
    }
}

/// Frees the external body of a record Dart never got.
fn free_external(rec: &[u8]) {
    let flags = rd32(rec, 8);
    if flags & 4 != 0 {
        let at = REQ_HEAD + rd16(rec, 12) as usize + rd16(rec, 14) as usize + rd32(rec, 16);
        let token = u64::from_le_bytes(rec[at + 8..at + 16].try_into().unwrap());
        drop(unsafe { Box::from_raw(token as *mut Vec<u8>) });
    }
}

/// The length of the record at the start of `b`.
fn record_len(b: &[u8]) -> usize {
    REQ_HEAD + rd16(b, 12) as usize + rd16(b, 14) as usize + rd32(b, 16) + rd32(b, 20)
}

/// Writes a record head (no method, target, headers or body).
#[allow(clippy::too_many_arguments)]
pub(crate) fn write_head(
    b: &mut [u8],
    id: u64,
    flags: u32,
    mlen: usize,
    tlen: usize,
    hlen: usize,
    blen: usize,
    port: [u8; 2],
    ip: &[u8],
) {
    b[0..8].copy_from_slice(&id.to_le_bytes());
    b[8..12].copy_from_slice(&flags.to_le_bytes());
    b[12..14].copy_from_slice(&(mlen as u16).to_le_bytes());
    b[14..16].copy_from_slice(&(tlen as u16).to_le_bytes());
    b[16..20].copy_from_slice(&(hlen as u32).to_le_bytes());
    b[20..24].copy_from_slice(&(blen as u32).to_le_bytes());
    b[24..26].copy_from_slice(&port);
    b[26..28].copy_from_slice(&[0, 0]);
    b[28..44].copy_from_slice(ip);
}

/// Messages for Dart that are not requests (WebSocket and stream), in
/// record format. They go to Dart at the end of the next `dox_run`.
#[derive(Default)]
struct Msgs {
    buf: Vec<u8>,
    /// client message bytes given to Dart and not acknowledged yet
    ws_unacked: usize,
}

impl Msgs {
    fn push(&mut self, id: u64, kind: u32, code: u16, data: &[u8]) {
        let ext = data.len() >= EXTERNAL_MIN;
        let body: &[u8] = if ext { &external(data.to_vec()) } else { data };
        let at = self.buf.len();
        self.buf.resize(at + REQ_HEAD, 0);
        let flags = (kind << 8) | (u32::from(ext) << 2);
        write_head(
            &mut self.buf[at..],
            id,
            flags,
            0,
            0,
            0,
            body.len(),
            code.to_le_bytes(),
            &[0; 16],
        );
        self.buf.extend_from_slice(body);
    }

    /// Like [Msgs::push], but takes the bytes: a body part of
    /// [PART_EXTERNAL_MIN] or more goes to Dart as native memory, with no
    /// copy, so it takes 24 bytes of `inb` and not its length. Else many
    /// parts of big streamed bodies filled `inb` and went to Dart a few per
    /// call.
    fn push_owned(&mut self, id: u64, kind: u32, code: u16, data: Vec<u8>) {
        if data.len() < PART_EXTERNAL_MIN {
            return self.push(id, kind, code, &data);
        }
        let body = external(data);
        let at = self.buf.len();
        self.buf.resize(at + REQ_HEAD, 0);
        write_head(
            &mut self.buf[at..],
            id,
            (kind << 8) | 4,
            0,
            0,
            0,
            body.len(),
            code.to_le_bytes(),
            &[0; 16],
        );
        self.buf.extend_from_slice(&body);
    }

    /// A WebSocket message or close for Dart.
    fn ws(&mut self, id: u64, kind: u32, code: u16, data: &[u8]) {
        if kind != WS_CLOSED {
            self.ws_unacked += data.len();
        }
        self.push(id, kind, code, data);
    }

    /// Bytes (or the end) of a detached socket for Dart. Not counted in
    /// `ws_unacked`: each socket has its own hold (see DETACH_HOLD).
    fn raw(&mut self, id: u64, kind: u32, data: &[u8]) {
        self.push(id, kind, 0, data);
    }
}

impl Drop for Msgs {
    fn drop(&mut self) {
        let mut p = 0;
        while p + REQ_HEAD <= self.buf.len() {
            free_external(&self.buf[p..]);
            p += record_len(&self.buf[p..]);
        }
    }
}

/// Reads from the socket, writes to the write buffer: the codec never
/// waits on a write, Rust writes the buffer itself.
struct WsIo<'a> {
    sock: &'a TcpStream,
    tls: &'a mut Option<Box<Tls>>,
    out: &'a mut Vec<u8>,
    /// bytes it may still read in this turn
    left: usize,
    /// the peer hung up: read on to the end
    hup: bool,
    /// a short read emptied the socket, see `read`
    drained: bool,
}

impl Read for WsIo<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.left == 0 {
            // the share of this turn is used up: the caller queues the
            // socket again
            return Err(ErrorKind::WouldBlock.into());
        }
        if self.drained {
            return Err(ErrorKind::WouldBlock.into());
        }
        let max = buf.len().min(self.left);
        let mut sock = self.sock;
        let k = match self.tls {
            None => sock.read(&mut buf[..max])?,
            Some(t) => tls::read(t, &mut sock, &mut buf[..max])?,
        };
        // a short read: the socket is empty now. New bytes give a new edge,
        // so no extra read that ends in WouldBlock (like `Conn::read`). Not
        // on TLS: rustls may have read only a part of it. Not on Windows:
        // mio there asks for new events only after a WouldBlock.
        if k > 0 && k < max && !self.hup && self.tls.is_none() && !cfg!(windows) {
            self.drained = true;
        }
        self.left -= k;
        Ok(k)
    }
}

impl Write for WsIo<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.out.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A message from Dart that waits for room in the write buffer.
enum Out {
    Text(Vec<u8>),
    Binary(Vec<u8>),
    Ping,
    /// no code: an empty close frame
    Close(Option<u16>, Vec<u8>),
}

impl Out {
    fn len(&self) -> usize {
        match self {
            Out::Text(b) | Out::Binary(b) | Out::Close(_, b) => b.len(),
            Out::Ping => 0,
        }
    }
}

fn close_out(code: CloseCode) -> Out {
    Out::Close(Some(u16::from(code)), Vec::new())
}

impl Ws {
    fn new(id: u64, max: usize, now: Instant) -> Self {
        Ws {
            codec: Codec::new(&[], max),
            id,
            max,
            queue: VecDeque::new(),
            bytes: 0,
            cap: max.saturating_mul(4).max(MIN_QUEUE),
            live: false,
            code: None,
            told: false,
            closing: None,
            paused: false,
            ping: None,
            heard: now,
            pinged: None,
            raw: false,
            held: false,
        }
    }

    /// A detached socket: see [Ws::raw].
    fn raw(id: u64, now: Instant) -> Self {
        let mut ws = Ws::new(id, 0, now);
        ws.raw = true;
        // Dart's writes wait in its own window, not in a capped queue
        ws.cap = usize::MAX;
        ws
    }

    /// Queues Dart's close with `code` (eg. 1001 on a shutdown).
    fn close(&mut self, code: CloseCode) {
        if self.closing.is_none() && !self.told {
            self.queue.push_back(close_out(code));
        }
    }
}

impl Conn {
    fn new(sock: TcpStream, peer: [u8; 18], now: Instant) -> Self {
        Conn {
            sock,
            tls: None,
            peer,
            // made by the first read: an idle connection holds no buffer
            rbuf: Vec::new(),
            rpos: 0,
            rlen: 0,
            wbuf: Vec::new(),
            wpos: 0,
            ready: 0,
            written: 0,
            marks: VecDeque::new(),
            slots: VecDeque::new(),
            body: None,
            ws: None,
            h2: None,
            sniff: false,
            queued: false,
            last_read: None,
            dirty: false,
            closing: false,
            upgrading: false,
            paused: false,
            switch: false,
            shut: false,
            eof: false,
            hup: false,
            linger: None,
            since: now,
            timer: None,
            stuck: None,
            held: filepool::Count::default(),
            low: false,
            file_read: 0,
            turn: 0,
            turn_read: 0,
            again: 0,
        }
    }

    fn pending(&self) -> usize {
        self.wbuf.len() - self.wpos
    }

    /// The index of the slot of request `seq`, or None. The seqs of a
    /// connection go up, but can have gaps: one counter serves all
    /// connections, and each takes a run of them per turn. With no gap,
    /// `seq - first` is the index (the usual case: one lookup, as before).
    /// Else the slot is before it, found by a binary search.
    fn slot(&self, seq: u32) -> Option<usize> {
        let first = self.slots.front()?.seq;
        let off = seq.wrapping_sub(first);
        if self.slots.get(off as usize).is_some_and(|s| s.seq == seq) {
            return Some(off as usize);
        }
        self.slots
            .binary_search_by_key(&off, |s| s.seq.wrapping_sub(first))
            .ok()
    }

    /// TLS after the handshake, with no partial request: an end of the
    /// server gets `close_notify`, so the client sees a clean end.
    fn clean_tls_close(&self) -> bool {
        self.tls.as_ref().is_some_and(|t| !t.conn.is_handshaking())
            && self.rpos == self.rlen
            && self.body.is_none()
            && !self.shut
    }

    /// Bytes that went to the socket so far: plain bytes, or TLS bytes.
    /// It grows with each socket write, so the timers see progress. Only
    /// for "did it grow", not for the stream marks (see `written`).
    fn progress(&self) -> u64 {
        self.written + self.tls.as_ref().map_or(0, |t| t.sent)
    }

    /// true while bytes wait for the socket: answer bytes, or TLS records
    /// of rustls alone (eg. the handshake)
    fn unsent(&self) -> bool {
        self.pending() > 0 || self.tls.as_ref().is_some_and(|t| t.conn.wants_write())
    }

    fn live_ws(&self) -> bool {
        self.ws.as_ref().is_some_and(|w| w.live)
    }

    /// true while a request waits for its answer (or its answer is not
    /// all sent, on HTTP/2)
    fn busy(&self) -> bool {
        !self.slots.is_empty() || self.h2.as_ref().is_some_and(|h| h.open() > 0)
    }

    /// true when the answer of slot `i` is the last one of a closing
    /// connection. A body that is still read belongs to a next request
    /// (more may follow), but a streamed body belongs to the last slot.
    ///
    /// Also true when the body of slot `i` still waits for its `100
    /// Continue`: the client may not send it at all, so the connection can
    /// not know where the next request starts (as Go's net/http).
    fn last_answer(&self, i: usize) -> bool {
        let no_go = self
            .body
            .as_ref()
            .is_some_and(|b| b.cont && b.id.is_some_and(|id| self.slot(id as u32) == Some(i)));
        no_go
            || (self.closing
                && i + 1 == self.slots.len()
                && self.body.as_ref().is_none_or(|b| b.id.is_some()))
    }

    /// true when a streamed body is open and has window room. It reads on
    /// even when the answers are over [MAX_PENDING]: a handler may write
    /// first, and the client reads only after its upload. The window keeps
    /// the memory bounded, and no next request is parsed (`can_parse`).
    fn reads_body(&self) -> bool {
        self.body
            .as_ref()
            .is_some_and(|b| b.id.is_some() && !b.full())
    }

    /// true for HTTP/1.1 with no open request, when it may read one
    fn idle(&self) -> bool {
        self.slots.is_empty()
            && self.body.is_none()
            && self.ws.is_none()
            && self.h2.is_none()
            && self.linger.is_none()
            && !self.closing
            && self.can_parse()
    }

    /// true when it may read and parse more requests now
    fn can_parse(&self) -> bool {
        self.slots.len() < MAX_INFLIGHT
            && !self.upgrading
            && self.pending() < MAX_PENDING
            && !self.body.as_ref().is_some_and(|b| b.full())
    }

    /// Reads what the socket has. False on a socket error.
    fn read(&mut self) -> bool {
        if let Some(t) = self.tls.as_mut() {
            t.left = WS_READ; // see `Tls::left`
        }
        loop {
            if self.rpos == self.rlen {
                self.rpos = 0;
                self.rlen = 0;
                if self.rbuf.len() > 4 * READ_ROOM {
                    self.rbuf = vec![0; READ_ROOM]; // do not keep a big buffer
                }
            }
            if self.rbuf.len() - self.rlen < READ_ROOM {
                if self.rpos > 0 {
                    self.rbuf.copy_within(self.rpos..self.rlen, 0);
                    self.rlen -= self.rpos;
                    self.rpos = 0;
                }
                if self.rbuf.len() - self.rlen < READ_ROOM {
                    if self.rlen > MAX_HEAD + READ_ROOM {
                        // many pipelined requests: parse first, then read on
                        self.paused = true;
                        return true;
                    }
                    let size = (self.rbuf.len() * 2).max(self.rlen + READ_ROOM);
                    self.rbuf.resize(size, 0);
                }
            }
            let got = match self.tls.as_mut() {
                None => (&self.sock).read(&mut self.rbuf[self.rlen..]),
                Some(t) => tls::read(t, &mut &self.sock, &mut self.rbuf[self.rlen..]),
            };
            match got {
                Ok(0) => {
                    self.eof = true;
                    return true;
                }
                Ok(k) => {
                    self.rlen += k;
                    // a short read: the socket is empty now. New bytes give
                    // a new edge, so no extra read that ends in WouldBlock.
                    // Not on TLS: rustls may have read only a part of it.
                    // Not on Windows: mio there asks for new events only
                    // after a WouldBlock, so the socket would hang.
                    if self.rlen < self.rbuf.len()
                        && !self.hup
                        && self.tls.is_none()
                        && !cfg!(windows)
                    {
                        return true;
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return true,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => return false,
            }
        }
    }

    /// Before a read. When no bytes wait, the read goes into `scratch`, the
    /// one read buffer of the core, not a buffer per connection: an idle
    /// keep-alive connection then holds no read buffer. True when lent.
    fn lend(&mut self, scratch: &mut Vec<u8>) -> bool {
        if self.rpos < self.rlen {
            return false;
        }
        self.rpos = 0;
        self.rlen = 0;
        self.rbuf = std::mem::take(scratch);
        true
    }

    /// After the parse. Gives `scratch` back to the core. Only bytes not
    /// parsed yet (a part of a request) are copied to a buffer of the
    /// connection's own, so a whole request is never copied here. A buffer
    /// of its own with nothing left in it is freed.
    fn give_back(&mut self, scratch: &mut Vec<u8>, lent: bool) {
        if self.rpos == self.rlen {
            self.rpos = 0;
            self.rlen = 0;
            let buf = std::mem::take(&mut self.rbuf);
            if lent {
                *scratch = buf;
            }
        } else if lent {
            let buf = std::mem::take(&mut self.rbuf);
            self.rbuf = buf[self.rpos..self.rlen].to_vec();
            self.rlen -= self.rpos;
            self.rpos = 0;
            *scratch = buf;
        }
    }

    /// Writes `wbuf`. False on a socket error.
    fn flush(&mut self) -> bool {
        if let Some(t) = self.tls.as_mut() {
            let Some(k) = tls::write(t, &mut &self.sock, &self.wbuf[self.wpos..]) else {
                return false;
            };
            self.wpos += k;
            self.written += k as u64;
        }
        while self.tls.is_none() && self.wpos < self.wbuf.len() {
            match (&self.sock).write(&self.wbuf[self.wpos..]) {
                Ok(0) => return false,
                Ok(k) => {
                    self.wpos += k;
                    self.written += k as u64;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => return false,
            }
        }
        if self.wpos == self.wbuf.len() {
            self.wpos = 0;
            if self.wbuf.capacity() > KEEP_WBUF {
                self.wbuf = Vec::new(); // do not keep a big buffer forever
            } else {
                self.wbuf.clear();
            }
        } else if self.wpos > BIG_BUF && self.wpos * 2 > self.wbuf.len() {
            self.wbuf.drain(..self.wpos);
            self.wpos = 0;
        }
        true
    }

    /// True when the connection can close now.
    fn finished(&self) -> bool {
        self.pending() == 0
            && !self.live_ws()
            && self.eof
            && !self.busy()
            && self.body.is_none()
            && !self.queued
    }

    /// Adds bytes of the answer of slot `i`. `body` of them are bytes of
    /// a streamed body (told to Dart once written).
    fn put(&mut self, i: usize, data: &[u8], body: u64) {
        if i == 0 {
            self.wbuf.extend_from_slice(data);
            self.mark(body);
        } else {
            let s = &mut self.slots[i];
            s.out.extend_from_slice(data);
            s.unsent += body;
        }
    }

    /// The last `n` bytes of `wbuf` are stream bytes of the front slot.
    fn mark(&mut self, n: u64) {
        if n > 0
            && let Some((sid, _)) = self.slots.front().and_then(|s| s.stream)
        {
            let end = self.written + self.pending() as u64;
            self.marks.push_back((end, sid, n));
        }
    }

    /// HTTP/1.1: a file answer is in front and has bytes due.
    fn file_due(&self) -> bool {
        self.h2.is_none()
            && self
                .slots
                .front()
                .is_some_and(|s| s.file.as_ref().is_some_and(|f| !f.waits))
    }

    /// HTTP/1.1: reads the next part of the file answer in front into
    /// `wbuf`, only when `wbuf` is all written. So a connection holds at
    /// most [FILE_CHUNK] file bytes. At the end of the file the slot is
    /// done and the answers after it move up. A file that ends early cuts
    /// the connection after the bytes read, like a streamed body that
    /// failed: the client sees the body is not whole.
    fn fill_file(&mut self, msgs: &mut Msgs) {
        if self.pending() > 0 || self.h2.is_some() {
            return;
        }
        let Some(s) = self.slots.front_mut() else {
            return;
        };
        let Some(f) = s.file.as_mut() else {
            return;
        };
        if !s.out.is_empty() {
            // its head waits in the slot: `pump` moves it first
            return self.pump();
        }
        let most = if filepool::full() {
            filepool::SMALL
        } else {
            FILE_CHUNK
        };
        let k = f.left.min(most as u64) as usize;
        let whole = match f.take(&mut self.wbuf, k, usize::MAX) {
            Took::Wait => return,
            Took::Some(n) => {
                self.file_read += n as u64;
                true
            }
            Took::Fail => false,
        };
        if whole && f.left > 0 {
            return;
        }
        msgs.push(
            f.sid,
            STREAM_GONE,
            if whole { FILE_SENT } else { FILE_FAILED },
            b"",
        );
        s.file = None;
        s.done = true;
        s.close |= !whole;
        self.pump();
    }

    /// Moves the answers that are next in order to `wbuf`.
    fn pump(&mut self) {
        while let Some(front) = self.slots.front_mut() {
            if !front.out.is_empty() {
                let out = std::mem::take(&mut front.out);
                let n = std::mem::take(&mut front.unsent);
                if self.pending() == 0 {
                    self.wbuf = out;
                    self.wpos = 0;
                } else {
                    self.wbuf.extend_from_slice(&out);
                }
                self.mark(n);
            }
            let Some(front) = self.slots.front() else {
                break;
            };
            if !front.done {
                break;
            }
            let s = self.slots.pop_front().unwrap();
            if s.close {
                self.shut = true;
                break;
            }
            if s.upgrade {
                self.switch = true;
                break;
            }
        }
        // the slots that were in `wbuf` are gone, or moved to it: count again
        self.ready = 0;
        if self.slots.is_empty() {
            self.upgrading = false;
            if self.closing && self.body.is_none() && self.ws.is_none() {
                self.shut = true;
            }
        }
    }

    /// HTTP/2 is on and this is the start of the connection: the client
    /// preface makes it HTTP/2, anything else HTTP/1.1. True while the
    /// bytes so far match the preface but are fewer: wait for more.
    fn sniff(&mut self, idx: usize, lim: &Limits) -> bool {
        let data = &self.rbuf[self.rpos..self.rlen];
        let k = data.len().min(PREFACE.len());
        if data[..k] != PREFACE[..k] {
            self.sniff = false;
            if self.tls.is_some() {
                // ALPN said h2, but this is no HTTP/2 preface: close
                self.rpos = self.rlen;
                self.closing = true;
                self.shut = true;
                return true;
            }
            return false;
        }
        if k < PREFACE.len() {
            if self.eof {
                self.rpos = self.rlen; // closed in the middle of it
            }
            return true;
        }
        self.sniff = false;
        self.rpos += PREFACE.len();
        let max = (lim.body, lim.multipart);
        let mut h2 = H2::new(
            idx,
            self.peer,
            lim.max_streams,
            max,
            (lim.reset_burst, lim.reset_rate),
            &mut self.wbuf,
        );
        h2.stream_big = lim.stream;
        self.h2 = Some(h2);
        false
    }

    /// Answers a bad request from Rust and closes after it.
    fn fail(&mut self, status: u16, date: &[u8]) {
        self.body = None;
        let mut out = Vec::new();
        let w = Way {
            http10: false,
            head: false,
            close: true,
            said: false,
        };
        render(&mut out, status, b"", b"", date, w);
        self.slots.push_back(Slot {
            // after the last seq, so the seqs stay in order for `slot`
            // (also across a wrap). The connection closes: no request
            // gets this seq on it.
            seq: self.slots.back().map_or(0, |s| s.seq.wrapping_add(1)),
            out,
            done: true,
            answered: true,
            close: true,
            ..Slot::default()
        });
        self.closing = true;
        self.pump();
    }

    /// Takes the body bytes of the read buffer.
    fn feed(&mut self) -> Feed {
        let Some(b) = self.body.as_mut() else {
            return Feed::More;
        };
        b.feed(&self.rbuf[..self.rlen], &mut self.rpos)
    }

    /// Parses the complete requests of the read buffer into `inb` from
    /// `*n`. Err(size): the next record needs `size` bytes, more than the
    /// room left.
    #[allow(clippy::too_many_arguments)]
    fn parse(
        &mut self,
        idx: usize,
        inb: &mut [u8],
        n: &mut usize,
        seq: &mut u32,
        lim: &Limits,
        date: &[u8],
        now: Instant,
        msgs: &mut Msgs,
    ) -> Result<(), usize> {
        // TLS: the handshake picks the protocol (ALPN), not the first bytes
        if let Some(h2) = self.tls.as_mut().and_then(|t| t.pick()) {
            self.sniff = h2;
        }
        if self.sniff && self.sniff(idx, lim) {
            return Ok(());
        }
        if let Some(h2) = self.h2.as_mut() {
            loop {
                if let Some((mut rec, mut body)) = h2.held.take() {
                    let mut dropped = false;
                    if h2.take_whole(
                        &mut rec,
                        &self.rbuf[..self.rlen],
                        &mut self.rpos,
                        &mut self.wbuf,
                        seq,
                        date,
                        now,
                        &mut dropped,
                    ) {
                        body = h2.held.take().unwrap().1;
                    } else if dropped {
                        continue;
                    }
                    let size = body_size(rec.len(), body.len());
                    if inb.len() - *n < size {
                        h2.held = Some((rec, body));
                        return Err(size);
                    }
                    let id = u64::from_le_bytes(rec[..8].try_into().unwrap());
                    put_body(&mut inb[*n..*n + size], &rec, body, id);
                    *n += size;
                    self.since = now;
                }
                if self.wbuf.len() - self.wpos >= MAX_PENDING {
                    self.paused = true; // read on once the answers went out
                    break;
                }
                if !h2.step(
                    &self.rbuf[..self.rlen],
                    &mut self.rpos,
                    &mut self.wbuf,
                    seq,
                    date,
                    now,
                ) {
                    break;
                }
            }
            // the client closed its side and all its frames are read (a
            // partial frame is left at most): a streamed body can not end
            // well any more
            if self.eof
                && h2.held.is_none()
                && crate::h2::H2::partial(&self.rbuf[self.rpos..self.rlen])
            {
                h2.cut_bodies();
            }
            return Ok(());
        }
        loop {
            if let Some(b) = self.body.as_ref() {
                if b.big && b.id.is_none() {
                    self.start_stream(idx, inb, n, seq, now)?;
                }
                let before = self.rpos;
                let fed = self.feed();
                let b = self.body.as_mut().unwrap();
                if self.rpos > before {
                    b.last = now;
                }
                if let Some(id) = b.id
                    && !b.data.is_empty()
                {
                    b.owed += b.data.len();
                    if b.data.len() < PART_EXTERNAL_MIN {
                        // copied: the buffer stays for the next reads
                        msgs.push(id, BODY_PART, 0, &b.data);
                        b.data.clear();
                    } else {
                        msgs.push_owned(id, BODY_PART, 0, std::mem::take(&mut b.data));
                    }
                }
                match fed {
                    Feed::More => {
                        if lim.stream
                            && b.id.is_none()
                            && b.chunk.is_some()
                            && b.data.len() > STREAM_MIN
                        {
                            // a chunked body got big: it streams from now on
                            b.big = true;
                            continue;
                        }
                        if b.full() {
                            self.paused = true; // read on once Dart acks
                        }
                        break;
                    }
                    Feed::Fail(status) if b.id.is_some() => {
                        self.stream_fail(status, date, msgs);
                        break;
                    }
                    Feed::Fail(status) => {
                        self.fail(status, date);
                        break;
                    }
                    Feed::Whole if b.id.is_some() => {
                        if !b.told {
                            msgs.push(b.id.unwrap(), BODY_END, 0, b"");
                        }
                        self.body = None;
                        self.pump(); // a closing connection with no answer due shuts
                    }
                    Feed::Whole => {
                        let b = self.body.as_mut().unwrap();
                        let size = body_size(b.rec.len(), b.data.len());
                        if inb.len() - *n < size {
                            return Err(size);
                        }
                        let mut b = self.body.take().unwrap();
                        let id = ((idx as u64) << 32) | u64::from(*seq);
                        let data = std::mem::take(&mut b.data);
                        put_body(&mut inb[*n..*n + size], &b.rec, data, id);
                        *n += size;
                        let mut slot = std::mem::take(&mut b.slot);
                        slot.seq = *seq;
                        *seq = seq.wrapping_add(1);
                        self.closing |= slot.close;
                        self.slots.push_back(slot);
                        self.since = now;
                    }
                }
                continue;
            }
            if self.closing || self.rpos >= self.rlen {
                break;
            }
            if !self.can_parse() {
                self.paused = true;
                break;
            }
            let id = ((idx as u64) << 32) | u64::from(*seq);
            let step = parse_one(
                &self.rbuf[self.rpos..self.rlen],
                id,
                &self.peer,
                inb,
                *n,
                lim,
                now,
            );
            match step {
                Step::More => break,
                // bytes after a request that waits for its answer: they
                // may be for a socket it detaches (eg. a TLS hello through
                // a tunnel). The 400 waits until that answer is out.
                // `upgrading` stops the parse (see `can_parse`) until the
                // slots are gone, so the connection does not spin on it
                Step::Fail(_) if !self.slots.is_empty() => {
                    self.upgrading = true;
                    self.paused = true;
                    break;
                }
                Step::Fail(status) => self.fail(status, date),
                Step::NoRoom(size) => return Err(size),
                Step::Done(used, mut slot) => {
                    self.rpos += used;
                    *n += record_len(&inb[*n..]);
                    slot.seq = *seq;
                    *seq = seq.wrapping_add(1);
                    self.closing = slot.close;
                    self.upgrading = slot.key.is_some();
                    self.slots.push_back(slot);
                    self.since = now;
                }
                Step::Body(used, body, go_on) => {
                    self.rpos += used;
                    self.body = Some(body);
                    if go_on && self.body.as_ref().is_some_and(|b| b.big) {
                        // a streamed body: the go waits until Dart reads
                        // it, so a 404 never makes the client upload it
                        self.body.as_mut().unwrap().cont = true;
                    } else if go_on && self.slots.is_empty() {
                        // ponytail: only when no earlier answer is due, so
                        // it never goes in the middle of one. Else the
                        // client sends the body after its own wait.
                        self.wbuf
                            .extend_from_slice(b"HTTP/1.1 100 Continue\r\n\r\n");
                    }
                }
            }
        }
        if self.eof
            && !self.closing
            && self.body.is_none()
            && self.rpos < self.rlen
            && self.slots.is_empty()
        {
            // the client closed in the middle of a request
            self.rpos = self.rlen;
        }
        if self.eof
            && self.body.as_ref().is_some_and(|b| !b.full())
            && let Some(b) = self.body.take()
        {
            // the client closed in the middle of a body (or of a chunk
            // line): it can not end. Drop it and its bytes (they are no
            // next request), so the connection closes now, not after
            // `bodyTimeout`. A streamed body fails for Dart. A full window
            // waits: the rest of the body may still be in `rbuf`.
            if let Some(id) = b.id.filter(|_| !b.told) {
                msgs.push(id, BODY_END, 1, b"");
            }
            self.rpos = self.rlen;
        }
        Ok(())
    }

    /// A big body: its record (flag bit 4, no body) goes to Dart now, and
    /// its slot waits for the answer. Err(size): no room in `inb`.
    fn start_stream(
        &mut self,
        idx: usize,
        inb: &mut [u8],
        n: &mut usize,
        seq: &mut u32,
        now: Instant,
    ) -> Result<(), usize> {
        let b = self.body.as_mut().unwrap();
        let size = b.rec.len();
        if inb.len() - *n < size {
            return Err(size);
        }
        let id = ((idx as u64) << 32) | u64::from(*seq);
        let out = &mut inb[*n..*n + size];
        out.copy_from_slice(&b.rec);
        out[0..8].copy_from_slice(&id.to_le_bytes());
        let flags = rd32(out, 8) as u32 | FLAG_STREAMED;
        out[8..12].copy_from_slice(&flags.to_le_bytes());
        *n += size;
        b.rec = Vec::new();
        b.id = Some(id);
        let mut slot = std::mem::take(&mut b.slot);
        slot.seq = *seq;
        *seq = seq.wrapping_add(1);
        self.closing |= slot.close;
        self.slots.push_back(slot);
        self.since = now;
        Ok(())
    }

    /// A streamed body failed (too big, or no bytes for the body
    /// timeout). Dart gets BODY_END 1. Its request gets `status` when Dart
    /// did not answer yet. The connection closes: the rest of the body
    /// can not be framed.
    fn stream_fail(&mut self, status: u16, date: &[u8], msgs: &mut Msgs) {
        let Some(b) = self.body.take() else {
            return;
        };
        let Some(id) = b.id else {
            return self.fail(status, date);
        };
        if !b.told {
            msgs.push(id, BODY_END, 1, b"");
        }
        self.rpos = self.rlen;
        self.closing = true;
        if let Some(i) = self.slot(id as u32) {
            let s = &mut self.slots[i];
            s.close = true;
            if !s.answered {
                // Dart's answer comes too late: it finds no request
                s.answered = true;
                s.done = true;
                let mut way = Way::of(s);
                way.close = true;
                let mut out = Vec::new();
                render(&mut out, status, b"", b"", date, way);
                self.put(i, &out, 0);
            }
        }
        // no slot: its answer is out, the connection closes now
        self.pump();
    }

    /// The answer of the request whose body streams is all done (a whole
    /// answer, the end of a streamed answer or of a file). The rest of the
    /// body is not needed: BODY_END 2, and the rest is dropped as it
    /// comes. Not at the head of the answer: a handler that flushes first
    /// and reads after must get all of the body. The connection stays
    /// usable: the body's framing is known, and the client sees the
    /// answer, not a reset in the middle of its upload.
    fn answered(&mut self, msgs: &mut Msgs) {
        if let Some(b) = self.body.as_mut()
            && let Some(id) = b.id
            && !b.told
            && self.slot(id as u32).is_none_or(|i| self.slots[i].done)
        {
            let b = self.body.as_mut().unwrap();
            b.told = true;
            b.cont = false; // answered: the go never comes
            b.data = Vec::new();
            b.owed = 0;
            msgs.push(id, BODY_END, 2, b"");
        }
    }
}

/// A length: ASCII digits only, with spaces or tabs around. Not `+5`, not
/// `5, 5`, not other white space.
pub(crate) fn parse_len(v: &[u8]) -> Option<u64> {
    let v = v.trim_ascii();
    if v.is_empty() || !v.iter().all(u8::is_ascii_digit) {
        return None;
    }
    v.iter().try_fold(0u64, |n, &d| {
        n.checked_mul(10)?.checked_add(u64::from(d - b'0'))
    })
}

/// The `date` line of an answer: none when Dart's lines hold the app's
/// own (kind bit 11, 0x800).
fn own_date(kind: u16, date: &[u8]) -> &[u8] {
    if kind & 0x800 != 0 { b"" } else { date }
}

/// True when Dart's header lines hold a `date` line.
pub(crate) fn has_date_line(lines: &[u8]) -> bool {
    lines.split(|&c| c == b'\n').any(|line| {
        line.iter()
            .position(|&c| c == b':')
            .is_some_and(|at| line[..at].trim_ascii().eq_ignore_ascii_case(b"date"))
    })
}

/// The `content-length` of Dart's header lines: None when there is none,
/// Some(None) when it is not a number.
pub(crate) fn length_line(lines: &[u8]) -> Option<Option<u64>> {
    lines.split(|&c| c == b'\n').find_map(|line| {
        let at = line.iter().position(|&c| c == b':')?;
        line[..at]
            .trim_ascii()
            .eq_ignore_ascii_case(b"content-length")
            .then(|| parse_len(&line[at + 1..]))
    })
}

fn has_token(value: &[u8], token: &str) -> bool {
    value
        .split(|&c| c == b',')
        .any(|t| t.trim_ascii().eq_ignore_ascii_case(token.as_bytes()))
}

/// Parses one request from `data` and writes its record to `inb[at..]`.
fn parse_one(
    data: &[u8],
    id: u64,
    peer: &[u8; 18],
    inb: &mut [u8],
    at: usize,
    lim: &Limits,
    now: Instant,
) -> Step {
    let mut hs = [const { MaybeUninit::<httparse::Header>::uninit() }; MAX_HEADERS];
    let mut req = httparse::Request::new(&mut []);
    let head = match req.parse_with_uninit_headers(data, &mut hs) {
        Ok(httparse::Status::Complete(h)) => h,
        Ok(httparse::Status::Partial) if data.len() > MAX_HEAD => return Step::Fail(431),
        Ok(httparse::Status::Partial) => return Step::More,
        Err(httparse::Error::TooManyHeaders) => return Step::Fail(431),
        Err(_) => return Step::Fail(400),
    };
    if head > MAX_HEAD {
        return Step::Fail(431);
    }
    let http10 = req.version == Some(0);
    // `Connection: close` anywhere wins over `keep-alive` (RFC 9112 9.3)
    let (mut close_tok, mut keep_tok) = (false, false);
    let mut clen: Option<usize> = None;
    let mut chunked = false;
    let mut hlen = 0usize;
    let mut expect = false;
    let mut form = false;
    let (mut conn_up, mut up_ws, mut v13) = (false, false, false);
    let mut key: Option<&[u8]> = None;
    // the WebSocket version and key may come only once (RFC 6455 11.3)
    let (mut n_ver, mut n_key) = (0u32, 0u32);
    for h in req.headers.iter() {
        hlen += 4 + h.name.len() + h.value.len();
        let name = h.name.as_bytes();
        // the first byte picks the few names that matter, so most
        // headers cost one compare
        match name.first().map(u8::to_ascii_lowercase) {
            Some(b'c') => {
                if name.eq_ignore_ascii_case(b"content-length") {
                    match parse_len(h.value).and_then(|v| usize::try_from(v).ok()) {
                        Some(v) if clen.is_none_or(|c| c == v) => clen = Some(v),
                        _ => return Step::Fail(400),
                    }
                } else if name.eq_ignore_ascii_case(b"connection") {
                    // once `close` is seen, `keep-alive` does not matter
                    close_tok = close_tok || has_token(h.value, "close");
                    keep_tok = keep_tok || (!close_tok && has_token(h.value, "keep-alive"));
                    conn_up = conn_up || has_token(h.value, "upgrade");
                } else if name.eq_ignore_ascii_case(b"content-type") {
                    // a file upload gets the multipart limit. The last
                    // `content-type` counts.
                    let mime = h.value.split(|&c| c == b';').next().unwrap_or(b"");
                    form = mime
                        .trim_ascii()
                        .eq_ignore_ascii_case(b"multipart/form-data");
                }
            }
            Some(b't') if name.eq_ignore_ascii_case(b"transfer-encoding") => {
                // HTTP/1.0 has no Transfer-Encoding: the framing is faulty
                // (RFC 9112 6.1). A second one would apply chunked twice.
                if http10 || chunked {
                    return Step::Fail(400);
                }
                // only chunked is known. Anything else can not be framed.
                if !h.value.trim_ascii().eq_ignore_ascii_case(b"chunked") {
                    return Step::Fail(501);
                }
                chunked = true;
            }
            Some(b'e') if name.eq_ignore_ascii_case(b"expect") => {
                expect |= h.value.trim_ascii().eq_ignore_ascii_case(b"100-continue");
            }
            Some(b'u') if name.eq_ignore_ascii_case(b"upgrade") => {
                up_ws |= has_token(h.value, "websocket")
            }
            Some(b's') if name.eq_ignore_ascii_case(b"sec-websocket-version") => {
                v13 = h.value.trim_ascii() == b"13";
                n_ver += 1;
            }
            Some(b's') if name.eq_ignore_ascii_case(b"sec-websocket-key") => {
                key = Some(h.value.trim_ascii());
                n_key += 1;
            }
            _ => {}
        }
    }
    if chunked && clen.is_some() {
        return Step::Fail(400); // two lengths: a request smuggling try
    }
    let close = close_tok || (http10 && !keep_tok);
    let method = req.method.unwrap_or("").as_bytes();
    let target = req.path.unwrap_or("").as_bytes();
    let escaped;
    let target = if target.is_ascii() {
        target
    } else {
        escaped = escape_target(target);
        &escaped[..]
    };
    let clen = clen.unwrap_or(0);
    let has_body = chunked || clen > 0;
    let upgrade = method == b"GET"
        && !http10
        && !has_body
        && conn_up
        && up_ws
        && v13
        && n_ver == 1
        && n_key == 1
        && key.is_some_and(ws_key_ok);
    let flags = u32::from(http10) | (u32::from(upgrade) << 1);
    let slot = Slot {
        close,
        head: method == b"HEAD",
        http10,
        key: if upgrade { key.map(Box::from) } else { None },
        ..Slot::default()
    };
    let max = if form { lim.multipart } else { lim.body };
    if clen > max && (expect || clen > max.saturating_add(DRAIN_MAX)) {
        // too big, and the client waits for our go before it sends the
        // body: say no at once
        return Step::Fail(413);
    }
    let whole = !chunked && data.len() >= head + clen;
    if whole && clen < EXTERNAL_MIN && clen <= max {
        // the common case: the whole request is here, write its record
        let size = REQ_HEAD + method.len() + target.len() + hlen + clen;
        if inb.len() - at < size {
            return Step::NoRoom(size);
        }
        let b = &mut inb[at..at + size];
        write_head(
            b,
            id,
            flags,
            method.len(),
            target.len(),
            hlen,
            clen,
            [peer[16], peer[17]],
            &peer[..16],
        );
        let p = write_names(&mut b[REQ_HEAD..], method, target, req.headers);
        b[REQ_HEAD + p..].copy_from_slice(&data[head..head + clen]);
        return Step::Done(head + clen, slot);
    }
    // the body comes apart: keep the record head until it is whole
    let size = REQ_HEAD + method.len() + target.len() + hlen;
    let mut rec = vec![0u8; size];
    write_head(
        &mut rec,
        0,
        flags,
        method.len(),
        target.len(),
        hlen,
        0,
        [peer[16], peer[17]],
        &peer[..16],
    );
    write_names(&mut rec[REQ_HEAD..], method, target, req.headers);
    // a big body streams: Dart routes the request before its body is read
    let big = lim.stream && !chunked && clen > STREAM_MIN && clen <= max;
    let body = BodyRead {
        rec,
        data: Vec::with_capacity(if chunked || big || clen > max {
            0
        } else {
            clen.min(MAX_RESERVE).min(max)
        }),
        left: clen,
        chunk: chunked.then_some(Chunk::Size),
        max,
        seen: 0,
        // too big from the start: no byte of it is kept
        too_big: clen > max,
        whole: false,
        last: now,
        slot,
        big,
        id: None,
        owed: 0,
        told: false,
        cont: false,
    };
    let more = data.len() < head + clen || chunked;
    Step::Body(head, Box::new(body), expect && more)
}

/// A `Sec-WebSocket-Key` is base64 of 16 bytes: 22 base64 characters,
/// then `==` (RFC 6455 4.2.1). Another key gives no upgrade.
fn ws_key_ok(k: &[u8]) -> bool {
    k.len() == 24
        && k.ends_with(b"==")
        && k[..22]
            .iter()
            .all(|&c| c.is_ascii_alphanumeric() || c == b'+' || c == b'/')
}

/// A target with raw bytes over 0x7f (eg. UTF-8 from a client that does
/// not encode): those bytes as `%XX`. Dart reads the target as ASCII, and
/// `Uri` decodes `%XX` as UTF-8.
pub(crate) fn escape_target(target: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(target.len() * 3);
    for &c in target {
        if c.is_ascii() {
            out.push(c);
        } else {
            let _ = write!(out, "%{c:02X}");
        }
    }
    out
}

/// Writes method, target and headers. Returns the bytes written.
fn write_names(b: &mut [u8], method: &[u8], target: &[u8], headers: &[httparse::Header]) -> usize {
    let mut p = 0;
    b[p..p + method.len()].copy_from_slice(method);
    p += method.len();
    b[p..p + target.len()].copy_from_slice(target);
    p += target.len();
    for h in headers {
        let (name, value) = (h.name.as_bytes(), h.value);
        b[p..p + 2].copy_from_slice(&(name.len() as u16).to_le_bytes());
        b[p + 2..p + 4].copy_from_slice(&(value.len() as u16).to_le_bytes());
        p += 4;
        for (d, s) in b[p..p + name.len()].iter_mut().zip(name) {
            *d = s.to_ascii_lowercase();
        }
        p += name.len();
        b[p..p + value.len()].copy_from_slice(value);
        p += value.len();
    }
    p
}

/// A gzip job: the answer of one request, zipped and rendered off the
/// isolate's thread.
struct Job {
    idx: usize,
    seq: u32,
    status: u16,
    lines: Vec<u8>,
    body: Vec<u8>,
    date: Vec<u8>,
    way: Way,
    /// HTTP/2: only the zipped body, the H2 code makes the frames
    h2: bool,
    /// the gzip level, 1 to 12 (kind bits 12 to 15)
    level: u8,
}

impl Job {
    /// The answer: zipped and rendered (HTTP/1.1), or only zipped (HTTP/2).
    fn run(&self, z: &mut Zippers) -> Vec<u8> {
        let zipped = z.gzip(&self.body, self.level);
        if self.h2 {
            return zipped;
        }
        let mut out = Vec::with_capacity(zipped.len() + 256);
        render(
            &mut out,
            self.status,
            &self.lines,
            &zipped,
            &self.date,
            self.way,
        );
        out
    }
}

/// A done gzip job: the rendered answer.
type Zipped = (usize, u32, Vec<u8>);

/// The spare write buffers of a core. A connection holds a write buffer
/// only while bytes wait in it: once all is written, the buffer comes back
/// here (`give`), and the next connection that writes takes it (`lend`).
/// So an idle connection holds no write buffer, like `Conn::lend` for the
/// read side, and a busy one does not grow a new buffer from empty. The
/// spares are capped at [WPOOL_BYTES]: more is freed.
#[derive(Default)]
struct WPool {
    bufs: Vec<Vec<u8>>,
    bytes: usize,
}

impl WPool {
    /// Before writes: a connection with no write buffer gets a spare one.
    fn lend(&mut self, wbuf: &mut Vec<u8>) {
        if wbuf.capacity() == 0
            && let Some(b) = self.bufs.pop()
        {
            self.bytes -= b.capacity();
            *wbuf = b;
        }
    }

    /// After the writes: an empty write buffer comes back. A buffer with
    /// bytes not written yet stays with its connection.
    fn give(&mut self, wbuf: &mut Vec<u8>, wpos: &mut usize) {
        if *wpos < wbuf.len() || wbuf.capacity() == 0 {
            return;
        }
        self.keep(std::mem::take(wbuf));
        *wpos = 0;
    }

    /// Keeps `b` as a spare, emptied, if it is not too big.
    fn keep(&mut self, mut b: Vec<u8>) {
        let n = b.capacity();
        if n == 0 || n > KEEP_WBUF || self.bytes + n > WPOOL_BYTES {
            return; // freed here
        }
        b.clear();
        self.bytes += n;
        self.bufs.push(b);
    }
}

/// All socket state of one server. Only the owner of the mutex touches it.
struct Core {
    poll: Poll,
    events: Events,
    listener: Option<TcpListener>,
    key: Key,
    /// the listener is given back (see `unbind`)
    unbound: bool,
    conns: Slab<Conn>,
    /// connections that may have bytes to read or requests to parse
    ready: VecDeque<usize>,
    /// the listener may have connections to accept
    accept: bool,
    /// accept again at this time (after an accept error)
    accept_at: Option<Instant>,
    seq: u32,
    limits: Limits,
    /// (second, `date: ...\r\n`)
    date: (u64, Vec<u8>),
    now: Instant,
    /// (time, connection): one live entry per connection, see `Conn::timer`
    timers: BinaryHeap<Reverse<(Instant, usize)>>,
    msgs: Msgs,
    /// open streamed bodies: stream id to (connection, request seq)
    streams: HashMap<u64, (usize, u32), IdHash>,
    /// WebSockets: ws id to connection
    wss: HashMap<u64, usize, IdHash>,
    /// WebSockets that stopped reading until Dart acknowledges
    ws_paused: Vec<usize>,
    /// the read buffer of detached sockets (one at a time)
    raw_buf: Vec<u8>,
    /// a graceful shutdown runs
    draining: bool,
    /// Dart got the "all closed" byte
    done_sent: bool,
    /// the server stops: no lingering close
    stopped: bool,
    waker: Arc<Waker>,
    zip: Option<mpsc::Sender<Job>>,
    zipped: Arc<Mutex<Vec<Zipped>>>,
    files: Arc<filepool::Home>,
    /// gzips here when the helper thread could not start
    zippers: Option<Zippers>,
    /// the read buffer lent to each connection in turn (see `Conn::lend`).
    /// The loop runs one connection at a time, so one is enough.
    scratch: Vec<u8>,
    /// the spare write buffers (see [WPool])
    wpool: WPool,
    /// lists reused per call
    dead: Vec<usize>,
    touched: Vec<usize>,
    /// HTTPS: the certificate for new connections (see tls.rs)
    certs: Option<Arc<Certs>>,
    /// connections with file bytes due that used up their [FILE_TURN]:
    /// served again in the next `run`. No writable event would come: their
    /// write buffer is empty.
    /// With the `turn` that added it: another connection that got the
    /// index meanwhile has another one, so a stale entry does nothing.
    again: Vec<(usize, u64)>,
    /// signing handshake steps in this `run` (see [HANDSHAKES_PER_CALL])
    handshakes: usize,
    /// counts the `run` calls (see [FILE_TURN])
    turn: u64,
    /// messages had no room in the last `fill`: the next one carries only
    /// messages (see there)
    msgs_left: bool,
}

impl Core {
    fn new(listener: std::net::TcpListener, key: Key, limits: Limits) -> std::io::Result<Self> {
        let poll = Poll::new()?;
        let waker = Arc::new(Waker::new(poll.registry(), WAKER)?);
        // finds a client whose host is gone (no FIN, eg. a phone that lost
        // its network): the OS probes an idle connection, and an answer
        // that never comes ends it with an error. A live client's OS always
        // answers. Set once here: accepted sockets inherit it (see
        // `accept_all`). An error only means no keep-alive.
        let _ = socket2::SockRef::from(&listener).set_tcp_keepalive(&keepalive());
        let mut listener = TcpListener::from_std(listener);
        poll.registry()
            .register(&mut listener, LISTENER, Interest::READABLE)?;
        Ok(Core {
            poll,
            events: Events::with_capacity(1024),
            listener: Some(listener),
            key,
            unbound: false,
            conns: Slab::with_capacity(1024),
            ready: VecDeque::new(),
            accept: true,
            accept_at: None,
            seq: 0,
            limits,
            date: (0, Vec::new()),
            now: Instant::now(),
            timers: BinaryHeap::new(),
            msgs: Msgs::default(),
            streams: HashMap::default(),
            wss: HashMap::default(),
            ws_paused: Vec::new(),
            raw_buf: Vec::new(),
            draining: false,
            done_sent: false,
            stopped: false,
            files: Arc::new(filepool::Home {
                done: Mutex::default(),
                waker: waker.clone(),
            }),
            waker,
            zip: None,
            zipped: Arc::new(Mutex::new(Vec::new())),
            zippers: None,
            scratch: Vec::new(),
            wpool: WPool::default(),
            dead: Vec::new(),
            touched: Vec::new(),
            certs: None,
            again: Vec::new(),
            handshakes: 0,
            turn: 0,
            msgs_left: false,
        })
    }

    fn update_clock(&mut self) {
        self.now = Instant::now();
        let now = SystemTime::now();
        let sec = now.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
        if sec != self.date.0 || self.date.1.is_empty() {
            self.date = (
                sec,
                format!("date: {}\r\n", httpdate::fmt_http_date(now)).into_bytes(),
            );
        }
    }

    /// Gives the listening socket back: no new connections.
    fn close_listener(&mut self) {
        if let Some(mut l) = self.listener.take() {
            let _ = self.poll.registry().deregister(&mut l);
        }
        self.accept = false;
        self.accept_at = None;
        if !self.unbound {
            self.unbound = true;
            unbind(self.key);
        }
    }

    fn queue(&mut self, idx: usize) {
        if let Some(c) = self.conns.get_mut(idx)
            && !c.queued
        {
            c.queued = true;
            self.ready.push_back(idx);
        }
    }

    fn touch(&mut self, idx: usize) {
        if let Some(c) = self.conns.get_mut(idx)
            && !c.dirty
        {
            c.dirty = true;
            self.touched.push(idx);
        }
    }

    /// Closes a connection now. Tells Dart about its streams and WebSocket.
    fn kill(&mut self, idx: usize) {
        let Some(mut c) = self.conns.try_remove(idx) else {
            return;
        };
        let _ = self.poll.registry().deregister(&mut c.sock);
        self.wpool.keep(std::mem::take(&mut c.wbuf));
        if let Some(b) = &c.body
            && let Some(id) = b.id.filter(|_| !b.told)
        {
            self.msgs.push(id, BODY_END, 1, b"");
        }
        for s in &c.slots {
            if let Some(f) = &s.file {
                // the file closes with the connection
                self.msgs.push(f.sid, STREAM_GONE, 0, b"");
            } else if let Some((sid, _)) = s.stream
                && self.streams.remove(&sid).is_some()
            {
                self.msgs.push(sid, STREAM_GONE, 0, b"");
            } else if !s.answered {
                let id = ((idx as u64) << 32) | u64::from(s.seq);
                self.msgs.push(id, REQUEST_GONE, 0, b"");
            }
        }
        if let Some(h2) = &mut c.h2 {
            let base = (idx as u64) << 32;
            // the body parts first, then the end of the bodies that were cut
            for (seq, kind, code, data) in h2.to_dart.drain(..) {
                self.msgs
                    .push_owned(base | u64::from(seq), kind, code, data);
            }
            for seq in h2.streaming() {
                self.msgs.push(base | u64::from(seq), BODY_END, 1, b"");
            }
            for seq in h2.unanswered() {
                let id = ((idx as u64) << 32) | u64::from(seq);
                self.msgs.push(id, REQUEST_GONE, 0, b"");
            }
            for sid in h2.streamed() {
                if self.streams.remove(&sid).is_some() {
                    self.msgs.push(sid, STREAM_GONE, 0, b"");
                }
            }
            for (sid, code) in h2.files_done.drain(..) {
                self.msgs.push(sid, STREAM_GONE, code, b"");
            }
            for sid in h2.files() {
                self.msgs.push(sid, STREAM_GONE, 0, b"");
            }
        }
        if let Some(ws) = c.ws {
            self.wss.remove(&ws.id);
            if !ws.told {
                let (code, reason) = ws.code.unwrap_or((1006, Vec::new()));
                self.msgs.ws(ws.id, WS_CLOSED, code, &reason);
            }
        }
    }

    fn kill_dead(&mut self) {
        while let Some(idx) = self.dead.pop() {
            self.kill(idx);
        }
    }

    /// Makes sure the timer of `idx` fires by its next due time.
    fn arm_timer(&mut self, idx: usize) {
        let limits = self.limits;
        let Some(c) = self.conns.get_mut(idx) else {
            return;
        };
        let at = c.due(&limits).map_or(self.now + limits.idle, |d| d.0);
        if c.timer.is_none_or(|t| at < t) {
            c.timer = Some(at);
            self.timers.push(Reverse((at, idx)));
        }
    }

    /// Runs the timers that are due.
    fn run_timers(&mut self) {
        let now = self.now;
        if self.accept_at.is_some_and(|t| t <= now) {
            self.accept_at = None;
            self.accept = true;
        }
        while let Some(&Reverse((t, idx))) = self.timers.peek() {
            if t > now {
                break;
            }
            self.timers.pop();
            let limits = self.limits;
            let Some(c) = self.conns.get_mut(idx) else {
                continue;
            };
            if c.timer != Some(t) {
                continue; // an old entry
            }
            c.timer = None;
            match c.due(&limits) {
                Some((at, what)) if at <= now => match what {
                    Due::Body => {
                        c.stream_fail(408, &self.date.1, &mut self.msgs);
                        self.service(idx);
                    }
                    // HTTP/2 idle: GOAWAY NO_ERROR, then close once it is
                    // written (the send stall covers a client that does
                    // not read)
                    Due::Head if c.h2.is_some() && !c.shut => {
                        c.h2.as_mut().unwrap().drain(&mut c.wbuf);
                        c.shut = true;
                        self.service(idx);
                    }
                    Due::H2Body => {
                        let h2 = c.h2.as_mut().unwrap();
                        h2.expire(now, limits.timeout, SEND_WAIT, &self.date.1, &mut c.wbuf);
                        self.service(idx);
                    }
                    Due::Ping => {
                        let ws = c.ws.as_mut().unwrap();
                        ws.pinged = Some(now);
                        ws.queue.push_front(Out::Ping);
                        self.service(idx);
                    }
                    Due::Pong => {
                        // The pong may wait in the socket, not read yet:
                        // timers run before reads, and Dart may have been
                        // busy for longer than the interval. Read first.
                        self.ws_read(idx);
                        if let Some(c) = self.conns.get_mut(idx)
                            && let Some((at, Due::Pong)) = c.due(&limits)
                            && at <= now
                        {
                            // like dart:io: the close code is 1001 (going away)
                            let ws = c.ws.as_mut().unwrap();
                            ws.code.get_or_insert((1001, Vec::new()));
                            self.kill(idx);
                        }
                    }
                    // TLS keep-alive idle (no partial head): close with
                    // `close_notify` first. The send stall timer bounds it.
                    Due::Head if c.clean_tls_close() => {
                        c.closing = true;
                        c.shut = true;
                        self.service(idx);
                    }
                    _ => self.kill(idx),
                },
                _ => {}
            }
            self.arm_timer(idx);
        }
    }

    /// The time of the next timer, if any.
    fn next_timer(&self) -> Option<Instant> {
        let t = self.timers.peek().map(|r| r.0.0);
        match (t, self.accept_at) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    /// Waits up to `timeout` for socket events, then handles them: writes
    /// what waits for room, queues readable connections. Returns
    /// (any event, the waker fired).
    fn wait(&mut self, timeout: Option<Duration>) -> (bool, bool) {
        if self.poll.poll(&mut self.events, timeout).is_err() {
            return (false, false); // eg. interrupted
        }
        let (mut any, mut woke) = (false, false);
        // taken out, so the loop can change the connections
        let events = std::mem::replace(&mut self.events, Events::with_capacity(0));
        for ev in events.iter() {
            any = true;
            match ev.token() {
                LISTENER => self.accept = true,
                WAKER => woke = true,
                Token(t) => {
                    let idx = t - 1;
                    let (writable, readable) = (
                        ev.is_writable(),
                        ev.is_readable() || ev.is_read_closed() || ev.is_error(),
                    );
                    let Some(c) = self.conns.get_mut(idx) else {
                        continue;
                    };
                    c.hup |= ev.is_read_closed();
                    let paused = c.paused || c.ws.as_ref().is_some_and(|w| w.paused || w.held);
                    if readable && !paused {
                        self.queue(idx);
                    } else if c.paused && c.hup && c.ws.is_none() {
                        // no read while paused (eg. an upgrade waits): the
                        // close is only seen here, see `Due::Gone`
                        self.arm_timer(idx);
                    }
                    if writable && self.conns[idx].unsent() {
                        self.service(idx);
                    }
                }
            }
        }
        self.events = events;
        self.kill_dead();
        if woke {
            // A gzip job is done. Take it now: this poll used up the event
            // of the waker, so no later poll (of Dart or of the idle
            // helper) sees it, and the answer would wait for other traffic.
            self.take_zipped();
        }
        (any, woke)
    }

    fn accept_all(&mut self) {
        self.accept = false;
        loop {
            let Some(listener) = &self.listener else {
                return;
            };
            if self.limits.conns > 0 && self.conns.len() >= self.limits.conns {
                // at the limit: try again soon, like after an accept error
                self.accept_at = Some(self.now + ACCEPT_RETRY);
                return;
            }
            match listener.accept() {
                Ok((mut sock, addr)) => {
                    let tls = match &self.certs {
                        None => None,
                        Some(certs) => match certs.accept() {
                            Some(t) => Some(t),
                            None => continue, // no TLS state: drop it
                        },
                    };
                    let _ = sock.set_nodelay(true);
                    // Linux copies the keep-alive of the listener (see
                    // `Core::new`) to the accepted socket. macOS copies
                    // all but the idle time. Others (eg. Windows) get all
                    // of it here. Tested in `accepted_sockets_have_keepalive`.
                    #[cfg(target_os = "macos")]
                    let _ = socket2::SockRef::from(&sock)
                        .set_tcp_keepalive(&socket2::TcpKeepalive::new().with_time(KEEPALIVE));
                    #[cfg(not(any(
                        target_os = "linux",
                        target_os = "android",
                        target_os = "macos"
                    )))]
                    let _ = socket2::SockRef::from(&sock).set_tcp_keepalive(&keepalive());
                    let entry = self.conns.vacant_entry();
                    let idx = entry.key();
                    let interest = Interest::READABLE | Interest::WRITABLE;
                    if self
                        .poll
                        .registry()
                        .register(&mut sock, Token(idx + 1), interest)
                        .is_err()
                    {
                        continue;
                    }
                    let mut conn = Conn::new(sock, peer_bytes(addr), self.now);
                    // TLS: ALPN picks HTTP/2 after the handshake (`parse`)
                    conn.sniff = self.limits.http2 && tls.is_none();
                    conn.tls = tls;
                    conn.queued = true; // the request is often there already
                    entry.insert(conn);
                    self.ready.push_back(idx);
                    self.arm_timer(idx);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => {
                    // eg. too many open files. Try again soon, do not spin.
                    self.accept_at = Some(self.now + ACCEPT_RETRY);
                    return;
                }
            }
        }
    }

    /// After a change to a connection: switches to the WebSocket, hands
    /// queued messages to it, writes, starts the lingering close or
    /// closes it, and queues it again when it can read on.
    fn service(&mut self, idx: usize) {
        let now = self.now;
        let draining = self.draining;
        let Some(c) = self.conns.get_mut(idx) else {
            return;
        };
        if c.switch {
            c.switch = false;
            let ws = c.ws.as_mut().expect("accepted");
            if ws.raw {
                // the bytes after the head are the first of the socket
                if c.rlen > c.rpos {
                    self.msgs.raw(ws.id, WS_BINARY, &c.rbuf[c.rpos..c.rlen]);
                }
                // the client closed its side before the detach
                if c.eof {
                    self.msgs.raw(ws.id, RAW_END, b"");
                }
            } else {
                ws.codec = Codec::new(&c.rbuf[c.rpos..c.rlen], ws.max);
            }
            c.rpos = 0;
            c.rlen = 0;
            c.rbuf = Vec::new();
            ws.live = true;
            ws.heard = now;
            if draining {
                ws.close(CloseCode::Away);
            }
            c.paused = false;
            c.queued = true;
            self.ready.push_back(idx);
            if ws.ping.is_some() {
                self.arm_timer(idx);
            }
        }
        let c = &mut self.conns[idx];
        let mut close_started = false;
        if c.live_ws() {
            let Conn {
                ws,
                wbuf,
                wpos,
                shut,
                marks,
                written,
                ..
            } = c;
            let ws = ws.as_mut().unwrap();
            while wbuf.len() - *wpos < WS_HOLD
                && ws.closing.is_none()
                && let Some(m) = ws.queue.pop_front()
            {
                ws.bytes = ws.bytes.saturating_sub(m.len());
                if ws.codec.done() && !matches!(m, Out::Close(..)) {
                    continue; // the peer closed: nothing more goes out
                }
                match m {
                    // a detached socket: the bytes that wait, then the close
                    Out::Close(..) if ws.raw => {
                        ws.queue.clear();
                        ws.bytes = 0;
                        // the lingering close reads (and drops) again
                        ws.held = false;
                        *shut = true;
                    }
                    Out::Binary(b) | Out::Text(b) if ws.raw => {
                        wbuf.extend_from_slice(&b);
                        let end = *written + (wbuf.len() - *wpos) as u64;
                        marks.push_back((end, ws.id, b.len() as u64));
                    }
                    Out::Close(code, reason) => {
                        ws.codec.close(wbuf, code, &reason);
                        ws.closing = Some(now);
                        ws.queue.clear();
                        ws.bytes = 0;
                        close_started = true;
                    }
                    Out::Text(b) => write_frame(wbuf, OpCode::Data(Data::Text), &b),
                    Out::Binary(b) => write_frame(wbuf, OpCode::Data(Data::Binary), &b),
                    Out::Ping => write_frame(wbuf, OpCode::Control(Control::Ping), &[]),
                }
            }
        }
        let before = c.progress();
        let written = c.written;
        let data = c.h2.as_ref().map_or(0, |h| h.data_sent);
        self.wpool.lend(&mut c.wbuf);
        // the file bytes of this connection in this `run` (see FILE_TURN)
        let file_read = |c: &Conn| c.file_read + c.h2.as_ref().map_or(0, |h| h.file_read);
        if c.turn != self.turn {
            c.turn = self.turn;
            c.turn_read = file_read(c);
        }
        // this connection's share of the call is used
        let used = |c: &Conn| file_read(c) - c.turn_read >= FILE_TURN;
        loop {
            let spent = used(c);
            if let Some(h2) = c.h2.as_mut() {
                if !spent {
                    h2.send(&mut c.wbuf, c.wpos, c.written, &mut c.marks);
                }
            } else if !spent {
                c.fill_file(&mut self.msgs);
            }
            if c.unsent() && !c.flush() {
                self.kill(idx);
                return;
            }
            // all written, and more DATA (HTTP/2) or file bytes may go now
            if c.pending() > 0 || !(c.h2.as_ref().is_some_and(|h| h.can_send()) || c.file_due()) {
                break;
            }
            if used(c) {
                // the others first: on in the next call
                if c.again == 0 {
                    c.again = self.turn;
                    self.again.push((idx, self.turn));
                }
                break;
            }
        }
        c.answered(&mut self.msgs); // its answer may be done now
        if c.held.any() || file_read(c) > c.turn_read {
            c.held.set(c.pending());
        }
        // all written: the buffer goes back to the core
        self.wpool.give(&mut c.wbuf, &mut c.wpos);
        // `moved`: any socket write, also TLS records of rustls alone (eg.
        // a KeyUpdate). Only progress for the send stall. `wrote`: answer
        // bytes, which alone count as activity (idle time, h2 ACKs out).
        let moved = c.progress() > before;
        let wrote = c.written > written;
        if let Some(h2) = c.h2.as_mut() {
            h2.stall_mark(now);
            // a request record that waits for room in `inb` goes first: a
            // body part of it (`go_big`) must never reach Dart before it.
            // The next `parse` puts it in `inb`, then this runs again.
            let keep = if h2.held.is_none() {
                0
            } else {
                h2.to_dart.len()
            };
            for (seq, kind, code, data) in h2.to_dart.drain(keep..) {
                let id = ((idx as u64) << 32) | u64::from(seq);
                self.msgs.push_owned(id, kind, code, data);
            }
            // REQUEST_GONE of a held request waits for its record too
            if h2.held.is_none() {
                for seq in h2.gone.drain(..) {
                    let id = ((idx as u64) << 32) | u64::from(seq);
                    self.msgs.push(id, REQUEST_GONE, 0, b"");
                }
            }
            for (sid, code) in h2.files_done.drain(..) {
                self.msgs.push(sid, STREAM_GONE, code, b"");
            }
            for sid in h2.gone_streams.drain(..) {
                // The entry stays: Dart's end part (kind 8) still has to
                // reach `h2.part` to free the zombie slot. `part` removes it.
                if self.streams.contains_key(&sid) {
                    self.msgs.push(sid, STREAM_GONE, 0, b"");
                }
            }
            // zombies that ran out of time: Dart knows, forget the entry
            for sid in h2.expired_streams.drain(..) {
                self.streams.remove(&sid);
            }
            c.shut |= h2.over();
            if wrote {
                h2.flushed(); // our ACKs are on their way
            }
        }
        // a write starts to wait: make sure its timer runs
        let blocked = c.h2.as_ref().is_some_and(|h| h.blocked());
        // TLS: the records of a clean close (`close_notify`) wait too
        let waits = c.pending() > 0 || (c.shut && c.unsent());
        let wait_starts = c.stuck.is_none() && (waits || blocked);
        while let Some(&(end, sid, n)) = c.marks.front() {
            if end > c.written {
                break;
            }
            c.marks.pop_front();
            self.msgs.push(sid, STREAM_SENT, 0, &n.to_le_bytes());
        }
        // the idle time (and the grace of a client that closed its side,
        // see `due`) counts from the last write. HTTP/2: PING and SETTINGS
        // ACKs do not count, only streams that open, close or send.
        let active = match c.h2.as_mut() {
            Some(h2) => std::mem::take(&mut h2.stirred) || (wrote && h2.open() > 0),
            None => wrote,
        };
        if active {
            c.since = now;
        }
        // HTTP/2: a closed window with data waiting also counts as stuck
        if !waits && !blocked {
            c.stuck = None;
        } else if c.stuck.is_none()
            // a blocked HTTP/2 window: ACKs and PINGs are no progress, only DATA is
            || if blocked {
                c.h2.as_ref().is_some_and(|h| h.data_sent > data)
            } else {
                moved
            }
        {
            c.stuck = Some(now);
        }
        if c.pending() == 0 && c.live_ws() && !c.ws.as_ref().unwrap().queue.is_empty() {
            // the next queued messages go in
            return self.service(idx);
        }
        let mut go_on = false;
        // a closing connection still reads the body of its last request
        let reads = !c.closing || c.body.is_some();
        if c.paused
            && (c.can_parse() || c.reads_body())
            && reads
            && c.linger.is_none()
            && !c.live_ws()
        {
            c.paused = false;
            go_on = true;
        }
        let pending = c.pending();
        if let Some(ws) = c.ws.as_mut()
            && ws.paused
            && pending < WS_HOLD
            && self.msgs.ws_unacked <= WS_UNACKED
        {
            // the client read what waited: read its frames again
            ws.paused = false;
            go_on = true;
        }
        let mut linger = false;
        if c.pending() == 0 && c.shut && c.linger.is_none() {
            if let Some(t) = c.tls.as_mut() {
                // once: rustls sends it only one time. Close the socket
                // only when it is out, else the client sees a cut. A client
                // that does not read gets the send stall timer.
                t.conn.send_close_notify();
                if !c.flush() {
                    self.kill(idx);
                    return;
                }
                if c.unsent() {
                    if c.stuck.is_none() {
                        c.stuck = Some(now);
                        self.arm_timer(idx);
                    }
                    return;
                }
            }
            // a detached socket lingers like HTTP: a kill with bytes of
            // the client not read would send a reset, and cut what it reads
            if self.stopped || c.ws.as_ref().is_some_and(|w| !w.raw) {
                self.kill(idx);
                return;
            }
            let _ = c.sock.shutdown(Shutdown::Write);
            // a detached socket: closed for Dart now, the linger is ours
            if let Some(ws) = c.ws.as_mut()
                && !ws.told
            {
                ws.told = true;
                self.msgs.ws(ws.id, WS_CLOSED, 1000, b"");
            }
            c.linger = Some((now, 0));
            c.paused = false;
            linger = true;
            go_on = true;
        } else if c.finished() && !go_on {
            // not when it reads on: requests that the client sent before it
            // closed can wait in the buffer (more than MAX_INFLIGHT)
            if c.clean_tls_close() {
                // the client closed its side: end ours with `close_notify`
                c.shut = true;
                return self.service(idx);
            }
            self.kill(idx);
            return;
        }
        if go_on {
            self.queue(idx);
        }
        if linger || close_started || wait_starts {
            self.arm_timer(idx);
        }
    }

    /// Reads and drops what a closing client still sends.
    fn linger_read(&mut self, idx: usize) {
        let c = &mut self.conns[idx];
        let mut buf = [0u8; 16 * 1024];
        loop {
            match (&c.sock).read(&mut buf) {
                Ok(0) => return self.kill(idx),
                Ok(k) => {
                    let (_, dropped) = c.linger.as_mut().unwrap();
                    *dropped += k;
                    if *dropped > LINGER_MAX {
                        return self.kill(idx);
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => return self.kill(idx),
            }
        }
    }

    /// Reads WebSocket frames: messages go to Dart.
    fn ws_read(&mut self, idx: usize) {
        if self.conns[idx].ws.as_ref().is_some_and(|w| w.raw) {
            return self.raw_read(idx);
        }
        let c = &mut self.conns[idx];
        let Conn {
            ws,
            sock,
            tls,
            wbuf,
            wpos,
            hup,
            ..
        } = c;
        let ws = ws.as_mut().unwrap();
        if let Some(t) = tls.as_mut() {
            t.left = WS_READ; // see `Tls::left`
        }
        let mut io = WsIo {
            sock,
            tls,
            out: wbuf,
            left: WS_READ,
            hup: *hup,
            drained: false,
        };
        let mut again = false;
        let fail = loop {
            if self.msgs.ws_unacked > WS_UNACKED {
                // Dart is behind: read on after its ack
                ws.paused = true;
                self.ws_paused.push(idx);
                break None;
            }
            if io.out.len() - *wpos > WS_OUT_MAX {
                // the client does not read (eg. the pongs of its pings):
                // read on once they are written, see `service`
                ws.paused = true;
                break None;
            }
            match ws.codec.read(&mut io) {
                Ok(Got::Text) => self.msgs.ws(ws.id, WS_TEXT, 0, ws.codec.msg()),
                Ok(Got::Binary) => self.msgs.ws(ws.id, WS_BINARY, 0, ws.codec.msg()),
                // the close of the peer (or its answer to ours), answered
                // by the codec
                Ok(Got::Close(code, reason)) => {
                    if ws.code.is_none() {
                        ws.code = Some((code, reason));
                    }
                }
                // the codec answers a ping itself
                Ok(Got::Control) => {}
                Err(Fail::WouldBlock) => {
                    // the share of this turn is used up: more may wait
                    again = io.left == 0
                        || io.tls.as_mut().is_some_and(|t| std::mem::take(&mut t.more));
                    break None;
                }
                // the close handshake is over
                Err(Fail::Closed) => break Some(None),
                Err(Fail::Size) => break Some(Some(CloseCode::Size)),
                Err(Fail::Utf8) => break Some(Some(CloseCode::Invalid)),
                Err(Fail::Protocol) => break Some(Some(CloseCode::Protocol)),
                Err(Fail::Reset | Fail::Io) => return self.kill(idx),
            }
        };
        // any bytes from the client show it is there (see `Ws::ping`)
        let ping = ws.ping.is_some();
        if io.left < WS_READ {
            ws.heard = self.now;
            ws.pinged = None;
        }
        match fail {
            None => {}
            // over: close the TCP connection once the last frame is out
            Some(None) => c.shut = true,
            // the client broke the protocol: send `code` and close
            Some(Some(code)) => {
                let ws = c.ws.as_mut().unwrap();
                ws.code = Some((u16::from(code), Vec::new()));
                ws.codec.close(&mut c.wbuf, Some(u16::from(code)), b"");
                c.shut = true;
            }
        }
        self.service(idx);
        if again {
            // read the rest in a later turn (see `fill`)
            self.queue(idx);
        }
        if ping {
            // after a pause the ping may be due earlier than the timer
            self.arm_timer(idx);
        }
    }

    /// Reads a detached socket: the bytes go to Dart as they are. The end
    /// of the client (a half close) goes to Dart too, writes still go out.
    fn raw_read(&mut self, idx: usize) {
        let c = &mut self.conns[idx];
        let Conn {
            ws,
            sock,
            tls,
            wbuf,
            hup,
            eof,
            ..
        } = c;
        let ws = ws.as_mut().unwrap();
        if *eof || ws.held {
            return;
        }
        if let Some(t) = tls.as_mut() {
            t.left = WS_READ; // see `Tls::left`
        }
        let mut io = WsIo {
            sock,
            tls,
            out: wbuf,
            left: WS_READ,
            hup: *hup,
            drained: false,
        };
        let mut buf = std::mem::take(&mut self.raw_buf);
        buf.resize(64 * 1024, 0);
        let mut again = false;
        let mut failed = false;
        loop {
            match io.read(&mut buf) {
                Ok(0) => {
                    *eof = true;
                    self.msgs.raw(ws.id, RAW_END, b"");
                    break;
                }
                Ok(k) => self.msgs.raw(ws.id, WS_BINARY, &buf[..k]),
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    // the share of this turn is used up: more may wait
                    again = io.left == 0
                        || io.tls.as_mut().is_some_and(|t| std::mem::take(&mut t.more));
                    break;
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => {
                    failed = true;
                    break;
                }
            }
        }
        self.raw_buf = buf;
        if failed {
            return self.kill(idx);
        }
        self.service(idx);
        if again {
            self.queue(idx);
        }
    }

    /// Dart holds (status 1) or takes again (status 0) the bytes of the
    /// detached socket `id`.
    fn raw_hold(&mut self, id: u64, status: u16) {
        let Some(&idx) = self.wss.get(&id) else {
            return;
        };
        // 2: close it now, drop what waits (`destroy` of Dart)
        if status == 2 {
            self.dead.push(idx);
            return;
        }
        let Some(ws) = self.conns.get_mut(idx).and_then(|c| c.ws.as_mut()) else {
            return;
        };
        ws.held = status != 0;
        if !ws.held {
            self.queue(idx);
        }
    }

    /// Writes the answers in `out` (response records).
    fn respond(&mut self, out: &[u8]) {
        let mut p = 0;
        while p + RES_HEAD <= out.len() {
            let id = u64::from_le_bytes(out[p..p + 8].try_into().unwrap());
            let status = rd16(out, p + 8);
            let kind = rd16(out, p + 10);
            let hlen = rd32(out, p + 12);
            let blen = rd32(out, p + 16);
            let h_at = p + RES_HEAD;
            if h_at + hlen + blen > out.len() {
                break; // broken record: drop the rest
            }
            let body_at = h_at + hlen;
            p = body_at + blen;
            let lines = &out[h_at..body_at];
            let body = &out[body_at..p];
            match kind & 0xff {
                0 | 1 | 6 | 12 => self.answer(id, status, kind, lines, body),
                13 => self.raw_hold(id, status),
                2..=4 => self.ws_send(id, kind, status, body),
                5 => {
                    let was = self.msgs.ws_unacked;
                    self.msgs.ws_unacked = was.saturating_sub(id as usize);
                    if was > WS_UNACKED && self.msgs.ws_unacked <= WS_UNACKED {
                        for idx in std::mem::take(&mut self.ws_paused) {
                            if let Some(ws) = self.conns.get_mut(idx).and_then(|c| c.ws.as_mut()) {
                                ws.paused = false;
                                self.queue(idx);
                            }
                        }
                    }
                }
                7 => self.part(id, body, false, true, b""),
                // the header lines are trailers
                8 => self.part(id, b"", true, status == 0, lines),
                9 => self.ws_ping(id, body),
                10 if body.len() >= 8 => {
                    let n = u64::from_le_bytes(body[..8].try_into().unwrap());
                    self.body_ack(id, n);
                }
                11 => self.file(id, status, kind, lines, body),
                _ => {}
            }
        }
        while let Some(idx) = self.touched.pop() {
            if let Some(c) = self.conns.get_mut(idx) {
                c.dirty = false;
                c.pump();
                self.service(idx);
            }
        }
        self.kill_dead();
    }

    /// An HTTP answer for a request: kind 0 (whole), 1 (WebSocket accept)
    /// or 6 (streamed).
    fn answer(&mut self, id: u64, status: u16, kind: u16, lines: &[u8], body: &[u8]) {
        let idx = (id >> 32) as usize;
        let seq = id as u32;
        let date = own_date(kind, &self.date.1);
        if let Some(c) = self.conns.get_mut(idx) {
            self.wpool.lend(&mut c.wbuf);
        }
        if let Some(c) = self.conns.get_mut(idx)
            && let Some(h2) = c.h2.as_mut()
        {
            // HTTP/2: no answer order. Kind bit 0x200 does not matter.
            let zip = kind & 0xff == 0
                && kind & 0x100 != 0
                && !body.is_empty()
                && h2.defer(seq, status, lines);
            match kind & 0xff {
                0 if zip => {}
                0 => h2.answer(seq, status, lines, body, date, &mut c.wbuf),
                6 if body.len() >= 8 => {
                    let sid = u64::from_le_bytes(body[..8].try_into().unwrap());
                    if h2.start(seq, status, lines, sid, &body[8..], date, &mut c.wbuf) {
                        self.streams.insert(sid, (idx, seq));
                    } else {
                        self.msgs.push(sid, STREAM_GONE, 0, b""); // Dart stops
                    }
                }
                // a WebSocket can not come: the request never has flag bit 1
                _ => h2.refuse(seq, &mut c.wbuf),
            }
            self.touch(idx);
            if zip {
                let job = Job {
                    idx,
                    seq,
                    status,
                    lines: Vec::new(),
                    body: body.to_vec(),
                    date: Vec::new(),
                    way: Way {
                        http10: false,
                        head: false,
                        close: false,
                        said: false,
                    },
                    h2: true,
                    level: (kind >> 12) as u8,
                };
                self.zip(job);
            } else if matches!(kind & 0xff, 1 | 12) {
                self.answer_gone(kind, body);
            }
            return;
        }
        let found = self.conns.get_mut(idx).and_then(|c| {
            let i = c.slot(seq)?;
            (!c.slots[i].answered).then_some(i)
        });
        let Some(i) = found else {
            // the client is gone (or a second answer)
            self.answer_gone(kind, body);
            return;
        };
        let c = &mut self.conns[idx];
        // the last answer of a closing connection (eg. a shutdown) says so
        let last = c.last_answer(i);
        // a detach can not take bytes that were parsed after it
        let after =
            kind & 0xff == 12 && (i + 1 < c.slots.len() || c.body.is_some() || self.draining);
        let s = &mut c.slots[i];
        s.answered = true;
        s.close |= last && s.key.is_none();
        // a 1xx is no final answer (101 comes only with kind 1): the client
        // still waits for one, so the connection closes after it
        if kind & 0x200 != 0 || (status < 200 && !matches!(kind & 0xff, 1 | 12)) {
            s.close = true;
            c.closing = true;
        }
        let mut way = Way::of(s);
        way.said = kind & 0x200 != 0;
        match kind & 0xff {
            0 if kind & 0x100 != 0 && !way.head && !body.is_empty() => {
                // gzip on the helper thread. The slot waits for it.
                let job = Job {
                    idx,
                    seq,
                    status,
                    lines: lines.to_vec(),
                    body: body.to_vec(),
                    date: date.to_vec(),
                    way,
                    h2: false,
                    level: (kind >> 12) as u8,
                };
                self.zip(job);
                return;
            }
            0 => {
                s.done = true;
                if i == c.ready {
                    // the answers in front are all in `wbuf`: this one goes
                    // after them, with no buffer of its own. Nothing may go
                    // after a closing answer.
                    render(&mut c.wbuf, status, lines, body, date, way);
                    if !s.close {
                        c.ready = i + 1;
                    }
                } else {
                    render(&mut s.out, status, lines, body, date, way);
                }
            }
            1 => {
                let (Some(key), true) = (s.key.take(), body.len() >= 16) else {
                    // Dart accepted a request that can not upgrade
                    s.done = true;
                    let mut out = Vec::new();
                    render(&mut out, 400, b"", b"", date, way);
                    c.put(i, &out, 0);
                    if body.len() >= 8 {
                        let ws = u64::from_le_bytes(body[..8].try_into().unwrap());
                        self.msgs.ws(ws, WS_CLOSED, 1006, b"");
                    }
                    self.touch(idx);
                    return;
                };
                s.done = true;
                s.upgrade = true;
                let ws_id = u64::from_le_bytes(body[..8].try_into().unwrap());
                let max = u64::from_le_bytes(body[8..16].try_into().unwrap());
                let max = max.min(u64::from(u32::MAX)) as usize;
                let accept = tungstenite::handshake::derive_accept_key(&key);
                let extra = format!(
                    "upgrade: websocket\r\nconnection: Upgrade\r\nsec-websocket-accept: {accept}\r\n"
                );
                let mut out = Vec::new();
                render_head(&mut out, 101, lines, extra.as_bytes(), date, way, Len::None);
                c.put(i, &out, 0);
                c.ws = Some(Box::new(Ws::new(ws_id, max, self.now)));
                self.wss.insert(ws_id, idx);
            }
            12 => {
                s.done = true;
                if body.len() < 8 {
                    return;
                }
                let raw_id = u64::from_le_bytes(body[..8].try_into().unwrap());
                // requests parsed after this one, or a body that still
                // comes: their bytes are gone, the socket can not have
                // them. Close the connection instead.
                if after {
                    s.close = true;
                    c.closing = true;
                    self.msgs.ws(raw_id, WS_CLOSED, 1006, b"");
                    self.touch(idx);
                    return;
                }
                s.upgrade = true;
                s.key = None;
                // the app owns the socket now: a `connection: close` or
                // HTTP/1.0 request does not close it (a shutdown does, see
                // `after`)
                s.close = false;
                c.closing = false;
                // the head says neither `close` nor `keep-alive` (see
                // `render_head`): the connection is no HTTP any more
                way.close = true;
                way.said = true;
                // status 0: no head (`writeHeaders: false`). Else the head
                // with the app's lines and no framing.
                let mut out = Vec::new();
                if status != 0 {
                    render_head(&mut out, status, lines, b"", date, way, Len::None);
                }
                c.put(i, &out, 0);
                c.upgrading = true;
                c.ws = Some(Box::new(Ws::raw(raw_id, self.now)));
                self.wss.insert(raw_id, idx);
            }
            _ => {
                if body.len() < 8 {
                    s.done = true;
                    return;
                }
                let sid = u64::from_le_bytes(body[..8].try_into().unwrap());
                let first = &body[8..];
                // Dart sends `content-length` itself when it knows it. Rust
                // counts the bytes: a wrong count closes the connection, so
                // the rest can not look like the next answer.
                // HEAD, 1xx, 204 and 304 have no body: only the head goes
                // out, the connection stays usable
                let silent = way.head || no_body(status);
                let (len, tail) = match length_line(lines) {
                    _ if silent => (Len::Open, Tail::Close),
                    Some(Some(n)) => (Len::Open, Tail::Left(n)),
                    sized => {
                        if sized.is_some() || way.http10 {
                            // a length Rust can not read, or HTTP/1.0: the
                            // end of the body is the close
                            way.close = true;
                            s.close = true;
                            (Len::Open, Tail::Close)
                        } else {
                            (Len::Chunked, Tail::Chunked)
                        }
                    }
                };
                let mut out = Vec::new();
                render_head(&mut out, status, lines, b"", date, way, len);
                if silent {
                    // no body: tell Dart to stop
                    s.done = true;
                    c.put(i, &out, 0);
                    self.msgs.push(sid, STREAM_GONE, 0, b"");
                } else {
                    s.stream = Some((sid, tail));
                    c.put(i, &out, 0);
                    self.streams.insert(sid, (idx, seq));
                    self.touch(idx);
                    self.part(sid, first, false, true, b"");
                }
            }
        }
        self.touch(idx);
    }

    /// True when request `id` waits for its answer.
    fn waits(&self, id: u64) -> bool {
        let seq = id as u32;
        let Some(c) = self.conns.get((id >> 32) as usize) else {
            return false;
        };
        if let Some(h2) = &c.h2 {
            return h2.waits(seq);
        }
        c.slot(seq).is_some_and(|i| !c.slots[i].answered)
    }

    /// A file answer (kind 11): `body` is u64 stream id, u64 start, u64
    /// length, then the path. See lib.rs.
    fn file(&mut self, id: u64, status: u16, kind: u16, lines: &[u8], body: &[u8]) {
        if body.len() < 24 {
            // a broken record: the request still gets an answer
            return self.answer(id, 500, 0, b"", b"");
        }
        let word = |at: usize| u64::from_le_bytes(body[at..at + 8].try_into().unwrap());
        let (sid, start, len) = (word(0), word(8), word(16));
        // the kind 0 bits: gzip, its level, `connection: close`
        let bits = kind & 0xfb00;
        // the body is a file of `dox_file_open`, now ours in any case
        let opened = (kind & 0x400 != 0 && body.len() == 32).then(|| {
            // SAFETY: Dart sends each pointer once, and does not free it
            unsafe { Box::from_raw(word(24) as *mut Opened) }
        });
        if !self.waits(id) {
            // the client is gone. The answer still goes to `answer`: on
            // HTTP/2 it frees the slot of a request the client reset.
            self.answer(id, 0, 0, b"", b"");
            self.msgs.push(sid, STREAM_GONE, 0, b"");
            return;
        }
        let by_open = opened.is_some();
        let src = match opened {
            Some(o) => Some(FileSrc::opened(*o, start, len, sid)),
            None => FileSrc::open(&body[24..], start, len, sid),
        };
        // with gzip: the whole file, as a kind 0 answer (the same bytes as
        // a buffered body)
        let zip = kind & 0x100 != 0;
        let whole = match src {
            Some(mut f) if zip && len <= ZIP_FILE_MAX => {
                let mut data = Vec::new();
                if f.data.v.len() as u64 == len {
                    data = std::mem::take(&mut f.data.v); // read with the open
                    Some(data)
                } else if by_open {
                    // Dart asks for gzip only when the open read the file:
                    // the loop must not wait for the disk
                    None
                } else {
                    f.read(&mut data, len as usize).then_some(data)
                }
            }
            Some(f) if !zip => return self.file_parts(id, status, kind, lines, f),
            _ => None,
        };
        let Some(data) = whole else {
            // not sent yet: 404 with no body, and none of Dart's lines
            // (they describe the file)
            let close = kind & 0x200 != 0;
            let lines: &[u8] = if close { b"connection: close\r\n" } else { b"" };
            self.answer(id, 404, kind & 0x200, lines, b"");
            self.msgs.push(sid, STREAM_GONE, FILE_FAILED, b"");
            return;
        };
        self.answer(id, status, bits, lines, &data);
        self.msgs.push(sid, STREAM_GONE, FILE_SENT, b"");
    }

    /// A file answer that is read a part at a time (see [FileSrc]).
    fn file_parts(&mut self, id: u64, status: u16, kind: u16, lines: &[u8], mut src: Box<FileSrc>) {
        let idx = (id >> 32) as usize;
        src.idx = idx;
        src.home = Some(self.files.clone());
        let seq = id as u32;
        let sid = src.sid;
        let len = src.left;
        let date = own_date(kind, &self.date.1);
        let c = &mut self.conns[idx]; // `waits` found it
        // the kernel takes only this much that is not on its way to the
        // client: else a client that does not read costs MBs of kernel
        // memory (the send buffer grows to 4 MB and more)
        #[cfg(target_os = "linux")]
        if !c.low {
            c.low = true;
            let _ = socket2::SockRef::from(&c.sock).set_tcp_notsent_lowat(UNSENT);
        }
        self.wpool.lend(&mut c.wbuf);
        if let Some(h2) = c.h2.as_mut() {
            // only the first answers in line keep what the open read. Else
            // a few connections that do not read hold [filepool::HELD_MAX]
            // (250 streams x 64 KiB each), and all files read small.
            if h2.waiting() >= PRELOADS {
                src.unload();
            }
            if !h2.file(seq, status, lines, src, date, &mut c.wbuf) {
                self.msgs.push(sid, STREAM_GONE, 0, b"");
            }
            self.touch(idx);
            return;
        }
        let i = c.slot(seq).expect("`waits` found it");
        if i >= PRELOADS {
            src.unload(); // as for HTTP/2 above
        }
        // as for kind 0: the last answer of a closing connection says so
        let last = c.last_answer(i);
        let s = &mut c.slots[i];
        s.answered = true;
        s.close |= last && s.key.is_none();
        if kind & 0x200 != 0 || status < 200 {
            s.close = true;
            c.closing = true;
        }
        let mut way = Way::of(s);
        way.said = kind & 0x200 != 0;
        // HEAD keeps the length (the length a GET would have), with no body
        let silent = way.head || no_body(status) || len == 0;
        let mut out = Vec::new();
        render_head(
            &mut out,
            status,
            lines,
            b"",
            date,
            way,
            Len::Exact(len as usize),
        );
        if silent {
            s.done = true;
            self.msgs.push(sid, STREAM_GONE, FILE_SENT, b"");
        } else {
            s.file = Some(src);
        }
        c.put(i, &out, 0);
        self.touch(idx);
    }

    /// An answer that has no request to go to: tell Dart its WebSocket
    /// (kind 1) or stream (kind 6) is over.
    fn answer_gone(&mut self, kind: u16, body: &[u8]) {
        match kind & 0xff {
            1 | 12 if body.len() >= 8 => {
                let ws = u64::from_le_bytes(body[..8].try_into().unwrap());
                self.msgs.ws(ws, WS_CLOSED, 1006, b"");
            }
            6 if body.len() >= 8 => {
                let sid = u64::from_le_bytes(body[..8].try_into().unwrap());
                self.msgs.push(sid, STREAM_GONE, 0, b"");
            }
            _ => {}
        }
    }

    /// Dart consumed `n` bytes of the streamed body of request `id`
    /// (BODY_ACK).
    fn body_ack(&mut self, id: u64, n: u64) {
        let idx = (id >> 32) as usize;
        let Some(c) = self.conns.get_mut(idx) else {
            return;
        };
        if let Some(h2) = c.h2.as_mut() {
            h2.ack(id as u32, n, self.now, &mut c.wbuf);
            self.touch(idx);
            return;
        }
        let Some(b) = c.body.as_mut().filter(|b| b.id == Some(id)) else {
            return;
        };
        let go = std::mem::take(&mut b.cont) && !b.told;
        if go {
            b.last = self.now; // the body timeout starts now
        }
        let full = b.full();
        b.owed -= usize::try_from(n).unwrap_or(usize::MAX).min(b.owed);
        if full && !b.full() {
            // the client waited for Dart, not Dart for it: the body
            // timeout starts again. `service` reads on.
            b.last = self.now;
            self.touch(idx);
            self.arm_timer(idx);
        }
        // Dart reads the body: the go for the client. Only when its
        // request is the only one in line and not answered, so it never
        // goes in the middle of an answer.
        let c = &mut self.conns[idx];
        if go && c.slots.len() == 1 && !c.slots[0].answered {
            c.wbuf.extend_from_slice(b"HTTP/1.1 100 Continue\r\n\r\n");
            self.touch(idx);
        }
    }

    /// A part (or the end) of the streamed body `sid`. The end may have
    /// trailers (HTTP/2 only).
    fn part(&mut self, sid: u64, data: &[u8], end: bool, ok: bool, trailers: &[u8]) {
        let Some(&(idx, seq)) = self.streams.get(&sid) else {
            return;
        };
        let Some(c) = self.conns.get_mut(idx) else {
            return;
        };
        if let Some(h2) = c.h2.as_mut() {
            if end {
                self.streams.remove(&sid);
            }
            h2.part(seq, data, end, ok, trailers, &mut c.wbuf);
            self.touch(idx);
            return;
        }
        // ponytail: trailers are dropped on HTTP/1.1. Chunked trailers need
        // `TE: trailers` from the client; add them when someone asks.
        let Some(i) = c.slots.iter().position(|s| s.seq == seq) else {
            return;
        };
        let Some((_, tail)) = c.slots[i].stream else {
            return;
        };
        let (mut data, mut end, mut ok) = (data, end, ok);
        if let Tail::Left(left) = tail {
            let k = data.len() as u64;
            if k > left {
                // more bytes than `content-length`: send what it said, then
                // close. Dart stops.
                data = &data[..left as usize];
                (end, ok) = (true, false);
                self.msgs.push(sid, STREAM_GONE, 0, b"");
            } else if end && k < left {
                ok = false; // too few: the client sees the body is not whole
            }
            c.slots[i].stream = Some((sid, Tail::Left(left.saturating_sub(k))));
        }
        let chunked = tail == Tail::Chunked;
        let mut out = Vec::new();
        frame_part(&mut out, data, chunked);
        if end {
            self.streams.remove(&sid);
            let s = &mut c.slots[i];
            s.done = true;
            if !ok {
                // cut the connection: the client sees the body is not whole
                s.close = true;
            } else if chunked {
                out.extend_from_slice(b"0\r\n\r\n");
            }
        }
        c.put(i, &out, data.len() as u64);
        self.touch(idx);
    }

    /// A message (kind 2 text, 3 binary) or the close (kind 4) from Dart
    /// for the WebSocket `id`.
    fn ws_send(&mut self, id: u64, kind: u16, status: u16, body: &[u8]) {
        let Some(&idx) = self.wss.get(&id) else {
            return;
        };
        let Some(ws) = self.conns.get_mut(idx).and_then(|c| c.ws.as_mut()) else {
            return;
        };
        if ws.told || ws.closing.is_some() {
            return;
        }
        // `addUtf8Text` may give bytes that are not UTF-8: drop them
        if kind & 0xff == 2 && std::str::from_utf8(body).is_err() {
            return;
        }
        let data = kind & 0xff != 4;
        let c = &mut self.conns[idx];
        if data && c.live_ws() && c.pending() < WS_HOLD {
            let ws = c.ws.as_mut().unwrap();
            // over the cap: the queue closes it with 1008
            if ws.queue.is_empty() && body.len() <= ws.cap {
                // the usual case: straight into the write buffer
                if ws.raw {
                    // a detached socket: the bytes as they are. Dart hears
                    // when they are sent (STREAM_SENT), for its window.
                    self.wpool.lend(&mut c.wbuf);
                    c.wbuf.extend_from_slice(body);
                    let end = c.written + c.pending() as u64;
                    c.marks.push_back((end, id, body.len() as u64));
                    self.touch(idx);
                } else if !ws.codec.done() {
                    self.wpool.lend(&mut c.wbuf);
                    let op = if kind & 0xff == 2 {
                        Data::Text
                    } else {
                        Data::Binary
                    };
                    write_frame(&mut c.wbuf, OpCode::Data(op), body);
                    self.touch(idx);
                }
                return;
            }
        }
        let ws = c.ws.as_mut().unwrap();
        let m = match kind & 0xff {
            2 => Out::Text(body.to_vec()),
            3 => Out::Binary(body.to_vec()),
            _ => {
                let reason = if std::str::from_utf8(body).is_ok() {
                    body.to_vec()
                } else {
                    Vec::new()
                };
                Out::Close((status != 0).then_some(status), reason)
            }
        };
        if !matches!(m, Out::Close(..)) && ws.bytes + m.len() > ws.cap {
            // the client reads too slowly: close with 1008 and drop the queue
            ws.queue.clear();
            ws.bytes = 0;
            ws.code = Some((1008, Vec::new()));
            ws.told = true;
            self.msgs.ws(id, WS_CLOSED, 1008, b"");
            let c = &mut self.conns[idx];
            if c.live_ws() && c.pending() > 0 {
                // a send waits for a client that does not read: drop it
                self.dead.push(idx);
                return;
            }
            c.ws.as_mut()
                .unwrap()
                .queue
                .push_back(close_out(CloseCode::Policy));
            c.shut = true;
        } else {
            ws.bytes += m.len();
            ws.queue.push_back(m);
        }
        self.touch(idx);
    }

    /// Dart set `pingInterval` of the WebSocket `id`: u64 milliseconds in
    /// `body`, 0 for off. The interval starts now.
    fn ws_ping(&mut self, id: u64, body: &[u8]) {
        let Some(&idx) = self.wss.get(&id) else {
            return;
        };
        let Some(ws) = self.conns.get_mut(idx).and_then(|c| c.ws.as_mut()) else {
            return;
        };
        let ms = body
            .get(..8)
            .map_or(0, |b| u64::from_le_bytes(b.try_into().unwrap()));
        ws.ping = (ms > 0).then(|| Duration::from_millis(ms).min(MAX_TIMEOUT));
        ws.heard = self.now;
        ws.pinged = None;
        self.arm_timer(idx);
    }

    /// Gives a gzip job to the helper thread of this server. Starts it on
    /// the first job.
    fn zip(&mut self, job: Job) {
        if self.zip.is_none() {
            let (tx, rx) = mpsc::channel::<Job>();
            let (results, waker) = (self.zipped.clone(), self.waker.clone());
            let started = std::thread::Builder::new()
                .name("dox-http-gzip".into())
                .spawn(move || {
                    let mut z = Zippers::default();
                    // ends when the server drops the sender
                    for job in rx {
                        let out = job.run(&mut z);
                        results.lock().unwrap().push((job.idx, job.seq, out));
                        let _ = waker.wake();
                    }
                });
            if started.is_err() {
                // no thread: zip here, with compressors kept for the next jobs
                let out = job.run(self.zippers.get_or_insert_with(Zippers::default));
                self.zipped.lock().unwrap().push((job.idx, job.seq, out));
                return;
            }
            self.zip = Some(tx);
        }
        let _ = self.zip.as_ref().unwrap().send(job);
    }

    /// Puts the done gzip jobs in their places.
    fn take_zipped(&mut self) {
        let reads = std::mem::take(&mut *self.files.done.lock().unwrap());
        for (idx, sid, data) in reads {
            // match on the stream id: another connection may have the index
            let Some(c) = self.conns.get_mut(idx) else {
                continue;
            };
            let f = match c.h2.as_mut() {
                Some(h2) => h2.file_of(sid),
                None => c
                    .slots
                    .iter_mut()
                    .filter_map(|s| s.file.as_deref_mut())
                    .find(|f| f.sid == sid),
            };
            if let Some(f) = f {
                f.got(data);
                self.service(idx);
            }
        }
        let done = std::mem::take(&mut *self.zipped.lock().unwrap());
        for (idx, seq, out) in done {
            let Some(c) = self.conns.get_mut(idx) else {
                continue;
            };
            if let Some(h2) = c.h2.as_mut() {
                h2.zipped(seq, &out, &self.date.1, &mut c.wbuf);
                self.touch(idx);
                continue;
            }
            let Some(i) = c.slots.iter().position(|s| s.seq == seq) else {
                continue;
            };
            c.slots[i].done = true;
            c.put(i, &out, 0);
            self.touch(idx);
        }
        while let Some(idx) = self.touched.pop() {
            if let Some(c) = self.conns.get_mut(idx) {
                c.dirty = false;
                c.pump();
                self.service(idx);
            }
        }
        self.kill_dead();
    }

    /// Accepts, reads and parses into `inb`, then adds the messages for
    /// Dart. Returns the bytes written, or Err(size) when one record is
    /// bigger than all of `inb`.
    fn fill(&mut self, inb: &mut [u8]) -> Result<usize, usize> {
        if self.accept {
            self.accept_all();
        }
        let mut n = 0;
        // Requests and messages take turns: when messages were left over,
        // the next call carries only messages, and the call after it reads
        // again. Else a load that fills `inb` with new requests in each call
        // starved the messages (eg. the ends of file answers) for ever, and
        // their queue and Dart's open Futures grew without a bound. Each
        // side gets all of `inb` in its turn, so the size of a record does
        // not matter.
        let only_msgs = self.msgs_left && !self.msgs.buf.is_empty();
        // each connection gets one turn per call. One queued again in this
        // call (eg. a WebSocket with more frames) waits for the next call,
        // so Dart gets the requests of the others first.
        let mut turns = if only_msgs { 0 } else { self.ready.len() };
        while turns > 0
            && let Some(&idx) = self.ready.front()
        {
            turns -= 1;
            let Some(c) = self.conns.get_mut(idx) else {
                self.ready.pop_front();
                continue;
            };
            if c.linger.is_some() {
                c.queued = false;
                self.ready.pop_front();
                self.linger_read(idx);
                continue;
            }
            if c.live_ws() {
                c.queued = false;
                self.ready.pop_front();
                self.ws_read(idx);
                continue;
            }
            if c.body.is_none() && (c.closing || !c.can_parse()) {
                c.queued = false;
                self.ready.pop_front();
                // a closing request that waits for its answer may still
                // detach: its bytes are kept, not dropped
                if !c.closing || !c.slots.is_empty() {
                    c.paused = true; // read on once answers went out
                    continue;
                }
                // a closing connection reads no more requests: drop them
                let lent = c.lend(&mut self.scratch);
                let ok = c.read();
                c.rpos = c.rlen;
                c.give_back(&mut self.scratch, lent);
                if !ok {
                    self.kill(idx);
                    continue;
                }
                if c.tls.as_mut().is_some_and(|t| std::mem::take(&mut t.more)) {
                    // the next call reads on (see `Tls::left`)
                    c.queued = true;
                    self.ready.push_back(idx);
                }
                if c.finished() {
                    self.kill(idx);
                } else if c.eof {
                    self.arm_timer(idx); // see `Due::Gone`
                }
                continue;
            }
            if c.body.as_ref().is_some_and(|b| b.full()) {
                // Dart has a window of the body: read on once it acks
                c.queued = false;
                c.paused = true;
                self.ready.pop_front();
                continue;
            }
            // only the first step of a handshake signs: the server's first
            // flight is not sent yet. The turn that brings the client's
            // Finished (often with the first request) is cheap and is
            // never held back, else that request waits for the burst.
            let signs = c.tls.as_ref().is_some_and(|t| t.may_sign());
            let sent = c.tls.as_ref().map_or(0, |t| t.sent);
            if signs {
                if self.handshakes == HANDSHAKES_PER_CALL {
                    // the next call (see HANDSHAKES_PER_CALL). It stays
                    // queued, so its timers and the connection count are
                    // as before.
                    self.ready.pop_front();
                    self.ready.push_back(idx);
                    continue;
                }
                self.handshakes += 1;
            }
            let lent = c.lend(&mut self.scratch);
            // parse writes too (eg. HTTP/2 SETTINGS and WINDOW_UPDATE)
            self.wpool.lend(&mut c.wbuf);
            if !c.read() {
                c.give_back(&mut self.scratch, lent);
                self.ready.pop_front();
                self.kill(idx);
                continue;
            }
            let (seq, lim, date, now) = (&mut self.seq, &self.limits, &self.date.1, self.now);
            let res = c.parse(idx, inb, &mut n, seq, lim, date, now, &mut self.msgs);
            c.give_back(&mut self.scratch, lent);
            if let Err(size) = res {
                // stays in the queue for the next call
                if n == 0 {
                    return Err(size);
                }
                break;
            }
            let c = &mut self.conns[idx];
            c.queued = false;
            self.ready.pop_front();
            let more = c.tls.as_mut().is_some_and(|t| std::mem::take(&mut t.more));
            if c.eof || c.h2.is_some() || c.body.as_ref().is_some_and(|b| b.last == self.now) {
                self.arm_timer(idx); // `Due::Gone`, `Due::Body` or `Due::H2Body`
            }
            let c = &mut self.conns[idx];
            match c.last_read {
                Some(t) if t <= self.now || c.eof || !c.idle() => {
                    c.last_read = None;
                    self.drain_conn(idx);
                }
                waits => {
                    self.service(idx);
                    if waits.is_some() {
                        self.arm_timer(idx);
                    }
                }
            }
            if signs && let Some(t) = self.conns.get_mut(idx).and_then(|c| c.tls.as_mut()) {
                if t.sent > sent {
                    t.flights += 1; // see `Tls::may_sign`
                } else {
                    // no flight (eg. a partial ClientHello): it signed
                    // nothing, the slot goes back
                    self.handshakes -= 1;
                }
            }
            if more {
                self.queue(idx); // TLS read budget used up: the next call reads on
            }
        }
        self.kill_dead();
        // the WebSocket and stream messages, whole records only
        let room = inb.len() - n;
        let mut take = 0;
        while take + REQ_HEAD <= self.msgs.buf.len() {
            let len = record_len(&self.msgs.buf[take..]);
            if take + len > room {
                break;
            }
            take += len;
        }
        if take == 0 && n == 0 && !self.msgs.buf.is_empty() {
            return Err(record_len(&self.msgs.buf));
        }
        inb[n..n + take].copy_from_slice(&self.msgs.buf[..take]);
        self.msgs.buf.drain(..take);
        // only here: after an Err the same turn runs again
        self.msgs_left = !only_msgs && !self.msgs.buf.is_empty();
        Ok(n + take)
    }

    /// Starts a graceful shutdown: no new connections, each connection
    /// closes after its current answer, WebSockets get 1001.
    fn start_drain(&mut self) {
        self.draining = true;
        // The kernel resets the clients that still wait in its queue when
        // the listener closes, so take them first.
        self.accept_all();
        self.close_listener();
        let all: Vec<usize> = self.conns.iter().map(|(i, _)| i).collect();
        for idx in all {
            let c = &mut self.conns[idx];
            // A request may be there that no turn has read yet, or be on
            // its way: the client just connected or got an answer. `fill`
            // reads it, then drains the connection.
            let until = c.since + LAST_READ;
            if c.idle() && (c.queued || until > self.now) {
                c.last_read = Some(until);
                self.arm_timer(idx);
                continue;
            }
            self.drain_conn(idx);
        }
        self.kill_dead();
    }

    /// One connection of a graceful shutdown: it closes after its open
    /// requests, or now when it has none.
    fn drain_conn(&mut self, idx: usize) {
        let c = &mut self.conns[idx];
        if let Some(h2) = c.h2.as_mut() {
            // GOAWAY: the open streams finish, then it closes
            h2.drain(&mut c.wbuf);
            self.service(idx);
            return;
        }
        c.closing = true;
        if let Some(ws) = c.ws.as_mut() {
            if ws.live {
                ws.close(CloseCode::Away);
            }
        } else if c.slots.is_empty() && c.body.is_none() {
            c.shut = true;
        }
        self.service(idx);
    }

    /// true once after a graceful shutdown is over: all connections are
    /// closed (or only drop the last bytes of a lingering close) and Dart
    /// has all messages.
    fn done_due(&mut self) -> bool {
        if self.draining
            && !self.done_sent
            && self.msgs.buf.is_empty()
            && self.conns.iter().all(|(_, c)| c.linger.is_some())
        {
            self.done_sent = true;
            return true;
        }
        false
    }

    /// true when Dart has something to do
    fn has_work(&self) -> bool {
        !self.ready.is_empty() || self.accept || !self.msgs.buf.is_empty() || !self.again.is_empty()
    }

    /// One turn for Dart: see `dox_run`.
    fn run(&mut self, out: &[u8], inb: &mut [u8], budget_us: i64) -> Result<usize, usize> {
        self.handshakes = 0;
        self.turn += 1;
        self.update_clock();
        self.take_zipped();
        if !out.is_empty() {
            self.respond(out);
        }
        self.run_timers();
        self.wait(Some(Duration::ZERO));
        // in order
        for (idx, turn) in std::mem::take(&mut self.again) {
            if let Some(c) = self.conns.get_mut(idx)
                && c.again == turn
            {
                c.again = 0;
                self.service(idx);
            }
        }
        self.kill_dead();
        let mut got = self.fill(inb);
        if got == Ok(0) && budget_us > 0 {
            let mut wait = Duration::from_micros(budget_us as u64);
            if !self.ready.is_empty() || !self.again.is_empty() {
                wait = Duration::ZERO; // a connection waits for its next turn
            }
            if let Some(t) = self.next_timer() {
                wait = wait.min(t.saturating_duration_since(self.now));
            }
            self.wait(Some(wait));
            self.update_clock();
            self.run_timers();
            got = self.fill(inb);
        }
        got
    }
}

impl Conn {
    /// The next due time of this connection, and what is due then.
    fn due(&self, limits: &Limits) -> Option<(Instant, Due)> {
        if let Some((t, _)) = self.linger {
            return Some((t + LINGER, Due::Linger));
        }
        if let Some(t) = self.ws.as_ref().and_then(|w| w.closing) {
            return Some((t + CLOSE_WAIT, Due::Ws));
        }
        // no body timeout while Rust waits for Dart's acks, or for Dart to
        // read the body (the client waits for `100 Continue`)
        if let Some(b) = &self.body
            && !b.whole
            && !b.full()
            && !b.cont
        {
            return Some((b.last + limits.timeout, Due::Body));
        }
        // HTTP/2: the body timeout of the stream that waits longest, unless
        // the send stall comes first
        let h2_due = self.h2.as_ref().and_then(|h| {
            let body = h.body_since().map(|t| t + limits.timeout);
            let stall = h.stall_since().map(|t| t + SEND_WAIT);
            body.into_iter().chain(stall).min()
        });
        if let Some(t) = h2_due
            && self.stuck.is_none_or(|s| t <= s + SEND_WAIT)
        {
            return Some((t, Due::H2Body));
        }
        // a write makes no progress: the client does not read
        if let Some(t) = self.stuck {
            return Some((t + SEND_WAIT, Due::Send));
        }
        if let Some(w) = &self.ws
            && w.live
            && !w.paused
            && let Some(every) = w.ping
        {
            return Some(match w.pinged {
                Some(t) => (t + every, Due::Pong),
                None => (w.heard + every, Due::Ping),
            });
        }
        if self.ws.is_some() || self.body.is_some() || self.pending() > 0 {
            return None;
        }
        if !self.busy() {
            // queued: the next `fill` reads it first
            if let Some(t) = self.last_read
                && !self.queued
            {
                return Some((t, Due::Head));
            }
            return Some((self.since + limits.idle, Due::Head));
        }
        // The client closed its side while answers wait. It may still
        // read (a half-close), so it gets the idle time to get an answer.
        // `since` moves with each write, so a stream that still writes
        // stays. A client that is really gone makes the write fail.
        // A paused connection (eg. an upgrade waits, or too many requests)
        // reads nothing, so only the poll saw the close (`hup`).
        if self.eof || (self.hup && self.paused) {
            return Some((self.since + limits.idle, Due::Gone));
        }
        None
    }
}

/// TCP keep-alive of accepted sockets: the first probe after [KEEPALIVE]
/// with no traffic, then one every 10 seconds. After 6 probes with no
/// answer (Windows: its fixed count) the connection is dead.
fn keepalive() -> socket2::TcpKeepalive {
    let ka = socket2::TcpKeepalive::new()
        .with_time(KEEPALIVE)
        .with_interval(Duration::from_secs(10));
    #[cfg(not(windows))]
    let ka = ka.with_retries(6);
    ka
}

/// The limits from Dart's values. A timeout is at most [MAX_TIMEOUT], so
/// `Instant + timeout` can not overflow.
#[allow(clippy::too_many_arguments)]
fn limits_of(
    max_body: i64,
    max_multipart: i64,
    body_timeout_ms: i64,
    max_conns: i64,
    idle_ms: i64,
    http2: bool,
    max_streams: i64,
    reset_burst: i64,
    reset_rate: i64,
) -> Limits {
    Limits {
        body: max_body.max(0) as usize,
        multipart: max_multipart.max(0) as usize,
        timeout: Duration::from_millis(body_timeout_ms.max(0) as u64).min(MAX_TIMEOUT),
        idle: Duration::from_millis(idle_ms.max(0) as u64).min(MAX_TIMEOUT),
        conns: max_conns.max(0) as usize,
        http2,
        max_streams: max_streams.clamp(0, i64::from(u32::MAX)) as u32,
        reset_burst: reset_burst.clamp(0, i64::from(u32::MAX)) as u32,
        reset_rate: reset_rate.max(0) as f64,
        stream: false,
    }
}

/// One server. Dart holds an `Arc` of it as handle.
struct Native {
    core: Mutex<Core>,
    /// wakes a `poll` on the poll file (dox_unbind)
    waker: Arc<Waker>,
    /// the poll file (epoll or kqueue), watched by the idle helper
    #[cfg(unix)]
    fd: i32,
    /// Dart is idle: the helper watches, and tells Dart when work comes
    armed: AtomicBool,
    /// the next timer of the core, in nanoseconds after `base`. `u64::MAX`:
    /// none.
    due: AtomicU64,
    base: Instant,
    /// wakes the helper: Dart went idle
    kick: Mutex<bool>,
    cv: Condvar,
    stopped: AtomicBool,
    dart_port: i64,
    port: u16,
    helper: Mutex<Option<JoinHandle<()>>>,
}

impl Native {
    fn arm(&self) {
        *self.kick.lock().unwrap() = true;
        self.cv.notify_one();
    }

    fn set_due(&self, at: Option<Instant>) {
        let ns = at.map_or(u64::MAX, |t| {
            t.saturating_duration_since(self.base)
                .as_nanos()
                .min(u128::from(u64::MAX - 1)) as u64
        });
        self.due.store(ns, Ordering::Release);
    }

    /// How long until the next timer of the core. None: no timer.
    fn due_in(&self) -> Option<Duration> {
        let ns = self.due.load(Ordering::Acquire);
        (ns != u64::MAX).then(|| {
            (self.base + Duration::from_nanos(ns)).saturating_duration_since(Instant::now())
        })
    }

    /// true when the poll file has an event within `wait`. Does not read
    /// the event and does not take the core: `dox_run` does that.
    #[cfg(unix)]
    fn ready_within(&self, wait: Duration) -> bool {
        let mut p = libc::pollfd {
            fd: self.fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // round up, so a timer a bit in the future does not spin
        let ms = wait.as_micros().div_ceil(1000).min(i32::MAX as u128) as i32;
        let r = unsafe { libc::poll(&mut p, 1, ms) };
        r > 0 && p.revents & libc::POLLIN != 0
    }

    /// Windows has no poll file to watch: take the core for at most 1 ms
    /// at a time, so Dart waits at most that long.
    #[cfg(not(unix))]
    fn ready_within(&self, wait: Duration) -> bool {
        let mut core = self.core.lock().unwrap();
        core.update_clock();
        core.wait(Some(wait.min(Duration::from_millis(1))));
        // the wait can send a gzip answer, and a write that stalls sets a
        // timer: the helper must know it
        self.set_due(core.next_timer());
        core.has_work()
    }

    /// The isolate is gone and did not stop the server (eg. an uncaught
    /// error). Close the sockets: the port is free, and new clients get
    /// "connection refused" and not a wait. A dead isolate never calls
    /// `dox_unbind`, so this also gives back the reference of the handle:
    /// when the helper ends, the server is freed (the poll file, the
    /// write buffers).
    fn gone(&self, mut core: MutexGuard<'_, Core>) {
        self.stopped.store(true, Ordering::Release);
        core.stopped = true;
        core.close_listener();
        core.conns.clear();
        core.zip = None; // ends the gzip thread
        drop(core);
        // SAFETY: the handle is the `Arc::into_raw` of `dox_bind`, and only
        // `dox_unbind` would drop it. Dart unbinds before it closes the
        // port, so a post fails only when the isolate is dead: no unbind
        // can come any more. The helper still holds its own reference.
        unsafe { Arc::decrement_strong_count(self as *const Native) };
    }

    /// The idle helper: watches the poll file while Dart is idle. Also
    /// checks every [PROBE] that the isolate is alive, idle or not.
    fn helper(&self) {
        let mut probed = Instant::now();
        loop {
            {
                let mut k = self.kick.lock().unwrap();
                while !*k && !self.stopped.load(Ordering::Acquire) {
                    k = self.cv.wait_timeout(k, PROBE).unwrap().0;
                    if !*k && probed.elapsed() >= PROBE {
                        // Dart owns the sockets. A dead isolate never
                        // calls `dox_run` again, so check it here too.
                        probed = Instant::now();
                        if !post(self.dart_port, &[]) {
                            drop(k);
                            return self.gone(self.core.lock().unwrap());
                        }
                    }
                }
                *k = false;
            }
            while self.armed.load(Ordering::Acquire) && !self.stopped.load(Ordering::Acquire) {
                let wait = self.due_in().map_or(PROBE, |d| d.min(PROBE));
                let ready = self.ready_within(wait);
                if self.stopped.load(Ordering::Acquire) {
                    return;
                }
                if ready || self.due_in() == Some(Duration::ZERO) {
                    // only the side that clears `armed` tells Dart
                    if self
                        .armed
                        .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                        && !post(self.dart_port, &[1])
                    {
                        return self.gone(self.core.lock().unwrap());
                    }
                    break;
                }
                if probed.elapsed() >= PROBE {
                    probed = Instant::now();
                    if !post(self.dart_port, &[]) {
                        return self.gone(self.core.lock().unwrap());
                    }
                }
            }
            if self.stopped.load(Ordering::Acquire) {
                return;
            }
        }
    }
}

// ---- FFI ---------------------------------------------------------------

/// Binds `port` and starts the idle helper, which posts to `send_port`.
/// `family`, `addr_hi` and `addr_lo` are the host, see [Key]. Family 0 is
/// all interfaces. Bodies over `max_body` bytes (`max_multipart` for a
/// multipart form) get 413. A body with no new bytes for
/// `body_timeout_ms` gets 408. With `max_conns` > 0 it holds at most that
/// many connections open. A connection with no request for `idle_ms`
/// closes. With `http2`, a connection that starts with the HTTP/2
/// preface speaks HTTP/2, with at most `max_streams` open streams.
/// `reset_burst` (0: the default) and `reset_rate` set the reset bucket
/// of one HTTP/2 connection (see h2/mod.rs).
/// Returns a handle (> 0), or < 0: -1 not
/// initialized, -2 no poller or thread, -(1000 + errno) when the bind
/// fails.
#[unsafe(no_mangle)]
pub extern "C" fn dox_bind(
    port: i32,
    send_port: i64,
    max_body: i64,
    max_multipart: i64,
    body_timeout_ms: i64,
    family: i32,
    addr_hi: u64,
    addr_lo: u64,
    max_conns: i64,
    idle_ms: i64,
    http2: bool,
    max_streams: i64,
    reset_burst: i64,
    reset_rate: i64,
) -> i64 {
    if POST.get().is_none() {
        return -1;
    }
    let (listener, key) = match bind((family, addr_hi, addr_lo, port as u16)) {
        Ok(l) => l,
        Err(e) => return -(1000 + i64::from(e.raw_os_error().unwrap_or(0))),
    };
    let limits = limits_of(
        max_body,
        max_multipart,
        body_timeout_ms,
        max_conns,
        idle_ms,
        http2,
        max_streams,
        reset_burst,
        reset_rate,
    );
    let Ok(core) = Core::new(listener, key, limits) else {
        unbind(key);
        return -2;
    };
    #[cfg(unix)]
    let fd = {
        use std::os::fd::AsRawFd;
        core.poll.as_raw_fd()
    };
    let native = Arc::new(Native {
        waker: core.waker.clone(),
        core: Mutex::new(core),
        #[cfg(unix)]
        fd,
        // a new server may have connections waiting: Dart reads at once
        armed: AtomicBool::new(true),
        due: AtomicU64::new(u64::MAX),
        base: Instant::now(),
        kick: Mutex::new(true),
        cv: Condvar::new(),
        stopped: AtomicBool::new(false),
        dart_port: send_port,
        port: key.3,
        helper: Mutex::new(None),
    });
    let for_helper = native.clone();
    let Ok(t) = std::thread::Builder::new()
        .name("dox-http-idle".into())
        .spawn(move || for_helper.helper())
    else {
        native.core.lock().unwrap().close_listener();
        return -2;
    };
    *native.helper.lock().unwrap() = Some(t);
    Arc::into_raw(native) as i64
}

/// HTTPS: reads the certificate chain and the key (PEM files, UTF-8
/// paths) and uses them for each new connection. The first call makes the
/// port a TLS port. Dart makes it right after `dox_bind`, before the first
/// `dox_run`, so no connection is accepted without TLS. A later call is a
/// reload: open connections keep their certificate. Servers of this
/// process with the same files get the new certificate too (see tls.rs).
/// Returns 0, or < 0 and nothing changes: -1 the certificate file can not
/// be read, -2 it has no certificate, -3 the key file can not be read,
/// -4 it has no key, -5 rustls refused the pair (eg. a key of another
/// certificate), -6 a path is not UTF-8.
///
/// # Safety
/// `handle` must come from `dox_bind` and not be unbound. `cert` and `key`
/// must point to `cert_len` and `key_len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dox_tls(
    handle: i64,
    cert: *const u8,
    cert_len: i64,
    key: *const u8,
    key_len: i64,
) -> i64 {
    let s = unsafe { &*(handle as *const Native) };
    let Some((cert, key)) = (unsafe { tls_paths(cert, cert_len, key, key_len) }) else {
        return -6;
    };
    // the files are read without the core: a slow disk must not hold up
    // the idle helper or Dart
    let http2 = s.core.lock().unwrap().limits.http2;
    match Certs::share(&cert, &key, http2) {
        Ok(certs) => {
            s.core.lock().unwrap().certs = Some(certs);
            0
        }
        Err(code) => code,
    }
}

/// The two paths of `dox_tls` and `dox_tls_check`. None: a null pointer,
/// or a path that is not UTF-8.
///
/// # Safety
/// `cert` and `key` must point to `cert_len` and `key_len` readable bytes.
unsafe fn tls_paths(
    cert: *const u8,
    cert_len: i64,
    key: *const u8,
    key_len: i64,
) -> Option<(std::path::PathBuf, std::path::PathBuf)> {
    if cert.is_null() || key.is_null() {
        return None;
    }
    let path = |p: *const u8, n: i64| {
        let b = unsafe { std::slice::from_raw_parts(p, n.max(0) as usize) };
        std::str::from_utf8(b).ok().map(std::path::PathBuf::from)
    };
    Some((path(cert, cert_len)?, path(key, key_len)?))
}

/// HTTPS: only checks the certificate chain and the key, as `dox_tls`
/// reads them. It needs no server and changes nothing. An app uses it to
/// fail once at its start, before it starts its isolates. Returns 0, or
/// the error code of `dox_tls`.
///
/// # Safety
/// `cert` and `key` must point to `cert_len` and `key_len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dox_tls_check(
    cert: *const u8,
    cert_len: i64,
    key: *const u8,
    key_len: i64,
) -> i64 {
    let Some((cert, key)) = (unsafe { tls_paths(cert, cert_len, key, key_len) }) else {
        return -6;
    };
    match tls::load(&cert, &key) {
        Ok(_) => 0,
        Err(code) => code,
    }
}

/// The port of a server (useful for port 0).
///
/// # Safety
/// `handle` must come from `dox_bind` and not be unbound.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dox_bound_port(handle: i64) -> i32 {
    let s = unsafe { &*(handle as *const Native) };
    i32::from(s.port)
}

/// Writes the answers in `out`, then reads new requests into `inb`.
/// Waits up to `budget_us` when there are none. Returns the bytes written
/// to `inb`. 0: nothing came. The idle helper now watches the sockets and
/// posts `[1]` to the Dart port when there is something. < 0: one record
/// needs a bigger `inb`, at least -n bytes (call again with a bigger one).
///
/// After `dox_shutdown`, Rust posts `[2]` to the port once all
/// connections are closed and Dart has all messages.
///
/// # Safety
/// `handle` must come from `dox_bind` and not be unbound. `out` must point
/// to `out_len` readable bytes, `inb` to `in_cap` writable bytes. Only one
/// call per handle at a time (one isolate).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dox_run(
    handle: i64,
    out: *const u8,
    out_len: i64,
    inb: *mut u8,
    in_cap: i64,
    budget_us: i64,
) -> i64 {
    let s = unsafe { &*(handle as *const Native) };
    let mut core = s.core.lock().unwrap();
    s.armed.store(false, Ordering::Release);
    let out: &[u8] = if out_len > 0 {
        unsafe { std::slice::from_raw_parts(out, out_len as usize) }
    } else {
        &[]
    };
    let inb = unsafe { std::slice::from_raw_parts_mut(inb, in_cap.max(0) as usize) };
    let got = core.run(out, inb, budget_us);
    if core.done_due() {
        post(s.dart_port, &[2]);
    }
    match got {
        Ok(0) if core.has_work() => {
            // a connection waits for its next turn: come back after a turn
            // of the event loop
            drop(core);
            post(s.dart_port, &[1]);
            0
        }
        Ok(0) => {
            s.set_due(core.next_timer());
            s.armed.store(true, Ordering::Release);
            drop(core);
            s.arm();
            0
        }
        Ok(n) => n as i64,
        Err(size) => -(size as i64),
    }
}

/// Starts a graceful shutdown: the server stops accepting connections at
/// once. Each open connection closes after its current answer, each
/// WebSocket with 1001. When all are closed, Dart gets `[2]` on its port.
/// Then call `dox_unbind`.
///
/// # Safety
/// `handle` must come from `dox_bind` and not be unbound.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dox_shutdown(handle: i64) {
    let s = unsafe { &*(handle as *const Native) };
    let mut core = s.core.lock().unwrap();
    core.update_clock();
    core.start_drain();
    if core.done_due() {
        post(s.dart_port, &[2]);
    }
    // the lingering closes have timers: the helper must wake for them
    s.set_due(core.next_timer());
}

/// Turns the streaming of big request bodies on or off (see [STREAM_MIN]).
/// Off (the default of `dox_bind`): each body is read whole before Dart
/// gets the request, as before. Call it right after `dox_bind`, before
/// the first `dox_run`.
///
/// # Safety
/// `handle` must come from `dox_bind` and not be unbound.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dox_stream_bodies(handle: i64, on: bool) {
    let s = unsafe { &*(handle as *const Native) };
    s.core.lock().unwrap().limits.stream = on;
}

/// Stops a server, closes its sockets and frees the handle.
///
/// # Safety
/// `handle` must come from `dox_bind`. Do not use it after this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dox_unbind(handle: i64) {
    let s = unsafe { Arc::from_raw(handle as *const Native) };
    s.stopped.store(true, Ordering::Release);
    let _ = s.waker.wake(); // ends a `poll` of the helper
    s.arm();
    let helper = s.helper.lock().unwrap().take();
    if let Some(t) = helper {
        let _ = t.join();
    }
    let mut core = s.core.lock().unwrap();
    core.stopped = true;
    core.close_listener();
    core.conns.clear();
    core.zip = None; // ends the gzip thread
}

/// Native memory for the Dart buffers (non-leaf calls can not use Dart
/// heap bytes).
#[unsafe(no_mangle)]
pub extern "C" fn dox_alloc(size: i64) -> *mut c_void {
    let b: Box<[u8]> = vec![0u8; size.max(1) as usize].into_boxed_slice();
    Box::into_raw(b) as *mut u8 as *mut c_void
}

/// The bytes before the memory of `dox_alloc_mem`: they keep its size.
const MEM_HEAD: usize = 16;

/// Native memory like `dox_alloc` that `dox_free_mem` frees with no size,
/// so a Dart `NativeFinalizer` can free it when the isolate dies.
#[unsafe(no_mangle)]
pub extern "C" fn dox_alloc_mem(size: i64) -> *mut c_void {
    let n = size.max(1) as usize;
    let b: Box<[u8]> = vec![0u8; n + MEM_HEAD].into_boxed_slice();
    let p = Box::into_raw(b) as *mut u8;
    unsafe {
        (p as *mut usize).write_unaligned(n);
        p.add(MEM_HEAD) as *mut c_void
    }
}

/// Frees memory from `dox_alloc_mem`. Null does nothing.
///
/// # Safety
/// `ptr` must come from one `dox_alloc_mem` call, freed only once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dox_free_mem(ptr: *mut c_void) {
    if ptr.is_null() {
        return;
    }
    unsafe {
        let p = (ptr as *mut u8).sub(MEM_HEAD);
        let n = (p as *const usize).read_unaligned();
        let slice = std::ptr::slice_from_raw_parts_mut(p, n + MEM_HEAD);
        drop(Box::from_raw(slice));
    }
}

/// Frees memory from `dox_alloc`.
///
/// # Safety
/// `ptr` and `size` must come from one `dox_alloc` call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dox_free(ptr: *mut c_void, size: i64) {
    let slice = std::ptr::slice_from_raw_parts_mut(ptr as *mut u8, size.max(1) as usize);
    drop(unsafe { Box::from_raw(slice) });
}

/// The finalizer of an external body (see lib.rs): frees it.
///
/// # Safety
/// `token` must be the token of an external record, freed only once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dox_free_body(token: *mut c_void) {
    drop(unsafe { Box::from_raw(token as *mut Vec<u8>) });
}

#[cfg(test)]
mod tests;

/// Entry points for the fuzz targets in `fuzz/`. Only in `cargo fuzz`
/// builds (`--cfg fuzzing`), not in the library.
#[cfg(fuzzing)]
#[doc(hidden)]
pub mod fuzz {
    use super::*;
    use crate::aead;
    use std::sync::OnceLock;

    /// HPACK: see `h2::hpack::fuzz`.
    pub fn hpack(data: &[u8]) {
        crate::h2::hpack::fuzz(data)
    }

    /// WebSocket frames: see `wsframe::fuzz`.
    pub fn ws_frames(data: &[u8]) {
        crate::wsframe::fuzz(data)
    }

    /// The defaults of `NativeHttpServer.bind` in lib/src/server.dart
    /// (`maxBodySize`, `maxMultipartSize`, `bodyTimeout`, `idleTimeout`,
    /// `maxConcurrentStreams`, `http2ResetBurst`, `http2ResetRate`). Keep them the same when those change.
    fn default_limits() -> Limits {
        limits_of(
            100 * 1024 * 1024,
            100 * 1024 * 1024,
            120_000,
            0,
            30_000,
            false,
            250,
            0,
            100,
        )
    }

    /// Remote ip and port of the test client. Not zero, so the record
    /// check sees that they are copied.
    const PEER: [u8; 18] = [
        1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18,
    ];

    /// A request record, read the way Dart reads it: `_onBatch` in
    /// lib/src/server.dart and `_parse` in lib/src/headers.dart.
    #[derive(Debug, PartialEq)]
    struct Rec {
        flags: u32,
        method: Vec<u8>,
        target: Vec<u8>,
        headers: Vec<(Vec<u8>, Vec<u8>)>,
        body: Vec<u8>,
    }

    /// Reads the record at the start of `b`. Every length must stay inside
    /// the record, so Dart never reads past its end. Returns the record
    /// and its length.
    fn decode(b: &[u8]) -> (Rec, usize) {
        assert!(b.len() >= REQ_HEAD);
        let flags = rd32(b, 8) as u32;
        let (ml, tl) = (rd16(b, 12) as usize, rd16(b, 14) as usize);
        let (hl, bl) = (rd32(b, 16), rd32(b, 20));
        let len = record_len(b);
        assert!(len <= b.len(), "the record is longer than the bytes");
        assert_eq!(b[24..26], PEER[16..]);
        assert_eq!(b[26..28], [0, 0]);
        assert_eq!(b[28..44], PEER[..16]);
        let mut q = REQ_HEAD;
        let method = b[q..q + ml].to_vec();
        q += ml;
        let target = b[q..q + tl].to_vec();
        q += tl;
        // headers.dart walks u16 name length, u16 value length, name,
        // value. The walk must end exactly at the end of the block.
        let hb = &b[q..q + hl];
        q += hl;
        let mut headers = Vec::new();
        let mut i = 0;
        while i + 4 <= hb.len() {
            let name_end = i + 4 + rd16(hb, i) as usize;
            let end = name_end + rd16(hb, i + 2) as usize;
            assert!(end <= hb.len(), "a header runs past the header block");
            headers.push((hb[i + 4..name_end].to_vec(), hb[name_end..end].to_vec()));
            i = end;
        }
        assert_eq!(i, hb.len(), "bytes left after the last header");
        let body = if flags & 4 != 0 {
            // external: address, token, length. Take it back and free it.
            assert_eq!(bl, 24);
            let word = |o: usize| u64::from_le_bytes(b[q + o..q + o + 8].try_into().unwrap());
            let v = unsafe { Box::from_raw(word(8) as *mut Vec<u8>) };
            assert_eq!(word(0), v.as_ptr() as u64);
            assert_eq!(word(16), v.len() as u64);
            assert!(v.len() >= EXTERNAL_MIN);
            *v
        } else {
            b[q..q + bl].to_vec()
        };
        let rec = Rec {
            flags,
            method,
            target,
            headers,
            body,
        };
        (rec, len)
    }

    /// Optional white space: spaces and tabs (RFC 9110 5.6.3).
    fn ows(v: &[u8]) -> &[u8] {
        let is_ws = |c: &u8| *c == b' ' || *c == b'\t';
        let start = v.iter().position(|c| !is_ws(c)).unwrap_or(v.len());
        let end = v.iter().rposition(|c| !is_ws(c)).map_or(start, |e| e + 1);
        &v[start..end]
    }

    /// The values of all headers with this name.
    fn values<'a>(req: &httparse::Request<'_, 'a>, name: &str) -> Vec<&'a [u8]> {
        req.headers
            .iter()
            .filter(|h| h.name.eq_ignore_ascii_case(name))
            .map(|h| h.value)
            .collect()
    }

    /// The list items of all headers with this name, lowercase (RFC 9110
    /// 5.3: many headers of a list are one list).
    fn tokens(req: &httparse::Request, name: &str) -> Vec<Vec<u8>> {
        values(req, name)
            .into_iter()
            .flat_map(|v| v.split(|&c| c == b','))
            .map(|t| ows(t).to_ascii_lowercase())
            .collect()
    }

    /// How the body of a request is framed.
    #[derive(Debug, PartialEq)]
    enum Framing {
        Len(u64),
        Chunked,
        Reject,
    }

    /// The body framing by RFC 9112 section 6, written apart from
    /// `parse_one`. Where the server is stricter on purpose, it says so.
    fn framing(req: &httparse::Request) -> Framing {
        let te = values(req, "transfer-encoding");
        let cl = values(req, "content-length");
        if !te.is_empty() {
            // 6.1: Transfer-Encoding in HTTP/1.0 means faulty framing
            if req.version == Some(0) {
                return Framing::Reject;
            }
            // 6.1: both is a smuggling try. The RFC lets a server drop
            // the length and go on. The server rejects: stricter on purpose.
            if !cl.is_empty() {
                return Framing::Reject;
            }
            // 6.3 and 7: chunked must be the last coding, and only once.
            // The server knows no other coding, so any other gets 501
            // (6.1). An empty list item (`chunked,`) is refused too:
            // stricter on purpose.
            let codings = tokens(req, "transfer-encoding");
            return if codings == [b"chunked".to_vec()] {
                Framing::Chunked
            } else {
                Framing::Reject
            };
        }
        // 6.3 item 5. The same length in two headers is fine. A list
        // (`5, 5`) is refused: stricter on purpose. Only digits, no sign.
        let mut len = None;
        for v in cl {
            let v = ows(v);
            if v.is_empty() || !v.iter().all(u8::is_ascii_digit) {
                return Framing::Reject;
            }
            let Ok(n) = std::str::from_utf8(v).unwrap().parse::<u64>() else {
                return Framing::Reject; // too big
            };
            if usize::try_from(n).is_err() || len.is_some_and(|l| l != n) {
                return Framing::Reject;
            }
            len = Some(n);
        }
        // GET and HEAD may have a body too: the framing is the same for
        // all methods (RFC 9110 9.3.1)
        Framing::Len(len.unwrap_or(0))
    }

    /// What the server must do with a request whose head httparse parsed.
    struct Want {
        framing: Framing,
        http10: bool,
        close: bool,
        /// the WebSocket key, when the request can upgrade
        key: Option<Vec<u8>>,
        expect: bool,
    }

    fn want(req: &httparse::Request) -> Want {
        let framing = framing(req);
        let http10 = req.version == Some(0);
        let conn = tokens(req, "connection");
        let has = |t: &[u8]| conn.iter().any(|c| c == t);
        // RFC 9112 9.3
        let close = has(b"close") || (http10 && !has(b"keep-alive"));
        // RFC 6455 4.2.1, and 11.3: version and key come only once
        let ver = values(req, "sec-websocket-version");
        let keys = values(req, "sec-websocket-key");
        let can_upgrade = req.method == Some("GET")
            && !http10
            && framing == Framing::Len(0)
            && has(b"upgrade")
            && tokens(req, "upgrade").iter().any(|t| t == b"websocket")
            && ver.len() == 1
            && ows(ver[0]) == b"13"
            && keys.len() == 1
            && base64(ows(keys[0])).is_some_and(|k| k.len() == 16);
        let expect = values(req, "expect")
            .iter()
            .any(|v| ows(v).eq_ignore_ascii_case(b"100-continue"));
        Want {
            framing,
            http10,
            close,
            key: can_upgrade.then(|| ows(keys[0]).to_vec()),
            expect,
        }
    }

    /// The target for Dart: raw bytes over 0x7f as %XX, all else as it is.
    fn escaped(path: &str) -> Vec<u8> {
        let mut out = Vec::new();
        for &c in path.as_bytes() {
            if c.is_ascii() {
                out.push(c);
            } else {
                out.extend_from_slice(format!("%{c:02X}").as_bytes());
            }
        }
        out
    }

    /// The bytes of a base64 value (RFC 4648, with padding), or None.
    fn base64(v: &[u8]) -> Option<Vec<u8>> {
        let pad = v.iter().rev().take_while(|&&c| c == b'=').count();
        if !v.len().is_multiple_of(4) || pad > 2 {
            return None;
        }
        let (mut bits, mut n, mut out) = (0u32, 0, Vec::new());
        for &c in &v[..v.len() - pad] {
            let d = match c {
                b'A'..=b'Z' => c - b'A',
                b'a'..=b'z' => c - b'a' + 26,
                b'0'..=b'9' => c - b'0' + 52,
                b'+' => 62,
                b'/' => 63,
                _ => return None,
            };
            bits = (bits << 6 | u32::from(d)) & 0xffff;
            n += 6;
            if n >= 8 {
                n -= 8;
                out.push((bits >> n) as u8);
            }
        }
        Some(out)
    }

    /// The record must hold what httparse read from the same bytes.
    fn check_rec(rec: &Rec, req: &httparse::Request, want: &Want) {
        assert_eq!(rec.method, req.method.unwrap().as_bytes());
        assert!(rec.target.is_ascii(), "the target is not ASCII");
        assert_eq!(rec.target, escaped(req.path.unwrap()));
        assert_eq!(rec.headers.len(), req.headers.len());
        for ((name, value), h) in rec.headers.iter().zip(req.headers.iter()) {
            assert!(
                !name.iter().any(u8::is_ascii_uppercase),
                "a name is not lowercase"
            );
            assert_eq!(*name, h.name.to_ascii_lowercase().as_bytes());
            // headers.dart splits lines on `\n`: a line break would add a header
            assert!(
                !value.iter().any(|&c| c == b'\r' || c == b'\n'),
                "CR or LF in a value"
            );
            assert_eq!(value, h.value);
        }
        let flags = u32::from(want.http10) | (u32::from(want.key.is_some()) << 1);
        assert_eq!(rec.flags & !4, flags, "flags");
    }

    fn check_slot(s: &Slot, req: &httparse::Request, want: &Want) {
        assert_eq!(s.close, want.close, "close");
        assert_eq!(s.http10, want.http10);
        assert_eq!(s.head, req.method == Some("HEAD"));
        assert_eq!(s.key.as_deref(), want.key.as_deref(), "upgrade key");
    }

    /// Random bytes as a request head (and maybe a body). Checks the
    /// record for Dart and the body framing against httparse and
    /// [framing].
    pub fn parse_head(data: &[u8]) {
        let lim = default_limits();
        let mut hs = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut req = httparse::Request::new(&mut hs);
        let parsed = req.parse(data);
        // room for any record, and a small room to hit `NoRoom`
        let mut inb = vec![0u8; REQ_HEAD + 4 * data.len()];
        let full = inb.len();
        for room in [full, data.len() / 2] {
            let step = parse_one(data, 1, &PEER, &mut inb[..room], 0, &lim, Instant::now());
            let head = match parsed {
                Ok(httparse::Status::Complete(h)) if h <= MAX_HEAD => h,
                Ok(httparse::Status::Complete(_)) => {
                    assert!(matches!(step, Step::Fail(431)));
                    continue;
                }
                Ok(httparse::Status::Partial) if data.len() > MAX_HEAD => {
                    assert!(matches!(step, Step::Fail(431)));
                    continue;
                }
                Ok(httparse::Status::Partial) => {
                    assert!(matches!(step, Step::More));
                    continue;
                }
                Err(httparse::Error::TooManyHeaders) => {
                    assert!(matches!(step, Step::Fail(431)));
                    continue;
                }
                Err(_) => {
                    assert!(matches!(step, Step::Fail(400)));
                    continue;
                }
            };
            let want = want(&req);
            let len = match want.framing {
                Framing::Reject => {
                    assert!(matches!(step, Step::Fail(400 | 501)), "must reject");
                    continue;
                }
                Framing::Len(n) => Some(n as usize),
                Framing::Chunked => None,
            };
            let max = lim.body.max(lim.multipart);
            if let Some(n) = len
                && n > max
                && (want.expect || n > max + DRAIN_MAX)
            {
                assert!(matches!(step, Step::Fail(413)));
                continue;
            }
            let whole = len.is_some_and(|n| data.len() >= head + n);
            let n = len.unwrap_or(0);
            match step {
                Step::Done(used, slot) => {
                    assert!(
                        whole && n < EXTERNAL_MIN && n <= max,
                        "a record, but the body is not here"
                    );
                    assert_eq!(used, head + n);
                    let (rec, rl) = decode(&inb[..room]);
                    assert_eq!(
                        rl,
                        REQ_HEAD + rec.method.len() + rec.target.len() + rd32(&inb, 16) + n
                    );
                    assert_eq!(rec.flags & 4, 0);
                    assert_eq!(rec.body, &data[head..head + n]);
                    check_rec(&rec, &req, &want);
                    check_slot(&slot, &req, &want);
                }
                Step::Body(used, b, go_on) => {
                    assert!(
                        !whole || n >= EXTERNAL_MIN || n > max,
                        "the body is here, but no record"
                    );
                    assert_eq!(used, head);
                    match len {
                        Some(n) => assert!(b.chunk.is_none() && b.left == n),
                        None => assert!(b.chunk == Some(Chunk::Size)),
                    }
                    assert!(b.data.is_empty() && b.seen == 0 && !b.whole);
                    // a length over the limit keeps no bytes from the start
                    assert_eq!(b.too_big, len.is_some_and(|n| n > b.max));
                    // `100 Continue` only when the client waits for it
                    assert_eq!(go_on, want.expect && (len.is_none() || !whole));
                    let (rec, rl) = decode(&b.rec);
                    assert_eq!(rl, b.rec.len());
                    assert!(rec.body.is_empty());
                    check_rec(&rec, &req, &want);
                    check_slot(&b.slot, &req, &want);
                }
                Step::NoRoom(size) => {
                    assert!(size > room);
                    assert!(room < full, "no room in the big buffer");
                }
                Step::More | Step::Fail(_) => panic!("the request is good"),
            }
        }
    }

    /// A chunked body: byte 0 picks the size of the read pieces, byte 1 the
    /// body limit, the rest is the body.
    pub fn chunked_body(data: &[u8]) {
        let [seed, max, body @ ..] = data else {
            return;
        };
        let lim = Limits {
            body: usize::from(*max) * 64,
            ..default_limits()
        };
        let head = b"POST / HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n";
        let start = || match parse_one(head, 1, &[0; 18], &mut [], 0, &lim, Instant::now()) {
            Step::Body(_, b, _) => b,
            _ => unreachable!(),
        };
        // all at once
        let mut whole = start();
        let mut whole_pos = 0;
        let want = whole.feed(body, &mut whole_pos);
        // in pieces, like socket reads
        let mut b = start();
        let (mut pos, mut end, mut rng) = (0, 0, u32::from(*seed) | 1);
        let got = loop {
            end = (end + 1 + next(&mut rng) % 64).min(body.len());
            let before = pos;
            let r = b.feed(&body[..end], &mut pos);
            assert!(before <= pos && pos <= end);
            if r != Feed::More || end == body.len() {
                break r;
            }
        };
        assert!(b.data.len() <= pos);
        // the pieces must not change the result
        assert_eq!(got, want);
        if !matches!(got, Feed::Fail(_)) {
            // a fail can count bytes in `seen` before it moves `pos`, so
            // these only hold for More and Whole
            assert!(b.seen <= pos);
            assert_eq!(pos, whole_pos);
        }
        if got == Feed::Whole {
            assert!(b.data.len() == b.seen && b.seen <= lim.body);
            assert_eq!(b.data, whole.data);
        }
    }

    /// xorshift: cheap random numbers from a fuzz byte
    fn next(rng: &mut u32) -> usize {
        *rng ^= *rng << 13;
        *rng ^= *rng >> 17;
        *rng ^= *rng << 5;
        *rng as usize
    }

    /// A socket for a `Conn`. `parse` does no socket I/O, so all of them
    /// are copies of one loopback socket, made once.
    fn sock() -> TcpStream {
        static SOCK: OnceLock<(std::net::TcpStream, std::net::TcpStream)> = OnceLock::new();
        let (s, _) = SOCK.get_or_init(|| {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let c = std::net::TcpStream::connect(l.local_addr().unwrap()).unwrap();
            (l.accept().unwrap().0, c)
        });
        TcpStream::from_std(s.try_clone().unwrap())
    }

    const CONTINUE: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n";

    /// close, head, http10, upgrade key
    type SlotSeen = (bool, bool, bool, Option<Box<[u8]>>);

    /// What one connection gave Dart.
    #[derive(Debug, PartialEq)]
    struct Seen {
        recs: Vec<Rec>,
        /// per request: close, head, http10, upgrade key
        slots: Vec<SlotSeen>,
        /// the answer of a bad request, when one came
        fail: Vec<u8>,
        /// a body is still read
        body: bool,
    }

    /// Feeds `stream` to one `Conn`, cut at `cuts`, like socket reads.
    /// `small` is the room in Dart's buffer: a record that does not fit
    /// gets the room it asks for, in a call of its own. Dart answers
    /// each request at once, and says no to each upgrade.
    /// Also gives the number of `100 Continue` lines.
    fn drive(stream: &[u8], cuts: &[usize], small: usize, lim: &Limits) -> (Seen, usize) {
        let now = Instant::now();
        let mut c = Conn::new(sock(), PEER, now);
        let mut seq = 0u32;
        let mut seen = Seen {
            recs: Vec::new(),
            slots: Vec::new(),
            fail: Vec::new(),
            body: false,
        };
        let mut fed = 0;
        let mut need = 0;
        for (i, &end) in cuts.iter().enumerate() {
            // like `read`: keep `rpos..rlen`, add the new bytes
            c.rbuf.drain(..c.rpos);
            c.rlen -= c.rpos;
            c.rpos = 0;
            c.rbuf.extend_from_slice(&stream[fed..end]);
            c.rlen = c.rbuf.len();
            fed = end;
            if i + 1 == cuts.len() {
                c.eof = true;
            }
            loop {
                if c.closing && c.body.is_none() {
                    // nothing is parsed after a fail or a close
                    let mut n = 0;
                    let r = c.parse(
                        1,
                        &mut [0; 64],
                        &mut n,
                        &mut seq,
                        lim,
                        b"",
                        now,
                        &mut Msgs::default(),
                    );
                    assert!(r.is_ok() && n == 0 && c.slots.iter().all(|s| s.done));
                    // `fill` drops what a closing connection sends
                    c.rpos = c.rlen;
                    break;
                }
                let before = (seen.recs.len(), c.rpos, c.slots.len());
                let room = small.max(need);
                need = 0;
                let mut inb = vec![0u8; room];
                let mut n = 0;
                let res = c.parse(
                    1,
                    &mut inb,
                    &mut n,
                    &mut seq,
                    lim,
                    b"",
                    now,
                    &mut Msgs::default(),
                );
                assert!(c.rpos <= c.rlen && c.rlen <= c.rbuf.len());
                let mut p = 0;
                let mut upgrade = false;
                while p < n {
                    assert!(!upgrade, "a request after an upgrade request");
                    let (rec, len) = decode(&inb[p..n]);
                    upgrade = rec.flags & 2 != 0;
                    seen.recs.push(rec);
                    p += len;
                }
                assert_eq!(p, n);
                if let Err(size) = res {
                    assert!(size > room - n);
                    need = size;
                }
                // Dart answers: plain answers, no upgrade
                for s in c.slots.iter_mut().filter(|s| !s.done) {
                    seen.slots.push((s.close, s.head, s.http10, s.key.clone()));
                    s.done = true;
                }
                c.pump();
                assert!(c.slots.is_empty() && !c.upgrading);
                let after = (seen.recs.len(), c.rpos, c.slots.len());
                if need == 0 && after == before {
                    break;
                }
            }
        }
        assert_eq!(seen.recs.len(), seen.slots.len());
        // only the last request may close
        let first_close = seen.slots.iter().position(|s| s.0);
        assert!(first_close.is_none_or(|i| i + 1 == seen.slots.len()));
        // the write buffer: some `100 Continue`, then maybe the answer
        // of a bad request. Nothing else, and nothing after it.
        let mut w = &c.wbuf[..];
        let mut conts = 0;
        while let Some(rest) = w.strip_prefix(CONTINUE) {
            w = rest;
            conts += 1;
        }
        if !w.is_empty() {
            assert!(w.starts_with(b"HTTP/1.1 4") || w.starts_with(b"HTTP/1.1 5"));
            assert!(c.closing);
        }
        seen.fail = w.to_vec();
        seen.body = c.body.is_some();
        if c.closing {
            assert!(seen.slots.last().is_some_and(|s| s.0) || !seen.fail.is_empty());
        }
        (seen, conts)
    }

    /// How the walk of [expected] ended.
    #[derive(Debug, PartialEq)]
    enum End {
        /// no more records can come (the end, a close, a body that is
        /// too big or not whole yet)
        Stop,
        /// a bad request: no more records, and a fail answer
        Reject,
    }

    /// The records Dart must get for `stream`, found request after
    /// request with httparse, [framing] and [dechunk], apart from `Conn`.
    /// Dart says no to each upgrade, so the walk goes on after one. Also
    /// gives the requests with `Expect: 100-continue` and a body.
    fn expected(stream: &[u8], lim: &Limits) -> (Vec<Rec>, usize, End) {
        let (mut out, mut asked, mut pos) = (Vec::new(), 0, 0);
        let end = loop {
            let s = &stream[pos..];
            if s.is_empty() {
                break End::Stop;
            }
            let mut hs = [httparse::EMPTY_HEADER; MAX_HEADERS];
            let mut req = httparse::Request::new(&mut hs);
            let head = match req.parse(s) {
                Ok(httparse::Status::Complete(h)) if h <= MAX_HEAD => h,
                Ok(httparse::Status::Partial) if s.len() <= MAX_HEAD => break End::Stop,
                _ => break End::Reject,
            };
            let want = want(&req);
            let rest = &s[head..];
            // a file upload (`multipart/form-data`, RFC 7578) has its own
            // limit. Content-Type comes once (RFC 9110 8.3). When a
            // client sends more, the last one counts.
            let form = values(&req, "content-type").last().is_some_and(|v| {
                let mime = v.split(|&c| c == b';').next().unwrap();
                ows(mime).eq_ignore_ascii_case(b"multipart/form-data")
            });
            let max = if form { lim.multipart } else { lim.body };
            let (body, used) = match want.framing {
                Framing::Reject => break End::Reject,
                Framing::Len(n) => {
                    let n = n as usize;
                    asked += usize::from(want.expect && n > 0);
                    if n > max || rest.len() < n {
                        break End::Stop;
                    }
                    (rest[..n].to_vec(), n)
                }
                Framing::Chunked => {
                    asked += usize::from(want.expect);
                    match dechunk(rest) {
                        Some((b, _)) if b.len() > max => break End::Stop,
                        Some(x) => x,
                        None => break End::Stop,
                    }
                }
            };
            out.push(Rec {
                flags: u32::from(want.http10) | (u32::from(want.key.is_some()) << 1),
                method: req.method.unwrap().as_bytes().to_vec(),
                target: escaped(req.path.unwrap()),
                headers: req
                    .headers
                    .iter()
                    .map(|h| (h.name.to_ascii_lowercase().into_bytes(), h.value.to_vec()))
                    .collect(),
                body,
            });
            pos += head + used;
            if want.close {
                break End::Stop;
            }
        };
        (out, asked, end)
    }

    /// A chunked body at the start of `s` (RFC 9112 7.1): the body and the
    /// bytes used. None when it is bad or not whole. Chunk size lines go
    /// to httparse. Like the server, a size line over [CHUNK_LINE] bytes
    /// and a trailer over [MAX_HEAD] bytes are bad: stricter on purpose.
    fn dechunk(s: &[u8]) -> Option<(Vec<u8>, usize)> {
        let (mut body, mut p) = (Vec::new(), 0);
        loop {
            // a size line starts with a hex digit, like `BodyRead::feed`
            if !s.get(p).is_some_and(u8::is_ascii_hexdigit) {
                return None;
            }
            let Ok(httparse::Status::Complete((used, size))) = httparse::parse_chunk_size(&s[p..])
            else {
                return None;
            };
            if used > CHUNK_LINE {
                return None;
            }
            // a control byte (but a tab) in the line is bad, like the server
            if super::bad_line_bytes(&s[p..p + used - 2]) {
                return None;
            }
            // spaces after the size are bad when no extension follows
            let size_end = |c: &u8| !c.is_ascii_hexdigit();
            let line = &s[p..p + used - 2];
            let tail = line
                .iter()
                .position(size_end)
                .map_or(&b""[..], |i| &line[i..]);
            if !tail.is_empty() && ows(tail).is_empty() {
                return None;
            }
            p += used;
            if size == 0 {
                // no trailer: an empty line. Else lines up to an empty one.
                if s[p..].starts_with(b"\r\n") {
                    return Some((body, p + 2));
                }
                let at = s[p..].windows(4).position(|w| w == b"\r\n\r\n")?;
                let ok = at + 4 <= MAX_HEAD && !super::bad_line_bytes(&s[p..p + at + 4]);
                return ok.then_some((body, p + at + 4));
            }
            let n = usize::try_from(size).ok()?;
            let data = s.get(p..p.checked_add(n)?.checked_add(2)?)?;
            if !data.ends_with(b"\r\n") {
                return None;
            }
            body.extend_from_slice(&data[..n]);
            p += n + 2;
        }
    }

    /// Many requests on one connection (pipelined, with bodies). Byte 0
    /// picks the read pieces, byte 1 the room in Dart's buffer, byte 2 the
    /// body limit, the rest is what the client sends. All at once or in
    /// pieces, with a big or a small buffer: Dart must get the same.
    pub fn conn(data: &[u8]) {
        let [seed, small, max, stream @ ..] = data else {
            return;
        };
        let lim = Limits {
            body: usize::from(*max) * 64,
            multipart: usize::from(*max) * 128,
            ..default_limits()
        };
        let big = REQ_HEAD + 4 * stream.len() + EXTERNAL_MIN;
        let (want, conts) = drive(stream, &[stream.len()], big, &lim);
        // the records match a walk of the stream that does not use `Conn`
        let (exp, asked, walk) = expected(stream, &lim);
        assert!(want.recs.len() >= exp.len(), "records are missing");
        assert_eq!(
            want.recs[..exp.len()],
            exp[..],
            "a record is not what the client sent"
        );
        assert_eq!(
            want.recs.len(),
            exp.len(),
            "a record after the end of the walk"
        );
        // a `100 Continue` only for a request that asked for it and has a
        // body. How many go out also hangs on how the bytes came in and on
        // which requests share one `parse` call, so this is an upper
        // bound, not an exact count.
        assert!(
            conts <= asked,
            "{conts} `100 Continue` for {asked} requests"
        );
        if walk == End::Reject {
            assert!(!want.fail.is_empty(), "a bad request got no answer");
        }
        let mut cuts = Vec::new();
        let (mut end, mut rng) = (0, u32::from(*seed) | 1);
        while end < stream.len() {
            end = (end + 1 + next(&mut rng) % 128).min(stream.len());
            cuts.push(end);
        }
        if cuts.is_empty() {
            return;
        }
        let small = usize::from(*small) * 4;
        for (cuts, room, what) in [
            (&[stream.len()][..], small, "small buffer"),
            (&cuts[..], big, "in pieces"),
            (&cuts[..], small, "in pieces, small buffer"),
        ] {
            let (seen, conts) = drive(stream, cuts, room, &lim);
            assert_eq!(seen, want, "{what}");
            assert!(
                conts <= asked,
                "{what}: {conts} `100 Continue` for {asked} requests"
            );
        }
    }

    /// a gRPC request (its content type)
    fn is_grpc(rec: &Rec) -> bool {
        // the rule of `Req::field`: `application/grpc`, then the end, `+`
        // or `;`
        let g = b"application/grpc";
        rec.headers.iter().any(|(n, v)| {
            n == b"content-type"
                && v.len() >= g.len()
                && v[..g.len()].eq_ignore_ascii_case(g)
                && matches!(v.get(g.len()), None | Some(b'+' | b';'))
        })
    }

    /// What one HTTP/2 connection gave Dart and the client.
    #[derive(Debug, PartialEq)]
    struct H2Seen {
        recs: Vec<Rec>,
        /// all bytes the server wrote
        out: Vec<u8>,
        /// the streamed body records: (seq, kind, status, bytes)
        body: Vec<(u32, u32, u16, Vec<u8>)>,
    }

    /// Feeds `stream` (after the preface) to one `Conn` with HTTP/2 on,
    /// cut at `cuts`. Request bodies may have `max` bytes. With `answer`,
    /// Dart answers each request with a body of that many bytes: whole
    /// (kind 0) or streamed in 3 parts (kind 6, 7, 8, some with trailers),
    /// in turn. A streamed request body gets each part acked at once
    /// (BODY_ACK), and its answer at its BODY_END.
    fn drive_h2(
        stream: &[u8],
        cuts: &[usize],
        small: usize,
        (max, big): (usize, bool),
        answer: Option<usize>,
    ) -> H2Seen {
        let lim = Limits {
            http2: true,
            max_streams: 8,
            body: max,
            multipart: 2 * max,
            stream: big,
            ..default_limits()
        };
        let now = Instant::now();
        let mut c = Conn::new(sock(), PEER, now);
        c.sniff = true;
        let (mut seq, mut fed, mut need, mut streamed) = (0u32, 0, 0, 0u64);
        let date = b"date: Thu, 01 Jan 2026 00:00:00 GMT\r\n";
        let mut seen = H2Seen {
            recs: Vec::new(),
            out: Vec::new(),
            body: Vec::new(),
        };
        // seqs whose body streams (flag bit 4), and those that ended
        let (mut open, mut ended) = (
            std::collections::HashSet::new(),
            std::collections::HashSet::new(),
        );
        let file = fuzz_file();
        let answer_one = |h2: &mut H2, seq: u32, w: &mut Vec<u8>| {
            let size = answer.unwrap();
            let body = vec![b'x'; size];
            if seq % 3 == 2 {
                // a file answer: whole, or (every other one) one that is
                // shorter than its length, so the stream is reset
                let start = if seq % 6 == 2 {
                    0
                } else {
                    FUZZ_FILE - size / 2
                };
                let src = FileSrc::open(file.as_bytes(), start as u64, size as u64, seq.into());
                h2.file(seq, 200, b"", src.expect("the fuzz file"), date, w);
            } else if seq.is_multiple_of(2) {
                h2.answer(seq, 200, b"X-A: 1\r\n", &body, date, w);
            } else if h2.start(seq, 200, b"", u64::from(seq), &body[..size / 3], date, w) {
                let trailers: &[u8] = if seq % 4 == 3 {
                    b"Grpc-Status: 0\r\n:bad: 1\r\nconnection: x\r\n"
                } else {
                    b""
                };
                h2.part(seq, &body[size / 3..], false, true, b"", w);
                h2.part(seq, b"", true, seq % 4 != 1, trailers, w);
            }
        };
        for &end in cuts {
            c.rbuf.drain(..c.rpos);
            c.rlen -= c.rpos;
            c.rpos = 0;
            c.rbuf.extend_from_slice(&stream[fed..end]);
            c.rlen = c.rbuf.len();
            fed = end;
            loop {
                let before = (seen.recs.len(), c.rpos);
                let room = small.max(need);
                need = 0;
                let mut inb = vec![0u8; room];
                let mut n = 0;
                let res = c.parse(
                    1,
                    &mut inb,
                    &mut n,
                    &mut seq,
                    &lim,
                    date,
                    now,
                    &mut Msgs::default(),
                );
                assert!(c.rpos <= c.rlen && c.rlen <= c.rbuf.len());
                let mut p = 0;
                while p < n {
                    let (rec, len) = decode(&inb[p..n]);
                    // flag bit 3, and bit 2 for a big body or bit 4 for
                    // a streamed one (no body in the record then)
                    assert_eq!(rec.flags & !(4 | 16), 8, "flags {}", rec.flags);
                    assert!(rec.flags & 16 == 0 || rec.body.is_empty());
                    assert!(!rec.method.is_empty() && !rec.target.is_empty());
                    assert!(rec.target.is_ascii() && rec.body.len() <= 2 * max);
                    for (name, value) in &rec.headers {
                        assert!(!name.iter().any(u8::is_ascii_uppercase), "{name:?}");
                        assert!(!value.iter().any(|&b| b == 0 || b == b'\r' || b == b'\n'));
                    }
                    let seq = u64::from_le_bytes(inb[p..p + 8].try_into().unwrap()) as u32;
                    let mut rec = rec;
                    if rec.flags & 16 == 0 && is_grpc(&rec) {
                        // a gRPC body that came whole (`take_whole`), or
                        // none: as Dart would see it streamed, so the
                        // reads do not change the result
                        rec.flags |= 16;
                        let body = std::mem::take(&mut rec.body);
                        if !body.is_empty() {
                            seen.body.push((seq, crate::BODY_PART, 0, body));
                        }
                        seen.body.push((seq, BODY_END, 0, Vec::new()));
                        open.insert(seq);
                        ended.insert(seq);
                    }
                    if rec.flags & 16 != 0 && !ended.contains(&seq) {
                        open.insert(seq);
                    } else if let (Some(_), Some(h2)) = (answer, c.h2.as_mut()) {
                        answer_one(h2, seq, &mut c.wbuf);
                    }
                    seen.recs.push(rec);
                    p += len;
                }
                assert_eq!(p, n);
                if let Err(size) = res {
                    assert!(size > room - n);
                    need = size;
                }
                // write all that may go: the client reads everything
                if let Some(h2) = c.h2.as_mut() {
                    // streamed bodies: only after their record, nothing
                    // after the end, one end each
                    for (seq, kind, code, data) in std::mem::take(&mut h2.to_dart) {
                        assert!(open.contains(&seq) && !ended.contains(&seq));
                        if kind == BODY_END {
                            ended.insert(seq);
                            if answer.is_some() && code == 0 {
                                answer_one(h2, seq, &mut c.wbuf);
                            }
                        } else {
                            assert!(kind == crate::BODY_PART && !data.is_empty() && code == 0);
                            if answer.is_some() {
                                h2.ack(seq, data.len() as u64, now, &mut c.wbuf);
                            }
                        }
                        seen.body.push((seq, kind, code, data));
                    }
                    loop {
                        h2.send(&mut c.wbuf, c.wpos, c.written, &mut c.marks);
                        c.written += c.wbuf.len() as u64;
                        seen.out.append(&mut c.wbuf);
                        if !h2.can_send() {
                            break;
                        }
                    }
                    // STREAM_SENT: never more bytes than the answers have
                    streamed += c.marks.drain(..).map(|m| m.2).sum::<u64>();
                    assert!(streamed <= (answer.unwrap_or(0) * seen.recs.len()) as u64);
                    h2.gone.clear();
                    h2.gone_streams.clear();
                    h2.expired_streams.clear();
                    for (_, code) in h2.files_done.drain(..) {
                        assert!(code <= FILE_FAILED);
                    }
                }
                c.paused = false;
                if need == 0 && (seen.recs.len(), c.rpos) == before {
                    break;
                }
            }
        }
        assert!(c.h2.as_ref().is_none_or(|h| h.held.is_none()));
        // a body that still streams gets its end when the connection dies
        if let Some(h2) = c.h2.as_ref() {
            for seq in h2.streaming() {
                assert!(open.contains(&seq) && ended.insert(seq));
            }
        }
        assert_eq!(open, ended, "each streamed body ends once");
        // parts that waited for Dart are joined, so how the bytes came in
        // changes the part sizes: compare one part per stream
        let mut joined: Vec<(u32, u32, u16, Vec<u8>)> = Vec::new();
        for rec in std::mem::take(&mut seen.body) {
            let at = joined
                .iter()
                .position(|j| j.0 == rec.0 && j.1 == crate::BODY_PART && rec.1 == crate::BODY_PART);
            match at {
                Some(i) => joined[i].3.extend_from_slice(&rec.3),
                None => joined.push(rec),
            }
        }
        seen.body = joined;
        seen
    }

    /// Checks the frames the server wrote: whole and valid, no frame
    /// after a GOAWAY with an error, and each stream ends once.
    fn check_h2_out(out: &[u8]) {
        use crate::h2::frame;
        let mut p = 0;
        let mut ended = std::collections::HashSet::new();
        let mut dead = false;
        while p < out.len() {
            let h = frame::read_head(&out[p..]).expect("a whole frame head");
            let end = p + frame::HEAD + h.len;
            assert!(end <= out.len(), "a cut frame");
            assert!(!dead, "a frame after GOAWAY with an error");
            let f = frame::parse(&h, &out[p + frame::HEAD..end]).expect("a valid frame");
            match f {
                crate::h2::frame::Frame::GoAway { code, .. } => dead = code != 0,
                crate::h2::frame::Frame::Data { end, .. }
                | crate::h2::frame::Frame::Headers {
                    end_stream: end, ..
                } => {
                    assert!(!ended.contains(&h.id), "a frame after END_STREAM");
                    if end {
                        ended.insert(h.id);
                    }
                }
                _ => {}
            }
            p = end;
        }
    }

    /// HTTP/2: random bytes after the preface and an empty SETTINGS, so
    /// most of them are frames. Byte 0 picks the read pieces, byte 1 the
    /// room in Dart's buffer, byte 2 the answer size and the body limit.
    /// When Dart does not answer, the output hangs only on the bytes, not
    /// on how they came in: all at once or in pieces must give the same.
    /// With answers, the frames must be valid.
    /// A fake socket for [tls_handshake]: gives `data` in pieces (each
    /// piece ends in WouldBlock, like an empty socket) and drops writes.
    struct Pieces<'a> {
        data: &'a [u8],
        pos: usize,
        /// where the current piece ends
        end: usize,
        rng: u32,
        /// 0: all at once
        step: usize,
    }

    impl Read for Pieces<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if self.pos == self.data.len() {
                return Ok(0);
            }
            if self.pos == self.end {
                return Err(ErrorKind::WouldBlock.into());
            }
            let k = buf.len().min(self.end - self.pos);
            buf[..k].copy_from_slice(&self.data[self.pos..self.pos + k]);
            self.pos += k;
            Ok(k)
        }
    }

    impl Write for Pieces<'_> {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl Pieces<'_> {
        /// The next piece: true when there is one.
        fn next_piece(&mut self) -> bool {
            if self.end == self.data.len() {
                return false;
            }
            self.end = if self.step == 0 {
                self.data.len()
            } else {
                (self.end + 1 + next(&mut self.rng) % self.step).min(self.data.len())
            };
            true
        }
    }

    /// Feeds `p` to a new TLS connection the way `Conn::read` does, and
    /// writes its answers like `Conn::flush`. Returns (it failed, the
    /// handshake is over, plain text bytes).
    fn tls_feed(p: &mut Pieces) -> (bool, bool, usize) {
        static CFG: OnceLock<Arc<rustls::ServerConfig>> = OnceLock::new();
        let cfg = CFG.get_or_init(|| {
            let cert = include_bytes!("../../test/certs/cert1.pem");
            let key = include_bytes!("../../test/certs/key1.pem");
            tls::config(tls::Keys::alone(tls::certified(cert, key).unwrap()), true)
        });
        let mut t = Tls::new(rustls::ServerConnection::new(cfg.clone()).unwrap());
        let mut buf = vec![0u8; READ_ROOM];
        let mut plain = 0;
        while p.next_piece() {
            loop {
                match tls::read(&mut t, p, &mut buf) {
                    Ok(0) => return (false, !t.conn.is_handshaking(), plain),
                    Ok(k) => plain += k,
                    Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                    Err(_) => return (true, false, plain),
                }
            }
            // the answers (eg. ServerHello): rustls must take and give them
            assert_eq!(tls::write(&mut t, p, b"ok"), Some(2));
            assert!(!t.conn.wants_write());
            let _ = t.pick();
        }
        (false, !t.conn.is_handshaking(), plain)
    }

    /// Random bytes as the client side of a TLS connection, in pieces
    /// (byte 0 picks their size). No panic, no hang, and the pieces must
    /// not change the result.
    pub fn tls_handshake(data: &[u8]) {
        let [seed, body @ ..] = data else {
            return;
        };
        let mut whole = Pieces {
            data: body,
            pos: 0,
            end: 0,
            rng: 1,
            step: 0,
        };
        let mut parts = Pieces {
            data: body,
            pos: 0,
            end: 0,
            rng: u32::from(*seed) | 1,
            step: 64,
        };
        assert_eq!(tls_feed(&mut whole), tls_feed(&mut parts));
    }

    /// the size of the file of the file answers of [h2_conn]
    const FUZZ_FILE: usize = 256 * 1024;

    /// The path of a file of [FUZZ_FILE] bytes, made once.
    fn fuzz_file() -> &'static str {
        static PATH: std::sync::OnceLock<String> = std::sync::OnceLock::new();
        PATH.get_or_init(|| {
            let path = std::env::temp_dir().join(format!("dox-fuzz-{}", std::process::id()));
            std::fs::write(&path, vec![b'f'; FUZZ_FILE]).unwrap();
            path.to_str().unwrap().to_owned()
        })
    }

    pub fn h2_conn(data: &[u8]) {
        let [seed, small, size, rest @ ..] = data else {
            return;
        };
        let mut stream = crate::h2::PREFACE.to_vec();
        crate::h2::frame::write(&mut stream, crate::h2::frame::SETTINGS, 0, 0, b"");
        if seed & 1 == 1 {
            // gRPC requests on streams 1 and 3: their bodies stream to Dart
            for (id, ct) in [
                (1, &b"application/grpc"[..]),
                (3, b"Application/GRPC+proto"),
            ] {
                let mut block = Vec::new();
                for (n, v) in [
                    (&b":method"[..], &b"POST"[..]),
                    (b":scheme", b"http"),
                    (b":path", b"/a.B/C"),
                    (b"content-type", ct),
                    (b"te", b"trailers"),
                ] {
                    crate::h2::hpack::encode_field(n, v, &mut block);
                }
                let flags = crate::h2::frame::END_HEADERS;
                crate::h2::frame::write(&mut stream, crate::h2::frame::HEADERS, flags, id, &block);
            }
        }
        stream.extend_from_slice(rest);
        let big = REQ_HEAD + 4 * stream.len() + MAX_HEAD;
        let max = usize::from(*size) * 256;
        // bit 1 of the seed: big bodies stream (see STREAM_MIN)
        let max = (max, seed & 2 != 0);
        let want = drive_h2(&stream, &[stream.len()], big, max, None);
        check_h2_out(&want.out);
        let mut cuts = Vec::new();
        let (mut end, mut rng) = (0, u32::from(*seed) | 1);
        while end < stream.len() {
            end = (end + 1 + next(&mut rng) % 128).min(stream.len());
            cuts.push(end);
        }
        let small = usize::from(*small) * 4;
        for (cuts, room, what) in [
            (&[stream.len()][..], small, "small buffer"),
            (&cuts[..], big, "in pieces"),
            (&cuts[..], small, "in pieces, small buffer"),
        ] {
            assert_eq!(drive_h2(&stream, cuts, room, max, None), want, "{what}");
        }
        let size = usize::from(*size) * 1024;
        for cuts in [&[stream.len()][..], &cuts[..]] {
            let seen = drive_h2(&stream, cuts, big, max, Some(size));
            check_h2_out(&seen.out);
        }
    }

    /// `aead::open` on untrusted cookie bytes. Byte 0 is the aad length,
    /// bytes 1 and 2 pick a byte to change, then aad, then the data.
    pub fn aead_open(data: &[u8]) {
        let [alen, f0, f1, rest @ ..] = data else {
            return;
        };
        let key = [7u8; aead::KEY_LEN];
        let (aad, data) = rest.split_at(usize::from(*alen).min(rest.len()));
        // random data: no panic, and the FFI call agrees
        let plain_len = data.len().checked_sub(aead::NONCE_LEN + aead::TAG_LEN);
        let mut out = vec![0u8; plain_len.unwrap_or(0)];
        let ok = plain_len.is_some() && aead::open(&key, aad, data, &mut out);
        assert_eq!(ffi_open(&key, aad, data), ok.then_some(out));
        // seal the data as plain text: open gives it back
        let nonce: [u8; aead::NONCE_LEN] =
            std::array::from_fn(|i| aad.get(i).copied().unwrap_or(0));
        let mut sealed = vec![0u8; data.len() + aead::NONCE_LEN + aead::TAG_LEN];
        aead::seal_with_nonce(&key, &nonce, aad, data, &mut sealed);
        assert_eq!(ffi_open(&key, aad, &sealed).as_deref(), Some(data));
        // one changed byte of the sealed data or the aad: open fails
        let mut aad = aad.to_vec();
        let at = usize::from(*f0) << 8 | usize::from(*f1);
        let at = at % (sealed.len() + aad.len());
        if at < sealed.len() {
            sealed[at] ^= 1 << (f1 % 8);
        } else {
            aad[at - sealed.len()] ^= 1 << (f1 % 8);
        }
        assert_eq!(ffi_open(&key, &aad, &sealed), None, "a changed byte opened");
        // cut data never opens
        for cut in [0, 1, aead::NONCE_LEN + aead::TAG_LEN - 1] {
            assert_eq!(ffi_open(&key, &aad, &sealed[..cut.min(sealed.len())]), None);
        }
        // the FFI seal writes exactly `plain + 28` bytes, then it opens
        let mut out = vec![0u8; data.len() + aead::NONCE_LEN + aead::TAG_LEN];
        let r = unsafe {
            aead::dox_aes_gcm_seal(
                key.as_ptr(),
                aad.as_ptr(),
                aad.len() as i64,
                data.as_ptr(),
                data.len() as i64,
                out.as_mut_ptr(),
            )
        };
        assert_eq!(r, 0);
        assert_eq!(ffi_open(&key, &aad, &out).as_deref(), Some(data));
        // bad arguments from Dart: a null pointer with a length, or a
        // negative length. -1, and nothing is read or written.
        let (k, nul, neg) = (key.as_ptr(), std::ptr::null(), -1 - i64::from(*f0));
        let (d, n) = (out.as_ptr(), out.len() as i64);
        let mut o = vec![0u8; out.len()];
        let o = o.as_mut_ptr();
        unsafe {
            assert_eq!(aead::dox_aes_gcm_open(nul, d, 0, d, n, o), -1);
            assert_eq!(aead::dox_aes_gcm_open(k, nul, 1, d, n, o), -1);
            assert_eq!(aead::dox_aes_gcm_open(k, d, neg, d, n, o), -1);
            assert_eq!(aead::dox_aes_gcm_open(k, d, 0, nul, n, o), -1);
            assert_eq!(aead::dox_aes_gcm_open(k, d, 0, d, neg, o), -1);
            if n > 28 {
                let null_out = std::ptr::null_mut();
                assert_eq!(aead::dox_aes_gcm_open(k, d, 0, d, n, null_out), -1);
            }
            assert_eq!(aead::dox_aes_gcm_seal(nul, d, 0, d, 0, o), -1);
            assert_eq!(aead::dox_aes_gcm_seal(k, d, neg, d, 0, o), -1);
            assert_eq!(aead::dox_aes_gcm_seal(k, d, 0, d, neg, o), -1);
            assert_eq!(aead::dox_aes_gcm_seal(k, d, 0, nul, 1, o), -1);
            assert_eq!(
                aead::dox_aes_gcm_seal(k, d, 0, d, 0, std::ptr::null_mut()),
                -1
            );
        }
    }

    /// `dox_aes_gcm_open` with an out buffer of exactly `data - 28` bytes
    /// (the sanitizer sees a write past it). None when it fails.
    fn ffi_open(key: &[u8; aead::KEY_LEN], aad: &[u8], data: &[u8]) -> Option<Vec<u8>> {
        let mut out = vec![0u8; data.len().saturating_sub(aead::NONCE_LEN + aead::TAG_LEN)];
        let r = unsafe {
            aead::dox_aes_gcm_open(
                key.as_ptr(),
                aad.as_ptr(),
                aad.len() as i64,
                data.as_ptr(),
                data.len() as i64,
                out.as_mut_ptr(),
            )
        };
        if r < 0 {
            assert_eq!(r, -1);
            assert!(out.iter().all(|&b| b == 0), "bytes left after a fail");
            return None;
        }
        assert_eq!(r as usize, out.len());
        Some(out)
    }
}
