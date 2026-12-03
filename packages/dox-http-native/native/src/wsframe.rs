//! The server side of a WebSocket: frames are read and written in place,
//! with no allocation per message. The frame header (lengths, opcodes)
//! is tungstenite's `FrameHeader`. Here: unmasking, messages in parts,
//! ping/pong and the close handshake, like tungstenite's `WebSocketContext`.

use std::io::{Cursor, ErrorKind, Read, Write};

use tungstenite::protocol::frame::FrameHeader;
use tungstenite::protocol::frame::coding::{CloseCode, Control, Data, OpCode};

/// The read buffer starts this big (and goes back to it when empty).
/// Fuzz: small, so short inputs reach the grow and free paths.
#[cfg(not(fuzzing))]
pub(crate) const READ_BUF: usize = 4 * 1024;
#[cfg(fuzzing)]
pub(crate) const READ_BUF: usize = 64;

/// What a read got.
#[derive(Debug, PartialEq)]
pub(crate) enum Got {
    /// a whole message: its bytes are `Codec::msg`
    Text,
    Binary,
    /// the close of the peer: (code, reason). No code: 1005, like dart:io.
    Close(u16, Vec<u8>),
    /// a ping (the pong is written) or a pong
    Control,
}

/// Why a read stopped.
#[derive(Debug, PartialEq)]
pub(crate) enum Fail {
    /// no more bytes now
    WouldBlock,
    /// the close handshake is over
    Closed,
    /// the client hung up with no close frame
    Reset,
    /// a frame or message over the limit
    Size,
    /// a text message that is not UTF-8
    Utf8,
    /// any other break of the protocol
    Protocol,
    /// a socket error
    Io,
}

pub(crate) struct Codec {
    /// bytes read: `pos..len` are not parsed yet
    buf: Vec<u8>,
    pos: usize,
    len: usize,
    /// the parts of a message in parts so far, and if it is text
    frag: Vec<u8>,
    frag_text: Option<bool>,
    /// text in parts: `frag[..checked]` is UTF-8 (checked as parts come)
    checked: usize,
    /// the last whole message: `frag` when `in_frag`, else `buf[at..end]`
    at: usize,
    end: usize,
    in_frag: bool,
    max: usize,
    /// our close frame is written
    pub(crate) sent_close: bool,
    /// the peer's close frame came
    peer_closed: bool,
}

impl Codec {
    /// `part`: bytes read after the upgrade request
    pub(crate) fn new(part: &[u8], max: usize) -> Self {
        Codec {
            // made by the first read
            buf: part.to_vec(),
            pos: 0,
            len: part.len(),
            frag: Vec::new(),
            frag_text: None,
            checked: 0,
            at: 0,
            end: 0,
            in_frag: false,
            max,
            sent_close: false,
            peer_closed: false,
        }
    }

    /// The bytes of the last `Got::Text` or `Got::Binary`.
    pub(crate) fn msg(&self) -> &[u8] {
        if self.in_frag {
            &self.frag
        } else {
            &self.buf[self.at..self.end]
        }
    }

    /// Reads the next message. Pongs and close answers go to `io` (its
    /// `Write` must not fail: a write buffer).
    pub(crate) fn read(&mut self, io: &mut (impl Read + Write)) -> Result<Got, Fail> {
        if self.peer_closed {
            return Err(Fail::Closed);
        }
        // the last message is used. A big one in parts: do not keep it (but
        // never the parts of a message that is still coming)
        if std::mem::take(&mut self.in_frag)
            && self.frag_text.is_none()
            && self.frag.capacity() > 4 * READ_BUF
        {
            self.frag = Vec::new();
        }
        loop {
            // need: bytes the next frame needs at least, None: a whole frame
            let need = match self.frame(io)? {
                Ok(Some(got)) => return Ok(got),
                Ok(None) => continue,
                Err(need) => need,
            };
            self.fill(io, need)?;
        }
    }

    /// One frame from the buffer. Err(n): it needs `n` bytes from `pos`.
    #[allow(clippy::type_complexity)]
    fn frame(&mut self, io: &mut impl Write) -> Result<Result<Option<Got>, usize>, Fail> {
        let have = self.len - self.pos;
        let mut cur = Cursor::new(&self.buf[self.pos..self.len]);
        let (head, n) = match FrameHeader::parse(&mut cur) {
            Ok(Some(h)) => h,
            Ok(None) => return Ok(Err(have + 1)),
            Err(_) => return Err(Fail::Protocol),
        };
        let hl = cur.position() as usize;
        if head.rsv1 || head.rsv2 || head.rsv3 {
            return Err(Fail::Protocol);
        }
        let Some(mask) = head.mask else {
            return Err(Fail::Protocol); // a client masks all frames
        };
        if n > self.max as u64 {
            return Err(Fail::Size);
        }
        if matches!(head.opcode, OpCode::Control(_)) && n > 125 {
            return Err(Fail::Protocol); // before its bytes come
        }
        let n = n as usize;
        if have < hl + n {
            return Ok(Err(hl + n));
        }
        let at = self.pos + hl;
        let end = at + n;
        self.pos = end;
        unmask(&mut self.buf[at..end], mask);
        let fin = head.is_final;
        match head.opcode {
            OpCode::Control(c) => {
                if !fin || n > 125 {
                    return Err(Fail::Protocol);
                }
                match c {
                    Control::Ping => {
                        if !self.sent_close {
                            write_frame(io, OpCode::Control(Control::Pong), &self.buf[at..end]);
                        }
                        Ok(Ok(Some(Got::Control)))
                    }
                    Control::Pong => Ok(Ok(Some(Got::Control))),
                    Control::Close => self.peer_close(io, at, end).map(|g| Ok(Some(g))),
                    Control::Reserved(_) => Err(Fail::Protocol),
                }
            }
            OpCode::Data(d) => match (d, self.frag_text) {
                (Data::Continue, None) => Err(Fail::Protocol),
                (Data::Continue, Some(text)) => {
                    if self.frag.len() + n > self.max {
                        return Err(Fail::Size);
                    }
                    self.frag.extend_from_slice(&self.buf[at..end]);
                    if text {
                        self.check_part(fin)?;
                    }
                    if !fin {
                        return Ok(Ok(None));
                    }
                    self.frag_text = None;
                    self.in_frag = true;
                    Ok(Ok(Some(if text { Got::Text } else { Got::Binary })))
                }
                (_, Some(_)) => Err(Fail::Protocol), // a part was due
                (Data::Text | Data::Binary, None) => {
                    let text = d == Data::Text;
                    if !fin {
                        self.frag.clear();
                        self.frag.extend_from_slice(&self.buf[at..end]);
                        self.frag_text = Some(text);
                        self.checked = 0;
                        if text {
                            self.check_part(false)?;
                        }
                        return Ok(Ok(None));
                    }
                    self.in_frag = false;
                    self.at = at;
                    self.end = end;
                    if text && std::str::from_utf8(&self.buf[at..end]).is_err() {
                        return Err(Fail::Utf8);
                    }
                    Ok(Ok(Some(if text { Got::Text } else { Got::Binary })))
                }
                (Data::Reserved(_), None) => Err(Fail::Protocol),
            },
        }
    }

    /// Checks the new bytes of a text in parts: bad UTF-8 fails at once
    /// (like tungstenite). A cut character may wait for the next part,
    /// unless this is the `last` one.
    fn check_part(&mut self, last: bool) -> Result<(), Fail> {
        match std::str::from_utf8(&self.frag[self.checked..]) {
            Ok(_) => self.checked = self.frag.len(),
            Err(e) if e.error_len().is_none() && !last => self.checked += e.valid_up_to(),
            Err(_) => return Err(Fail::Utf8),
        }
        Ok(())
    }

    /// The peer's close frame in `buf[at..end]`: answered with the same
    /// code, unless ours went out first.
    fn peer_close(&mut self, io: &mut impl Write, at: usize, end: usize) -> Result<Got, Fail> {
        let p = &self.buf[at..end];
        let (code, reason) = match p.len() {
            0 => (None, &[][..]),
            1 => return Err(Fail::Protocol),
            _ => (Some(u16::from_be_bytes([p[0], p[1]])), &p[2..]),
        };
        if std::str::from_utf8(reason).is_err() {
            return Err(Fail::Utf8);
        }
        self.peer_closed = true;
        let (code, reason) = match code {
            None => (None, Vec::new()),
            Some(c) if !CloseCode::from(c).is_allowed() => {
                (Some(1002), b"Protocol violation".to_vec())
            }
            Some(c) => (Some(c), reason.to_vec()),
        };
        if !self.sent_close {
            self.sent_close = true;
            write_close(io, code, &reason);
        }
        Ok(Got::Close(code.unwrap_or(1005), reason))
    }

    /// Reads until `need` bytes wait from `pos`.
    fn fill(&mut self, io: &mut impl Read, need: usize) -> Result<(), Fail> {
        if self.pos == self.len {
            self.pos = 0;
            self.len = 0;
            if self.buf.len() > 4 * READ_BUF {
                self.buf = vec![0; READ_BUF]; // do not keep a big buffer
            }
        } else if self.pos > 0 {
            self.buf.copy_within(self.pos..self.len, 0);
            self.len -= self.pos;
            self.pos = 0;
        }
        // grow only when full, at most to double: the buffer is never more
        // than twice the bytes that came, whatever length a header claims
        // (a buffer under READ_BUF, eg. made from the bytes after the
        // upgrade, grows at once: else each read gets only that many)
        let full = self.len == self.buf.len() || self.buf.len() < READ_BUF;
        if full && self.buf.len() < need.max(READ_BUF) {
            let n = need.max(READ_BUF).min((2 * self.buf.len()).max(READ_BUF));
            self.buf.resize(n, 0);
        }
        loop {
            match io.read(&mut self.buf[self.len..]) {
                Ok(0) => {
                    return Err(if self.peer_closed {
                        Fail::Closed
                    } else {
                        Fail::Reset
                    });
                }
                Ok(k) => {
                    self.len += k;
                    return Ok(());
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => return Err(Fail::WouldBlock),
                Err(_) => return Err(Fail::Io),
            }
        }
    }

    /// Writes our close frame once. No code: an empty close frame.
    pub(crate) fn close(&mut self, out: &mut impl Write, code: Option<u16>, reason: &[u8]) {
        if !self.sent_close && !self.peer_closed {
            self.sent_close = true;
            write_close(out, code, reason);
        }
    }

    /// true when no more messages may go out
    pub(crate) fn done(&self) -> bool {
        self.sent_close || self.peer_closed
    }
}

/// Writes one whole frame (server: no mask).
pub(crate) fn write_frame(out: &mut impl Write, op: OpCode, payload: &[u8]) {
    let head = FrameHeader {
        opcode: op,
        ..FrameHeader::default()
    };
    let _ = head.format(payload.len() as u64, out);
    let _ = out.write_all(payload);
}

fn write_close(out: &mut impl Write, code: Option<u16>, reason: &[u8]) {
    let op = OpCode::Control(Control::Close);
    match code {
        None => write_frame(out, op, &[]),
        Some(c) => {
            let mut p = [0u8; 125];
            let r = reason.len().min(123);
            p[..2].copy_from_slice(&c.to_be_bytes());
            p[2..2 + r].copy_from_slice(&reason[..r]);
            write_frame(out, op, &p[..2 + r]);
        }
    }
}

/// XORs the client's mask on, 8 bytes at a time.
fn unmask(buf: &mut [u8], mask: [u8; 4]) {
    let m = u64::from_ne_bytes([
        mask[0], mask[1], mask[2], mask[3], mask[0], mask[1], mask[2], mask[3],
    ]);
    let (chunks, rest) = buf.as_chunks_mut::<8>();
    for c in chunks {
        *c = (u64::from_ne_bytes(*c) ^ m).to_ne_bytes();
    }
    for (i, b) in rest.iter_mut().enumerate() {
        *b ^= mask[i & 3];
    }
}

/// Fuzz: the first byte is the read size, the rest comes from the client.
/// Reads must end in an error, never panic, and every message keeps the
/// limit (and is UTF-8 for text).
#[cfg(fuzzing)]
pub(crate) fn fuzz(data: &[u8]) {
    struct Feed<'a>(&'a [u8], usize, Vec<u8>);
    impl Read for Feed<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if self.0.is_empty() {
                return Err(ErrorKind::WouldBlock.into());
            }
            let k = buf.len().min(self.1).min(self.0.len());
            buf[..k].copy_from_slice(&self.0[..k]);
            self.0 = &self.0[k..];
            Ok(k)
        }
    }
    impl Write for Feed<'_> {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.2.extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let Some((&step, rest)) = data.split_first() else {
        return;
    };
    const MAX: usize = 1024;
    let mut c = Codec::new(&[], MAX);
    let mut io = Feed(rest, usize::from(step).max(1), Vec::new());
    // `msg` only after a message: after a control frame it is stale
    while let Ok(got) = c.read(&mut io) {
        match got {
            Got::Text => {
                assert!(c.msg().len() <= MAX);
                assert!(std::str::from_utf8(c.msg()).is_ok());
            }
            Got::Binary => assert!(c.msg().len() <= MAX),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// a masked client frame
    fn client(op: u8, fin: bool, payload: &[u8]) -> Vec<u8> {
        let mask = [1, 2, 3, 4];
        let head = FrameHeader {
            is_final: fin,
            opcode: OpCode::from(op),
            mask: Some(mask),
            ..FrameHeader::default()
        };
        let mut out = Vec::new();
        head.format(payload.len() as u64, &mut out).unwrap();
        let mut p = payload.to_vec();
        unmask(&mut p, mask);
        out.extend_from_slice(&p);
        out
    }

    /// reads from `input` in pieces of `step` bytes, writes to `out`
    struct Pipe {
        input: Vec<u8>,
        at: usize,
        step: usize,
        out: Vec<u8>,
    }

    impl Read for Pipe {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if self.at == self.input.len() {
                return Err(ErrorKind::WouldBlock.into());
            }
            let k = buf.len().min(self.step).min(self.input.len() - self.at);
            buf[..k].copy_from_slice(&self.input[self.at..self.at + k]);
            self.at += k;
            Ok(k)
        }
    }

    impl Write for Pipe {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.out.extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn pipe(input: Vec<u8>, step: usize) -> Pipe {
        Pipe {
            input,
            at: 0,
            step,
            out: Vec::new(),
        }
    }

    #[test]
    fn messages_whole_and_in_parts_any_read_size() {
        let big = vec![b'x'; 70_000];
        let mut input = client(1, true, b"hi");
        input.extend(client(2, true, &big));
        input.extend(client(1, false, "h\u{e9}".as_bytes()));
        input.extend(client(9, true, b"p")); // a ping between parts
        input.extend(client(0, true, b"llo"));
        for step in [1, 3, 4096, 1 << 20] {
            let mut c = Codec::new(&[], 1 << 20);
            let mut p = pipe(input.clone(), step);
            assert_eq!(c.read(&mut p), Ok(Got::Text));
            assert_eq!(c.msg(), b"hi");
            assert_eq!(c.read(&mut p), Ok(Got::Binary));
            assert_eq!(c.msg(), &big[..]);
            assert_eq!(c.read(&mut p), Ok(Got::Control));
            assert_eq!(c.read(&mut p), Ok(Got::Text));
            assert_eq!(c.msg(), "h\u{e9}llo".as_bytes());
            assert_eq!(c.read(&mut p), Err(Fail::WouldBlock));
            assert_eq!(p.out, [0x8a, 1, b'p']); // the pong
        }
    }

    #[test]
    fn close_handshake() {
        let mut close = 1000u16.to_be_bytes().to_vec();
        close.extend_from_slice(b"bye");
        let mut c = Codec::new(&client(8, true, &close), 1024);
        let mut p = pipe(Vec::new(), 10);
        assert_eq!(c.read(&mut p), Ok(Got::Close(1000, b"bye".to_vec())));
        assert_eq!(p.out, [0x88, 5, 0x03, 0xe8, b'b', b'y', b'e']);
        assert_eq!(c.read(&mut p), Err(Fail::Closed));
        assert!(c.done());
        // our close first: no second close frame
        let mut c = Codec::new(&client(8, true, &[]), 1024);
        let mut out = Vec::new();
        c.close(&mut out, Some(1001), b"");
        assert_eq!(out, [0x88, 2, 0x03, 0xe9]);
        let mut p = pipe(Vec::new(), 10);
        assert_eq!(c.read(&mut p), Ok(Got::Close(1005, Vec::new())));
        assert!(p.out.is_empty());
        // a bad code is answered with 1002
        let mut c = Codec::new(&client(8, true, &1005u16.to_be_bytes()), 1024);
        let mut p = pipe(Vec::new(), 10);
        assert_eq!(
            c.read(&mut p),
            Ok(Got::Close(1002, b"Protocol violation".to_vec()))
        );
    }

    #[test]
    fn a_big_length_grows_the_buffer_only_with_bytes() {
        // a header that claims 1 MiB, then 10 bytes
        let mut input = client(2, true, &vec![0; 1 << 20]);
        input.truncate(14 + 10);
        let mut c = Codec::new(&[], 1 << 20);
        assert_eq!(c.read(&mut pipe(input, 1 << 20)), Err(Fail::WouldBlock));
        assert!(c.buf.len() <= 2 * READ_BUF);
        // a control frame over 125 bytes fails on its header
        let mut ping = client(9, true, &[0; 200]);
        ping.truncate(4 + 4);
        let mut c = Codec::new(&ping, 1024);
        assert_eq!(c.read(&mut pipe(Vec::new(), 1)), Err(Fail::Protocol));
    }

    /// A frame that came with the upgrade request: the buffer still grows to
    /// READ_BUF, so later frames do not take one read each.
    #[test]
    fn a_small_first_buffer_grows() {
        let first = client(2, true, b"x");
        let mut c = Codec::new(&first, 1024);
        let mut rest = Vec::new();
        for _ in 0..1000 {
            rest.extend(client(2, true, b"x"));
        }
        let mut p = pipe(rest, 1 << 20);
        assert_eq!(c.read(&mut p), Ok(Got::Binary));
        assert_eq!(c.read(&mut p), Ok(Got::Binary));
        assert!(c.buf.len() >= READ_BUF);
    }

    /// A big message in parts, then another in parts with a ping between
    /// its parts: the parts that came stay (the free of the first one's
    /// buffer must not drop them).
    #[test]
    fn parts_stay_after_a_big_message_in_parts() {
        for op in [1u8, 2] {
            let big = vec![b'a'; 20_000];
            let mut input = client(op, false, b"a");
            input.extend(client(0, true, &big));
            input.extend(client(op, false, &big));
            input.extend(client(9, true, b"p"));
            input.extend(client(0, true, b"x"));
            let mut c = Codec::new(&[], 1 << 20);
            let mut p = pipe(input, 1 << 20);
            assert!(matches!(c.read(&mut p), Ok(Got::Text | Got::Binary)));
            assert_eq!(c.msg().len(), 20_001);
            assert_eq!(c.read(&mut p), Ok(Got::Control));
            assert!(matches!(c.read(&mut p), Ok(Got::Text | Got::Binary)));
            assert_eq!(c.msg().len(), 20_001, "opcode {op}");
        }
    }

    #[test]
    fn protocol_errors() {
        let bad = |input: Vec<u8>, fail: Fail| {
            let mut c = Codec::new(&input, 16);
            assert_eq!(c.read(&mut pipe(Vec::new(), 1)), Err(fail));
        };
        bad(client(1, true, &[0xff]), Fail::Utf8);
        bad(client(1, false, &[b'a', 0xff]), Fail::Utf8); // at once, no last part
        let mut cut = client(1, false, &[0xc3]); // a cut character is fine ...
        cut.extend(client(0, true, &[]));
        bad(cut, Fail::Utf8); // ... unless the message ends there
        bad(client(2, true, &[0; 17]), Fail::Size);
        bad(client(0, true, b"x"), Fail::Protocol); // no first part
        bad(client(9, false, b"x"), Fail::Protocol); // control in parts
        bad(client(3, true, b"x"), Fail::Protocol); // reserved opcode
        bad(client(8, true, b"x"), Fail::Protocol); // close of 1 byte
        bad(vec![0x81, 0x01, b'x'], Fail::Protocol); // no mask
        let mut both = client(1, false, b"a");
        both.extend(client(1, true, b"b")); // a new message before the end
        bad(both, Fail::Protocol);
        let mut parts = client(2, false, &[0; 10]);
        parts.extend(client(0, true, &[0; 10]));
        bad(parts, Fail::Size);
        // EOF with no close frame
        let mut c = Codec::new(&[], 16);
        struct Eof;
        impl Read for Eof {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                Ok(0)
            }
        }
        impl Write for Eof {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        assert_eq!(c.read(&mut Eof), Err(Fail::Reset));
    }
}
