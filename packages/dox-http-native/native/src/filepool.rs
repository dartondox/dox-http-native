//! One small pool of threads for the whole process (all servers,
//! all isolates and isolate groups) that reads file parts that are not in
//! memory. The threads start with the first such read, never before.
//!
//! ponytail: the threads never end. A group (a static folder, or all files
//! of controllers) has at most [cap] threads, so a disk that hangs stops its
//! group and not the others. With more than 4 groups that hang, all do.
use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::sync::atomic::{AtomicIsize, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, LazyLock, Mutex, MutexGuard};

use mio::Waker;

/// Groups that can have all their threads at once.
const GROUPS: usize = 4;
/// File bytes in memory, for the whole process, up to which reads are big.
pub(crate) const HELD_MAX: isize = 32 << 20;
/// A read above [HELD_MAX]. It never waits: clients that do not read could
/// then stop the files of all others.
pub(crate) const SMALL: usize = 4096;

/// Most threads of one group (see `dox_file_threads`).
static CAP: AtomicUsize = AtomicUsize::new(4);

pub(crate) fn set_threads(n: usize) {
    CAP.store(n.clamp(1, 64), Ordering::Relaxed);
}

static HELD: AtomicIsize = AtomicIsize::new(0);
/// Live `mincore` mappings of the whole process. Each answer of a file on a
/// file system with no `RWF_NOWAIT` keeps one, so many stalled answers could
/// reach `vm.max_map_count` (65530) and make every later mmap fail (malloc,
/// the Dart heap, thread stacks). Above this count, files go to the pool.
#[cfg(target_os = "linux")]
static MAPS: AtomicUsize = AtomicUsize::new(0);
#[cfg(target_os = "linux")]
const MAPS_MAX: usize = 4096;

/// Too many file bytes are in memory: read small.
pub(crate) fn full() -> bool {
    HELD.load(Ordering::Relaxed) > HELD_MAX
}

/// Counts bytes in [HELD] until it drops.
#[derive(Default)]
pub(crate) struct Count(usize);

impl Count {
    pub(crate) fn set(&mut self, n: usize) {
        if n != self.0 {
            HELD.fetch_add(n as isize - self.0 as isize, Ordering::Relaxed);
            self.0 = n;
        }
    }

    pub(crate) fn any(&self) -> bool {
        self.0 > 0
    }
}

impl Drop for Count {
    fn drop(&mut self) {
        self.set(0);
    }
}

/// File bytes, counted while they live.
#[derive(Default)]
pub(crate) struct Held {
    pub(crate) v: Vec<u8>,
    _count: Count,
}

impl Held {
    pub(crate) fn new(len: usize) -> Self {
        let mut count = Count::default();
        count.set(len);
        Held {
            v: vec![0; len],
            _count: count,
        }
    }
}

/// A done read: connection index, the file's stream id, the bytes. None:
/// the read failed. Empty: the end of the file.
pub(crate) type Done = (usize, u64, Option<Held>);

/// Where the results of one server go.
pub(crate) struct Home {
    pub(crate) done: Mutex<Vec<Done>>,
    pub(crate) waker: Arc<Waker>,
}

/// An open of `dox_file_open`. The answer goes to a Dart port.
pub(crate) struct Open {
    pub(crate) paths: Vec<u8>,
    pub(crate) read: bool,
    pub(crate) port: i64,
    pub(crate) token: i64,
    pub(crate) group: u64,
    pub(crate) conn: u64,
}

pub(crate) enum Work {
    Read(Job),
    Open(Open),
}

impl Work {
    fn run(self) {
        match self {
            Work::Read(j) => j.run(),
            Work::Open(o) => crate::run::open_done(o),
        }
    }
}

pub(crate) struct Job {
    pub(crate) home: Arc<Home>,
    pub(crate) idx: usize,
    pub(crate) sid: u64,
    pub(crate) file: Arc<File>,
    pub(crate) at: u64,
    pub(crate) len: usize,
    pub(crate) group: u64,
    /// the first read of the answer
    pub(crate) first: bool,
}

impl Job {
    fn run(self) {
        let mut data = Held::new(if full() {
            self.len.min(SMALL)
        } else {
            self.len
        });
        let got = read_at(&self.file, &mut data.v, self.at);
        let data = got.ok().map(|n| {
            data.v.truncate(n);
            data
        });
        let mut done = self.home.done.lock().unwrap();
        // one wake for all results that wait
        let wake = done.is_empty();
        done.push((self.idx, self.sid, data));
        drop(done);
        if wake {
            let _ = self.home.waker.wake();
        }
    }
}

/// The jobs of one lane: connections take turns.
#[derive(Default)]
struct Lane {
    turns: VecDeque<u64>,
    jobs: HashMap<u64, VecDeque<Work>>,
}

impl Lane {
    fn push(&mut self, conn: u64, job: Work) {
        let q = self.jobs.entry(conn).or_default();
        if q.is_empty() {
            self.turns.push_back(conn);
        }
        q.push_back(job);
    }

    fn pop(&mut self) -> Option<Work> {
        let conn = self.turns.pop_front()?;
        let q = self.jobs.get_mut(&conn).unwrap();
        let job = q.pop_front();
        if q.is_empty() {
            self.jobs.remove(&conn);
        } else {
            self.turns.push_back(conn);
        }
        job
    }
}

/// Three jobs of `first` (opens and first reads: small files), then one of
/// `more` (the rest of big files), so neither waits for ever.
#[derive(Default)]
struct Group {
    running: usize,
    /// of them, reads of `more`
    long: usize,
    first: Lane,
    more: Lane,
    turn: u8,
}

impl Group {
    /// Whether a job of `more` may start: one thread stays free for `first`.
    /// On a slow disk all would else wait in reads of big files.
    fn long_ok(&self, cap: usize) -> bool {
        self.long + 1 < cap.max(2)
    }

    /// A job can start.
    fn ready(&self, cap: usize) -> bool {
        self.running < cap
            && (!self.first.turns.is_empty() || !self.more.turns.is_empty() && self.long_ok(cap))
    }

    /// The next job, and whether it is of `more`.
    fn pop(&mut self, cap: usize) -> Option<(Work, bool)> {
        if !self.ready(cap) {
            return None;
        }
        self.turn = (self.turn + 1) % 4;
        let long = !self.more.turns.is_empty()
            && self.long_ok(cap)
            && (self.turn == 0 || self.first.turns.is_empty());
        let job = if long {
            self.more.pop()
        } else {
            self.first.pop()
        }?;
        self.running += 1;
        self.long += usize::from(long);
        Some((job, long))
    }

    fn done(&mut self, long: bool) {
        self.running -= 1;
        self.long -= usize::from(long);
    }
}

#[derive(Default)]
struct State {
    groups: Vec<(u64, Group)>,
    /// the group whose turn it is
    at: usize,
    threads: usize,
    idle: usize,
}

impl State {
    fn push(&mut self, job: Work) -> usize {
        let (group, conn, first) = match &job {
            Work::Read(j) => (
                j.group,
                (Arc::as_ptr(&j.home) as u64) ^ ((j.idx as u64) << 1),
                j.first,
            ),
            Work::Open(o) => (o.group, o.conn ^ (o.port as u64).rotate_left(32), true),
        };
        let i = match self.groups.iter().position(|g| g.0 == group) {
            Some(i) => i,
            None => {
                self.groups.push((group, Group::default()));
                self.groups.len() - 1
            }
        };
        let g = &mut self.groups[i].1;
        if first {
            g.first.push(conn, job)
        } else {
            g.more.push(conn, job)
        }
        i
    }

    fn pop(&mut self, cap: usize) -> Option<(usize, bool, Work)> {
        for k in 0..self.groups.len() {
            let i = (self.at + k) % self.groups.len();
            if let Some((job, long)) = self.groups[i].1.pop(cap) {
                self.at = i + 1;
                return Some((i, long, job));
            }
        }
        None
    }
}

static STATE: LazyLock<Mutex<State>> = LazyLock::new(Mutex::default);
static MORE: Condvar = Condvar::new();

pub(crate) fn submit(job: Work) {
    let mut s = STATE.lock().unwrap();
    s.push(job);
    more(s);
}

/// Wakes or starts a thread when a job can run. Also called by a thread
/// that took a job: an idle thread that was woken twice would lose one.
fn more(mut s: MutexGuard<State>) {
    let cap = CAP.load(Ordering::Relaxed);
    if !s.groups.iter().any(|(_, g)| g.ready(cap)) {
        return;
    }
    if s.idle > 0 || s.threads >= cap * s.groups.len().min(GROUPS) {
        MORE.notify_one();
        return;
    }
    s.threads += 1;
    drop(s);
    let started = std::thread::Builder::new()
        .name("dox-file".into())
        .stack_size(128 << 10)
        .spawn(work);
    if started.is_err() {
        let mut s = STATE.lock().unwrap();
        s.threads -= 1;
        if s.threads == 0 {
            // no thread at all: read here
            while let Some((i, long, job)) = s.pop(usize::MAX) {
                s.groups[i].1.done(long);
                drop(s);
                job.run();
                s = STATE.lock().unwrap();
            }
        }
    }
}

fn work() {
    let mut s = STATE.lock().unwrap();
    loop {
        let cap = CAP.load(Ordering::Relaxed);
        if let Some((i, long, job)) = s.pop(cap) {
            more(s);
            job.run();
            s = STATE.lock().unwrap();
            s.groups[i].1.done(long);
        } else {
            s.idle += 1;
            s = MORE.wait(s).unwrap();
            s.idle -= 1;
        }
    }
}

/// Connections take turns, big files never block small ones, and the other
/// way round, and a group never has more than its threads.
#[cfg(test)]
#[test]
fn jobs_are_fair() {
    let open = |group, conn, token| {
        Work::Open(Open {
            paths: vec![],
            read: false,
            port: 0,
            token,
            group,
            conn,
        })
    };
    let token = |w: Option<(usize, bool, Work)>| match w {
        Some((_, _, Work::Open(o))) => o.token,
        _ => -1,
    };
    let mut s = State::default();
    for t in 0..4 {
        s.push(open(1, 1, t));
    }
    s.push(open(1, 2, 10));
    assert_eq!([0; 3].map(|_: i32| token(s.pop(3))), [0, 10, 1]);
    assert_eq!(token(s.pop(3)), -1, "the group has its threads");
    s.push(open(2, 1, 20));
    assert_eq!(token(s.pop(3)), 20, "a stuck group does not stop another");
    let mut g = Group::default();
    for t in 0..8 {
        g.first.push(1, open(1, 1, t));
    }
    for t in 0..8 {
        g.more.push(1, open(1, 1, 90 + t));
    }
    let long = (0..4).filter(|_| g.pop(99).unwrap().1).count();
    assert_eq!(long, 1, "a big file waits at most 3 jobs");
    let mut g = Group::default();
    for t in 0..8 {
        g.more.push(1, open(1, 1, t));
    }
    assert_eq!(std::iter::from_fn(|| g.pop(4)).count(), 3);
    g.first.push(1, open(1, 1, 50));
    assert!(g.pop(4).is_some(), "one thread stays free for small files");
    g.done(false);
    assert!(g.pop(4).is_none());
    g.done(true);
    assert!(g.pop(4).is_some());
    let mut one = Group::default();
    one.more.push(1, open(1, 1, 1));
    assert!(one.pop(1).is_some(), "one thread reads all");
}

/// Reads at `at` until `buf` is full or the file ends.
pub(crate) fn read_at(file: &File, buf: &mut [u8], at: u64) -> std::io::Result<usize> {
    let mut got = 0;
    while got < buf.len() {
        #[cfg(unix)]
        let r = std::os::unix::fs::FileExt::read_at(file, &mut buf[got..], at + got as u64);
        #[cfg(windows)]
        let r = std::os::windows::fs::FileExt::seek_read(file, &mut buf[got..], at + got as u64);
        match r {
            Ok(0) => break,
            Ok(n) => got += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) if got == 0 => return Err(e),
            Err(_) => break,
        }
    }
    Ok(got)
}

/// How to read only what is in memory, for one file.
pub(crate) struct Now {
    /// this user owns the file. Else `mincore` says "all in memory",
    /// true or not: such a file goes to the pool.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    mine: bool,
    /// the file system has no `RWF_NOWAIT` (overlayfs, tmpfs)
    #[cfg(target_os = "linux")]
    refused: bool,
    /// address, length and file offset of the mapping for `mincore`. It is
    /// PROT_NONE and never touched, so a file that shrinks is no SIGBUS.
    #[cfg(target_os = "linux")]
    map: Option<(usize, usize, u64)>,
}

#[cfg(target_os = "linux")]
impl Drop for Now {
    fn drop(&mut self) {
        if let Some((p, len, _)) = self.map {
            // SAFETY: our mapping, no one else has it
            unsafe { libc::munmap(p as *mut _, len) };
            MAPS.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl Now {
    pub(crate) fn new(meta: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        // SAFETY: geteuid has no arguments and can not fail
        let mine = std::os::unix::fs::MetadataExt::uid(meta) == unsafe { libc::geteuid() };
        #[cfg(not(unix))]
        let mine = {
            let _ = meta;
            false
        };
        Now {
            mine,
            #[cfg(target_os = "linux")]
            refused: false,
            #[cfg(target_os = "linux")]
            map: None,
        }
    }

    /// Reads only what is in memory: never waits for the disk. None: not in
    /// memory, or this system or file system can not say. `left`: what the
    /// answer still reads from `at`.
    #[cfg(target_os = "linux")]
    pub(crate) fn read(
        &mut self,
        file: &File,
        buf: &mut [u8],
        at: u64,
        left: u64,
    ) -> Option<std::io::Result<usize>> {
        use std::os::fd::AsRawFd;
        if !self.refused {
            let iov = libc::iovec {
                iov_base: buf.as_mut_ptr().cast(),
                iov_len: buf.len(),
            };
            // SAFETY: `iov` is `buf`, which lives until the call returns
            let n =
                unsafe { libc::preadv2(file.as_raw_fd(), &iov, 1, at as i64, libc::RWF_NOWAIT) };
            if n >= 0 {
                return Some(Ok(n as usize));
            }
            if std::io::Error::last_os_error().raw_os_error() != Some(libc::EOPNOTSUPP) {
                return None;
            }
            self.refused = true;
        }
        let k = self.resident(file, buf.len(), at, left);
        (k > 0).then(|| read_at(file, &mut buf[..k], at))
    }

    /// How many bytes from `at` (at most `want`) are in memory.
    #[cfg(target_os = "linux")]
    fn resident(&mut self, file: &File, want: usize, at: u64, left: u64) -> usize {
        use std::os::fd::AsRawFd;
        if !self.mine {
            return 0;
        }
        // SAFETY: a plain query
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64;
        if self.map.is_none() {
            if MAPS.fetch_add(1, Ordering::Relaxed) >= MAPS_MAX {
                MAPS.fetch_sub(1, Ordering::Relaxed);
                self.mine = false; // the pool for this file
                return 0;
            }
            let from = at / page * page;
            let len = (at - from + left) as usize;
            // SAFETY: a new mapping that nothing reads or writes
            let p = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    len,
                    libc::PROT_NONE,
                    libc::MAP_SHARED,
                    file.as_raw_fd(),
                    from as i64,
                )
            };
            if p == libc::MAP_FAILED {
                MAPS.fetch_sub(1, Ordering::Relaxed);
                self.mine = false; // the pool for this file
                return 0;
            }
            self.map = Some((p as usize, len, from));
        }
        let (p, _, from) = self.map.unwrap();
        let skip = (at - from) % page;
        let mut pages = [0u8; 64];
        let want = (want as u64).min(63 * page - skip) as usize;
        let start = p + (at - from - skip) as usize;
        // SAFETY: the range is in the mapping (want <= left), and `pages`
        // has room for all its pages
        let r = unsafe { libc::mincore(start as *mut _, skip as usize + want, pages.as_mut_ptr()) };
        if r != 0 {
            return 0;
        }
        let n = pages.iter().take_while(|b| **b & 1 == 1).count() as u64 * page;
        (n.saturating_sub(skip) as usize).min(want)
    }

    #[cfg(not(target_os = "linux"))]
    pub(crate) fn read(
        &mut self,
        _: &File,
        _: &mut [u8],
        _: u64,
        _: u64,
    ) -> Option<std::io::Result<usize>> {
        None
    }
}

/// Never says "in memory" for pages that are not (checked on the file
/// system of the temp folder, and on a hole behind the pages read).
#[cfg(all(test, target_os = "linux"))]
#[test]
fn resident_tells_the_truth() {
    let path = std::env::temp_dir().join("dox-resident");
    std::fs::write(&path, vec![7u8; 1 << 20]).unwrap();
    let f = File::open(&path).unwrap();
    f.sync_all().unwrap();
    use std::os::fd::AsRawFd;
    let drop_pages =
        || unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    drop_pages();
    let mut now = Now::new(&f.metadata().unwrap());
    assert_eq!(now.resident(&f, 65536, 5000, (1 << 20) - 5000), 0);
    read_at(&f, &mut vec![0; 1 << 20], 0).unwrap();
    assert_eq!(now.resident(&f, 65536, 5000, (1 << 20) - 5000), 65536);
    now.mine = false;
    assert_eq!(now.resident(&f, 65536, 5000, (1 << 20) - 5000), 0);
}
