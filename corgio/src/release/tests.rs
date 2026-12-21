// Tests for releasing memory. In test builds `KEEP_WINDOW` is 200 ms. The three tests of memory kept and released
// run on Linux and macOS, where buffer memory is mmap. The memory left is checked with `resident` (mincore) on
// Linux and with the pool state (the number of buffers with memory attached) on macOS. On macOS, resident does not
// drop even after release.

use super::{keep_bufs, KEEP_MIN};
use crate::engine::BufferStore;
use crate::{Buf, Builder, Completion, Context, Handler, ReleaseStatus, Runtime, Sock};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(10);
// The upper bound on wakeups allowed while idle.
const IDLE_WAKEUPS: usize = 4;
// The bytes of the message the socket pair exchanges.
const MESSAGE: usize = 1024;
// Tokens: for side number `at` of the socket pair, receive is `RECV + at` and send is `SEND + at`. Connect is
// `CONNECT`.
const RECV: u64 = 10;
const SEND: u64 = 20;
const CONNECT: u64 = 30;

#[test]
fn keep_bufs_keeps_the_peak_plus_a_tenth_within_bounds() {
    assert_eq!(keep_bufs(0, 8192, 256), 256);
    assert_eq!(keep_bufs(100, 8192, 256), 256);
    assert_eq!(keep_bufs(1000, 8192, 256), 1100);
    assert_eq!(keep_bufs(5, 64, 1), 6);
    assert_eq!(keep_bufs(8192, 8192, 256), 8192);
    assert_eq!(keep_bufs(8000, 8192, 256), 8192);
}

/// Review P3-3. The defect it catches: even when releasing fails, it retries the same buffer every 10 ms without
/// end, so an idle thread keeps waking up (`MADV_DONTNEED` under Linux `mlockall` is always `EINVAL`). Given a
/// `release` that always fails, the first failure turns releasing off: it wants no clock (`deadline` is `None`),
/// does not open a window even after heavy use again, and does not call `release` again.
#[test]
fn a_failed_release_turns_releasing_off_for_good() {
    use super::{FreeBufs, KEEP_WINDOW};
    use crate::buf::Sizes;
    let sizes = Sizes::new(16 << 10, 64 << 10, 64 << 20).unwrap();
    let mut free = FreeBufs::new(sizes, true);
    // Takes three times the minimum kept count and returns them all. The window opens. The first window keeps
    // that many, and they are released when the next window, in which nothing is used, ends.
    let used = |free: &mut FreeBufs| {
        let bids: Vec<u16> = (0..3 * free.keep_min)
            .map(|_| free.pop().expect("a free buffer").0)
            .collect();
        for bid in bids {
            free.push(bid);
        }
    };
    used(&mut free);
    let opened = free
        .deadline()
        .expect("using past keep_min opens the window");
    let mut calls = 0;
    free.due(opened, |_bid| {
        unreachable!("the first window keeps what it used")
    })
    .unwrap();
    let failed = free.due(opened + KEEP_WINDOW, |_bid| {
        calls += 1;
        Err(std::io::Error::other("injected release failure"))
    });
    assert!(failed.is_err(), "the failure is reported");
    assert_eq!(calls, 1, "one failed release");
    assert_eq!(free.release, ReleaseStatus::Failed);
    assert_eq!(free.deadline(), None, "no wakeups after a failed release");
    used(&mut free);
    assert_eq!(free.deadline(), None, "no window after a failed release");
    let later = opened + 10 * KEEP_WINDOW;
    free.due(later, |_bid| {
        calls += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(calls, 1, "no release after a failed release");
    assert_eq!(free.release, ReleaseStatus::Failed);
}

#[test]
fn unsupported_release_still_allows_reuse_without_scheduling_a_window() {
    let sizes = crate::buf::Sizes::default();
    let mut free = super::FreeBufs::new(sizes, false);
    for _ in 0..free.keep_min {
        free.pop().unwrap();
    }
    let (bid, cold) = free.pop().unwrap();
    assert!(cold);
    free.push(bid);
    assert_eq!(free.pop(), Some((bid, false)));
    assert_eq!(free.deadline(), None);
    assert_eq!(free.release, ReleaseStatus::Unsupported);
}

/// The defect it catches: memory once used is never released, or the release does not stop at the minimum kept.
/// After 300 buffers are used and returned, the first window keeps them, and the next window, in which nothing is
/// used, releases down to `keep_min`.
#[test]
fn an_unused_window_releases_down_to_keep_min() {
    use super::FreeBufs;
    use crate::buf::Sizes;
    let sizes = Sizes::new(16 << 10, 64 << 10, 64 << 20).unwrap();
    let mut free = FreeBufs::new(sizes, true);
    let keep_min = free.keep_min;
    assert_eq!(free.deadline(), None, "an unused pool opens no window");
    let bids: Vec<u16> = (0..300)
        .map(|_| free.pop().expect("a free buffer").0)
        .collect();
    for bid in bids {
        free.push(bid);
    }
    let mut released = 0;
    let opened = free
        .deadline()
        .expect("using past keep_min opens the window");
    free.due(opened, |_bid| {
        released += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(released, 0, "the first window keeps the 300 it used");
    assert_eq!(free.keep, 330);
    let next = free
        .deadline()
        .expect("300 warm buffers keep the window on");
    free.due(next, |_bid| {
        released += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(released, 300 - keep_min, "released down to keep_min");
    assert_eq!(free.warm(), keep_min);
    assert_eq!(free.keep, keep_min);
    assert_eq!(
        free.deadline(),
        Some(next + super::KEEP_WINDOW),
        "nothing is left to release, so only the window wants the clock"
    );
    free.due(next + super::KEEP_WINDOW, |_bid| {
        unreachable!("nothing to release")
    })
    .unwrap();
    assert_eq!(free.deadline(), None, "at keep_min the window is off");
}

/// The defect it catches: the window opens, and the thread reads the clock, although no more than `keep_min`
/// buffers hold memory.
#[test]
fn the_window_opens_only_past_keep_min() {
    use super::FreeBufs;
    use crate::buf::Sizes;
    let sizes = Sizes::new(16 << 10, 64 << 10, 64 << 20).unwrap();
    let mut free = FreeBufs::new(sizes, true);
    for _ in 0..free.keep_min {
        free.pop().expect("a free buffer");
    }
    assert_eq!(free.deadline(), None, "keep_min buffers open no window");
    free.pop().expect("a free buffer");
    assert!(free.deadline().is_some(), "one more opens the window");
}

type Work = dyn for<'a> FnOnce(&mut Probe, &mut Context<'a, Job>) + Send;

struct Job(Box<Work>);

// One side of the socket pair. It sends the received bytes back to the other side as is.
struct Side {
    sock: Sock,
    // The buffer that is sending.
    sending: Option<Buf>,
    // Bytes not sent yet.
    queued: Vec<u8>,
}

// A handler that makes a socket pair (the side this thread connected is number 0, the accepted side is number 1)
// exchange one message without pause. Work to do on the thread is sent as messages.
#[derive(Default)]
struct Probe {
    sides: Vec<Side>,
    // The number of completions received.
    received: usize,
}

impl Probe {
    // If side number `at` is not sending and has bytes to send, puts them in one buffer and sends it.
    fn flush(&mut self, cx: &mut Context<'_, Job>, at: usize) {
        let side = &mut self.sides[at];
        if side.sending.is_some() || side.queued.is_empty() {
            return;
        }
        let mut buf = cx.alloc().expect("a free buffer");
        let n = {
            let mut spare = cx.spare(&mut buf);
            let n = spare.len().min(side.queued.len());
            spare[..n].copy_from_slice(&side.queued[..n]);
            n
        };
        buf.fill(n);
        side.queued.drain(..n);
        cx.send(side.sock, &buf, SEND + at as u64);
        side.sending = Some(buf);
    }
}

impl Handler for Probe {
    type Message = Job;

    fn accepted(&mut self, cx: &mut Context<'_, Job>, _listener: usize, sock: Sock) {
        cx.recv_vectored(sock, RECV + self.sides.len() as u64);
        self.sides.push(Side {
            sock,
            sending: None,
            queued: Vec::new(),
        });
    }

    fn completed(&mut self, cx: &mut Context<'_, Job>, token: u64, completion: Completion) {
        match completion {
            Completion::Done(Ok(())) if token == CONNECT => {
                cx.recv_vectored(self.sides[0].sock, RECV);
                self.sides[0].queued = vec![7; MESSAGE];
                self.flush(cx, 0);
            }
            Completion::Recv(Ok(Some(buf)), _) => {
                let at = (token - RECV) as usize;
                self.received += 1;
                self.sides[at].queued.extend_from_slice(&cx.bytes(&buf));
                cx.release(buf);
                self.flush(cx, at);
            }
            Completion::Sent(result, None) => {
                let at = (token - SEND) as usize;
                let sent = result.expect("send");
                let mut buf = self.sides[at].sending.take().expect("a send");
                if sent < buf.len() {
                    buf.advance(sent);
                    cx.send(self.sides[at].sock, &buf, token);
                    self.sides[at].sending = Some(buf);
                } else {
                    cx.release(buf);
                    self.flush(cx, at);
                }
            }
            completion => panic!("unexpected {completion:?} for {token}"),
        }
    }

    fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
        (job.0)(self, cx);
    }
}

fn start() -> Runtime<Job> {
    let builder = Builder::new();
    #[cfg(target_os = "linux")]
    let builder = builder.buffer_size(crate::mem::page_size().max(crate::buf::DEFAULT_BUFFER_SIZE));
    builder
        .threads(1)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(|_cx| Probe::default())
        .unwrap()
}

fn call<R: Send + 'static>(
    runtime: &Runtime<Job>,
    f: impl FnOnce(&mut Probe, &mut Context<'_, Job>) -> R + Send + 'static,
) -> R {
    let (reply, answer) = mpsc::channel();
    let job = Job(Box::new(move |probe, cx| reply.send(f(probe, cx)).unwrap()));
    assert!(runtime.handle().send(0, job).is_ok());
    answer.recv_timeout(TIMEOUT).unwrap()
}

// The bytes of one buffer.
fn buffer_size(cx: &Context<'_, Job>) -> usize {
    cx.buffers.pool.sizes().buffer
}

// The bytes of buffer memory kept. On Linux it is the bytes with real memory attached (mincore); on macOS it is
// the number of buffers with memory attached times the buffer size.
#[cfg(target_os = "linux")]
fn kept(cx: &Context<'_, Job>) -> usize {
    cx.buffers.pool.resident()
}

#[cfg(target_os = "macos")]
fn kept(cx: &Context<'_, Job>) -> usize {
    cx.buffer_stats().warm * buffer_size(cx)
}

// The bytes of buffers in use (held by the handler or sending).
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn in_use(cx: &Context<'_, Job>) -> usize {
    cx.buffer_stats().in_use * buffer_size(cx)
}

// Takes `bytes` worth of buffers, writes every byte of each buffer, and returns them all.
fn touch(cx: &mut Context<'_, Job>, bytes: usize) {
    let mut bufs = Vec::new();
    for _ in 0..bytes / buffer_size(cx) {
        let mut buf = cx.alloc().expect("a free buffer");
        cx.spare(&mut buf).fill(0xa5);
        bufs.push(buf);
    }
    for buf in bufs {
        cx.release(buf);
    }
}

// Makes a socket pair connected on this thread exchange one message without pause.
fn start_exchange(runtime: &Runtime<Job>) {
    let addr = runtime.local_addrs()[0];
    call(runtime, move |probe, cx| {
        let sock = cx.connect(addr, CONNECT);
        probe.sides.push(Side {
            sock,
            sending: None,
            queued: Vec::new(),
        });
    });
}

fn received(runtime: &Runtime<Job>) -> usize {
    call(runtime, |probe, _cx| probe.received)
}

/// The defect it catches: unused buffer memory is not released. After using and returning three times
/// `KEEP_MIN` and then doing nothing, the memory kept drops to at most `KEEP_MIN` + buffers in use within 3
/// seconds.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn unused_buffer_memory_is_returned() {
    let runtime = start();
    let (before, peak) = call(&runtime, |_probe, cx| {
        let before = kept(cx);
        touch(cx, 3 * KEEP_MIN);
        (before, kept(cx))
    });
    let started = Instant::now();
    let (after, limit) = loop {
        thread::sleep(Duration::from_millis(100));
        let (after, limit, done) = call(&runtime, |_probe, cx| {
            let stats = cx.buffer_stats();
            let done = stats.keep * buffer_size(cx) == KEEP_MIN && stats.warm == stats.keep;
            (kept(cx), KEEP_MIN + in_use(cx), done)
        });
        if after <= limit && done {
            break (after, limit);
        }
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "kept {after}, limit {limit}, done {done}"
        );
    };
    eprintln!(
        "unused_buffer_memory_is_returned: kept before {before}, after use {peak}, after {:?} {after} (limit {limit})",
        started.elapsed()
    );
    assert!(after <= limit, "{after} bytes kept, limit {limit}");
    call(&runtime, |_probe, cx| {
        let stats = cx.buffer_stats();
        assert_eq!(stats.release, ReleaseStatus::Enabled);
        assert_eq!(stats.keep * buffer_size(cx), KEEP_MIN);
        assert_eq!(stats.warm, stats.keep);
        #[cfg(feature = "loop-profile")]
        assert!(cx.loop_profile().reclamation > Duration::ZERO);
        touch(cx, 2 * KEEP_MIN);
        let reused = cx.buffer_stats();
        assert_eq!(reused.warm * buffer_size(cx), 2 * KEEP_MIN);
        assert_eq!(reused.in_use, 0);
    });
    runtime.stop();
    runtime.join().unwrap();
}

/// The defect it catches: a busy thread does not release. After using and returning as in
/// `unused_buffer_memory_is_returned`, it drops to the same bound within 3 seconds even while a socket pair
/// exchanges a 1 KiB message without pause.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn a_busy_thread_still_returns_unused_memory() {
    let runtime = start();
    let (before, peak) = call(&runtime, |_probe, cx| {
        let before = kept(cx);
        touch(cx, 3 * KEEP_MIN);
        (before, kept(cx))
    });
    start_exchange(&runtime);
    let first = received(&runtime);
    let started = Instant::now();
    let (after, limit) = loop {
        thread::sleep(Duration::from_millis(100));
        let (after, limit) = call(&runtime, |_probe, cx| (kept(cx), KEEP_MIN + in_use(cx)));
        if after <= limit || started.elapsed() >= Duration::from_secs(3) {
            break (after, limit);
        }
    };
    let exchanged = received(&runtime) - first;
    eprintln!(
        "a_busy_thread_still_returns_unused_memory: kept before {before}, after use {peak}, after {:?} {after} (limit {limit}), {exchanged} receives meanwhile",
        started.elapsed()
    );
    assert!(exchanged > 0, "the pair exchanged nothing");
    assert!(after <= limit, "{after} bytes kept, limit {limit}");
    runtime.stop();
    runtime.join().unwrap();
}

/// The defect it catches: what was recently used is not kept. When using three times `KEEP_MIN` and
/// returning it right away is repeated every 50 ms for 2 seconds, from the second time on that much stays
/// resident even right before use.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn memory_in_recent_use_is_kept() {
    let runtime = start();
    let started = Instant::now();
    let mut least = usize::MAX;
    let mut rounds = 0;
    while started.elapsed() < Duration::from_secs(2) {
        let before = call(&runtime, |_probe, cx| {
            let before = kept(cx);
            touch(cx, 3 * KEEP_MIN);
            before
        });
        if rounds > 0 {
            least = least.min(before);
            assert!(
                before >= 3 * KEEP_MIN,
                "{before} bytes kept before use {rounds}"
            );
        }
        rounds += 1;
        thread::sleep(Duration::from_millis(50));
    }
    eprintln!("memory_in_recent_use_is_kept: {rounds} uses, least kept before a use {least}");
    runtime.stop();
    runtime.join().unwrap();
}

/// The defect it catches: the thread wakes up to release even when there is nothing to release. A thread that
/// has used almost no buffers (one receive) does not wake up more than 4 times in 300 ms.
#[test]
fn no_excess_means_no_release_wakeups() {
    use std::io::Write;
    let runtime = start();
    let mut client = std::net::TcpStream::connect(runtime.local_addrs()[0]).unwrap();
    client.write_all(b"x").unwrap();
    let deadline = Instant::now() + TIMEOUT;
    while received(&runtime) == 0 {
        assert!(Instant::now() < deadline, "nothing received");
        thread::sleep(Duration::from_millis(10));
    }
    // Reads the received byte that was sent back.
    let mut byte = [0; 1];
    std::io::Read::read_exact(&mut client, &mut byte).unwrap();
    // The number of times the sleeping thread woke up. It first gives the thread time to fall asleep. The
    // query itself wakes the thread once.
    let wakeups = || {
        thread::sleep(Duration::from_millis(50));
        call(&runtime, move |_probe, _cx| {
            crate::poll::run::POLL_WAKEUPS.get()
        })
    };
    let before = wakeups();
    thread::sleep(Duration::from_millis(300));
    let woke = wakeups() - before;
    assert!(
        woke <= IDLE_WAKEUPS,
        "woke {woke} times: {}",
        call(&runtime, |_probe, _cx| crate::poll::run::wake_log())
    );
    // The pool wants no clock, and none of the last 16 waits in Poll had a deadline: the thread has no timers
    // either.
    let (deadline, timed, log) = call(&runtime, |_probe, cx| {
        (
            cx.buffers.pool.release_deadline(),
            crate::poll::run::deadline_wakes(),
            crate::poll::run::wake_log(),
        )
    });
    assert_eq!(
        deadline, None,
        "the pool wants the clock with nothing to release"
    );
    assert_eq!(timed, 0, "Poll waited until a deadline: {log}");
    runtime.stop();
    runtime.join().unwrap();
}

// This process's memory. On Linux it is `VmRSS` in `/proc/self/status`; on macOS, `ps -o rss=` and
// phys_footprint (the memory Activity Monitor shows; releasing lowers only this); on Windows, `WorkingSet64` and
// `PrivateMemorySize64` from `Get-Process`.
#[cfg(target_os = "linux")]
fn process_memory() -> String {
    std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find(|line| line.starts_with("VmRSS:"))
        .unwrap()
        .split_whitespace()
        .skip(1)
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(target_os = "macos")]
fn process_memory() -> String {
    let pid = std::process::id().to_string();
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .unwrap();
    format!(
        "RSS {} kB / phys_footprint {} kB",
        String::from_utf8_lossy(&out.stdout).trim(),
        crate::mem::phys_footprint() >> 10
    )
}

#[cfg(windows)]
fn process_memory() -> String {
    let script = format!(
        "$p = Get-Process -Id {}; \"WorkingSet64 $($p.WorkingSet64) PrivateMemorySize64 $($p.PrivateMemorySize64)\"",
        std::process::id()
    );
    let out = std::process::Command::new("powershell")
        .args(["-NoProfile", "-Command", &script])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

// Waits until the buffers with memory attached drop to the minimum kept count, and returns the time it took.
fn wait_until_returned(runtime: &Runtime<Job>) -> Duration {
    let started = Instant::now();
    loop {
        thread::sleep(Duration::from_millis(50));
        let (warm, keep_min) = call(runtime, |_probe, cx| {
            (cx.buffer_stats().warm, KEEP_MIN / buffer_size(cx))
        });
        if warm <= keep_min {
            return started.elapsed();
        }
        assert!(started.elapsed() < TIMEOUT, "{warm} buffers still warm");
    }
}

/// A memory check program: takes 64 MiB worth of buffers, writes their bytes, and returns them all; then, both
/// while idle and while a socket pair exchanges without pause, it waits for releasing to finish and prints the
/// process memory at start, at peak, and after release.
/// Run it with `cargo test -p corgio --lib buffer_memory_is_returned_when_idle -- --ignored --nocapture`.
#[test]
#[ignore]
fn buffer_memory_is_returned_when_idle() {
    const USE: usize = 64 << 20;
    let runtime = start();
    let start_memory = process_memory();
    call(&runtime, |_probe, cx| touch(cx, USE));
    let peak = process_memory();
    let took = wait_until_returned(&runtime);
    let after = process_memory();
    println!("idle: start {start_memory}, peak {peak}, returned ({took:?}) {after}");

    call(&runtime, |_probe, cx| touch(cx, USE));
    let peak = process_memory();
    start_exchange(&runtime);
    let first = received(&runtime);
    let took = wait_until_returned(&runtime);
    let after = process_memory();
    let exchanged = received(&runtime) - first;
    println!("busy: peak {peak}, returned ({took:?}, {exchanged} receives meanwhile) {after}");
    runtime.stop();
    runtime.join().unwrap();
}
