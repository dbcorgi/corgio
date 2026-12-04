// 메모리 돌려주기의 테스트. 런타임을 띄우는 테스트는 두 길(poll, 그리고 쓸 수 있으면 io_uring)로 돈다. 시험
// 빌드의 `KEEP_WINDOW`는 200 ms다. B-2a·b·c는 버퍼 메모리가 mmap인 Linux·macOS에서 돈다. 남은 메모리는 Linux는
// `resident`(mincore)로, macOS는 풀 상태(메모리가 붙은 버퍼 수)로 본다. macOS의 resident는 돌려줘도 줄지 않는다.

use super::keep_bufs;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use super::KEEP_MIN;
use crate::buf::Store;
use crate::{Buf, Builder, Completion, Context, Handler, Io, Runtime, Sock};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(10);
// 한가한 동안 깨도 되는 횟수의 상한(두 길의 같은 테스트와 같다).
const IDLE_WAKEUPS: usize = 4;
// 소켓 쌍이 주고받는 메시지의 바이트.
const MESSAGE: usize = 1024;
// 토큰: 소켓 쌍의 `at`번 쪽 받기는 `RECV + at`, 보내기는 `SEND + at`. 맺기는 `CONNECT`.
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

/// 검수 P3-3. 잡는 결함: 돌려주기가 실패해도 같은 버퍼로 10 ms마다 끝없이 다시 시도해 한가한 스레드가 계속 깬다
/// (Linux `mlockall` 아래의 `MADV_DONTNEED`는 늘 `EINVAL`). 늘 실패하는 `release`를 넘기면 첫 실패로 돌려주기가
/// 꺼진다: 시계를 원하지 않고(`deadline`이 `None`), 다시 많이 써도 창을 켜지 않고, `release`를 다시 부르지 않는다.
#[test]
fn a_failed_release_turns_releasing_off_for_good() {
    use super::{FreeBufs, KEEP_WINDOW};
    use crate::buf::Sizes;
    let sizes = Sizes::new(16 << 10, 64 << 10, 64 << 20).unwrap();
    let mut free = FreeBufs::new(sizes, true);
    // 적어도 남기는 수의 3배를 꺼냈다가 모두 돌려준다. 창이 켜진다. 첫 창은 그만큼을 남기고, 아무것도 쓰지 않은
    // 다음 창이 끝날 때 돌려준다.
    let used = |free: &mut FreeBufs| {
        let bids: Vec<u16> = (0..3 * free.keep_min_bufs())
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
    assert!(!free.releases(), "releasing is off");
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
}

type Work = dyn for<'a> FnOnce(&mut Probe, &mut Context<'a, Job>) + Send;

struct Job(Box<Work>);

// 소켓 쌍의 한쪽. 받은 바이트를 그대로 상대에게 돌려보낸다.
struct Side {
    sock: Sock,
    // 보내는 중인 버퍼.
    sending: Option<Buf>,
    // 아직 보내지 않은 바이트.
    queued: Vec<u8>,
}

// 소켓 쌍(이 스레드가 맺은 쪽이 0번, 받은 쪽이 1번)이 메시지 하나를 쉬지 않고 주고받게 하는 핸들러. 스레드에서
// 할 일은 메시지로 보낸다.
#[derive(Default)]
struct Probe {
    sides: Vec<Side>,
    // 받은 완료 수.
    received: usize,
}

impl Probe {
    // `at`번 쪽이 보내는 중이 아니고 보낼 바이트가 있으면 버퍼 하나에 담아 보낸다.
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
        cx.recv(sock, RECV + self.sides.len() as u64);
        self.sides.push(Side {
            sock,
            sending: None,
            queued: Vec::new(),
        });
    }

    fn completed(&mut self, cx: &mut Context<'_, Job>, token: u64, completion: Completion) {
        match completion {
            Completion::Done(Ok(())) if token == CONNECT => {
                cx.recv(self.sides[0].sock, RECV);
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
            Completion::Sent(result) => {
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

// 테스트할 길. io_uring 길은 쓸 수 있을 때만 든다(`CORGIO_TEST_REQUIRE_URING=1`이면 없을 때 실패한다).
fn paths(name: &str) -> Vec<Io> {
    #[cfg(all(target_os = "linux", feature = "uring"))]
    if crate::uring::run::tests::available(name) {
        return vec![Io::Poll, Io::Uring];
    }
    let _ = name;
    vec![Io::Poll]
}

fn start(io: Io) -> Runtime<Job> {
    let runtime = Builder::new()
        .io(io)
        .threads(1)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(|_cx| Probe::default())
        .unwrap();
    assert_eq!(runtime.io(), io);
    runtime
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

// 버퍼 하나의 바이트.
fn buffer_size(cx: &Context<'_, Job>) -> usize {
    match &cx.buffers.store {
        Store::Poll(pool) => pool.sizes().buffer,
        #[cfg(all(target_os = "linux", feature = "uring"))]
        Store::Uring(pool) => pool.sizes().buffer,
    }
}

// (메모리가 붙은 버퍼 수, 적어도 남기는 버퍼 수).
fn warm(cx: &Context<'_, Job>) -> (usize, usize) {
    match &cx.buffers.store {
        Store::Poll(pool) => {
            let free = pool.free_bufs();
            (free.warm_bufs(), free.keep_min_bufs())
        }
        #[cfg(all(target_os = "linux", feature = "uring"))]
        Store::Uring(pool) => {
            let free = pool.free_bufs();
            (free.warm_bufs(), free.keep_min_bufs())
        }
    }
}

// 남긴 버퍼 메모리의 바이트. Linux는 실제 메모리가 붙은 바이트(mincore), macOS는 메모리가 붙은 버퍼 수에 버퍼
// 크기를 곱한 것이다.
#[cfg(target_os = "linux")]
fn kept(cx: &Context<'_, Job>) -> usize {
    match &cx.buffers.store {
        Store::Poll(pool) => pool.resident(),
        #[cfg(all(target_os = "linux", feature = "uring"))]
        Store::Uring(pool) => pool.resident(),
    }
}

#[cfg(target_os = "macos")]
fn kept(cx: &Context<'_, Job>) -> usize {
    warm(cx).0 * buffer_size(cx)
}

// 쓰는 중인 버퍼의 바이트(핸들러가 쥐었거나 보내는 중이거나 io_uring 묶음에 있는 것).
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn in_use(cx: &Context<'_, Job>) -> usize {
    (cx.buffer_stats_total().limit - cx.free_buffers()) * buffer_size(cx)
}

// `bytes`어치 버퍼를 꺼내 버퍼마다 모든 바이트를 쓰고 모두 돌려준다.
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

// 이 스레드에 맺은 소켓 쌍이 메시지 하나를 쉬지 않고 주고받게 한다.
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

/// B-2a. 잡는 결함: 쓰지 않는 버퍼 메모리를 돌려주지 않는다. `KEEP_MIN`의 3배를 쓰고 돌려준 뒤 아무것도 하지
/// 않으면 3초 안에 남긴 메모리가 `KEEP_MIN` + 쓰는 중인 버퍼 이하가 된다.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn unused_buffer_memory_is_returned() {
    for io in paths("unused_buffer_memory_is_returned") {
        let runtime = start(io);
        let (before, peak) = call(&runtime, |_probe, cx| {
            let before = kept(cx);
            touch(cx, 3 * KEEP_MIN);
            (before, kept(cx))
        });
        let started = Instant::now();
        let (after, limit) = loop {
            thread::sleep(Duration::from_millis(100));
            let (after, limit) = call(&runtime, |_probe, cx| (kept(cx), KEEP_MIN + in_use(cx)));
            if after <= limit || started.elapsed() >= Duration::from_secs(3) {
                break (after, limit);
            }
        };
        eprintln!(
            "B-2a {io:?}: kept before {before}, after use {peak}, after {:?} {after} (limit {limit})",
            started.elapsed()
        );
        assert!(after <= limit, "{io:?}: {after} bytes kept, limit {limit}");
        runtime.stop();
        runtime.join().unwrap();
    }
}

/// B-2b. 잡는 결함: 바쁜 스레드는 돌려주지 않는다. B-2a와 같이 쓰고 돌려준 뒤 소켓 쌍이 1 KiB 메시지를 쉬지 않고
/// 주고받는 동안에도 3초 안에 같은 기준 이하가 된다.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn a_busy_thread_still_returns_unused_memory() {
    for io in paths("a_busy_thread_still_returns_unused_memory") {
        let runtime = start(io);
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
            "B-2b {io:?}: kept before {before}, after use {peak}, after {:?} {after} (limit {limit}), {exchanged} receives meanwhile",
            started.elapsed()
        );
        assert!(exchanged > 0, "{io:?}: the pair exchanged nothing");
        assert!(after <= limit, "{io:?}: {after} bytes kept, limit {limit}");
        runtime.stop();
        runtime.join().unwrap();
    }
}

/// B-2c. 잡는 결함: 최근에 쓴 만큼을 남기지 않는다. 50 ms마다 `KEEP_MIN`의 3배를 쓰고 바로 돌려주기를 2초 동안
/// 되풀이하면, 두 번째부터는 쓰기 직전에도 그만큼이 상주한다.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn memory_in_recent_use_is_kept() {
    for io in paths("memory_in_recent_use_is_kept") {
        let runtime = start(io);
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
                    "{io:?}: {before} bytes kept before use {rounds}"
                );
            }
            rounds += 1;
            thread::sleep(Duration::from_millis(50));
        }
        eprintln!("B-2c {io:?}: {rounds} uses, least kept before a use {least}");
        runtime.stop();
        runtime.join().unwrap();
    }
}

/// B-5. 잡는 결함: 돌려줄 것이 없는데도 돌려주기 때문에 깬다. 버퍼를 거의 쓰지 않은 스레드(받기 하나)는 300 ms
/// 동안 4번 넘게 깨지 않는다.
#[test]
fn no_excess_means_no_release_wakeups() {
    use std::io::Write;
    for io in paths("no_excess_means_no_release_wakeups") {
        let runtime = start(io);
        let mut client = std::net::TcpStream::connect(runtime.local_addrs()[0]).unwrap();
        client.write_all(b"x").unwrap();
        let deadline = Instant::now() + TIMEOUT;
        while received(&runtime) == 0 {
            assert!(Instant::now() < deadline, "{io:?}: nothing received");
            thread::sleep(Duration::from_millis(10));
        }
        // 받은 바이트를 돌려보낸 것을 읽어 둔다.
        let mut byte = [0; 1];
        std::io::Read::read_exact(&mut client, &mut byte).unwrap();
        // 잠든 스레드가 깬 횟수. 먼저 잠들 시간을 준다. 물음 때문에 스레드는 한 번 깬다.
        let wakeups = || {
            thread::sleep(Duration::from_millis(50));
            call(&runtime, move |_probe, cx| match io {
                Io::Uring => cx.enters() as usize,
                _ => crate::poll::run::POLL_WAKEUPS.get(),
            })
        };
        let before = wakeups();
        thread::sleep(Duration::from_millis(300));
        let woke = wakeups() - before;
        assert!(woke <= IDLE_WAKEUPS, "{io:?}: woke {woke} times");
        runtime.stop();
        runtime.join().unwrap();
    }
}

// 이 프로세스의 메모리. Linux는 `/proc/self/status`의 `VmRSS`, macOS는 `ps -o rss=`와 phys_footprint(Activity
// Monitor가 보여 주는 메모리, 돌려주기는 이것만 줄인다), Windows는 `Get-Process`의 `WorkingSet64`·
// `PrivateMemorySize64`다.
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

// 메모리가 붙은 버퍼가 적어도 남기는 수까지 줄 때까지 기다리고, 걸린 시간을 준다.
fn wait_until_returned(runtime: &Runtime<Job>) -> Duration {
    let started = Instant::now();
    loop {
        thread::sleep(Duration::from_millis(50));
        let (warm, keep_min) = call(runtime, |_probe, cx| warm(cx));
        if warm <= keep_min {
            return started.elapsed();
        }
        assert!(started.elapsed() < TIMEOUT, "{warm} buffers still warm");
    }
}

/// 메모리 확인 프로그램: 버퍼를 64 MiB어치 꺼내 바이트를 쓰고 모두 돌려준 뒤, 한가할 때와 소켓 쌍이 쉬지 않고
/// 주고받을 때 각각 돌려주기가 끝나기를 기다리며 시작·최고·돌려준 뒤의 프로세스 메모리를 찍는다.
/// `cargo test -p corgio --lib buffer_memory_is_returned_when_idle -- --ignored --nocapture`로 돌린다.
#[test]
#[ignore]
fn buffer_memory_is_returned_when_idle() {
    const USE: usize = 64 << 20;
    for io in paths("buffer_memory_is_returned_when_idle") {
        let runtime = start(io);
        let start_memory = process_memory();
        call(&runtime, |_probe, cx| touch(cx, USE));
        let peak = process_memory();
        let took = wait_until_returned(&runtime);
        let after = process_memory();
        println!("{io:?} idle: start {start_memory}, peak {peak}, returned ({took:?}) {after}");

        call(&runtime, |_probe, cx| touch(cx, USE));
        let peak = process_memory();
        start_exchange(&runtime);
        let first = received(&runtime);
        let took = wait_until_returned(&runtime);
        let after = process_memory();
        let exchanged = received(&runtime) - first;
        println!(
            "{io:?} busy: peak {peak}, returned ({took:?}, {exchanged} receives meanwhile) {after}"
        );
        runtime.stop();
        runtime.join().unwrap();
    }
}
