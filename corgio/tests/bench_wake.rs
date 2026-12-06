//! Measurements, not checks: what it costs to hand work to another thread, which wakes that thread through its
//! waker. Each test prints one line that starts with `BENCH`. Nothing is asserted. Run them on a release build,
//! one at a time: `cargo test --release -p corgio --test bench_wake -- --ignored --nocapture --test-threads 1`.
//!
//! Work arrives in bursts of `CORGIO_BENCH_BURST` (64 if unset), the most connections a listening socket accepts
//! in one turn. The next burst starts only after the runtime has handled the whole previous one, so the queue
//! does not grow without bound, and a burst of 1 measures messages that each find the thread asleep.
//!
//! - `bench_messages`: the test thread sends messages to the runtime's one thread ([`Handle::send`]).
//! - `bench_connections`: a runtime of `CORGIO_BENCH_THREADS` threads (4 if unset) places connections in turn,
//!   so thread 0, which owns the listening socket, hands most of them to the other threads. The client opens a
//!   burst of connections, waits until the handlers have counted them all, and resets them; a handler closes its
//!   socket when the reset arrives.
//!
//! A line reports the rate, the CPU time per message or connection of the sender (the test thread's sends, or
//! thread 0) and of the receivers (the runtime thread, or the threads other than 0), and the loop rounds the
//! receivers ran per burst (`Context::loop_stats`). CPU times are thread CPU times.
//!
//! [`Handle::send`]: corgio::Handle::send
#![cfg(unix)]

use corgio::{Builder, Completion, Context, Handler, Runtime, Sock};
use socket2::SockRef;
use std::collections::HashMap;
use std::net::TcpStream;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

// The time measured, after a warm-up.
const WINDOW: Duration = Duration::from_secs(3);
const WARM_UP: Duration = Duration::from_millis(300);

// The CPU time of the calling thread.
fn thread_cpu() -> Duration {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: a system call that writes only the local value it points to.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    Duration::new(ts.tv_sec as u64, ts.tv_nsec as u32)
}

fn setting(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .map_or(default, |value| value.parse().unwrap())
}

// One runtime thread's CPU time and loop rounds at one moment, read on that thread.
struct Snap {
    cpu: Duration,
    rounds: u64,
}

enum Message {
    // Counted and dropped.
    Work,
    Query(mpsc::Sender<Snap>),
}

struct Node {
    // The messages received, or the connections accepted, by all threads together.
    handled: Arc<AtomicU64>,
    // Accepted connections by receive token.
    socks: HashMap<u64, Sock>,
    next: u64,
}

impl Handler for Node {
    type Message = Message;

    // Counts the connection and waits for the client to reset it.
    fn accepted(&mut self, cx: &mut Context<'_, Message>, _listener: usize, sock: Sock) {
        self.socks.insert(self.next, sock);
        cx.recv_once(sock, self.next);
        self.next += 1;
        self.handled.fetch_add(1, Relaxed);
    }

    fn completed(&mut self, cx: &mut Context<'_, Message>, token: u64, completion: Completion) {
        // The client does not send; the receive ends with its reset.
        if let Completion::Recv(result, _more) = completion {
            if let Ok(Some(buf)) = result {
                cx.release(buf);
            }
            if let Some(sock) = self.socks.remove(&token) {
                cx.close(sock, token);
            }
        }
    }

    fn message(&mut self, cx: &mut Context<'_, Message>, message: Message) {
        match message {
            Message::Work => {
                self.handled.fetch_add(1, Relaxed);
            }
            Message::Query(reply) => {
                let _ = reply.send(Snap {
                    cpu: thread_cpu(),
                    rounds: cx.loop_stats().rounds,
                });
            }
        }
    }
}

fn start(builder: Builder) -> (Runtime<Message>, Arc<AtomicU64>) {
    let handled = Arc::new(AtomicU64::new(0));
    let counter = Arc::clone(&handled);
    let runtime = builder
        .start(move |_cx| Node {
            handled: Arc::clone(&counter),
            socks: HashMap::new(),
            next: 0,
        })
        .unwrap();
    (runtime, handled)
}

// Every runtime thread's state now, by thread number.
fn snaps(runtime: &Runtime<Message>) -> Vec<Snap> {
    (0..runtime.handle().threads())
        .map(|thread| {
            let (reply, answer) = mpsc::channel();
            assert!(runtime.handle().send(thread, Message::Query(reply)).is_ok());
            answer.recv_timeout(Duration::from_secs(10)).unwrap()
        })
        .collect()
}

// Waits until the runtime has handled `total` messages or connections.
fn wait_for(handled: &AtomicU64, total: u64) {
    while handled.load(Relaxed) < total {
        thread::yield_now();
    }
}

fn nanos_each(cpu: Duration, count: u64) -> f64 {
    cpu.as_nanos() as f64 / count.max(1) as f64
}

/// The test thread sends bursts of messages to a one-thread runtime for 3 seconds.
#[test]
#[ignore = "a measurement; run it on a release build with --ignored"]
fn bench_messages() {
    let burst = setting("CORGIO_BENCH_BURST", 64) as u64;
    let (runtime, handled) = start(Builder::new().threads(1));
    let handle = runtime.handle().clone();
    // Sends one burst and waits for it. Returns the CPU time the sends took.
    let mut sent = 0;
    let mut send_burst = || {
        let before = thread_cpu();
        for _ in 0..burst {
            assert!(handle.send(0, Message::Work).is_ok());
        }
        let cpu = thread_cpu() - before;
        sent += burst;
        wait_for(&handled, sent);
        cpu
    };

    let warm = Instant::now();
    while warm.elapsed() < WARM_UP {
        send_burst();
    }
    let before = snaps(&runtime);
    let (began, mut bursts, mut sender_cpu) = (Instant::now(), 0u64, Duration::ZERO);
    while began.elapsed() < WINDOW {
        sender_cpu += send_burst();
        bursts += 1;
    }
    let secs = began.elapsed().as_secs_f64();
    let after = snaps(&runtime);

    let messages = bursts * burst;
    eprintln!(
        "BENCH messages burst={burst} secs {secs:.3} messages/s {:.0} sender_ns {:.0} receiver_ns {:.0} \
         rounds_per_burst {:.2}",
        messages as f64 / secs,
        nanos_each(sender_cpu, messages),
        nanos_each(after[0].cpu - before[0].cpu, messages),
        (after[0].rounds - before[0].rounds) as f64 / bursts as f64,
    );
    runtime.stop();
    runtime.join().unwrap();
}

/// A client opens bursts of connections to a runtime that places them in turn, for 3 seconds.
#[test]
#[ignore = "a measurement; run it on a release build with --ignored"]
fn bench_connections() {
    let burst = setting("CORGIO_BENCH_BURST", 64);
    let threads = setting("CORGIO_BENCH_THREADS", 4);
    let (runtime, handled) = start(
        Builder::new()
            .threads(threads)
            .listen("127.0.0.1:0".parse().unwrap()),
    );
    let addr = runtime.local_addrs()[0];
    // Opens one burst, waits until the handlers have counted it, and resets the connections (closing with
    // linger 0), which leaves no connection waiting in TIME_WAIT on either side.
    let mut opened = 0;
    let mut open_burst = || {
        let streams: Vec<TcpStream> = (0..burst)
            .map(|_| TcpStream::connect(addr).unwrap())
            .collect();
        opened += burst as u64;
        wait_for(&handled, opened);
        for stream in &streams {
            SockRef::from(stream)
                .set_linger(Some(Duration::ZERO))
                .unwrap();
        }
    };

    let warm = Instant::now();
    while warm.elapsed() < WARM_UP {
        open_burst();
    }
    let before = snaps(&runtime);
    let (began, mut bursts) = (Instant::now(), 0u64);
    while began.elapsed() < WINDOW {
        open_burst();
        bursts += 1;
    }
    let secs = began.elapsed().as_secs_f64();
    let after = snaps(&runtime);

    let connections = bursts * burst as u64;
    let cpu = |thread: usize| after[thread].cpu - before[thread].cpu;
    let rounds = |thread: usize| after[thread].rounds - before[thread].rounds;
    let others_cpu: Duration = (1..threads).map(cpu).sum();
    let others_rounds: u64 = (1..threads).map(rounds).sum();
    eprintln!(
        "BENCH connections burst={burst} threads={threads} secs {secs:.3} connections/s {:.0} thread0_ns {:.0} \
         others_ns {:.0} thread0_rounds_per_burst {:.2} others_rounds_per_burst {:.2}",
        connections as f64 / secs,
        nanos_each(cpu(0), connections),
        nanos_each(others_cpu, connections),
        rounds(0) as f64 / bursts as f64,
        others_rounds as f64 / bursts as f64,
    );
    runtime.stop();
    runtime.join().unwrap();
}
