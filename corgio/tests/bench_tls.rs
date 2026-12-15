//! Measurements, not checks: one runtime thread is the TLS 1.3 server side of `CORGIO_BENCH_CONNS` connections (4
//! if unset), each printing one line that starts with `BENCH`. Each client is a blocking `rustls::StreamOwned`
//! on its own thread. A failed connection, or a stream that ends or fails before the measurement ends, panics.
//! Run them on a release build with a crypto backend:
//! `cargo test --release -p corgio --features aws-lc-rs --test bench_tls -- --ignored --nocapture`.
//!
//! Before the measurement, every connection carries `CHECK` known bytes each way, one way after the other: the
//! client writes them and the server compares what it reads; then the server writes them and the client compares
//! what it reads. After that, in `bench_tls_recv` the clients write `CHUNK` bytes at a time and the server reads
//! and counts them; in `bench_tls_send` the server writes `CHUNK` bytes at a time whenever the stream accepts
//! them and the clients read and drop them. The server reads into one `CHUNK`-byte array.
//!
//! The start and the end of the window are read on the runtime thread, in one message each: the time, the
//! thread's CPU time, the plaintext bytes per connection (read by the server, or accepted by `TlsStream::write`),
//! the negotiated cipher suite, and the thread's `deferred` and `waiting` from `buffer_stats`. The window is
//! `CORGIO_BENCH_SECS` seconds (3 if unset), after a warm-up. Rates are divided by the time measured between the
//! two snapshots. `cpu_ms/MiB` is the runtime thread's CPU time in the window per MiB of plaintext.
//!
//! `part_min` and `part_max` are the smallest and the largest part of the window's plaintext bytes that one
//! connection carried.
#![cfg(unix)]

#[path = "tls/common.rs"]
mod common;

use common::{is_no_buffers, payload, server_name, Pki, NAME};
use corgio::tls::rustls::{self, CipherSuite, ClientConnection, ServerConfig, StreamOwned};
use corgio::tls::{Progress, TlsStream};
use corgio::{Builder, Completion, Context, Handler, Runtime, Sock, TimerId};
use std::io::{self, ErrorKind, Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

// The window's length in seconds if `CORGIO_BENCH_SECS` is unset, and the warm-up before it.
const SECS: u64 = 3;
const WARM_UP: Duration = Duration::from_millis(300);
// The plaintext bytes of one write, and of the server's read array.
const CHUNK: usize = 16 * 1024;
// The known bytes each connection carries each way before the measurement.
const CHECK: usize = 1024 * 1024;
// The only protocol version enabled.
static TLS13: common::Versions = &[&rustls::version::TLS13];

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

// The runtime thread's state at one moment, read on that thread.
struct Snap {
    at: Instant,
    cpu: Duration,
    carried: Vec<u64>,
    suite: Option<CipherSuite>,
    deferred: u64,
    waiting: usize,
}

// A request for a [`Snap`]. If `last`, the measurement ends with it: streams that end afterwards are ignored.
struct Query {
    reply: mpsc::Sender<Snap>,
    last: bool,
}

// One connection's server side.
struct Conn {
    tls: TlsStream,
    // Plaintext bytes read, and plaintext bytes `write` accepted.
    got: u64,
    sent: u64,
    // A send was deferred for lack of buffers; `resume` once buffers come back.
    starved: bool,
}

struct TlsBench {
    config: Arc<ServerConfig>,
    // The server writes without end after the check (`bench_tls_send`).
    send: bool,
    check: Arc<Vec<u8>>,
    filler: Vec<u8>,
    scratch: Vec<u8>,
    // By stream token.
    conns: Vec<Conn>,
    // The measurement has ended.
    ended: bool,
}

impl TlsBench {
    // Applies a progress; a failure panics unless the measurement has ended.
    fn step(&mut self, cx: &mut Context<'_, Query>, at: usize, progress: io::Result<Progress>) {
        if let Err(e) = progress.and_then(|progress| self.apply(cx, at, progress)) {
            assert!(
                self.ended,
                "connection {at} failed during the measurement: {e}"
            );
        }
    }

    fn apply(
        &mut self,
        cx: &mut Context<'_, Query>,
        at: usize,
        progress: Progress,
    ) -> io::Result<()> {
        self.conns[at].starved |= progress.needs_buffers;
        if progress.established_now || progress.readable {
            self.read(cx, at)?;
        }
        self.write_out(cx, at)
    }

    // Reads until `WouldBlock` and `resume` arms the next receive, comparing the first `CHECK` bytes.
    fn read(&mut self, cx: &mut Context<'_, Query>, at: usize) -> io::Result<()> {
        let conn = &mut self.conns[at];
        loop {
            match conn.tls.read(&mut self.scratch) {
                Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
                Ok(n) => {
                    let from = conn.got.min(CHECK as u64) as usize;
                    let checked = n.min(CHECK - from);
                    assert!(
                        self.scratch[..checked] == self.check[from..from + checked],
                        "connection {at}: the check bytes from {from} differ"
                    );
                    conn.got += n as u64;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    let progress = conn.tls.resume(cx)?;
                    conn.starved |= progress.needs_buffers;
                    if !progress.readable {
                        return Ok(());
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    // Once the client's check bytes are all read, writes the check bytes and then, with `send`, filler without
    // end, `CHUNK` bytes at a time until the stream accepts no more.
    fn write_out(&mut self, cx: &mut Context<'_, Query>, at: usize) -> io::Result<()> {
        let conn = &mut self.conns[at];
        if conn.got < CHECK as u64 || conn.starved {
            return Ok(());
        }
        let limit = if self.send { u64::MAX } else { CHECK as u64 };
        while conn.sent < limit {
            let data = match conn.sent as usize {
                from if from < CHECK => &self.check[from..CHECK.min(from + CHUNK)],
                _ => &self.filler[..],
            };
            match conn.tls.write(cx, data) {
                Ok(n) => conn.sent += n as u64,
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if is_no_buffers(&e) => {
                    conn.starved = true;
                    break;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

impl Handler for TlsBench {
    type Message = Query;

    fn accepted(&mut self, cx: &mut Context<'_, Query>, _listener: usize, sock: Sock) {
        let at = self.conns.len();
        let mut tls = TlsStream::server(sock, Arc::clone(&self.config), &[], at as u64)
            .expect("the server side starts");
        let progress = tls.start(cx);
        self.conns.push(Conn {
            tls,
            got: 0,
            sent: 0,
            starved: false,
        });
        self.step(cx, at, progress);
    }

    fn completed(&mut self, cx: &mut Context<'_, Query>, token: u64, completion: Completion) {
        let at = token as usize;
        let tls = &mut self.conns[at].tls;
        let progress = match completion {
            Completion::Recv(result, more) => tls.on_recv(cx, result, more),
            Completion::Sent(result, None) => Ok(tls.on_sent(cx, result)),
            Completion::Done(result) => tls.on_done(cx, result).map(|()| Progress::default()),
            other => panic!("unexpected completion: {other:?}"),
        };
        self.step(cx, at, progress);
    }

    fn after_completions(&mut self, cx: &mut Context<'_, Query>) {
        for at in 0..self.conns.len() {
            if cx.free_buffers() == 0 {
                break;
            }
            if std::mem::take(&mut self.conns[at].starved) {
                let progress = self.conns[at].tls.resume(cx);
                self.step(cx, at, progress);
            }
        }
    }

    fn message(&mut self, cx: &mut Context<'_, Query>, query: Query) {
        let stats = cx.buffer_stats();
        let send = self.send;
        let snap = Snap {
            at: Instant::now(),
            cpu: thread_cpu(),
            carried: self
                .conns
                .iter()
                .map(|conn| if send { conn.sent } else { conn.got })
                .collect(),
            suite: self.conns.first().and_then(|conn| {
                let suite = conn.tls.connection().rustls()?.negotiated_cipher_suite();
                suite.map(|suite| suite.suite())
            }),
            deferred: stats.deferred,
            waiting: stats.waiting,
        };
        self.ended |= query.last;
        let _ = query.reply.send(snap);
    }

    fn timer(&mut self, _cx: &mut Context<'_, Query>, _timer: TimerId, _data: usize) {}
}

// The number in the environment variable `name`, or `default` if it is unset or not a number.
fn setting(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

// The runtime thread's state now. If `last`, the measurement ends with it.
fn snap(runtime: &Runtime<Query>, last: bool) -> Snap {
    let (reply, answer) = mpsc::channel();
    assert!(runtime.handle().send(0, Query { reply, last }).is_ok());
    answer.recv_timeout(Duration::from_secs(10)).unwrap()
}

// Opens `count` connections one after another and carries the check bytes on each; then each connection's
// thread writes `CHUNK` bytes at a time (`send` false) or reads and drops what comes (`send` true) until `stop`.
fn clients(
    runtime: &Runtime<Query>,
    pki: &Pki,
    count: usize,
    send: bool,
    stop: &Arc<AtomicBool>,
) -> Vec<thread::JoinHandle<()>> {
    let config = pki.client_config(TLS13);
    let check = payload(CHECK);
    let addr = runtime.local_addrs()[0];
    (0..count)
        .map(|_| {
            let conn = ClientConnection::new(Arc::clone(&config), server_name(NAME)).unwrap();
            let mut client = StreamOwned::new(conn, TcpStream::connect(addr).unwrap());
            client.write_all(&check).unwrap();
            client.flush().unwrap();
            let mut back = vec![0; CHECK];
            client.read_exact(&mut back).unwrap();
            assert!(back == check, "the check bytes the client read differ");
            let stop = Arc::clone(stop);
            thread::spawn(move || {
                let mut chunk = vec![7u8; CHUNK];
                while !stop.load(Relaxed) {
                    let ended = match send {
                        true => matches!(client.read(&mut chunk), Ok(0) | Err(_)),
                        false => client.write_all(&chunk).is_err(),
                    };
                    if ended {
                        return;
                    }
                }
            })
        })
        .collect()
}

// Runs one measurement and prints its `BENCH` line.
fn run(send: bool) {
    let conns = setting("CORGIO_BENCH_CONNS", 4) as usize;
    let window = Duration::from_secs(setting("CORGIO_BENCH_SECS", SECS));
    let pki = Pki::new();
    let config = pki.server_config(TLS13);
    let check = Arc::new(payload(CHECK));
    let runtime = Builder::new()
        .threads(1)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| TlsBench {
            config: Arc::clone(&config),
            send,
            check: Arc::clone(&check),
            filler: vec![7u8; CHUNK],
            scratch: vec![0; CHUNK],
            conns: Vec::new(),
            ended: false,
        })
        .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let threads = clients(&runtime, &pki, conns, send, &stop);
    thread::sleep(WARM_UP);
    let start = snap(&runtime, false);
    thread::sleep(window);
    let end = snap(&runtime, true);
    stop.store(true, Relaxed);
    let carried: Vec<u64> = end
        .carried
        .iter()
        .zip(&start.carried)
        .map(|(a, b)| a - b)
        .collect();
    let bytes = carried.iter().sum::<u64>();
    let sum = bytes.max(1) as f64;
    let secs = (end.at - start.at).as_secs_f64();
    let cpu_s = (end.cpu - start.cpu).as_secs_f64();
    let mib = bytes as f64 / (1024.0 * 1024.0);
    eprintln!(
        "BENCH tls_{} conns={conns} suite={:?} secs {secs:.3} MiB/s {:.0} cpu_s {cpu_s:.3} cpu_ms/MiB {:.4} \
         deferred={} waiting={} part_min {:.3} part_max {:.3}",
        if send { "send" } else { "recv" },
        end.suite,
        mib / secs,
        cpu_s * 1000.0 / mib,
        end.deferred - start.deferred,
        end.waiting,
        carried.iter().min().map_or(0.0, |&least| least as f64 / sum),
        carried.iter().max().map_or(0.0, |&most| most as f64 / sum),
    );
    runtime.stop();
    runtime.join().unwrap();
    for thread in threads {
        thread.join().unwrap();
    }
}

/// Clients write plaintext 16 KiB at a time; the server reads and counts it.
#[test]
#[ignore = "a measurement; run it on a release build with --ignored"]
fn bench_tls_recv() {
    run(false);
}

/// The server writes plaintext 16 KiB at a time as fast as the stream accepts it; clients read and drop it.
#[test]
#[ignore = "a measurement; run it on a release build with --ignored"]
fn bench_tls_send() {
    run(true);
}
