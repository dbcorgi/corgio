//! A load that mixes continuous and one-shot receive, receive cancellation, and closing (a reproduction of review
//! final6 P2-1). After all connections end, it checks that no thread has connections left and that every buffer
//! is back in the shared pool. It also checks, for every received buffer, released buffer, and buffer whose send
//! finished, that the bytes match the pattern of that connection's stream.
//!
//! Every connection must end on the server by itself, with one exception on macOS. Some clients drop their socket
//! without ending the stream and without reading what the server sent. On macOS the kernel then keeps the
//! server's socket of some of these connections established after the client's socket is gone, so the server
//! gets neither EOF nor an error for them. Plain blocking sockets show the same there (a server that echoes part
//! of what it reads, clients that close without reading: about a third of the connections), and not on Linux.
//! On macOS the handler therefore closes those connections itself once the clients are done, as a server would
//! on an idle timeout.
//!
//! It takes 12 seconds, so it is marked `#[ignore]` and run with `--ignored`. One run opens several thousand
//! connections; on macOS their client ports stay unusable for 30 seconds, so runs started back to back can fail
//! with "connect failed: Can't assign requested address".

use crate::common::{is_canceled, is_no_buffers};
use corgio::{Buf, Builder, Completion, Context, Handler, Sock, TimerId};
use std::collections::{HashMap, HashSet};
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

fn pattern(seed: u64, at: u64) -> u8 {
    let x = (at ^ seed.rotate_left(17)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    (x >> 56) as u8
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

const RECV: u64 = 0;
const SEND: u64 = 1;
const CANCEL: u64 = 2;
const CLOSE: u64 = 3;

fn token(id: u64, kind: u64, seq: u64) -> u64 {
    id | kind << 32 | (seq & 0xff) << 36
}

struct Conn {
    sock: Sock,
    seed: u64,
    // The position in the stream of the next byte to come.
    next: u64,
    seq: u64,
    recv_on: bool,
    canceling: bool,
    eof: bool,
    closing: bool,
    close_after_send: bool,
    doomed: bool,
    // The buffer being sent and the position in the stream where its bytes start.
    sending: Option<(Buf, u64)>,
}

type Work = dyn FnOnce(&mut Stress, &mut Context<'_, Query>) + Send;

struct Query(Box<Work>);

// The peer ports of the connections whose client dropped the socket without a half-close. A port leaves the set
// when a later connection from it is made, so it tells the fate of the latest connection from that port.
type Dropped = Arc<Mutex<HashSet<u64>>>;

struct Stress {
    conns: HashMap<u64, Conn>,
    next_id: u64,
    rng: Rng,
    held: Vec<(Buf, u64, u64)>,
    starved: Vec<u64>,
    // The bytes received by connections (by peer port) that received to the end.
    finished: Arc<Mutex<HashMap<u64, u64>>>,
    dropped: Dropped,
    timer: bool,
}

fn verify(cx: &Context<'_, Query>, buf: &Buf, seed: u64, at: u64, what: &str) {
    let bytes = cx.bytes(buf);
    for (i, &byte) in bytes.iter().enumerate() {
        let want = pattern(seed, at + i as u64);
        assert_eq!(
            byte, want,
            "{what}: {buf:?} seed {seed} stream offset {at} byte {i}"
        );
    }
}

impl Stress {
    fn arm(&mut self, cx: &mut Context<'_, Query>, id: u64) {
        let once = self.rng.below(4) == 0;
        let conn = self.conns.get_mut(&id).unwrap();
        if conn.recv_on || conn.eof || conn.closing {
            return;
        }
        conn.seq = (conn.seq + 1) & 0xff;
        conn.recv_on = true;
        if once {
            cx.recv_once(conn.sock, token(id, RECV, conn.seq));
        } else {
            cx.recv(conn.sock, token(id, RECV, conn.seq));
        }
    }

    fn close(&mut self, cx: &mut Context<'_, Query>, id: u64) {
        let conn = self.conns.get_mut(&id).unwrap();
        if conn.closing {
            return;
        }
        conn.closing = true;
        conn.recv_on = false;
        cx.close(conn.sock, token(id, CLOSE, 0));
    }

    fn release_held(&mut self, cx: &mut Context<'_, Query>, keep: usize) {
        while self.held.len() > keep {
            let (buf, seed, at) = self.held.remove(0);
            verify(cx, &buf, seed, at, "held buffer at release");
            cx.release(buf);
        }
    }

    fn on_data(&mut self, cx: &mut Context<'_, Query>, id: u64, seq: u64, buf: Buf, more: bool) {
        let roll = self.rng.below(100);
        let extra = self.rng.below(1000);
        let Some(conn) = self.conns.get_mut(&id) else {
            return cx.release(buf);
        };
        if conn.closing {
            return cx.release(buf);
        }
        let at = conn.next;
        verify(cx, &buf, conn.seed, at, "received buffer");
        conn.next += buf.len() as u64;
        let (sock, seed) = (conn.sock, conn.seed);
        let current = seq == conn.seq;
        if !more && current {
            conn.recv_on = false;
        }
        if roll < 8 && conn.sending.is_none() {
            // Sends the received buffer as is.
            cx.send(sock, &buf, token(id, SEND, 0));
            conn.sending = Some((buf, at));
        } else if roll < 14 && conn.sending.is_none() {
            // Copies it into a new buffer and sends that (the same way as the TLS stream).
            match cx.alloc() {
                Some(mut copy) => {
                    let len = buf.len();
                    {
                        let from = cx.bytes(&buf);
                        cx.spare(&mut copy)[..len].copy_from_slice(&from);
                    }
                    copy.fill(len);
                    cx.release(buf);
                    cx.send(sock, &copy, token(id, SEND, 0));
                    conn.sending = Some((copy, at));
                }
                None => cx.release(buf),
            }
        } else if roll < 45 {
            self.held.push((buf, seed, at));
        } else {
            cx.release(buf);
        }
        let conn = self.conns.get_mut(&id).unwrap();
        if conn.doomed && extra < 3 {
            return self.close(cx, id);
        }
        if !conn.recv_on {
            return self.arm(cx, id);
        }
        if current && extra >= 990 && !conn.canceling {
            conn.canceling = true;
            cx.cancel_recv(sock, token(id, CANCEL, 0));
            conn.recv_on = false;
            if extra >= 995 {
                // Re-arms right after the cancel.
                self.arm(cx, id);
            }
        }
    }
}

impl Handler for Stress {
    type Message = Query;

    fn accepted(&mut self, cx: &mut Context<'_, Query>, listener: usize, sock: Sock) {
        if !self.timer {
            self.timer = true;
            cx.set_timer_after(Duration::from_millis(3), 0);
        }
        let id = self.next_id;
        self.next_id += 1;
        let seed = cx.peer_addr(sock).unwrap().port() as u64;
        let doomed = listener == 1;
        self.conns.insert(
            id,
            Conn {
                sock,
                seed,
                next: 0,
                seq: 0,
                recv_on: false,
                canceling: false,
                eof: false,
                closing: false,
                close_after_send: false,
                doomed,
                sending: None,
            },
        );
        self.arm(cx, id);
    }

    fn completed(&mut self, cx: &mut Context<'_, Query>, token: u64, completion: Completion) {
        let (id, kind, seq) = (
            token & 0xffff_ffff,
            (token >> 32) & 0xf,
            (token >> 36) & 0xff,
        );
        match (kind, completion) {
            (RECV, Completion::Recv(Ok(Some(buf)), more)) => self.on_data(cx, id, seq, buf, more),
            (RECV, Completion::Recv(Ok(None), more)) => {
                assert!(!more);
                let Some(conn) = self.conns.get_mut(&id) else {
                    return;
                };
                if conn.closing || seq != conn.seq {
                    return;
                }
                conn.recv_on = false;
                conn.eof = true;
                if !conn.doomed {
                    self.finished.lock().unwrap().insert(conn.seed, conn.next);
                }
                if conn.sending.is_some() {
                    conn.close_after_send = true;
                } else {
                    self.close(cx, id);
                }
            }
            (RECV, Completion::Recv(Err(error), more)) => {
                assert!(!more);
                let Some(conn) = self.conns.get_mut(&id) else {
                    return;
                };
                if conn.closing || seq != conn.seq {
                    return;
                }
                conn.recv_on = false;
                if is_canceled(&error) {
                    // Re-arming happens at the cancel's `Done`.
                } else if is_no_buffers(&error) {
                    self.starved.push(id);
                    self.release_held(cx, 0);
                } else if conn.doomed {
                    self.close(cx, id);
                } else {
                    panic!("a live connection's receive failed: {error}");
                }
            }
            (SEND, Completion::Sent(result)) => {
                let conn = self.conns.get_mut(&id).expect("Sent for a live connection");
                let (buf, at) = conn.sending.take().expect("a pending send");
                verify(cx, &buf, conn.seed, at, "sent buffer at Sent");
                cx.release(buf);
                if let Err(error) = &result {
                    assert!(
                        conn.doomed || conn.closing,
                        "a live connection's send failed: {error}"
                    );
                }
                if conn.close_after_send {
                    self.close(cx, id);
                }
            }
            (CANCEL, Completion::Done(_)) => {
                let Some(conn) = self.conns.get_mut(&id) else {
                    return;
                };
                conn.canceling = false;
                if !conn.recv_on {
                    self.arm(cx, id);
                }
            }
            (CLOSE, Completion::Done(result)) => {
                result.expect("close");
                let conn = self.conns.remove(&id).expect("a closing connection");
                assert!(conn.sending.is_none(), "Done before the send ended");
            }
            (kind, other) => panic!("unexpected completion kind {kind}: {other:?}"),
        }
    }

    fn after_completions(&mut self, cx: &mut Context<'_, Query>) {
        self.release_held(cx, 40);
    }

    fn message(&mut self, cx: &mut Context<'_, Query>, query: Query) {
        (query.0)(self, cx);
    }

    fn timer(&mut self, cx: &mut Context<'_, Query>, _timer: TimerId, _data: usize) {
        self.release_held(cx, 0);
        if cx.free_buffers() > 0 {
            for id in std::mem::take(&mut self.starved) {
                if self.conns.contains_key(&id) {
                    self.arm(cx, id);
                }
            }
        }
        cx.set_timer_after(Duration::from_millis(3), 0);
    }
}

// One connection: writes the pattern, shuts down writing, and then reads until the server closes.
fn live_client(
    addr: SocketAddr,
    rng: &mut Rng,
    finished: &Mutex<HashMap<u64, u64>>,
    errors: &Mutex<Vec<String>>,
) {
    let mut stream = match TcpStream::connect(addr) {
        Ok(stream) => stream,
        Err(error) => {
            errors
                .lock()
                .unwrap()
                .push(format!("connect failed: {error}"));
            return;
        }
    };
    stream.set_nodelay(true).unwrap();
    let seed = stream.local_addr().unwrap().port() as u64;
    let mut reader = stream.try_clone().unwrap();
    reader
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let drain = thread::spawn(move || {
        let mut sink = [0u8; 65536];
        loop {
            match reader.read(&mut sink) {
                Ok(0) => return Ok(()),
                Ok(_) => {}
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    });
    let total = 20_000 + rng.below(600_000);
    let mut at = 0u64;
    let mut chunk = Vec::new();
    while at < total {
        let len = match rng.below(10) {
            0..=5 => 1 + rng.below(300),
            6..=8 => 300 + rng.below(4000),
            _ => 4000 + rng.below(60_000),
        }
        .min(total - at);
        chunk.clear();
        chunk.extend((0..len).map(|i| pattern(seed, at + i)));
        if let Err(error) = stream.write_all(&chunk) {
            errors.lock().unwrap().push(format!("write: {error}"));
            return;
        }
        at += len;
        if rng.below(20) == 0 {
            thread::sleep(Duration::from_micros(rng.below(1500)));
        }
    }
    stream.shutdown(Shutdown::Write).unwrap();
    if let Err(error) = drain.join().unwrap() {
        errors
            .lock()
            .unwrap()
            .push(format!("read until the server closes: {error}"));
        return;
    }
    match finished.lock().unwrap().remove(&seed) {
        Some(got) if got == total => {}
        got => errors.lock().unwrap().push(format!(
            "port {seed}: wrote {total}, the server received {got:?}"
        )),
    }
}

// A connection the server closes at any time: stops if writing fails. After writing everything it either ends
// the stream and reads to the end, or drops the socket without reading (noted in `dropped`).
fn doomed_client(addr: SocketAddr, rng: &mut Rng, dropped: &Dropped) {
    let Ok(mut stream) = TcpStream::connect(addr) else {
        return;
    };
    stream.set_nodelay(true).unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    // Set before the half-close: on macOS a socket option cannot be set once the socket is shut down.
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let seed = stream.local_addr().unwrap().port() as u64;
    dropped.lock().unwrap().remove(&seed);
    let total = 5_000 + rng.below(200_000);
    let mut at = 0u64;
    let mut chunk = Vec::new();
    while at < total {
        let len = (1 + rng.below(2000)).min(total - at);
        chunk.clear();
        chunk.extend((0..len).map(|i| pattern(seed, at + i)));
        if stream.write_all(&chunk).is_err() {
            return;
        }
        at += len;
    }
    if rng.below(2) == 0 {
        let _ = stream.shutdown(Shutdown::Write);
        let mut sink = [0u8; 4096];
        while matches!(stream.read(&mut sink), Ok(n) if n > 0) {}
    } else {
        dropped.lock().unwrap().insert(seed);
    }
}

// The final state of one thread: remaining connections, free buffer count, and held buffer count.
type Settled = (usize, usize, usize);

fn run(threads: usize, buffers: usize, load: Duration) {
    let finished = Arc::new(Mutex::new(HashMap::new()));
    let map = Arc::clone(&finished);
    let dropped = Dropped::default();
    let set = Arc::clone(&dropped);
    let runtime = Builder::new()
        .threads(threads)
        // `buffers` buffers of the default size (16 KiB).
        .buffer_memory(buffers * 16 * 1024)
        .listen("127.0.0.1:0".parse().unwrap())
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |cx| Stress {
            conns: HashMap::new(),
            next_id: 0,
            rng: Rng(0x9E37_79B9 + cx.thread() as u64),
            held: Vec::new(),
            starved: Vec::new(),
            finished: Arc::clone(&map),
            dropped: Arc::clone(&set),
            timer: false,
        })
        .unwrap();
    let (live, doomed) = (runtime.local_addrs()[0], runtime.local_addrs()[1]);
    let stop = Arc::new(AtomicBool::new(false));
    let errors = Arc::new(Mutex::new(Vec::new()));
    let mut clients = Vec::new();
    for n in 0..12u64 {
        let (stop, errors, finished) = (
            Arc::clone(&stop),
            Arc::clone(&errors),
            Arc::clone(&finished),
        );
        clients.push(thread::spawn(move || {
            let mut rng = Rng(0xABCD_EF01_2345 + n * 7919);
            while !stop.load(Relaxed) {
                live_client(live, &mut rng, &finished, &errors);
            }
        }));
    }
    for n in 0..4u64 {
        let (stop, dropped) = (Arc::clone(&stop), Arc::clone(&dropped));
        clients.push(thread::spawn(move || {
            let mut rng = Rng(0x1357_9BDF + n * 104_729);
            while !stop.load(Relaxed) {
                doomed_client(doomed, &mut rng, &dropped);
            }
        }));
    }
    thread::sleep(load);
    stop.store(true, Relaxed);
    for client in clients {
        client.join().unwrap();
    }
    // Waits until all connections are closed and the held buffers are released.
    let settle = Instant::now() + Duration::from_secs(5);
    let mut report = Vec::new();
    for thread in 0..threads {
        loop {
            let (reply, answer) = mpsc::channel::<Settled>();
            let query = Query(Box::new(move |stress, cx| {
                stress.release_held(cx, 0);
                // macOS only (see the module doc). The clients are done, so `dropped` is final: closes the
                // connections whose client dropped the socket. Every other connection has to end by itself.
                let over: Vec<u64> = if cfg!(target_os = "macos") {
                    let dropped = stress.dropped.lock().unwrap();
                    stress
                        .conns
                        .iter()
                        .filter(|(_, conn)| conn.doomed && dropped.contains(&conn.seed))
                        .map(|(&id, _)| id)
                        .collect()
                } else {
                    Vec::new()
                };
                for id in over {
                    stress.close(cx, id);
                }
                reply
                    .send((
                        stress.conns.len(),
                        cx.free_buffers(),
                        cx.buffer_stats().held,
                    ))
                    .unwrap();
            }));
            assert!(runtime.handle().send(thread, query).is_ok());
            let state = answer.recv_timeout(Duration::from_secs(10)).unwrap();
            if state.0 == 0 || Instant::now() > settle {
                report.push(state);
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
    }
    runtime.stop();
    runtime.join().unwrap();
    let errors = errors.lock().unwrap();
    assert!(
        errors.is_empty(),
        "client errors: {:?}",
        &errors[..errors.len().min(8)]
    );
    for (thread, (conns, free, held)) in report.iter().enumerate() {
        assert_eq!(*conns, 0, "thread {thread} still has connections");
        assert_eq!(
            free + held,
            buffers,
            "thread {thread} did not get every buffer back"
        );
        // The buffers handed over by receives that have not come back.
        assert!(*held <= 4, "thread {thread} holds {held} received buffers");
    }
}

/// Review final6 P2-1. Defect caught: a connection with receiving on gets stuck without receiving EOF or an
/// error after the peer disconnects, or buffers do not come back to the shared pool.
#[test]
#[ignore = "a 12 s load test; run it with --ignored"]
fn mixed_load_leaves_no_connection_or_buffer_behind() {
    run(2, 256, Duration::from_secs(12));
}
