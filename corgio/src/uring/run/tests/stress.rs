//! 그룹 묶음·한 번 받기·받기 취소·닫기·그룹 제거를 섞은 부하(검수 final6 P2-1의 재현). 연결이 모두 끝난 뒤
//! 스레드마다 남은 연결이 없고 버퍼가 모두 공용 풀로 돌아왔는지 본다. 받은 조각, 놓는 조각, 보내기가 끝난
//! 버퍼마다 바이트가 그 연결 흐름의 무늬와 같은지도 본다.
//!
//! 길은 `CORGIO_TEST_IO=poll`이면 poll, 아니면 io_uring이다(쓸 수 없으면 건너뛴다).
//!
//! 이 부하가 커널의 multishot 받기 깨움 버그를 드러냈다(`uring::kernel`): 6.12.77에서는 io_uring 길이 10번 모두
//! 멈췄고 6.12.110과 6.12.115에서는 10번 모두 통과했다. 그 버그가 있는 커널에서는 io_uring 길을 쓸 수 없으므로
//! 이 테스트도 건너뛴다. 12초가 걸려 `#[ignore]`로 두고 `--ignored`로 돌린다.

use super::available;
use crate::{Buf, Builder, Completion, Context, Group, Handler, Io, Sock, TimerId};
use std::collections::HashMap;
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
    // 다음에 올 흐름의 자리.
    next: u64,
    seq: u64,
    recv_on: bool,
    canceling: bool,
    eof: bool,
    closing: bool,
    close_after_send: bool,
    doomed: bool,
    own_group: Option<Group>,
    // 보내는 중인 버퍼와 그 바이트가 흐름에서 시작하는 자리.
    sending: Option<(Buf, u64)>,
}

type Work = dyn FnOnce(&mut Stress, &mut Context<'_, Query>) + Send;

struct Query(Box<Work>);

struct Stress {
    conns: HashMap<u64, Conn>,
    next_id: u64,
    rng: Rng,
    groups: Vec<Group>,
    held: Vec<(Buf, u64, u64)>,
    starved: Vec<u64>,
    // 끝까지 받은 연결(상대 포트)의 받은 바이트.
    finished: Arc<Mutex<HashMap<u64, u64>>>,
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
            verify(cx, &buf, seed, at, "held piece at release");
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
        verify(cx, &buf, conn.seed, at, "received piece");
        conn.next += buf.len() as u64;
        let (sock, seed) = (conn.sock, conn.seed);
        let current = seq == conn.seq;
        if !more && current {
            conn.recv_on = false;
        }
        if roll < 8 && conn.sending.is_none() {
            // 받은 조각을 그대로 보낸다.
            cx.send(sock, &buf, token(id, SEND, 0));
            conn.sending = Some((buf, at));
        } else if roll < 14 && conn.sending.is_none() {
            // 새 버퍼에 옮겨 보낸다(TLS 스트림과 같은 길).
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
                // 취소 바로 뒤에 다시 건다.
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
        let mut own_group = None;
        if doomed {
            let share = 1 + self.rng.below(200) as u32;
            let group = cx.create_group(share).unwrap();
            cx.set_group(sock, group).unwrap();
            own_group = Some(group);
        } else {
            let group = self.groups[(id % self.groups.len() as u64) as usize];
            cx.set_group(sock, group).unwrap();
        }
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
                own_group,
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
                let code = error.raw_os_error();
                if code == Some(libc::ECANCELED) {
                    // 다시 거는 것은 취소의 `Done`에서 한다.
                } else if code == Some(libc::ENOBUFS) {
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
                if let Some(group) = conn.own_group {
                    cx.remove_group(group)
                        .expect("remove the closed socket's group");
                }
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

// 연결 하나: 무늬를 쓰고 쓰기를 닫은 뒤 서버가 닫을 때까지 읽는다.
fn live_client(
    addr: SocketAddr,
    rng: &mut Rng,
    finished: &Mutex<HashMap<u64, u64>>,
    errors: &Mutex<Vec<String>>,
) {
    let Ok(mut stream) = TcpStream::connect(addr) else {
        errors.lock().unwrap().push("connect failed".into());
        return;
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

// 서버가 아무 때나 닫는 연결: 쓰다가 오류가 나면 그만둔다.
fn doomed_client(addr: SocketAddr, rng: &mut Rng) {
    let Ok(mut stream) = TcpStream::connect(addr) else {
        return;
    };
    stream.set_nodelay(true).unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let seed = stream.local_addr().unwrap().port() as u64;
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
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        while matches!(stream.read(&mut sink), Ok(n) if n > 0) {}
    }
}

// 스레드 하나의 끝 상태: 남은 연결, 빈 버퍼 수, 쥔 버퍼 수.
type Settled = (usize, usize, usize);

fn run(threads: usize, buffers: usize, load: Duration) {
    let io = match std::env::var("CORGIO_TEST_IO").as_deref() {
        Ok("poll") => Io::Poll,
        _ => Io::Uring,
    };
    if io == Io::Uring && !available("mixed_load_leaves_no_connection_or_buffer_behind") {
        return;
    }
    let finished = Arc::new(Mutex::new(HashMap::new()));
    let map = Arc::clone(&finished);
    let runtime = Builder::new()
        .io(io)
        .threads(threads)
        .buffer_memory(buffers * crate::buf::DEFAULT_BUFFER_SIZE)
        .listen("127.0.0.1:0".parse().unwrap())
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |cx| {
            let mut groups = vec![Group::default()];
            for share in [1, 10, 100] {
                groups.push(cx.create_group(share).unwrap());
            }
            Stress {
                conns: HashMap::new(),
                next_id: 0,
                rng: Rng(0x9E37_79B9 + cx.thread() as u64),
                groups,
                held: Vec::new(),
                starved: Vec::new(),
                finished: Arc::clone(&map),
                timer: false,
            }
        })
        .unwrap();
    assert_eq!(runtime.io(), io);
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
        let stop = Arc::clone(&stop);
        clients.push(thread::spawn(move || {
            let mut rng = Rng(0x1357_9BDF + n * 104_729);
            while !stop.load(Relaxed) {
                doomed_client(doomed, &mut rng);
            }
        }));
    }
    thread::sleep(load);
    stop.store(true, Relaxed);
    for client in clients {
        client.join().unwrap();
    }
    // 연결이 모두 닫히고 쥔 버퍼를 놓을 때까지 기다린다.
    let settle = Instant::now() + Duration::from_secs(5);
    let mut report = Vec::new();
    for thread in 0..threads {
        loop {
            let (reply, answer) = mpsc::channel::<Settled>();
            let query = Query(Box::new(move |stress, cx| {
                stress.release_held(cx, 0);
                reply
                    .send((
                        stress.conns.len(),
                        cx.free_buffers(),
                        cx.buffer_stats_total().held,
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
        // INC에서 커널이 이어 쓰던 버퍼는 남은 그룹(4개)의 묶음에 하나씩까지 남는다.
        assert_eq!(
            free + held,
            buffers,
            "thread {thread} did not get every buffer back"
        );
        assert!(*held <= 4, "thread {thread} holds {held} buffers");
    }
}

/// 검수 final6 P2-1. 잡는 결함: 받기가 켜진 연결이 상대가 끊은 뒤에도 EOF나 오류를 받지 못하고 멈추거나, 버퍼가
/// 공용 풀로 돌아오지 않는다.
#[test]
#[ignore = "a 12 s load test; run it with --ignored"]
fn mixed_load_leaves_no_connection_or_buffer_behind() {
    run(2, 256, Duration::from_secs(12));
}
