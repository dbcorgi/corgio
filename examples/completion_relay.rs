//! Redis 바이트 전달 프록시의 완료 방식 판. `redis_relay`의 평문 TCP 길을 `corgio::completion`으로 옮겼다.
//! 프로토콜은 해석하지 않고, 클라이언트와 대상 서버 사이에서 바이트만 양쪽으로 옮긴다.
//!
//! ```sh
//! completion_relay -pair LISTEN=TARGET[@SHARE] [-pair ...] -threads N [-connect-timeout-ms MS] [-idle-timeout-s S] [-stats]
//!                  [-cpus LIST | -auto fill|interleave] [-balance fewest]
//! ```
//!
//! `redis_relay`와 같은 뜻의 인자를 받는다. TLS는 아직 없다.
//!
//! `-pair` 하나(대상 하나)가 스레드마다 그룹 하나다. 연결의 두 소켓은 받기를 걸기 전에 그 연결이 들어온
//! `-pair`의 그룹에 넣는다. 그래서 한 스레드가 여러 대상의 연결을 맡으면, 받는 바이트가 `@SHARE`로 준
//! 몫(1~`MAX_SHARE`, 주지 않으면 `DEFAULT_SHARE`)에 비례해 나뉜다(`corgio::completion::Context`의 「그룹과
//! 몫」). 대상이 하나면 받기가 걸린 그룹이 그 `-pair`의 그룹 하나뿐이라 몫을 나누지 않는 길로 돈다.
//!
//! 연결 하나는 소켓 둘(클라이언트 쪽, 대상 쪽)과 방향 둘로 이뤄진다. `s`쪽 방향은 `socks[s]`에서 받아
//! `socks[1 - s]`로 보낸다. 대상과 맺어지면 두 소켓에 연속 받기를 걸고, 받은 버퍼를 그대로 반대쪽에 보낸다.
//! 소켓마다 보내기는 하나뿐이므로, 보내는 중에 다음 버퍼가 오면 그 버퍼를 쥐고 그 방향의 받기를 취소한다.
//! 취소가 닿기 전에 이미 받아 둔 완료(한 바퀴에 다 전하지 못해 다음 바퀴로 밀린 것)도 받은 순서대로 쥔다.
//! 쥔 버퍼를 차례로 다 보내면 받기를 다시 건다. 취소된 받기는 오류가 아니다. 그래서 방향마다 쥐는 버퍼는
//! 보내는 중인 하나와, 취소가 닿기 전에 받아 둔 것뿐이다.
//!
//! 받기가 버퍼 부족(`ENOBUFS`)으로 끝난 방향은 버퍼가 돌아온 바퀴의 `after_completions`에서 다시 건다.
//!
//! 연결마다 타이머를 하나만 쓴다. 맺어질 때까지는 연결 제한 시간(`-connect-timeout-ms`, 기본 5000)이고,
//! 맺어진 뒤에는 유휴 제한 시간(`-idle-timeout-s`, 기본 0 = 끔)이다. 유휴 제한 시간은 바이트가 오갈 때마다
//! 마지막 활동 시각만 적어 두고, 타이머가 울렸을 때 그 시각에서 다시 잰다(`redis_relay`와 같다).
//!
//! 연결을 닫을 때는 두 소켓을 닫고, 걸린 요청의 완료(취소)가 모두 올 때까지 연결 자리를 남겨 둔다. 보내는
//! 중이던 버퍼는 그 `Sent` 완료가 와야 돌려줄 수 있기 때문이다.
//!
//! 토큰에는 연결 자리(24비트), 그 자리의 세대(21비트), 요청 종류(2비트), 쪽(1비트)을 싣는다. 닫힌 연결의
//! 자리를 새 연결이 다시 써도 세대가 달라 옛 완료가 새 연결로 가지 않는다.

use corgio::completion::{Buf, Completion, Context, Handler, Sock};
use corgio::{Balance, Builder, Group, Numa, Placement, TimerId, DEFAULT_SHARE, MAX_SHARE};
use std::collections::VecDeque;
use std::io::{self, ErrorKind};
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

const CLIENT: usize = 0;
const BACKEND: usize = 1;

// 요청 종류.
const RECV: u64 = 0;
const SEND: u64 = 1;
const CONNECT: u64 = 2;
// 닫기, 쓰기 닫기, 받기 취소.
const OTHER: u64 = 3;

const SLOT_BITS: u32 = 24;
const GENERATION_BITS: u32 = 21;

fn token(slot: usize, generation: u32, kind: u64, side: usize) -> u64 {
    (u64::from(generation) << SLOT_BITS | slot as u64) << 3 | kind << 1 | side as u64
}

// 토큰에서 (자리, 세대, 종류, 쪽).
fn split(token: u64) -> (usize, u32, u64, usize) {
    let side = (token & 1) as usize;
    let kind = token >> 1 & 3;
    let rest = token >> 3;
    let slot = (rest & ((1 << SLOT_BITS) - 1)) as usize;
    let generation = (rest >> SLOT_BITS) as u32;
    (slot, generation, kind, side)
}

// 스레드별 집계. 다른 스레드의 것과 캐시 줄을 나눠 쓰지 않도록 128바이트 경계에 맞춘다.
#[repr(align(128))]
struct Counters {
    // 지금 열려 있는 연결 수.
    conns: AtomicUsize,
    // 받아서 반대쪽으로 넘긴 횟수. 통계 스레드가 읽고 0으로 되돌린다.
    forwards: AtomicU64,
    // `-pair`별로, 이 스레드가 그 `-pair`의 연결을 돌리는 데 쓴 시간(나노초). `-stats`를 켰을 때만 잰다.
    pair_nanos: Box<[AtomicU64]>,
}

impl Counters {
    fn new(pairs: usize) -> Counters {
        Counters {
            conns: AtomicUsize::new(0),
            forwards: AtomicU64::new(0),
            pair_nanos: (0..pairs).map(|_| AtomicU64::new(0)).collect(),
        }
    }
}

// 한 방향(받는 소켓 → 보내는 소켓)의 상태.
#[derive(Default)]
struct Direction {
    // 보내는 중인 버퍼.
    sending: Option<Buf>,
    // 보내는 중에 받아 쥐고 있는 버퍼. 받은 순서대로다. 버퍼를 쥐면 그 방향의 받기를 취소한다. 취소하기 전에
    // 이미 받아 둔 완료(한 바퀴에 다 전하지 못해 밀린 것)도 여기에 차례로 쌓인다.
    waiting: VecDeque<Buf>,
    // 받기가 걸려 있다.
    receiving: bool,
    // 걸린 받기에 취소를 넣었다. 그 받기가 끝나면 내린다.
    canceling: bool,
    // 받는 쪽이 보내기를 끝냈다(EOF).
    eof: bool,
    // 보내는 쪽에 쓰기 닫기를 넣었다. 이 방향은 끝났다.
    done: bool,
}

struct Conn {
    // 이 연결이 들어온 리슨 소켓(`-pair`)의 번호.
    pair: usize,
    socks: [Sock; 2],
    dirs: [Direction; 2],
    // 대상 주소. 연결이 맺어지지 못했을 때 알리는 데 쓴다.
    target: SocketAddr,
    established: bool,
    // 닫는 중이다. 걸린 요청의 완료가 다 오면 자리를 비운다.
    closing: bool,
    // 마지막 완료가 아직 오지 않은 요청 수.
    inflight: usize,
    // 지금 도는 핸들러 호출에서 바이트가 오갔는지.
    moved: bool,
    last_activity: Instant,
    // 다 맺어질 때까지는 연결 제한 시간이고, 그 뒤에는 유휴 제한 시간이다.
    timer: Option<TimerId>,
}

struct Slot {
    generation: u32,
    conn: Option<Conn>,
}

// 스레드 하나의 프록시. 연결은 받은 스레드에서 끝까지 처리된다.
struct Relay {
    // 리슨 소켓 번호별 대상 주소.
    targets: Arc<[SocketAddr]>,
    // 리슨 소켓 번호별로 이 스레드의 그룹.
    groups: Vec<Group>,
    counters: Arc<[Counters]>,
    slots: Vec<Slot>,
    // 비어 있는 자리.
    free: Vec<usize>,
    // 버퍼 부족으로 받기가 끝난 (자리, 세대, 쪽).
    starved: Vec<(usize, u32, usize)>,
    connect_timeout: Duration,
    idle_timeout: Option<Duration>,
    stats: bool,
}

// 자리와 세대가 가리키는 살아 있는 연결.
fn find(slots: &mut [Slot], slot: usize, generation: u32) -> Option<&mut Conn> {
    let entry = slots.get_mut(slot)?;
    if entry.generation != generation {
        return None;
    }
    entry.conn.as_mut()
}

impl Relay {
    // 받은 클라이언트의 대상에 연결을 건다. 맺어지면 두 방향을 돌리기 시작한다.
    fn open(&mut self, cx: &mut Context<'_, ()>, listener: usize, client: Sock) {
        let slot = self.free.pop().unwrap_or_else(|| {
            assert!(self.slots.len() < 1 << SLOT_BITS, "too many connections");
            self.slots.push(Slot {
                generation: 0,
                conn: None,
            });
            self.slots.len() - 1
        });
        let generation = self.slots[slot].generation;
        let target = self.targets[listener];
        let group = self.groups[listener];
        // 받기는 대상과 맺어진 뒤에 건다. 그 전에 두 소켓을 그룹에 넣는다.
        cx.set_group(client, group)
            .expect("a new socket moves before any receive");
        let backend = cx.connect(target, token(slot, generation, CONNECT, BACKEND));
        // 그 자리에서 실패한 연결은 죽은 번호라 `NotFound`이고, 그 실패는 `Done(Err)`로 따로 온다.
        let _ = cx.set_group(backend, group);
        let timer = cx.set_timer_after(self.connect_timeout, slot);
        self.slots[slot].conn = Some(Conn {
            pair: listener,
            socks: [client, backend],
            dirs: Default::default(),
            target,
            established: false,
            closing: false,
            inflight: 1,
            moved: false,
            last_activity: Instant::now(),
            timer: Some(timer),
        });
        self.counters[cx.thread()].conns.fetch_add(1, Relaxed);
    }

    // `s`쪽 소켓에 받기를 건다.
    fn recv(cx: &mut Context<'_, ()>, conn: &mut Conn, slot: usize, generation: u32, s: usize) {
        conn.dirs[s].receiving = true;
        conn.inflight += 1;
        cx.recv(conn.socks[s], token(slot, generation, RECV, s));
    }

    // `s`쪽 방향의 버퍼를 반대쪽 소켓에 보낸다.
    fn send(
        cx: &mut Context<'_, ()>,
        conn: &mut Conn,
        slot: usize,
        generation: u32,
        s: usize,
        buf: Buf,
    ) {
        conn.inflight += 1;
        cx.send(conn.socks[1 - s], &buf, token(slot, generation, SEND, s));
        conn.dirs[s].sending = Some(buf);
    }

    // `s`쪽 방향에 보낼 것이 없고 받는 쪽이 끝났으면 보내는 쪽의 쓰기를 닫는다.
    fn finish(cx: &mut Context<'_, ()>, conn: &mut Conn, slot: usize, generation: u32, s: usize) {
        let dir = &mut conn.dirs[s];
        if dir.eof && !dir.done && dir.sending.is_none() && dir.waiting.is_empty() {
            dir.done = true;
            conn.inflight += 1;
            cx.shutdown_write(conn.socks[1 - s], token(slot, generation, OTHER, s));
        }
    }

    // 연결을 닫기 시작한다. 두 소켓을 닫고 쥔 버퍼를 돌려준다. 보내는 중인 버퍼는 그 완료가 오면 돌려준다.
    fn close(&mut self, cx: &mut Context<'_, ()>, slot: usize, generation: u32) {
        let Some(conn) = find(&mut self.slots, slot, generation) else {
            return;
        };
        if conn.closing {
            return;
        }
        conn.closing = true;
        for (s, sock) in conn.socks.into_iter().enumerate() {
            conn.inflight += 1;
            cx.close(sock, token(slot, generation, OTHER, s));
            for buf in conn.dirs[s].waiting.drain(..) {
                cx.release(buf);
            }
        }
        if let Some(timer) = conn.timer.take() {
            cx.cancel_timer(timer);
        }
        self.counters[cx.thread()].conns.fetch_sub(1, Relaxed);
    }

    // 요청 하나가 끝났다. 닫는 중인 연결의 마지막 요청이면 자리를 비운다.
    fn settle(&mut self, slot: usize) {
        let entry = &mut self.slots[slot];
        let conn = entry.conn.as_mut().expect("live connection");
        conn.inflight -= 1;
        if conn.closing && conn.inflight == 0 {
            entry.conn = None;
            entry.generation = (entry.generation + 1) & ((1 << GENERATION_BITS) - 1);
            self.free.push(slot);
        }
    }

    // 연결의 요청 하나의 완료.
    fn on_completed(
        &mut self,
        cx: &mut Context<'_, ()>,
        (slot, generation, kind, s): (usize, u32, u64, usize),
        completion: Completion,
    ) {
        let thread = cx.thread();
        let Some(conn) = find(&mut self.slots, slot, generation) else {
            // 연결 자리가 비었다면 이 완료의 버퍼만 돌려준다(올 일은 없다).
            if let Completion::Recv(Ok(Some(buf)), _) = completion {
                cx.release(buf);
            }
            return;
        };
        let last = match &completion {
            Completion::Recv(_, more) => !more,
            _ => true,
        };
        let mut abort = false;
        match (kind, completion) {
            (CONNECT, Completion::Done(result)) => match result {
                _ if conn.closing => {}
                Ok(()) => {
                    conn.established = true;
                    if let Some(timer) = conn.timer {
                        match self.idle_timeout {
                            Some(idle) => {
                                conn.last_activity = Instant::now();
                                cx.reset_timer(timer, conn.last_activity + idle);
                            }
                            None => {
                                cx.cancel_timer(timer);
                                conn.timer = None;
                            }
                        }
                    }
                    Relay::recv(cx, conn, slot, generation, CLIENT);
                    Relay::recv(cx, conn, slot, generation, BACKEND);
                }
                Err(e) => {
                    eprintln!("connect {}: {e}", conn.target);
                    abort = true;
                }
            },
            (RECV, Completion::Recv(result, more)) => {
                if !more {
                    conn.dirs[s].receiving = false;
                    conn.dirs[s].canceling = false;
                }
                match result {
                    Ok(Some(buf)) if conn.closing => cx.release(buf),
                    Ok(Some(buf)) => {
                        conn.moved = true;
                        self.counters[thread].forwards.fetch_add(1, Relaxed);
                        if conn.dirs[s].sending.is_none() {
                            Relay::send(cx, conn, slot, generation, s, buf);
                        } else {
                            // 보내는 중이다. 이 버퍼를 쥐고 받기를 멈춘다. 이미 멈추게 했으면 쌓기만 한다.
                            let dir = &mut conn.dirs[s];
                            dir.waiting.push_back(buf);
                            if more && !dir.canceling {
                                dir.canceling = true;
                                conn.inflight += 1;
                                cx.cancel_recv(conn.socks[s], token(slot, generation, OTHER, s));
                            }
                        }
                    }
                    Ok(None) => {
                        conn.dirs[s].eof = true;
                        Relay::finish(cx, conn, slot, generation, s);
                    }
                    Err(e) if conn.closing || e.kind() == ErrorKind::NotFound => {}
                    Err(e) if is_no_buffers(&e) => self.starved.push((slot, generation, s)),
                    // 쥔 버퍼 때문에 우리가 취소한 받기다. 그새 쥔 버퍼를 다 보냈으면 여기서 다시 걸고, 아니면
                    // 쥔 버퍼를 다 보낸 `Sent`가 다시 건다.
                    Err(e) if is_canceled(&e) => {
                        let dir = &conn.dirs[s];
                        if dir.waiting.is_empty() && dir.sending.is_none() && !dir.eof {
                            Relay::recv(cx, conn, slot, generation, s);
                        }
                    }
                    Err(_) => abort = true,
                }
            }
            (SEND, Completion::Sent(result)) => {
                let mut buf = conn.dirs[s].sending.take().expect("a send was pending");
                match result {
                    _ if conn.closing => cx.release(buf),
                    Ok(n) => {
                        conn.moved = true;
                        buf.advance(n);
                        if !buf.is_empty() {
                            Relay::send(cx, conn, slot, generation, s, buf);
                        } else {
                            cx.release(buf);
                            if let Some(next) = conn.dirs[s].waiting.pop_front() {
                                Relay::send(cx, conn, slot, generation, s, next);
                            }
                            // 쥔 버퍼가 다 나갔으면(하나는 보내는 중일 수 있다) 멈췄던 받기를 다시 건다.
                            let dir = &conn.dirs[s];
                            if dir.waiting.is_empty() && !dir.receiving && !dir.eof {
                                Relay::recv(cx, conn, slot, generation, s);
                            }
                            Relay::finish(cx, conn, slot, generation, s);
                        }
                    }
                    Err(_) => {
                        cx.release(buf);
                        abort = true;
                    }
                }
            }
            (OTHER, Completion::Done(result)) => {
                // 쓰기 닫기가 실패했으면 연결을 끝낸다. 받기 취소와 닫기의 결과는 볼 것이 없다.
                if result.is_err() && !conn.closing && conn.dirs[s].done {
                    abort = true;
                }
            }
            (_, completion) => unreachable!("unexpected completion {completion:?}"),
        }
        if last {
            self.settle(slot);
        }
        let Some(conn) = find(&mut self.slots, slot, generation) else {
            return;
        };
        if abort || (conn.dirs[CLIENT].done && conn.dirs[BACKEND].done && conn.inflight == 0) {
            return self.close(cx, slot, generation);
        }
        if std::mem::take(&mut conn.moved) && self.idle_timeout.is_some() {
            conn.last_activity = Instant::now();
        }
    }
}

// 버퍼 부족(`ENOBUFS`, Windows에서는 `WSAENOBUFS`)으로 끝난 받기인가.
fn is_no_buffers(error: &io::Error) -> bool {
    #[cfg(unix)]
    let code = libc::ENOBUFS;
    #[cfg(windows)]
    let code = 10055;
    error.raw_os_error() == Some(code)
}

// 우리가 `cancel_recv`로 취소한 받기인가(`ECANCELED`, Windows에서는 `ERROR_OPERATION_ABORTED`).
fn is_canceled(error: &io::Error) -> bool {
    #[cfg(unix)]
    let code = libc::ECANCELED;
    #[cfg(windows)]
    let code = 995;
    error.raw_os_error() == Some(code)
}

impl Handler for Relay {
    type Message = ();

    fn accepted(&mut self, cx: &mut Context<'_, ()>, listener: usize, sock: Sock) {
        self.open(cx, listener, sock);
    }

    fn accept_error(&mut self, _cx: &mut Context<'_, ()>, listener: usize, error: io::Error) {
        eprintln!("accept on listener {listener}: {error}");
    }

    fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
        let parts = split(token);
        // `-stats`를 켰으면 걸린 시간을 그 연결의 `-pair`에 더한다.
        let pair = match self.stats {
            true => find(&mut self.slots, parts.0, parts.1).map(|conn| conn.pair),
            false => None,
        };
        let started = pair.map(|_| Instant::now());
        self.on_completed(cx, parts, completion);
        if let (Some(pair), Some(started)) = (pair, started) {
            let nanos = started.elapsed().as_nanos() as u64;
            self.counters[cx.thread()].pair_nanos[pair].fetch_add(nanos, Relaxed);
        }
    }

    // 버퍼 부족으로 멈춘 받기를 버퍼가 있으면 다시 건다. 없으면 다음 바퀴(버퍼가 돌아온 뒤)에 다시 본다.
    fn after_completions(&mut self, cx: &mut Context<'_, ()>) {
        while cx.free_buffers() > 0 {
            let Some((slot, generation, s)) = self.starved.pop() else {
                return;
            };
            let Some(conn) = find(&mut self.slots, slot, generation) else {
                continue;
            };
            let dir = &conn.dirs[s];
            if !conn.closing && !dir.receiving && !dir.eof && dir.waiting.is_empty() {
                Relay::recv(cx, conn, slot, generation, s);
            }
        }
    }

    // 연결의 타이머가 울렸다. `slot`은 타이머를 걸 때 실은 연결 자리다.
    fn timer(&mut self, cx: &mut Context<'_, ()>, timer: TimerId, slot: usize) {
        let Some(entry) = self.slots.get(slot) else {
            return;
        };
        let generation = entry.generation;
        let (connect_timeout, idle_timeout) = (self.connect_timeout, self.idle_timeout);
        let Some(conn) = find(&mut self.slots, slot, generation) else {
            return;
        };
        // 그 자리의 연결이 이 타이머를 건 연결인지 번호로 확인한다.
        if conn.timer != Some(timer) {
            return;
        }
        conn.timer = None;
        if !conn.established {
            eprintln!(
                "connect {}: timed out after {connect_timeout:?}",
                conn.target
            );
            return self.close(cx, slot, generation);
        }
        // 유휴 제한 시간. 타이머를 건 뒤에 바이트가 오갔으면 마지막 활동에서 다시 잰 기한으로 새로 건다.
        if let Some(idle) = idle_timeout {
            let deadline = conn.last_activity + idle;
            if deadline > Instant::now() {
                conn.timer = Some(cx.set_timer(deadline, slot));
                return;
            }
        }
        self.close(cx, slot, generation);
    }
}

// 1초마다 스레드 수, 스레드별 연결 수, 그 1초 동안의 전달 횟수와 `-pair`별로 쓴 시간을 찍는다
// (`redis_relay`와 같은 줄이다). 핸들러가 자기 호출을 직접 잰 값이다.
fn stats(counters: &[Counters]) -> ! {
    let pairs = counters[0].pair_nanos.len();
    loop {
        std::thread::sleep(Duration::from_secs(1));
        let conns: Vec<String> = counters
            .iter()
            .map(|c| c.conns.load(Relaxed).to_string())
            .collect();
        let forwards: u64 = counters.iter().map(|c| c.forwards.swap(0, Relaxed)).sum();
        let spent: Vec<u64> = (0..pairs)
            .map(|pair| {
                counters
                    .iter()
                    .map(|c| c.pair_nanos[pair].swap(0, Relaxed))
                    .sum()
            })
            .collect();
        let total = spent.iter().sum::<u64>().max(1) as f64;
        let millis: Vec<String> = spent
            .iter()
            .map(|&nanos| format!("{:.1}", nanos as f64 / 1e6))
            .collect();
        let percent: Vec<String> = spent
            .iter()
            .map(|&nanos| format!("{:.1}", nanos as f64 * 100.0 / total))
            .collect();
        eprintln!(
            "stats threads={} conns={} forwards={} handler_ms={} handler_pct={}",
            counters.len(),
            conns.join(","),
            forwards,
            millis.join(","),
            percent.join(",")
        );
    }
}

struct Args {
    // (듣는 주소, 대상 주소, 몫)
    pairs: Vec<(String, String, u32)>,
    threads: usize,
    connect_timeout: Duration,
    idle_timeout: Option<Duration>,
    stats: bool,
    placement: Placement,
    balance: Balance,
}

fn usage() -> ! {
    eprintln!(
        "usage: completion_relay -pair LISTEN=TARGET[@SHARE] [-pair ...] -threads N \
         [-connect-timeout-ms MS] [-idle-timeout-s S] [-stats] \
         [-cpus LIST | -auto fill|interleave] [-balance fewest]\n\
         SHARE: share of the pair's group on every thread, 1..={MAX_SHARE} (default {DEFAULT_SHARE})\n\
         -stats: every second, per -pair in the order given, handler_ms = time the handler spent on \
         that pair's connections summed over all threads, handler_pct = its part of the total\n\
         -cpus: comma-separated CPU numbers (e.g. 0,1,2,3); thread i is pinned to the i-th CPU\n\
         -auto: pin threads on CPUs chosen from the machine topology, NUMA nodes filled one by one \
         (fill) or taken in turn (interleave)\n\
         -balance fewest: hand each accepted connection to the thread with the fewest sockets \
         (default: threads in turn)"
    );
    std::process::exit(2)
}

// `-pair`의 값 `LISTEN=TARGET[@SHARE]`를 (듣는 주소, 대상 주소, 몫)으로 읽는다. 몫은 라이브러리가 받는
// 범위여야 하고, 주지 않으면 기본 그룹의 처음 몫과 같다. 맞지 않으면 `None`이다.
fn pair_arg(value: &str) -> Option<(String, String, u32)> {
    let (pair, share) = match value.rsplit_once('@') {
        Some((pair, share)) => (pair, share.parse().ok()),
        None => (value, Some(DEFAULT_SHARE)),
    };
    match (pair.split_once('='), share) {
        (Some((listen, target)), Some(share))
            if !listen.is_empty() && !target.is_empty() && (1..=MAX_SHARE).contains(&share) =>
        {
            Some((listen.to_string(), target.to_string(), share))
        }
        _ => None,
    }
}

fn parse() -> Args {
    fn number(value: Option<String>) -> u64 {
        value
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(|| usage())
    }
    fn cpu_list(value: Option<String>) -> Vec<usize> {
        value
            .and_then(|s| s.split(',').map(|n| n.parse().ok()).collect())
            .unwrap_or_else(|| usage())
    }
    fn numa(value: Option<String>) -> Numa {
        match value.as_deref() {
            Some("fill") => Numa::Fill,
            Some("interleave") => Numa::Interleave,
            _ => usage(),
        }
    }
    let mut pairs = Vec::new();
    let mut threads = None;
    let mut connect_timeout_ms = 5000;
    let mut idle_timeout_s = 0;
    let mut stats = false;
    let mut placement = Placement::Unpinned;
    let mut balance = Balance::RoundRobin;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-pair" => {
                let value = args.next().unwrap_or_else(|| usage());
                pairs.push(pair_arg(&value).unwrap_or_else(|| usage()));
            }
            "-threads" => threads = args.next().and_then(|s| s.parse().ok()).filter(|&n| n >= 1),
            "-connect-timeout-ms" => connect_timeout_ms = number(args.next()),
            "-idle-timeout-s" => idle_timeout_s = number(args.next()),
            "-stats" => stats = true,
            "-cpus" | "-auto" if placement != Placement::Unpinned => usage(),
            "-cpus" => placement = Placement::Cpus(cpu_list(args.next())),
            "-auto" => placement = Placement::Auto(numa(args.next())),
            "-balance" => match args.next().as_deref() {
                Some("fewest") => balance = Balance::FewestSources,
                _ => usage(),
            },
            _ => usage(),
        }
    }
    match threads {
        Some(threads) if !pairs.is_empty() && connect_timeout_ms >= 1 => Args {
            pairs,
            threads,
            connect_timeout: Duration::from_millis(connect_timeout_ms),
            idle_timeout: (idle_timeout_s > 0).then(|| Duration::from_secs(idle_timeout_s)),
            stats,
            placement,
            balance,
        },
        _ => usage(),
    }
}

// 주소를 한 번 해석해 첫 주소를 쓴다.
fn resolve(addr: &str) -> io::Result<SocketAddr> {
    addr.to_socket_addrs()?
        .next()
        .ok_or_else(|| io::Error::new(ErrorKind::NotFound, "no address"))
}

// 스레드마다 실제로 고정된 CPU를 쉼표로 잇는다. 고정되지 않은 스레드는 `-`, 하나도 없으면 `none`.
fn pinned(cpus: &[Option<usize>]) -> String {
    if cpus.iter().all(Option::is_none) {
        return "none".to_string();
    }
    cpus.iter()
        .map(|cpu| cpu.map_or("-".to_string(), |cpu| cpu.to_string()))
        .collect::<Vec<_>>()
        .join(",")
}

// 스레드 하나의 프록시를 만든다. 대상(`-pair`)마다 몫이 `shares`인 그룹을 이 스레드에 만든다.
fn relay(
    cx: &mut Context<'_, ()>,
    targets: &Arc<[SocketAddr]>,
    shares: &[u32],
    counters: &Arc<[Counters]>,
    connect_timeout: Duration,
    idle_timeout: Option<Duration>,
    stats: bool,
) -> Relay {
    Relay {
        targets: Arc::clone(targets),
        // 몫은 인자를 읽을 때 범위를 확인했다.
        groups: shares
            .iter()
            .map(|&share| cx.create_group(share).expect("share in range"))
            .collect(),
        counters: Arc::clone(counters),
        slots: Vec::new(),
        free: Vec::new(),
        starved: Vec::new(),
        connect_timeout,
        idle_timeout,
        stats,
    }
}

fn main() -> io::Result<()> {
    let args = parse();
    let mut builder = Builder::new()
        .threads(args.threads)
        .placement(args.placement.clone())
        .balance(args.balance);
    let mut targets = Vec::with_capacity(args.pairs.len());
    let mut shares = Vec::with_capacity(args.pairs.len());
    for (listen, target, share) in &args.pairs {
        builder = builder.listen(resolve(listen)?);
        targets.push(resolve(target)?);
        shares.push(*share);
    }
    let targets: Arc<[SocketAddr]> = targets.into();
    let counters: Arc<[Counters]> = (0..args.threads)
        .map(|_| Counters::new(targets.len()))
        .collect();
    let runtime = {
        let (targets, counters) = (Arc::clone(&targets), Arc::clone(&counters));
        let shares = shares.clone();
        let (connect_timeout, idle_timeout, stats) =
            (args.connect_timeout, args.idle_timeout, args.stats);
        builder.start_completion(move |cx| {
            relay(
                cx,
                &targets,
                &shares,
                &counters,
                connect_timeout,
                idle_timeout,
                stats,
            )
        })?
    };
    let pairs = targets.iter().zip(&shares);
    for (addr, (target, share)) in runtime.local_addrs().iter().zip(pairs) {
        eprintln!(
            "completion_relay threads={} listen={addr} target={target} share={share} \
             connect_timeout={:?} idle_timeout={:?} io={:?} cpus={} balance={:?}",
            args.threads,
            args.connect_timeout,
            args.idle_timeout,
            runtime.io(),
            pinned(runtime.cpus()),
            args.balance,
        );
    }
    if args.stats {
        std::thread::spawn(move || stats(&counters));
    }
    runtime.join()
}

// 실제 Redis 없이, 테스트 안에서 띄운 가짜 대상(TCP 서버)을 두고 이 프록시를 끝에서 끝까지 돌려 본다.
// `redis_relay`의 테스트와 같은 시나리오다.
#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;

    const TIMEOUT: Duration = Duration::from_secs(10);
    const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";
    const PONG: &[u8] = b"+PONG\r\n";
    const GET: &[u8] = b"*2\r\n$3\r\nGET\r\n$3\r\nbig\r\n";
    // 버퍼보다 큰 값. 여러 번에 나눠 옮긴다.
    const VALUE_LEN: usize = 1024 * 1024;

    fn start(target: SocketAddr) -> corgio::Runtime<()> {
        start_on(target, 2)
    }

    fn start_on(target: SocketAddr, threads: usize) -> corgio::Runtime<()> {
        start_pairs(&[(target, DEFAULT_SHARE)], threads)
    }

    // `-pair`마다 (대상, 몫)을 주어 띄운다. main이 만드는 것과 같고 `-stats`는 끈다.
    fn start_pairs(pairs: &[(SocketAddr, u32)], threads: usize) -> corgio::Runtime<()> {
        let targets: Arc<[SocketAddr]> = pairs.iter().map(|&(target, _)| target).collect();
        let shares: Vec<u32> = pairs.iter().map(|&(_, share)| share).collect();
        let counters: Arc<[Counters]> = (0..threads).map(|_| Counters::new(pairs.len())).collect();
        let mut builder = Builder::new().threads(threads);
        for _ in pairs {
            builder = builder.listen("127.0.0.1:0".parse().unwrap());
        }
        builder
            .start_completion(move |cx| {
                relay(cx, &targets, &shares, &counters, TIMEOUT, None, false)
            })
            .unwrap()
    }

    fn value() -> Vec<u8> {
        (0..VALUE_LEN).map(|i| (i % 251) as u8).collect()
    }

    #[derive(Debug, PartialEq)]
    enum Seen {
        Request(Vec<u8>),
        Closed(Vec<u8>),
    }

    fn backend(listener: TcpListener, seen: mpsc::Sender<Seen>) {
        let (mut conn, _) = listener.accept().unwrap();
        conn.set_read_timeout(Some(TIMEOUT)).unwrap();
        conn.set_write_timeout(Some(TIMEOUT)).unwrap();
        let mut request = vec![0; PING.len()];
        conn.read_exact(&mut request).unwrap();
        seen.send(Seen::Request(request)).unwrap();
        conn.write_all(PONG).unwrap();

        let mut request = vec![0; GET.len()];
        conn.read_exact(&mut request).unwrap();
        seen.send(Seen::Request(request)).unwrap();
        let value = value();
        conn.write_all(format!("${}\r\n", value.len()).as_bytes())
            .unwrap();
        conn.write_all(&value).unwrap();
        conn.write_all(b"\r\n").unwrap();

        let mut rest = Vec::new();
        conn.read_to_end(&mut rest).unwrap();
        seen.send(Seen::Closed(rest)).unwrap();
    }

    #[test]
    fn requests_and_replies_pass_through_and_a_client_close_reaches_the_backend() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let runtime = start(listener.local_addr().unwrap());
        let (seen, seen_by_backend) = mpsc::channel();
        thread::spawn(move || backend(listener, seen));
        let recv = || seen_by_backend.recv_timeout(TIMEOUT).unwrap();

        let mut client =
            std::net::TcpStream::connect_timeout(&runtime.local_addrs()[0], TIMEOUT).unwrap();
        client.set_read_timeout(Some(TIMEOUT)).unwrap();
        client.set_write_timeout(Some(TIMEOUT)).unwrap();

        client.write_all(PING).unwrap();
        assert_eq!(recv(), Seen::Request(PING.to_vec()));
        let mut reply = vec![0; PONG.len()];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(reply, PONG);

        client.write_all(GET).unwrap();
        assert_eq!(recv(), Seen::Request(GET.to_vec()));
        let value = value();
        let mut expected = format!("${}\r\n", value.len()).into_bytes();
        expected.extend_from_slice(&value);
        expected.extend_from_slice(b"\r\n");
        let mut reply = vec![0; expected.len()];
        client.read_exact(&mut reply).unwrap();
        assert!(reply == expected, "the large reply differs from the value");

        // 클라이언트가 닫으면 프록시는 대상 쪽의 보내기를 닫는다.
        drop(client);
        assert_eq!(recv(), Seen::Closed(Vec::new()));

        runtime.stop();
        runtime.join().unwrap();
    }

    // 받은 것을 그대로 돌려보내는 대상. 연결마다 스레드 하나다.
    fn echo_backend() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        thread::spawn(move || {
            for conn in listener.incoming() {
                let Ok(conn) = conn else { return };
                thread::spawn(move || {
                    let (mut reader, mut writer) = (&conn, &conn);
                    let _ = io::copy(&mut reader, &mut writer);
                    let _ = conn.shutdown(std::net::Shutdown::Write);
                });
            }
        });
        addr
    }

    // 연결 하나로 `len`바이트를 보내고 그대로 돌려받아, 바이트가 모두 맞는지 본다. 쓰기와 읽기는 같은 소켓을
    // 빌려 두 스레드에서 한다(`try_clone`으로 fd를 하나 더 쓰지 않는다).
    fn round_trip(stream: std::net::TcpStream, seed: usize, len: usize) -> Result<(), String> {
        let payload: Vec<u8> = (0..len).map(|i| ((i * 7 + seed) % 251) as u8).collect();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        let mut echoed = Vec::with_capacity(len);
        let (written, read) = thread::scope(|scope| {
            let writing = scope.spawn(|| (&stream).write_all(&payload));
            let read = (&stream).take(len as u64).read_to_end(&mut echoed);
            (writing.join().unwrap(), read)
        });
        written.map_err(|e| format!("write: {e}"))?;
        read.map_err(|e| format!("read {} of {len}: {e}", echoed.len()))?;
        match echoed == payload {
            true => Ok(()),
            false => Err(format!("got {} bytes that differ", echoed.len())),
        }
    }

    // 아래 시험에서 대상과 클라이언트를 맡는 자식 프로세스임을 알리는 환경 변수.
    const PEER: &str = "COMPLETION_RELAY_STRESS_PEER";
    // 그 시험의 연결 수와 연결마다 오가는 바이트 수.
    const STRESS_CONNS: usize = 100;
    const STRESS_LEN: usize = 8 * 1024 * 1024;

    // 스레드 하나가 바쁜 연결을 많이 맡으면 한 바퀴에 전할 완료가 256개를 넘는다(연결 하나가 한 바퀴에
    // 받기 둘과 보내기 둘, 완료 넷까지 낸다). 전하지 못한 완료는 다음 바퀴로 밀리고, 그사이 같은 소켓에서 또
    // 읽으므로 한 소켓의 받기 완료가 여럿 쌓인다. 쌓인 버퍼를 하나도 잃지 않고, 우리가 취소한 받기 때문에
    // 연결을 끊지도 않아야 한다.
    //
    // 대상(에코 서버)과 클라이언트는 자식 프로세스(`stress_peer`)가 맡는다. 한 프로세스에 모두 두면 연결 하나가
    // fd 넷을 써서 macOS의 기본 fd 한도(256)를 넘는다. 이렇게 나누면 이 프로세스(프록시)와 자식이 연결마다 fd를
    // 둘씩만 쓴다.
    #[test]
    fn many_busy_connections_on_one_thread_keep_every_byte() {
        use std::io::{BufRead, BufReader};
        use std::process::{Command, Stdio};

        let mut peer = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tests::stress_peer", "--ignored", "--nocapture"])
            .env(PEER, "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(peer.stdout.take().unwrap()).lines();
        // 자식이 알리는 `<머리> <값>` 줄의 값. libtest가 찍는 다른 줄은 건너뛴다.
        let mut value = |head: &str| loop {
            let line = lines.next().expect("the peer ended early").unwrap();
            if let Some(value) = line.strip_prefix(head) {
                return value.trim().to_string();
            }
        };
        let backend: SocketAddr = value("BACKEND").parse().unwrap();
        let runtime = start_on(backend, 1);
        let mut stdin = peer.stdin.take().unwrap();
        writeln!(stdin, "{}", runtime.local_addrs()[0]).unwrap();
        let result = value("RESULT");
        peer.wait().unwrap();
        assert_eq!(result, format!("0 of {STRESS_CONNS} failed"));
        runtime.stop();
        runtime.join().unwrap();
    }

    // 위 시험의 자식 프로세스. 에코 대상을 띄워 그 주소를 알리고, 받은 프록시 주소로 연결을 모두 맺은 뒤
    // 한꺼번에 오가게 해서 결과를 알린다. 시험 바이너리가 이 시험 하나만 골라 자식으로 띄울 때만 일한다.
    #[test]
    #[ignore = "the child process of many_busy_connections_on_one_thread_keep_every_byte"]
    fn stress_peer() {
        if std::env::var_os(PEER).is_none() {
            return;
        }
        println!("BACKEND {}", echo_backend());
        let mut line = String::new();
        io::stdin().read_line(&mut line).unwrap();
        let relay: SocketAddr = line.trim().parse().unwrap();
        // 연결을 모두 맺은 뒤에 함께 보내기 시작한다. 하나씩 맺으므로 macOS의 리슨 큐(128)를 넘지 않는다.
        let streams: Vec<_> = (0..STRESS_CONNS)
            .map(|_| std::net::TcpStream::connect_timeout(&relay, TIMEOUT).unwrap())
            .collect();
        let clients: Vec<_> = streams
            .into_iter()
            .enumerate()
            .map(|(seed, stream)| thread::spawn(move || round_trip(stream, seed, STRESS_LEN)))
            .collect();
        let failures: Vec<String> = clients
            .into_iter()
            .filter_map(|client| client.join().unwrap().err())
            .collect();
        for failure in failures.iter().take(5) {
            println!("FAILURE {failure}");
        }
        println!("RESULT {} of {STRESS_CONNS} failed", failures.len());
    }

    // 대상이 한동안 읽지 않으면 대상 쪽 보내기가 막힌다. 그동안 클라이언트에서 받은 버퍼는 쥐고 그 방향의
    // 받기를 취소한다. 취소된 받기는 오류가 아니므로, 대상이 읽기 시작하면 받기를 다시 걸어 모든 바이트를
    // 순서대로 넘기고 연결을 끊지 않는다.
    #[test]
    fn a_canceled_receive_resumes_and_keeps_every_byte() {
        const LEN: usize = 8 * 1024 * 1024;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let runtime = start(listener.local_addr().unwrap());
        let payload: Vec<u8> = (0..LEN).map(|i| (i % 253) as u8).collect();
        let expected = payload.clone();
        let backend = thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            conn.set_read_timeout(Some(TIMEOUT)).unwrap();
            // 읽지 않는 동안 프록시의 보내기가 막힌다.
            thread::sleep(Duration::from_millis(300));
            let mut got = vec![0; LEN];
            conn.read_exact(&mut got).unwrap();
            conn.write_all(b"done").unwrap();
            got == expected
        });

        let mut client =
            std::net::TcpStream::connect_timeout(&runtime.local_addrs()[0], TIMEOUT).unwrap();
        client.set_read_timeout(Some(TIMEOUT)).unwrap();
        client.set_write_timeout(Some(TIMEOUT)).unwrap();
        client.write_all(&payload).unwrap();
        assert!(backend.join().unwrap(), "the backend got different bytes");
        // 연결은 살아 있어 대상의 답이 클라이언트에 닿는다.
        let mut reply = [0; 4];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"done");

        runtime.stop();
        runtime.join().unwrap();
    }

    // `-pair` 값의 `@SHARE`는 `redis_relay`와 같은 뜻이다: 없으면 `DEFAULT_SHARE`, 1~`MAX_SHARE`만 받는다.
    #[test]
    fn a_pair_takes_an_optional_share_in_range() {
        let pair = |listen: &str, target: &str, share| {
            Some((listen.to_string(), target.to_string(), share))
        };
        assert_eq!(pair_arg("a:1=b:2"), pair("a:1", "b:2", DEFAULT_SHARE));
        assert_eq!(pair_arg("a:1=b:2@300"), pair("a:1", "b:2", 300));
        assert_eq!(
            pair_arg(&format!("a:1=b:2@{MAX_SHARE}")),
            pair("a:1", "b:2", MAX_SHARE)
        );
        for refused in [
            "a:1=b:2@0",
            &format!("a:1=b:2@{}", MAX_SHARE + 1),
            "a:1=b:2@x",
            "a:1=b:2@",
            "a:1=",
            "=b:2@100",
            "a:1",
        ] {
            assert_eq!(pair_arg(refused), None, "{refused}");
        }
    }

    // 첫 바이트로 `tag`를 보내고 그 뒤로는 받은 것을 그대로 돌려보내는 대상. 연결마다 스레드 하나다.
    fn tagged_backend(tag: u8) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        thread::spawn(move || {
            for conn in listener.incoming() {
                let Ok(conn) = conn else { return };
                thread::spawn(move || {
                    let (mut reader, mut writer) = (&conn, &conn);
                    let _ = writer.write_all(&[tag]);
                    let _ = io::copy(&mut reader, &mut writer);
                    let _ = conn.shutdown(std::net::Shutdown::Write);
                });
            }
        });
        addr
    }

    // `-pair` 둘을 몫을 달리해 한 스레드에 두고, 두 대상의 연결이 함께 바이트를 옮긴다. 두 그룹에 받기가
    // 걸려 몫을 나누는 길로 돌아도 연결은 저마다 제 `-pair`의 대상에 닿고 바이트를 하나도 잃지 않는다.
    // 연결은 `-pair`마다 하나다. 이 프로세스는 연결 하나에 fd 넷을 쓰고, 함께 도는 위 시험이 macOS의 기본 fd
    // 한도(256) 가까이 쓴다.
    #[test]
    fn two_pairs_with_shares_reach_their_own_targets_and_keep_every_byte() {
        const LEN: usize = 8 * 1024 * 1024;
        let pairs = [(tagged_backend(b'a'), 100), (tagged_backend(b'b'), 300)];
        let runtime = start_pairs(&pairs, 1);
        let clients: Vec<_> = runtime
            .local_addrs()
            .iter()
            .enumerate()
            .map(|(at, &addr)| {
                thread::spawn(move || {
                    let stream = std::net::TcpStream::connect_timeout(&addr, TIMEOUT).unwrap();
                    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
                    let mut tag = [0];
                    (&stream).read_exact(&mut tag).unwrap();
                    assert_eq!(tag[0], b"ab"[at], "pair {at} reached another target");
                    round_trip(stream, at, LEN)
                })
            })
            .collect();
        for client in clients {
            client.join().unwrap().unwrap();
        }
        runtime.stop();
        runtime.join().unwrap();
    }
}
