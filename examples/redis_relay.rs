//! Redis 바이트 전달 프록시. 프로토콜은 해석하지 않고, 클라이언트와 대상 서버 사이에서 바이트만 양쪽으로
//! 옮긴다. TLS는 `corgio::tls`를 쓴다.
//!
//! ```sh
//! redis_relay -pair LISTEN=TARGET[@SHARE] [-pair ...] -threads N [-connect-timeout-ms MS] [-idle-timeout-s S] [-stats]
//!             [-tls-cert FILE -tls-key FILE] [-backend-tls -backend-ca FILE [-backend-name NAME]]
//!             [-cpus LIST | -auto fill|interleave] [-balance fewest] [-io auto|uring|poll]
//!             [-buffer-size BYTES] [-buffer-memory BYTES]
//! ```
//!
//! `-buffer-size`와 `-buffer-memory`는 `corgio::Builder`의 같은 이름 설정이다(버퍼 하나의 크기, 스레드마다 쓰는
//! 버퍼 메모리). 주지 않으면 런타임의 기본값이다.
//!
//! `-io`는 런타임의 길(`corgio::Io`)이다. 기본값 `auto`는 `uring` 기능으로 빌드했고 Linux에서 io_uring을 쓸 수
//! 있으면 io_uring 길, 아니면 poll 길이다. `uring`은 io_uring 길을 강제하고 쓸 수 없으면 시작하지 않는다. 고른
//! 길은 시작 줄의 `io=`에 찍힌다. 같은 바이너리로 두 길을 잰다.
//!
//! `-pair` 하나(대상 하나)가 스레드마다 그룹 하나다. 연결의 두 소켓은 받기를 걸기 전에 그 연결이 들어온
//! `-pair`의 그룹에 넣는다. 그래서 한 스레드가 여러 대상의 연결을 맡으면, 받는 바이트가 `@SHARE`로 준
//! 몫(1~`MAX_SHARE`, 주지 않으면 `DEFAULT_SHARE`)에 비례해 나뉜다(`corgio::Context`의 「그룹과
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
//! TLS는 쪽마다 따로 켠다. `-tls-cert`와 `-tls-key`를 주면 클라이언트의 TLS를 여기서 받고, `-backend-tls`를
//! 주면 대상에 TLS로 붙는다. 켜지 않은 쪽은 평문 그대로다. TLS인 쪽의 소켓은 그 쪽의 `TlsStream`이 받기,
//! 보내기, 쓰기 닫기를 걸고(토큰은 그 쪽의 받기 토큰이다), 핸들러는 그 소켓에 받기를 걸지 않는다. 그 토큰으로
//! 온 완료는 종류(`Recv`/`Sent`/`Done`)대로 스트림에 넘긴다. 다른 점은 넷이다.
//! - TLS 쪽에서 받는 방향은 스트림이 알린 평문을 `alloc`한 버퍼에 읽어, 받은 버퍼처럼 반대쪽으로 넘긴다. 그
//!   방향에 쥔 버퍼가 있으면 읽기를 멈춘다. 버퍼가 없으면 버퍼 부족으로 멈춘 방향처럼 다룬다.
//! - TLS 쪽으로 보내는 방향은 버퍼의 바이트를 스트림에 쓰고, 다 받아 준 버퍼는 돌려준다. 스트림이 더 받지
//!   않으면(`WouldBlock`) 그 버퍼를 쥐고 그 방향의 받기를 멈추고, 그 스트림의 보내기가 끝나면 마저 쓴다.
//! - 양쪽 핸드셰이크가 끝나기 전에는 방향을 돌리지 않는다.
//! - 받는 쪽이 끝나면(EOF, TLS면 `close_notify`) 반대쪽이 TLS면 `close_write`로 `close_notify`와 FIN을 보낸다.
//!   그래서 양쪽 방향이 끝나 연결을 닫을 때는 TLS 쪽의 남은 암호문과 쓰기 닫기가 다 끝난 뒤에 닫는다. 오류로
//!   닫을 때는 바로 닫는다.
//!
//! 연결마다 타이머를 하나만 쓴다. 다 맺어질 때까지(대상과의 TCP 연결, 켜져 있다면 양쪽의 TLS 핸드셰이크)는
//! 연결 제한 시간(`-connect-timeout-ms`, 기본 5000)이고, 맺어진 뒤에는 유휴 제한 시간(`-idle-timeout-s`,
//! 기본 0 = 끔)이다. 유휴 제한 시간은 바이트가 오갈 때마다 마지막 활동 시각만 적어 두고, 타이머가 울렸을 때 그
//! 시각에서 다시 잰다.
//!
//! 연결을 닫을 때는 두 소켓을 닫고, 걸린 요청의 완료(취소)가 모두 올 때까지 연결 자리를 남겨 둔다. 보내는
//! 중이던 버퍼는 그 `Sent` 완료가 와야 돌려줄 수 있기 때문이다. TLS 스트림의 요청도 다 끝나면(`in_flight`가
//! 0) 스트림을 나눠 쥔 암호문 버퍼를 돌려준다.
//!
//! 토큰에는 연결 자리(24비트), 그 자리의 세대(21비트), 요청 종류(2비트), 쪽(1비트)을 싣는다. 닫힌 연결의
//! 자리를 새 연결이 다시 써도 세대가 달라 옛 완료가 새 연결로 가지 않는다.

use corgio::tls::rustls::pki_types::pem::PemObject;
use corgio::tls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use corgio::tls::rustls::{ClientConfig, RootCertStore, ServerConfig};
use corgio::tls::{Progress, StartError, TlsStream};
use corgio::{Balance, Builder, Group, Io, Numa, Placement, TimerId, DEFAULT_SHARE, MAX_SHARE};
use corgio::{Buf, Completion, Context, Handler, Sock};
use std::collections::VecDeque;
use std::io::{self, ErrorKind};
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

const CLIENT: usize = 0;
const BACKEND: usize = 1;
// 쪽의 이름. 오류를 알릴 때 쓴다.
const SIDES: [&str; 2] = ["client", "backend"];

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
    // `-pair`별로, 이 스레드의 그 그룹 받기 버퍼 지표(`Context::buffer_stats`)의 마지막 값: 쥔 수, 한도, 미뤄진
    // 받기 수. `-stats`를 켰을 때만 적는다.
    pair_buffers: Box<[[AtomicU64; 3]]>,
}

impl Counters {
    fn new(pairs: usize) -> Counters {
        Counters {
            conns: AtomicUsize::new(0),
            forwards: AtomicU64::new(0),
            pair_nanos: (0..pairs).map(|_| AtomicU64::new(0)).collect(),
            pair_buffers: (0..pairs).map(|_| Default::default()).collect(),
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
    // 쪽마다 TLS 스트림. 없으면 그 쪽은 평문이다. 스트림은 세션을 품고 있어 크므로 따로 둔다.
    tls: [Option<Box<TlsStream>>; 2],
    // 대상 주소. 연결이 맺어지지 못했을 때 알리는 데 쓴다.
    target: SocketAddr,
    // 대상과 TCP로 맺어졌다.
    connected: bool,
    // 다 맺어졌다(대상과의 TCP 연결, 켜져 있다면 양쪽의 TLS 핸드셰이크). 그 뒤에 방향을 돌린다.
    established: bool,
    // 오류가 났다. 핸들러 호출이 끝날 때 닫는다.
    broken: bool,
    // 닫는 중이다. 걸린 요청의 완료가 다 오면 자리를 비운다.
    closing: bool,
    // 마지막 완료가 아직 오지 않은 요청 수. TLS 스트림이 넣은 요청은 스트림이 센다(`in_flight`).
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

// 리슨 소켓 하나의 대상.
struct Target {
    addr: SocketAddr,
    // 이 대상의 그룹이 스레드마다 갖는 몫.
    share: u32,
    // 대상에 TLS로 붙을 때 쓰는 설정과, 대상의 인증서에서 확인할 이름. 없으면 평문으로 붙는다.
    tls: Option<(Arc<ClientConfig>, ServerName<'static>)>,
}

// 스레드 하나의 프록시. 연결은 받은 스레드에서 끝까지 처리된다.
struct Relay {
    // 리슨 소켓 번호별 대상.
    targets: Arc<[Target]>,
    // 클라이언트의 TLS를 받을 때 쓰는 설정. 없으면 클라이언트 쪽은 평문이다.
    client_tls: Option<Arc<ServerConfig>>,
    // 리슨 소켓 번호별로 이 스레드의 그룹.
    groups: Vec<Group>,
    counters: Arc<[Counters]>,
    slots: Vec<Slot>,
    // 비어 있는 자리.
    free: Vec<usize>,
    // 버퍼 부족으로 멈춘 (자리, 세대, 쪽): 받기가 끝난 평문 쪽, 또는 버퍼가 돌아오면 스트림을 `resume`할 연결.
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

// 자리와 세대가 가리키는, 닫는 중이 아닌 연결.
fn live(slots: &mut [Slot], slot: usize, generation: u32) -> Option<&mut Conn> {
    find(slots, slot, generation).filter(|conn| !conn.closing)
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
        let target = self.targets[listener].addr;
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
            tls: [None, None],
            target,
            connected: false,
            established: false,
            broken: false,
            closing: false,
            inflight: 1,
            moved: false,
            last_activity: Instant::now(),
            timer: Some(timer),
        });
        self.counters[cx.thread()].conns.fetch_add(1, Relaxed);
        // 클라이언트 쪽 TLS는 대상과 맺어지기를 기다리지 않고 핸드셰이크를 시작한다.
        if let Some(config) = &self.client_tls {
            let started = TlsStream::server(
                client,
                Arc::clone(config),
                &[],
                token(slot, generation, RECV, CLIENT),
            );
            self.begin(cx, slot, generation, CLIENT, started);
        }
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

    // `s`쪽 방향에 받은 버퍼(평문)를 넘긴다. 반대쪽이 평문이면 보내고, 보내는 중이면 쥔다. 반대쪽이 TLS면 쥔
    // 버퍼 뒤에 두고 스트림에 쓴다.
    fn forward(
        cx: &mut Context<'_, ()>,
        conn: &mut Conn,
        (slot, generation): (usize, u32),
        s: usize,
        buf: Buf,
        starved: &mut Vec<(usize, u32, usize)>,
    ) {
        if conn.tls[1 - s].is_some() {
            conn.dirs[s].waiting.push_back(buf);
            Relay::push(cx, conn, (slot, generation), s, starved);
        } else if conn.dirs[s].sending.is_none() {
            Relay::send(cx, conn, slot, generation, s, buf);
        } else {
            conn.dirs[s].waiting.push_back(buf);
        }
    }

    // `s`쪽 방향에 쥔 버퍼를 반대쪽 TLS 스트림에 차례로 쓰고, 다 받아 준 버퍼는 돌려준다. 스트림이 더 받지 않으면
    // 멈춘다. 그 스트림의 보내기가 끝나면(`on_sent`) 다시 부른다.
    fn push(
        cx: &mut Context<'_, ()>,
        conn: &mut Conn,
        (slot, generation): (usize, u32),
        s: usize,
        starved: &mut Vec<(usize, u32, usize)>,
    ) {
        let Some(tls) = conn.tls[1 - s].as_mut() else {
            return;
        };
        let buffers = cx.buffers();
        let waiting = &mut conn.dirs[s].waiting;
        while let Some(buf) = waiting.front_mut() {
            // 빌림은 쓰기가 끝나면 놓는다. 쥔 채 그 버퍼를 돌려주면 패닉한다(`Buffers`의 「빌림」).
            let written = tls.write(cx, &buffers.bytes(buf));
            match written {
                Ok(n) => {
                    conn.moved = true;
                    buf.advance(n);
                    if buf.is_empty() {
                        let buf = waiting.pop_front().expect("the front buffer");
                        cx.release(buf);
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if is_no_buffers(&e) => return starved.push((slot, generation, s)),
                Err(_) => return conn.broken = true,
            }
        }
    }

    // `s`쪽 방향에 보낼 것이 없고 받는 쪽이 끝났으면 보내는 쪽의 쓰기를 닫는다. 보내는 쪽이 TLS면 `close_write`로
    // `close_notify`를 넣고, 남은 암호문이 다 나간 뒤의 FIN은 스트림이 보낸다.
    fn finish(
        cx: &mut Context<'_, ()>,
        conn: &mut Conn,
        (slot, generation): (usize, u32),
        s: usize,
        starved: &mut Vec<(usize, u32, usize)>,
    ) {
        let dir = &mut conn.dirs[s];
        if dir.eof && !dir.done && dir.sending.is_none() && dir.waiting.is_empty() {
            dir.done = true;
            match conn.tls[1 - s].as_mut() {
                Some(tls) => match tls.close_write(cx) {
                    Ok(()) => {}
                    Err(e) if is_no_buffers(&e) => starved.push((slot, generation, s)),
                    Err(_) => conn.broken = true,
                },
                None => {
                    conn.inflight += 1;
                    cx.shutdown_write(conn.socks[1 - s], token(slot, generation, OTHER, s));
                }
            }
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

    // 요청 하나가 끝났다(`counted`면 연결이 센 요청이다). 닫는 중인 연결의 요청이 TLS 스트림의 것까지 다 끝났으면
    // 스트림이 쥔 암호문 버퍼를 돌려주고 자리를 비운다.
    fn settle(&mut self, cx: &mut Context<'_, ()>, slot: usize, counted: bool) {
        let entry = &mut self.slots[slot];
        let conn = entry.conn.as_mut().expect("live connection");
        if counted {
            conn.inflight -= 1;
        }
        let idle = conn.tls.iter().flatten().all(|tls| tls.in_flight() == 0);
        if conn.closing && conn.inflight == 0 && idle {
            let conn = entry.conn.take().expect("live connection");
            for tls in conn.tls.into_iter().flatten() {
                let (_sock, _session, held) = tls.into_parts();
                if let Some(buf) = held {
                    cx.release(buf);
                }
            }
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
        // TLS 쪽의 받기 토큰으로 온 완료는 그 쪽 스트림의 것이다. 그 요청은 스트림이 센다.
        if kind == RECV && conn.tls[s].is_some() {
            self.on_tls(cx, slot, generation, s, completion);
            self.settle(cx, slot, false);
            return self.check(cx, slot, generation);
        }
        let last = match &completion {
            Completion::Recv(_, more) => !more,
            _ => true,
        };
        let starved = &mut self.starved;
        // 대상과 TCP로 맺어졌다.
        let mut connected = false;
        // 이 완료 뒤에 TLS 스트림에서 평문을 읽을 방향.
        let mut pull = None;
        match (kind, completion) {
            (CONNECT, Completion::Done(result)) => match result {
                _ if conn.closing => {}
                Ok(()) => connected = true,
                Err(e) => {
                    eprintln!("connect {}: {e}", conn.target);
                    conn.broken = true;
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
                        Relay::forward(cx, conn, (slot, generation), s, buf, starved);
                        // 넘기지 못하고 쥐었다(보내는 중이거나 TLS 스트림이 더 받지 않는다). 받기를 멈춘다.
                        // 이미 멈추게 했으면 쌓기만 한다.
                        let dir = &mut conn.dirs[s];
                        if !dir.waiting.is_empty() && more && !dir.canceling {
                            dir.canceling = true;
                            conn.inflight += 1;
                            cx.cancel_recv(conn.socks[s], token(slot, generation, OTHER, s));
                        }
                    }
                    Ok(None) => {
                        conn.dirs[s].eof = true;
                        Relay::finish(cx, conn, (slot, generation), s, starved);
                    }
                    Err(e) if conn.closing || e.kind() == ErrorKind::NotFound => {}
                    Err(e) if is_no_buffers(&e) => starved.push((slot, generation, s)),
                    // 쥔 버퍼 때문에 우리가 취소한 받기다. 그새 쥔 버퍼를 다 보냈으면 여기서 다시 걸고, 아니면
                    // 쥔 버퍼를 다 보낸 `Sent`가 다시 건다.
                    Err(e) if is_canceled(&e) => {
                        let dir = &conn.dirs[s];
                        if dir.waiting.is_empty() && dir.sending.is_none() && !dir.eof {
                            Relay::recv(cx, conn, slot, generation, s);
                        }
                    }
                    Err(_) => conn.broken = true,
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
                            // 쥔 버퍼가 다 나갔으면(하나는 보내는 중일 수 있다) 멈췄던 받기를 다시 건다. 받는 쪽이
                            // TLS면 스트림에서 마저 읽는다.
                            let dir = &conn.dirs[s];
                            if dir.waiting.is_empty() && !dir.eof {
                                if conn.tls[s].is_some() {
                                    pull = Some(s);
                                } else if !dir.receiving {
                                    Relay::recv(cx, conn, slot, generation, s);
                                }
                            }
                            Relay::finish(cx, conn, (slot, generation), s, starved);
                        }
                    }
                    Err(_) => {
                        cx.release(buf);
                        conn.broken = true;
                    }
                }
            }
            (OTHER, Completion::Done(result)) => {
                // 쓰기 닫기가 실패했으면 연결을 끝낸다. 받기 취소와 닫기의 결과는 볼 것이 없다.
                if result.is_err() && !conn.closing && conn.dirs[s].done {
                    conn.broken = true;
                }
            }
            (_, completion) => unreachable!("unexpected completion {completion:?}"),
        }
        if last {
            self.settle(cx, slot, true);
        }
        if connected {
            self.connected(cx, slot, generation);
        }
        if let Some(s) = pull {
            self.pull(cx, slot, generation, s);
        }
        self.check(cx, slot, generation);
    }

    // 핸들러 호출 하나의 끝. 오류가 났거나, 두 방향이 다 끝나고 걸린 요청(TLS 스트림의 것까지)이 없으면 닫는다.
    // 바이트가 오갔으면 마지막 활동 시각을 적는다.
    fn check(&mut self, cx: &mut Context<'_, ()>, slot: usize, generation: u32) {
        let Some(conn) = live(&mut self.slots, slot, generation) else {
            return;
        };
        // 버퍼가 없어 `close_notify`(와 그 앞의 암호문)가 아직 세션에 남았으면 닫지 않는다. `flush`가 보내기를 다시
        // 해 보고, 버퍼가 없으면 버퍼가 돌아온 바퀴에 다시 보도록 `starved`에 넣는다. 보내기 오류로 끝난 스트림은
        // 더 보낼 것이 없으므로 기다리지 않는다.
        let mut short = false;
        let finished = conn.dirs[CLIENT].done
            && conn.dirs[BACKEND].done
            && conn.inflight == 0
            && conn.tls.iter().flatten().all(|tls| tls.in_flight() == 0)
            && conn
                .tls
                .iter_mut()
                .flatten()
                .all(|tls| match tls.flush(cx) {
                    Ok(()) => true,
                    Err(e) if is_no_buffers(&e) => {
                        short = true;
                        false
                    }
                    Err(e) => e.kind() != ErrorKind::WouldBlock,
                });
        if short {
            self.starved.push((slot, generation, CLIENT));
        }
        if conn.broken || finished {
            return self.close(cx, slot, generation);
        }
        if std::mem::take(&mut conn.moved) && self.idle_timeout.is_some() {
            conn.last_activity = Instant::now();
        }
    }

    // `s`쪽 TLS 스트림의 토큰으로 온 완료를 스트림에 넘긴다. 닫는 중이면 넘기기만 한다.
    fn on_tls(
        &mut self,
        cx: &mut Context<'_, ()>,
        slot: usize,
        generation: u32,
        s: usize,
        completion: Completion,
    ) {
        let Some(conn) = find(&mut self.slots, slot, generation) else {
            return;
        };
        let closing = conn.closing;
        let tls = conn.tls[s].as_mut().expect("a TLS side");
        match completion {
            Completion::Recv(result, _) => match tls.on_recv(cx, result) {
                _ if closing => {}
                Ok(progress) => self.progress(cx, slot, generation, s, progress),
                Err(e) => {
                    if !conn.established {
                        eprintln!("tls {} {}: {e}", SIDES[s], conn.target);
                    }
                    conn.broken = true;
                }
            },
            Completion::Sent(result) => {
                let progress = tls.on_sent(cx, result);
                if !closing {
                    self.progress(cx, slot, generation, s, progress);
                    // 이 스트림의 보내기가 끝나 자리가 났다. 이 쪽으로 보내는 방향을 마저 돌린다.
                    self.flow(cx, slot, generation, 1 - s);
                }
            }
            Completion::Done(result) => {
                if tls.on_done(cx, result).is_err() && !closing {
                    conn.broken = true;
                }
            }
        }
    }

    // 대상과 TCP로 맺어졌다. 대상에 TLS로 붙으면 대상 쪽 스트림을 만들어 시작하고, 아니면 다 맺어졌는지 본다.
    fn connected(&mut self, cx: &mut Context<'_, ()>, slot: usize, generation: u32) {
        let Some(conn) = live(&mut self.slots, slot, generation) else {
            return;
        };
        conn.connected = true;
        let backend = conn.socks[BACKEND];
        match self.targets[conn.pair].tls.clone() {
            Some((config, name)) => {
                let tls_token = token(slot, generation, RECV, BACKEND);
                let started = TlsStream::client(backend, config, name, &[], tls_token);
                self.begin(cx, slot, generation, BACKEND, started);
            }
            None => self.ready(cx, slot, generation),
        }
    }

    // `s`쪽 TLS 스트림을 붙이고 시작한다. 시작하지 못하면 연결을 닫는다. `StartError`가 돌려주는 소켓은 연결의
    // `socks[s]`와 같은 번호라 연결을 닫을 때 함께 닫힌다.
    fn begin(
        &mut self,
        cx: &mut Context<'_, ()>,
        slot: usize,
        generation: u32,
        s: usize,
        started: Result<TlsStream, StartError>,
    ) {
        let Some(conn) = live(&mut self.slots, slot, generation) else {
            return;
        };
        let progress = match started {
            Ok(tls) => conn.tls[s].insert(Box::new(tls)).start(cx),
            Err(e) => Err(e.into()),
        };
        match progress {
            Ok(progress) => self.progress(cx, slot, generation, s, progress),
            Err(e) => {
                eprintln!("tls {} {}: {e}", SIDES[s], conn.target);
                conn.broken = true;
            }
        }
    }

    // `s`쪽 TLS 스트림이 알린 진행 상태를 따른다.
    fn progress(
        &mut self,
        cx: &mut Context<'_, ()>,
        slot: usize,
        generation: u32,
        s: usize,
        progress: Progress,
    ) {
        if progress.needs_buffers {
            self.starved.push((slot, generation, s));
        }
        if progress.established_now {
            self.ready(cx, slot, generation);
        } else if progress.readable {
            self.pull(cx, slot, generation, s);
        }
    }

    // 대상과 TCP로 맺어졌고 양쪽 핸드셰이크가 끝났으면 다 맺어진 것이다. 타이머를 유휴 제한 시간으로 바꾸고 두
    // 방향을 돌리기 시작한다: 평문 쪽에는 받기를 걸고, TLS 쪽은 이미 세션에 든 평문부터 읽는다.
    fn ready(&mut self, cx: &mut Context<'_, ()>, slot: usize, generation: u32) {
        let idle_timeout = self.idle_timeout;
        let Some(conn) = live(&mut self.slots, slot, generation) else {
            return;
        };
        let handshaking = conn.tls.iter().flatten().any(|tls| tls.is_handshaking());
        if conn.established || !conn.connected || handshaking {
            return;
        }
        conn.established = true;
        if let Some(timer) = conn.timer {
            match idle_timeout {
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
        for s in [CLIENT, BACKEND] {
            if conn.tls[s].is_none() {
                Relay::recv(cx, conn, slot, generation, s);
            }
        }
        self.pull(cx, slot, generation, CLIENT);
        self.pull(cx, slot, generation, BACKEND);
    }

    // `s`쪽 TLS 스트림의 평문을 `alloc`한 버퍼에 읽어 반대쪽으로 넘긴다. 그 방향에 쥔 버퍼가 생기거나, 읽을 것이
    // 없거나(`resume` 뒤 받기가 걸림), 받는 쪽이 끝나면 멈춘다. 버퍼가 없으면 버퍼가 돌아온 뒤에 다시 한다.
    fn pull(&mut self, cx: &mut Context<'_, ()>, slot: usize, generation: u32, s: usize) {
        let thread = cx.thread();
        let buffers = cx.buffers();
        let Some(conn) = live(&mut self.slots, slot, generation) else {
            return;
        };
        if !conn.established {
            return;
        }
        while !conn.dirs[s].eof && conn.dirs[s].waiting.is_empty() && !conn.broken {
            let Some(tls) = conn.tls[s].as_mut() else {
                return;
            };
            let Some(mut buf) = cx.alloc() else {
                return self.starved.push((slot, generation, s));
            };
            let read = tls.read(&mut buffers.spare(&mut buf));
            match read {
                Ok(0) => {
                    cx.release(buf);
                    conn.dirs[s].eof = true;
                    Relay::finish(cx, conn, (slot, generation), s, &mut self.starved);
                }
                Ok(n) => {
                    buf.fill(n);
                    conn.moved = true;
                    self.counters[thread].forwards.fetch_add(1, Relaxed);
                    Relay::forward(cx, conn, (slot, generation), s, buf, &mut self.starved);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    cx.release(buf);
                    match tls.resume(cx) {
                        Ok(progress) => {
                            if progress.needs_buffers {
                                self.starved.push((slot, generation, s));
                            }
                            if !progress.readable {
                                return;
                            }
                        }
                        Err(_) => conn.broken = true,
                    }
                }
                Err(_) => {
                    cx.release(buf);
                    conn.broken = true;
                }
            }
        }
    }

    // `s`쪽 방향을 다시 돌린다: 반대쪽이 TLS면 쥔 버퍼를 마저 쓰고, 쥔 버퍼가 없으면 받는 쪽에서 더 받거나(평문은
    // 받기를 다시 건다) 끝났으면 쓰기를 닫는다.
    fn flow(&mut self, cx: &mut Context<'_, ()>, slot: usize, generation: u32, s: usize) {
        let Some(conn) = live(&mut self.slots, slot, generation) else {
            return;
        };
        if !conn.established {
            return;
        }
        Relay::push(cx, conn, (slot, generation), s, &mut self.starved);
        if !conn.dirs[s].waiting.is_empty() {
            return;
        }
        if conn.tls[s].is_some() {
            self.pull(cx, slot, generation, s);
        } else if !conn.dirs[s].receiving && !conn.dirs[s].eof {
            Relay::recv(cx, conn, slot, generation, s);
        }
        if let Some(conn) = live(&mut self.slots, slot, generation) {
            Relay::finish(cx, conn, (slot, generation), s, &mut self.starved);
        }
    }

    // 버퍼가 돌아왔다. TLS 스트림이 버퍼가 없어 미룬 일(받기, 보내기)을 하게 하고 두 방향을 다시 돌린다.
    fn revive(&mut self, cx: &mut Context<'_, ()>, slot: usize, generation: u32) {
        for s in [CLIENT, BACKEND] {
            let Some(conn) = live(&mut self.slots, slot, generation) else {
                return;
            };
            let Some(tls) = conn.tls[s].as_mut() else {
                continue;
            };
            match tls.resume(cx) {
                Ok(progress) => self.progress(cx, slot, generation, s, progress),
                Err(_) => conn.broken = true,
            }
        }
        self.flow(cx, slot, generation, CLIENT);
        self.flow(cx, slot, generation, BACKEND);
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

    // 버퍼 부족으로 멈춘 받기를 버퍼가 있으면 다시 건다. TLS 쪽이 있는 연결은 스트림을 `resume`하고 두 방향을
    // 다시 돌린다. 버퍼가 없으면 다음 바퀴(버퍼가 돌아온 뒤)에 다시 본다.
    fn after_completions(&mut self, cx: &mut Context<'_, ()>) {
        if self.stats {
            let counters = &self.counters[cx.thread()];
            for (pair, &group) in self.groups.iter().enumerate() {
                if let Ok(stats) = cx.buffer_stats(group) {
                    let values = [stats.held as u64, stats.limit as u64, stats.deferred];
                    for (slot, value) in counters.pair_buffers[pair].iter().zip(values) {
                        slot.store(value, Relaxed);
                    }
                }
            }
        }
        while cx.free_buffers() > 0 {
            let Some((slot, generation, s)) = self.starved.pop() else {
                return;
            };
            let Some(conn) = live(&mut self.slots, slot, generation) else {
                continue;
            };
            if conn.tls.iter().any(Option::is_some) {
                self.revive(cx, slot, generation);
            } else {
                let dir = &conn.dirs[s];
                if !dir.receiving && !dir.eof && dir.waiting.is_empty() {
                    Relay::recv(cx, conn, slot, generation, s);
                }
            }
            self.check(cx, slot, generation);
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

// 1초마다 스레드 수, 스레드별 연결 수, 그 1초 동안의 전달 횟수와 `-pair`별로 쓴 시간을 찍는다. 핸들러가 자기
// 호출을 직접 잰 값이다. 그리고 `-pair`별로 그 그룹의 받기 버퍼 지표를 모든 스레드에서 더한 값(쥔 수, 한도, 미뤄진
// 받기 수)을 찍는다.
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
        let buffers: Vec<String> = (0..pairs)
            .map(|pair| {
                let [held, limit, deferred] = [0, 1, 2].map(|at| {
                    counters
                        .iter()
                        .map(|c| c.pair_buffers[pair][at].load(Relaxed))
                        .sum::<u64>()
                });
                format!("{held}/{limit}/{deferred}")
            })
            .collect();
        eprintln!(
            "stats threads={} conns={} forwards={} handler_ms={} handler_pct={} buffers={}",
            counters.len(),
            conns.join(","),
            forwards,
            millis.join(","),
            percent.join(","),
            buffers.join(",")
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
    // 클라이언트의 TLS를 받을 때 내밀 인증서 사슬과 개인 키의 PEM 파일.
    tls: Option<(String, String)>,
    // 대상에 TLS로 붙을 때 믿을 인증 기관의 PEM 파일과, 대상의 인증서에서 확인할 이름. 이름이 없으면
    // 대상 주소의 호스트 부분을 쓴다.
    backend_tls: Option<(String, Option<String>)>,
    placement: Placement,
    balance: Balance,
    io: Io,
    // `Builder::buffer_size`, `Builder::buffer_memory`. 없으면 런타임의 기본값이다.
    buffer_size: Option<usize>,
    buffer_memory: Option<usize>,
}

fn usage() -> ! {
    eprintln!(
        "usage: redis_relay -pair LISTEN=TARGET[@SHARE] [-pair ...] -threads N \
         [-connect-timeout-ms MS] [-idle-timeout-s S] [-stats] \
         [-tls-cert FILE -tls-key FILE] [-backend-tls -backend-ca FILE [-backend-name NAME]] \
         [-cpus LIST | -auto fill|interleave] [-balance fewest] [-io auto|uring|poll] \
         [-buffer-size BYTES] [-buffer-memory BYTES]\n\
         SHARE: share of the pair's group on every thread, 1..={MAX_SHARE} (default {DEFAULT_SHARE})\n\
         -stats: every second, per -pair in the order given, handler_ms = time the handler spent on \
         that pair's connections summed over all threads, handler_pct = its part of the total, \
         buffers = held/limit/deferred receive buffers of the pair's group summed over all threads\n\
         -cpus: comma-separated CPU numbers (e.g. 0,1,2,3); thread i is pinned to the i-th CPU\n\
         -auto: pin threads on CPUs chosen from the machine topology, NUMA nodes filled one by one \
         (fill) or taken in turn (interleave)\n\
         -balance fewest: hand each accepted connection to the thread with the fewest sockets \
         (default: threads in turn; the io_uring path ignores it)\n\
         -io: the runtime's I/O path; auto (default) takes io_uring when built with the uring feature \
         on Linux and available, else poll; uring fails to start without io_uring\n\
         -buffer-size: bytes of one buffer, a power of two (default: the runtime's)\n\
         -buffer-memory: bytes of buffer memory per thread (default: the runtime's)"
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
    // 값을 하나 읽는다.
    fn text(value: Option<String>) -> Option<String> {
        Some(value.unwrap_or_else(|| usage()))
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
    let (mut tls_cert, mut tls_key) = (None, None);
    let (mut backend_tls, mut backend_ca, mut backend_name) = (false, None, None);
    let mut placement = Placement::Unpinned;
    let mut balance = Balance::RoundRobin;
    let mut io = Io::Auto;
    let (mut buffer_size, mut buffer_memory) = (None, None);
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
            "-tls-cert" => tls_cert = text(args.next()),
            "-tls-key" => tls_key = text(args.next()),
            "-backend-tls" => backend_tls = true,
            "-backend-ca" => backend_ca = text(args.next()),
            "-backend-name" => backend_name = text(args.next()),
            "-cpus" | "-auto" if placement != Placement::Unpinned => usage(),
            "-cpus" => placement = Placement::Cpus(cpu_list(args.next())),
            "-auto" => placement = Placement::Auto(numa(args.next())),
            "-balance" => match args.next().as_deref() {
                Some("fewest") => balance = Balance::FewestSources,
                _ => usage(),
            },
            "-io" => {
                io = match args.next().as_deref() {
                    Some("auto") => Io::Auto,
                    Some("uring") => Io::Uring,
                    Some("poll") => Io::Poll,
                    _ => usage(),
                }
            }
            "-buffer-size" => buffer_size = Some(number(args.next()) as usize),
            "-buffer-memory" => buffer_memory = Some(number(args.next()) as usize),
            _ => usage(),
        }
    }
    // 인증서와 키는 함께 주어야 한다.
    let tls = match (tls_cert, tls_key) {
        (Some(cert), Some(key)) => Some((cert, key)),
        (None, None) => None,
        _ => usage(),
    };
    // 대상의 인증서를 확인하려면 믿을 인증 기관이 있어야 한다. 나머지 둘은 -backend-tls와 함께만 쓴다.
    let backend_tls = match (backend_tls, backend_ca, backend_name) {
        (true, Some(ca), name) => Some((ca, name)),
        (false, None, None) => None,
        _ => usage(),
    };
    match threads {
        Some(threads) if !pairs.is_empty() && connect_timeout_ms >= 1 => Args {
            pairs,
            threads,
            connect_timeout: Duration::from_millis(connect_timeout_ms),
            idle_timeout: (idle_timeout_s > 0).then(|| Duration::from_secs(idle_timeout_s)),
            stats,
            tls,
            backend_tls,
            placement,
            balance,
            io,
            buffer_size,
            buffer_memory,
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

// 파일 이름을 붙인 InvalidData 오류.
fn invalid(path: &str, error: impl std::fmt::Display) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, format!("{path}: {error}"))
}

// PEM 파일에 든 인증서를 모두 읽는다.
fn certificates(path: &str) -> io::Result<Vec<CertificateDer<'static>>> {
    let certificates = CertificateDer::pem_file_iter(path)
        .and_then(|certificates| certificates.collect::<Result<Vec<_>, _>>())
        .map_err(|e| invalid(path, e))?;
    match certificates.is_empty() {
        true => Err(invalid(path, "no certificate")),
        false => Ok(certificates),
    }
}

// 클라이언트의 TLS를 받는 설정: 내밀 인증서 사슬과 그 개인 키.
fn server_config(cert: &str, key: &str) -> io::Result<Arc<ServerConfig>> {
    let chain = certificates(cert)?;
    let private_key = PrivateKeyDer::from_pem_file(key).map_err(|e| invalid(key, e))?;
    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(chain, private_key)
        .map_err(|e| invalid(cert, e))?;
    Ok(Arc::new(config))
}

// 대상에 TLS로 붙는 설정: 이 파일의 인증 기관만 믿는다.
fn client_config(ca: &str) -> io::Result<Arc<ClientConfig>> {
    let mut roots = RootCertStore::empty();
    for certificate in certificates(ca)? {
        roots.add(certificate).map_err(|e| invalid(ca, e))?;
    }
    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

// 대상의 인증서에서 확인할 이름. 따로 주지 않았으면 대상 주소("호스트:포트")의 호스트 부분이다.
fn backend_name(target: &str, name: Option<&str>) -> io::Result<ServerName<'static>> {
    let host = match name {
        Some(name) => name,
        None => {
            let host = target.rsplit_once(':').map_or(target, |(host, _port)| host);
            // IPv6 주소는 "[::1]:6379"처럼 대괄호에 싸여 있다.
            host.trim_start_matches('[').trim_end_matches(']')
        }
    };
    ServerName::try_from(host.to_string()).map_err(|e| invalid(host, e))
}

// 스레드 하나의 프록시를 만든다. 대상(`-pair`)마다 그 몫의 그룹을 이 스레드에 만든다.
fn relay(
    cx: &mut Context<'_, ()>,
    targets: &Arc<[Target]>,
    client_tls: &Option<Arc<ServerConfig>>,
    counters: &Arc<[Counters]>,
    connect_timeout: Duration,
    idle_timeout: Option<Duration>,
    stats: bool,
) -> Relay {
    Relay {
        // 몫은 인자를 읽을 때 범위를 확인했다.
        groups: targets
            .iter()
            .map(|target| cx.create_group(target.share).expect("share in range"))
            .collect(),
        targets: Arc::clone(targets),
        client_tls: client_tls.clone(),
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
    let client_tls = match &args.tls {
        Some((cert, key)) => Some(server_config(cert, key)?),
        None => None,
    };
    let backend_tls = match &args.backend_tls {
        Some((ca, name)) => Some((client_config(ca)?, name.as_deref())),
        None => None,
    };
    let mut builder = Builder::new()
        .threads(args.threads)
        .placement(args.placement.clone())
        .balance(args.balance)
        .io(args.io);
    if let Some(bytes) = args.buffer_size {
        builder = builder.buffer_size(bytes);
    }
    if let Some(bytes) = args.buffer_memory {
        builder = builder.buffer_memory(bytes);
    }
    let mut targets = Vec::with_capacity(args.pairs.len());
    for (listen, target, share) in &args.pairs {
        builder = builder.listen(resolve(listen)?);
        let tls = match &backend_tls {
            Some((config, name)) => Some((Arc::clone(config), backend_name(target, *name)?)),
            None => None,
        };
        let addr = resolve(target)?;
        let share = *share;
        targets.push(Target { addr, share, tls });
    }
    let targets: Arc<[Target]> = targets.into();
    let counters: Arc<[Counters]> = (0..args.threads)
        .map(|_| Counters::new(targets.len()))
        .collect();
    let runtime = {
        let (targets, counters) = (Arc::clone(&targets), Arc::clone(&counters));
        let (connect_timeout, idle_timeout, stats) =
            (args.connect_timeout, args.idle_timeout, args.stats);
        builder.start(move |cx| {
            relay(
                cx,
                &targets,
                &client_tls,
                &counters,
                connect_timeout,
                idle_timeout,
                stats,
            )
        })?
    };
    for (addr, target) in runtime.local_addrs().iter().zip(targets.iter()) {
        eprintln!(
            "redis_relay threads={} listen={addr} target={} share={} \
             connect_timeout={:?} idle_timeout={:?} client_tls={} backend_tls={} io={:?} cpus={} \
             balance={:?}",
            args.threads,
            target.addr,
            target.share,
            args.connect_timeout,
            args.idle_timeout,
            args.tls.is_some(),
            target.tls.is_some(),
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
#[cfg(test)]
mod tests {
    use super::*;
    use corgio::tls::rustls::{ClientConnection, ServerConnection, StreamOwned};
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
        let targets: Vec<Target> = pairs
            .iter()
            .map(|&(addr, share)| Target {
                addr,
                share,
                tls: None,
            })
            .collect();
        start_targets(targets, None, threads)
    }

    // 대상과 클라이언트 쪽 TLS 설정을 주어 띄운다. main이 만드는 것과 같고 `-stats`는 끈다.
    fn start_targets(
        targets: Vec<Target>,
        client_tls: Option<Arc<ServerConfig>>,
        threads: usize,
    ) -> corgio::Runtime<()> {
        let targets: Arc<[Target]> = targets.into();
        let counters: Arc<[Counters]> =
            (0..threads).map(|_| Counters::new(targets.len())).collect();
        // 길은 `CORGIO_TEST_IO`(`poll`, `uring`, `auto`, 없으면 `auto`)로 고른다(corgio 테스트의 `builder`와 같다).
        let io = match std::env::var("CORGIO_TEST_IO").as_deref() {
            Err(_) | Ok("auto") => Io::Auto,
            Ok("poll") => Io::Poll,
            Ok("uring") => Io::Uring,
            Ok(other) => panic!("CORGIO_TEST_IO must be poll, uring or auto, not {other:?}"),
        };
        let mut builder = Builder::new().threads(threads).io(io);
        for _ in targets.iter() {
            builder = builder.listen("127.0.0.1:0".parse().unwrap());
        }
        let runtime = builder
            .start(move |cx| relay(cx, &targets, &client_tls, &counters, TIMEOUT, None, false))
            .unwrap();
        // 테스트가 요구한 길로 도는지 본다(corgio 테스트의 `check_io`와 같다).
        if std::env::var("CORGIO_TEST_REQUIRE_URING").as_deref() == Ok("1") {
            assert_eq!(runtime.io(), Io::Uring, "CORGIO_TEST_REQUIRE_URING=1");
        }
        if io == Io::Poll {
            assert_eq!(runtime.io(), Io::Poll, "CORGIO_TEST_IO=poll");
        }
        runtime
    }

    fn value(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8).collect()
    }

    #[derive(Debug, PartialEq)]
    enum Seen {
        Request(Vec<u8>),
        Closed(Vec<u8>),
    }

    fn backend(listener: TcpListener, seen: mpsc::Sender<Seen>) {
        backend_on(listener, None, VALUE_LEN, seen);
    }

    // 가짜 대상: PING에 PONG, GET에 `len`바이트 값으로 답하고, 상대가 보내기를 끝낼 때까지 읽은 뒤 이쪽도 끝낸다.
    // `tls`가 있으면 TLS로 받는다.
    fn backend_on(
        listener: TcpListener,
        tls: Option<Arc<ServerConfig>>,
        len: usize,
        seen: mpsc::Sender<Seen>,
    ) {
        let (stream, _) = listener.accept().unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        let mut conn = match tls {
            Some(config) => End::Server(Box::new(StreamOwned::new(
                ServerConnection::new(config).unwrap(),
                stream,
            ))),
            None => End::Plain(stream),
        };
        let mut request = vec![0; PING.len()];
        conn.read_exact(&mut request).unwrap();
        seen.send(Seen::Request(request)).unwrap();
        conn.write_all(PONG).unwrap();

        let mut request = vec![0; GET.len()];
        conn.read_exact(&mut request).unwrap();
        seen.send(Seen::Request(request)).unwrap();
        let value = value(len);
        conn.write_all(format!("${}\r\n", value.len()).as_bytes())
            .unwrap();
        conn.write_all(&value).unwrap();
        conn.write_all(b"\r\n").unwrap();

        let mut rest = Vec::new();
        conn.read_to_end(&mut rest).unwrap();
        seen.send(Seen::Closed(rest)).unwrap();
        conn.close_write();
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
        let value = value(VALUE_LEN);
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

    // 연결의 한쪽 끝: 평문, TLS 클라이언트, TLS 서버.
    enum End {
        Plain(std::net::TcpStream),
        Client(Box<StreamOwned<ClientConnection, std::net::TcpStream>>),
        Server(Box<StreamOwned<ServerConnection, std::net::TcpStream>>),
    }

    impl Read for End {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            match self {
                End::Plain(stream) => stream.read(buf),
                End::Client(stream) => stream.read(buf),
                End::Server(stream) => stream.read(buf),
            }
        }
    }

    impl Write for End {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            match self {
                End::Plain(stream) => stream.write(buf),
                End::Client(stream) => stream.write(buf),
                End::Server(stream) => stream.write(buf),
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            match self {
                End::Plain(stream) => stream.flush(),
                End::Client(stream) => stream.flush(),
                End::Server(stream) => stream.flush(),
            }
        }
    }

    impl End {
        // 보내기를 끝낸다. 평문은 FIN을, TLS는 close_notify를 보낸다.
        fn close_write(&mut self) {
            match self {
                End::Plain(stream) => stream.shutdown(std::net::Shutdown::Write).unwrap(),
                End::Client(stream) => {
                    stream.conn.send_close_notify();
                    stream.flush().unwrap();
                }
                End::Server(stream) => {
                    stream.conn.send_close_notify();
                    stream.flush().unwrap();
                }
            }
        }
    }

    // 표준 base64(채움 있음).
    fn base64(bytes: &[u8]) -> String {
        const ALPHABET: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut text = String::new();
        for chunk in bytes.chunks(3) {
            let n = chunk
                .iter()
                .enumerate()
                .fold(0u32, |n, (at, &byte)| n | u32::from(byte) << (16 - 8 * at));
            for at in 0..4 {
                match at <= chunk.len() {
                    true => text.push(ALPHABET[(n >> (18 - 6 * at) & 63) as usize] as char),
                    false => text.push('='),
                }
            }
        }
        text
    }

    // DER을 PEM 글로 싼다.
    fn pem(label: &str, der: &[u8]) -> String {
        let body = base64(der);
        let lines: Vec<&str> = body
            .as_bytes()
            .chunks(64)
            .map(|line| std::str::from_utf8(line).unwrap())
            .collect();
        format!(
            "-----BEGIN {label}-----\n{}\n-----END {label}-----\n",
            lines.join("\n")
        )
    }

    // 테스트가 만든 인증 기관 하나와 그것이 서명한 `localhost` 인증서 하나를 PEM 파일로 둔다. 버려질 때 파일을
    // 지운다.
    struct Pem {
        ca: std::path::PathBuf,
        cert: std::path::PathBuf,
        key: std::path::PathBuf,
        ca_der: CertificateDer<'static>,
        cert_der: CertificateDer<'static>,
        key_der: Vec<u8>,
    }

    impl Pem {
        fn new() -> Pem {
            use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
            static SERIAL: AtomicUsize = AtomicUsize::new(0);
            let serial = SERIAL.fetch_add(1, Relaxed);
            let ca_key = KeyPair::generate().unwrap();
            let mut ca = CertificateParams::new(Vec::new()).unwrap();
            ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            let name = format!("redis_relay test ca {serial}");
            ca.distinguished_name.push(DnType::CommonName, name);
            let ca_der = ca.self_signed(&ca_key).unwrap().der().clone();
            let issuer = Issuer::new(ca, ca_key);
            let key = KeyPair::generate().unwrap();
            let leaf = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
            let cert_der = leaf.signed_by(&key, &issuer).unwrap().der().clone();
            let key_der = key.serialize_der();
            let base =
                std::env::temp_dir().join(format!("redis_relay_{}_{serial}", std::process::id()));
            let path = |suffix: &str| {
                base.with_file_name(format!(
                    "{}_{suffix}.pem",
                    base.file_name().unwrap().to_str().unwrap()
                ))
            };
            let (ca, cert, key) = (path("ca"), path("cert"), path("key"));
            std::fs::write(&ca, pem("CERTIFICATE", &ca_der)).unwrap();
            std::fs::write(&cert, pem("CERTIFICATE", &cert_der)).unwrap();
            std::fs::write(&key, pem("PRIVATE KEY", &key_der)).unwrap();
            Pem {
                ca,
                cert,
                key,
                ca_der,
                cert_der,
                key_der,
            }
        }

        // 가짜 대상이 내미는 설정.
        fn backend_config(&self) -> Arc<ServerConfig> {
            let key = PrivateKeyDer::try_from(self.key_der.clone()).unwrap();
            let config = ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(vec![self.cert_der.clone()], key)
                .unwrap();
            Arc::new(config)
        }

        // 테스트 클라이언트가 이 인증 기관만 믿는 설정.
        fn client_config(&self) -> Arc<ClientConfig> {
            let mut roots = RootCertStore::empty();
            roots.add(self.ca_der.clone()).unwrap();
            let config = ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            Arc::new(config)
        }
    }

    impl Drop for Pem {
        fn drop(&mut self) {
            for path in [&self.ca, &self.cert, &self.key] {
                let _ = std::fs::remove_file(path);
            }
        }
    }

    // TLS 판의 GET 값. 버퍼보다 커서 여러 번에 나눠 옮긴다.
    const TLS_VALUE_LEN: usize = 300 * 1000;

    // PING/PONG과 300 KB 값의 GET이 바이트 그대로 오가고, 클라이언트가 보내기를 끝내면 대상에 닿고, 대상이
    // 끝내면 클라이언트에 닿는다. `client_tls`면 클라이언트 쪽을, `backend_tls`면 대상 쪽을 TLS로 한다. 인증서는
    // PEM 파일로 두고 main과 같은 함수(`server_config`, `client_config`, `backend_name`)로 읽는다.
    fn tls_round_trip(client_tls: bool, backend_tls: bool) {
        let pem = Pem::new();
        let path = |path: &std::path::Path| path.to_str().unwrap().to_string();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let tls = backend_tls.then(|| {
            let config = client_config(&path(&pem.ca)).unwrap();
            (
                config,
                backend_name(&addr.to_string(), Some("localhost")).unwrap(),
            )
        });
        let target = Target {
            addr,
            share: DEFAULT_SHARE,
            tls,
        };
        let accepting =
            client_tls.then(|| server_config(&path(&pem.cert), &path(&pem.key)).unwrap());
        let runtime = start_targets(vec![target], accepting, 2);
        let (seen, seen_by_backend) = mpsc::channel();
        let backend_config = backend_tls.then(|| pem.backend_config());
        let backend =
            thread::spawn(move || backend_on(listener, backend_config, TLS_VALUE_LEN, seen));
        let recv = || seen_by_backend.recv_timeout(TIMEOUT).unwrap();

        let stream =
            std::net::TcpStream::connect_timeout(&runtime.local_addrs()[0], TIMEOUT).unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        let mut client = match client_tls {
            true => {
                let name = ServerName::try_from("localhost").unwrap();
                let conn = ClientConnection::new(pem.client_config(), name).unwrap();
                End::Client(Box::new(StreamOwned::new(conn, stream)))
            }
            false => End::Plain(stream),
        };

        client.write_all(PING).unwrap();
        assert_eq!(recv(), Seen::Request(PING.to_vec()));
        let mut reply = vec![0; PONG.len()];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(reply, PONG);

        client.write_all(GET).unwrap();
        assert_eq!(recv(), Seen::Request(GET.to_vec()));
        let value = value(TLS_VALUE_LEN);
        let mut expected = format!("${}\r\n", value.len()).into_bytes();
        expected.extend_from_slice(&value);
        expected.extend_from_slice(b"\r\n");
        let mut reply = vec![0; expected.len()];
        client.read_exact(&mut reply).unwrap();
        assert!(reply == expected, "the large reply differs from the value");

        // 클라이언트가 보내기를 끝내면 프록시는 대상 쪽의 보내기를 끝낸다(TLS면 close_notify). 대상이 끝내면
        // 클라이언트 쪽도 끝낸다.
        client.close_write();
        assert_eq!(recv(), Seen::Closed(Vec::new()));
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty());
        backend.join().unwrap();

        runtime.stop();
        runtime.join().unwrap();
    }

    // 양쪽이 TLS일 때 방향을 돌리는 코드의 배압과 닫기 순서를 본다.
    #[test]
    fn tls_on_both_sides_passes_bytes_and_closes() {
        tls_round_trip(true, true);
    }

    // TLS는 쪽마다 따로 켠다: 클라이언트 쪽만 TLS인 판.
    #[test]
    fn tls_on_the_client_side_only() {
        tls_round_trip(true, false);
    }

    // TLS는 쪽마다 따로 켠다: 대상 쪽만 TLS인 판.
    #[test]
    fn tls_on_the_backend_side_only() {
        tls_round_trip(false, true);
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

    // `-pair` 값의 `@SHARE`: 없으면 `DEFAULT_SHARE`, 1~`MAX_SHARE`만 받는다.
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
