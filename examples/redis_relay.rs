//! Redis 바이트 전달 프록시. 프로토콜은 해석하지 않고, 클라이언트와 대상 서버 사이에서 바이트만
//! 양쪽으로 옮긴다. `dbcorgi-pool`의 공개 API만으로 만들었다.
//!
//! ```sh
//! redis_relay -pair LISTEN=TARGET [-pair ...] -threads N [-stats]
//! ```
//!
//! 연결 하나는 소켓 둘(클라이언트 쪽, 대상 쪽)과 방향 둘로 이뤄진다. `s`쪽 방향은 `socks[s]`에서 읽어
//! `socks[1 - s]`에 쓴다. 두 소켓은 읽기와 쓰기 소식을 처음부터 함께 받도록 한 번만 등록한다. 소식은
//! 상태가 바뀔 때만 오므로(에지 트리거) 쓸 것이 없을 때 쓰기 소식이 거듭 오지는 않고, 그래서 등록을
//! 바꾸는 시스템 콜 없이 쓰기가 막힌 방향이 다시 풀리는 때를 안다.

use dbcorgi_pool::mio::net::TcpStream;
use dbcorgi_pool::mio::Interest;
use dbcorgi_pool::{Builder, Context, Handler, Id, Ready};
use std::io::{self, ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;

// 방향마다 하나인 버퍼의 크기. 라이브러리의 기본 차례 예산과 같다.
const BUF: usize = 64 * 1024;

const CLIENT: usize = 0;
const BACKEND: usize = 1;

// 스레드별 집계. 다른 스레드의 것과 캐시 줄을 나눠 쓰지 않도록 128바이트 경계에 맞춘다.
#[derive(Default)]
#[repr(align(128))]
struct Counters {
    // 지금 열려 있는 연결 수.
    conns: AtomicUsize,
    // 읽어서 반대쪽으로 넘긴 횟수. 통계 스레드가 읽고 0으로 되돌린다.
    forwards: AtomicU64,
}

// 한 방향의 버퍼. 읽어 놓고 아직 다 쓰지 못한 바이트는 buf[start..end]다.
struct Pipe {
    buf: Box<[u8]>,
    start: usize,
    end: usize,
}

impl Pipe {
    fn new() -> Pipe {
        Pipe {
            buf: vec![0; BUF].into_boxed_slice(),
            start: 0,
            end: 0,
        }
    }

    // 못 쓴 바이트를 dst에 쓴다. 다 썼으면 true, 더 쓸 수 없으면(WouldBlock) false.
    fn flush(&mut self, mut dst: &TcpStream) -> io::Result<bool> {
        while self.start < self.end {
            match dst.write(&self.buf[self.start..self.end]) {
                Ok(0) => return Err(ErrorKind::WriteZero.into()),
                Ok(n) => self.start += n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(false),
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(true)
    }

    // 비어 있는 버퍼에 src에서 max바이트까지 한 번 읽는다.
    fn fill(&mut self, mut src: &TcpStream, max: usize) -> io::Result<usize> {
        let n = src.read(&mut self.buf[..max])?;
        (self.start, self.end) = (0, n);
        Ok(n)
    }
}

// 한 차례가 어떻게 끝났는지.
enum Turn {
    // WouldBlock. 읽거나 쓸 수 있다는 다음 소식을 기다린다.
    Wait,
    // 차례 예산만큼 읽었다. 소켓에 데이터가 남아 있을 수 있고 새 소식은 오지 않으므로 차례를 청해야 한다.
    Yield,
    // 읽는 쪽이 보내기를 끝냈고, 그 사실을 반대쪽 소켓에 전했다.
    Eof,
}

struct Conn {
    socks: [TcpStream; 2],
    ids: [Id; 2],
    pipes: [Pipe; 2],
    // 방향별로 끝났는지.
    done: [bool; 2],
    // 대상 주소. 연결이 맺어지지 못했을 때 알리는 데 쓴다.
    target: SocketAddr,
    // 대상과 연결이 맺어졌는지. 맺어지기 전에는 어느 방향도 돌리지 않는다.
    connected: bool,
}

impl Conn {
    // s쪽 방향의 한 차례. 못 쓴 바이트를 먼저 내보내고, 버퍼가 비었을 때만 읽는다. 그래서 쓰기가 막힌
    // 동안에는 그 방향의 읽기도 멈추고, 읽는 쪽이 끝났을 때(0바이트)에는 밀린 바이트가 없다.
    fn forward(&mut self, s: usize, mut budget: usize, counters: &Counters) -> io::Result<Turn> {
        let (src, dst) = (&self.socks[s], &self.socks[1 - s]);
        let pipe = &mut self.pipes[s];
        loop {
            if !pipe.flush(dst)? {
                return Ok(Turn::Wait);
            }
            if budget == 0 {
                return Ok(Turn::Yield);
            }
            match pipe.fill(src, budget.min(BUF)) {
                Ok(0) => {
                    // 받은 FIN을 반대쪽에 전한다. 반대 방향은 그대로 둔다.
                    dst.shutdown(Shutdown::Write)?;
                    return Ok(Turn::Eof);
                }
                Ok(n) => {
                    budget -= n;
                    counters.forwards.fetch_add(1, Relaxed);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(Turn::Wait),
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
    }
}

// 논블로킹 connect가 끝났는지 본다(mio::net::TcpStream::connect 문서의 4·5단계). 맺어졌으면 true,
// 아직이면 false다. 아직 맺어지지 않은 소켓의 상대 주소를 물으면 OS에 따라 NotConnected나
// EINPROGRESS가 온다. EINPROGRESS에 해당하는 ErrorKind::InProgress는 아직 안정 버전에 없어
// OS 오류 번호로 견준다.
fn connected(stream: &TcpStream) -> io::Result<bool> {
    if let Some(e) = stream.take_error()? {
        return Err(e);
    }
    match stream.peer_addr() {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotConnected => Ok(false),
        Err(e) if e.raw_os_error() == Some(libc::EINPROGRESS) => Ok(false),
        Err(e) => Err(e),
    }
}

// 스레드 하나의 프록시. 연결은 받은 스레드에서 끝까지 처리된다.
struct Relay {
    // 듣기 소켓 번호별 대상 주소.
    targets: Arc<[SocketAddr]>,
    // 스레드별 집계. 이 스레드는 자기 번호의 것만 쓴다.
    counters: Arc<[Counters]>,
    // 연결 표. 열쇠는 그 연결의 클라이언트 소켓 번호의 자리(Id::slot)다.
    conns: Vec<Option<Conn>>,
    // 소켓 번호의 자리로 찾는 (연결 열쇠, 쪽).
    routes: Vec<(usize, usize)>,
}

// v[at]에 값을 둔다. 모자라면 늘린다.
fn put<T: Default>(v: &mut Vec<T>, at: usize, value: T) {
    if v.len() <= at {
        v.resize_with(at + 1, T::default);
    }
    v[at] = value;
}

impl Relay {
    // 받은 클라이언트의 대상에 연결을 걸고, 두 소켓을 등록해 연결로 묶는다. connect는 논블로킹이라
    // 여기서 기다리지 않는다. 맺어졌다는 사실은 대상 소켓의 쓰기 소식으로 안다.
    fn open(
        &mut self,
        cx: &mut Context<'_, ()>,
        listener: usize,
        mut client: TcpStream,
    ) -> io::Result<()> {
        let target = self.targets[listener];
        let mut backend = TcpStream::connect(target)?;
        backend.set_nodelay(true)?;
        let both = Interest::READABLE | Interest::WRITABLE;
        let backend_id = cx.register(&mut backend, both)?;
        let client_id = match cx.register(&mut client, both) {
            Ok(id) => id,
            Err(e) => {
                let _ = cx.deregister(backend_id, &mut backend);
                return Err(e);
            }
        };
        let key = client_id.slot();
        put(&mut self.routes, client_id.slot(), (key, CLIENT));
        put(&mut self.routes, backend_id.slot(), (key, BACKEND));
        let conn = Conn {
            socks: [client, backend],
            ids: [client_id, backend_id],
            pipes: [Pipe::new(), Pipe::new()],
            done: [false; 2],
            target,
            connected: false,
        };
        put(&mut self.conns, key, Some(conn));
        self.counters[cx.thread()].conns.fetch_add(1, Relaxed);
        Ok(())
    }

    // s쪽 방향을 한 차례 돌리고 그 결과에 따라 기다리거나, 차례를 청하거나, 닫는다.
    fn pump(&mut self, cx: &mut Context<'_, ()>, key: usize, s: usize) {
        // 같은 소식의 앞선 방향이 연결을 닫았을 수 있다.
        let Some(conn) = self.conns[key].as_mut() else {
            return;
        };
        if conn.done[s] {
            return;
        }
        match conn.forward(s, cx.turn_budget(), &self.counters[cx.thread()]) {
            Ok(Turn::Wait) => {}
            Ok(Turn::Yield) => cx.request_turn(conn.ids[s]),
            Ok(Turn::Eof) => {
                conn.done[s] = true;
                if conn.done[1 - s] {
                    self.close(cx, key);
                }
            }
            Err(_) => self.close(cx, key),
        }
    }

    // 두 소켓의 등록을 풀고 연결을 버린다. 소켓은 버려지면서 닫힌다.
    fn close(&mut self, cx: &mut Context<'_, ()>, key: usize) {
        let Some(mut conn) = self.conns[key].take() else {
            return;
        };
        for (id, sock) in conn.ids.into_iter().zip(&mut conn.socks) {
            let _ = cx.deregister(id, sock);
        }
        self.counters[cx.thread()].conns.fetch_sub(1, Relaxed);
    }
}

impl Handler for Relay {
    type Message = ();

    fn accepted(
        &mut self,
        cx: &mut Context<'_, ()>,
        listener: usize,
        client: TcpStream,
        _peer: SocketAddr,
    ) {
        if let Err(e) = self.open(cx, listener, client) {
            eprintln!("open a connection to {}: {e}", self.targets[listener]);
        }
    }

    fn accept_error(&mut self, _cx: &mut Context<'_, ()>, listener: usize, error: io::Error) {
        eprintln!("accept on listener {listener}: {error}");
    }

    // sock쪽 소켓에 소식이 왔다. 읽을 수 있다는 소식은 그 소켓에서 읽는 sock쪽 방향에,
    // 쓸 수 있다는 소식은 그 소켓에 쓰는 반대쪽 방향에 전한다.
    fn ready(&mut self, cx: &mut Context<'_, ()>, id: Id, ready: Ready) {
        let (key, sock) = self.routes[id.slot()];
        let Some(conn) = self.conns[key].as_mut() else {
            return;
        };
        if !conn.connected {
            // 대상과 맺어지기를 기다리는 중이다. 대상 소켓의 쓰기 소식만 그 결과를 알려 준다.
            if sock != BACKEND || !ready.is_writable() {
                return;
            }
            match connected(&conn.socks[BACKEND]) {
                Ok(true) => conn.connected = true,
                Ok(false) => return,
                Err(e) => {
                    eprintln!("connect {}: {e}", conn.target);
                    return self.close(cx, key);
                }
            }
            // 기다리는 동안 온 소식은 흘려보냈으므로 두 방향을 모두 한 번씩 돌린다.
            self.pump(cx, key, CLIENT);
            self.pump(cx, key, BACKEND);
            return;
        }
        if ready.is_readable() {
            self.pump(cx, key, sock);
        }
        if ready.is_writable() {
            self.pump(cx, key, 1 - sock);
        }
    }

    // 차례 예산을 다 써서 물러났던 방향의 다음 차례.
    fn turn(&mut self, cx: &mut Context<'_, ()>, id: Id) {
        let (key, s) = self.routes[id.slot()];
        self.pump(cx, key, s);
    }
}

// 1초마다 스레드 수, 스레드별 연결 수, 그 1초 동안의 전달 횟수를 찍는다.
fn stats(counters: &[Counters]) -> ! {
    loop {
        std::thread::sleep(Duration::from_secs(1));
        let conns: Vec<String> = counters
            .iter()
            .map(|c| c.conns.load(Relaxed).to_string())
            .collect();
        let forwards: u64 = counters.iter().map(|c| c.forwards.swap(0, Relaxed)).sum();
        eprintln!(
            "stats threads={} conns={} forwards={}",
            counters.len(),
            conns.join(","),
            forwards
        );
    }
}

struct Args {
    // (듣는 주소, 대상 주소)
    pairs: Vec<(String, String)>,
    threads: usize,
    stats: bool,
}

fn usage() -> ! {
    eprintln!("usage: redis_relay -pair LISTEN=TARGET [-pair ...] -threads N [-stats]");
    std::process::exit(2)
}

fn parse() -> Args {
    let mut pairs = Vec::new();
    let mut threads = None;
    let mut stats = false;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-pair" => match args.next().as_deref().and_then(|s| s.split_once('=')) {
                Some((listen, target)) if !listen.is_empty() && !target.is_empty() => {
                    pairs.push((listen.to_string(), target.to_string()));
                }
                _ => usage(),
            },
            "-threads" => threads = args.next().and_then(|s| s.parse().ok()).filter(|&n| n >= 1),
            "-stats" => stats = true,
            _ => usage(),
        }
    }
    match threads {
        Some(threads) if !pairs.is_empty() => Args {
            pairs,
            threads,
            stats,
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

fn main() -> io::Result<()> {
    let args = parse();
    let mut builder = Builder::new().threads(args.threads);
    let mut targets = Vec::with_capacity(args.pairs.len());
    for (listen, target) in &args.pairs {
        builder = builder.listen(resolve(listen)?);
        targets.push(resolve(target)?);
    }
    let targets: Arc<[SocketAddr]> = targets.into();
    let counters: Arc<[Counters]> = (0..args.threads).map(|_| Counters::default()).collect();

    let runtime = {
        let (targets, counters) = (Arc::clone(&targets), Arc::clone(&counters));
        builder.start(move |_cx| Relay {
            targets: Arc::clone(&targets),
            counters: Arc::clone(&counters),
            conns: Vec::new(),
            routes: Vec::new(),
        })?
    };
    for (addr, target) in runtime.local_addrs().iter().zip(targets.iter()) {
        eprintln!(
            "redis_relay threads={} listen={addr} target={target}",
            args.threads
        );
    }
    if args.stats {
        std::thread::spawn(move || stats(&counters));
    }
    runtime.join()
}
