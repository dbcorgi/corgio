//! 런타임 쪽 TLS 서버. 받은 평문을 그대로 돌려보내고, 상대가 보내기를 끝내면 이쪽도 끝낸다.
//! 연결 하나가 끝날 때마다 어떻게 끝났는지를 런타임 밖으로 알린다. 받은 소켓의 보내는 버퍼는
//! `SOCKET_BUFFER`로 줄여 쓰기가 쉽게 막히게 한다.

use crate::common::{Running, SOCKET_BUFFER, TIMEOUT};
use corgio::mio::net::TcpStream;
use corgio::mio::Interest;
use corgio::{Builder, Context, Handler, Id, Ready, TimerId};
use corgio_tls::rustls::{Connection, ProtocolVersion, ServerConfig};
use corgio_tls::TlsStream;
use socket2::SockRef;
use std::collections::HashMap;
use std::io::{self, ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{mpsc, Arc};
use std::time::Duration;

/// 서버를 어떻게 띄울지.
pub struct Options {
    pub config: Arc<ServerConfig>,
    pub threads: usize,
    /// 차례 예산.
    pub turn_budget: usize,
    /// `false`면 읽기와 쓰기 이벤트를 처음부터 함께 등록해 두고 바꾸지 않는다. `true`면 읽기만 등록하고,
    /// 스트림을 부른 뒤마다 `TlsStream::interest`를 보고 등록을 바꾼다.
    pub tracked: bool,
    /// 핸드셰이크가 이 시간 안에 끝나지 않으면 연결을 닫는다.
    pub handshake_timeout: Duration,
    /// `true`면 TLS를 시작하기 전에, 소켓이 더 받지 않을 때까지 평문(0)을 쓴다. 소켓이 받은 바이트 수는
    /// [`Stats::preface`]에 적힌다. 그 뒤의 쓰기는 상대가 읽을 때까지 막힌다.
    pub fill_socket: bool,
}

impl Options {
    /// 스레드 하나, 차례 예산 4096바이트, 읽기와 쓰기 이벤트를 함께 등록, 핸드셰이크 제한 시간은 테스트의
    /// 제한 시간.
    pub fn new(config: Arc<ServerConfig>) -> Options {
        Options {
            config,
            threads: 1,
            turn_budget: 4096,
            tracked: false,
            handshake_timeout: TIMEOUT,
            fill_socket: false,
        }
    }
}

/// 서버가 세는 것(모든 스레드, 모든 연결의 합).
#[derive(Default)]
pub struct Stats {
    /// 준비 이벤트를 받은 횟수.
    pub events: AtomicUsize,
    /// 차례 예산을 다 써서 물러난 횟수.
    pub yields: AtomicUsize,
    /// 그 가운데, 물러날 때 세션에 복호화된 평문이 남아 있던 횟수.
    pub buffered_yields: AtomicUsize,
    /// `write`가 `WouldBlock`을 돌려준 횟수.
    pub blocked_writes: AtomicUsize,
    /// 핸드셰이크가 끝난 그 호출에서 이미 평문이 세션에 들어 있던 횟수.
    pub early_plaintext: AtomicUsize,
    /// 핸드셰이크 도중에 쓰기 이벤트를 받도록 등록을 바꾼 횟수(`tracked`일 때).
    pub handshake_writable: AtomicUsize,
    /// 핸드셰이크가 끝난 뒤에 쓰기 이벤트를 받도록 등록을 바꾼 횟수(`tracked`일 때).
    pub stream_writable: AtomicUsize,
    /// 마지막으로 받은 연결에서, TLS를 시작하기 전에 소켓이 받아 준 평문의 바이트 수
    /// (`Options::fill_socket`).
    pub preface: AtomicUsize,
}

/// 핸드셰이크가 끝났을 때 세션에서 읽은 것.
#[derive(Debug, PartialEq, Eq)]
pub struct Negotiated {
    pub version: Option<ProtocolVersion>,
    pub alpn: Option<Vec<u8>>,
    pub sni: Option<String>,
}

/// 연결 하나가 어떻게 끝났는지.
#[derive(Debug)]
pub enum End {
    /// 양쪽이 `close_notify`로 끝냈다.
    Clean(Negotiated),
    /// 스트림이 오류를 돌려줬다.
    Failed(io::Error),
    /// 핸드셰이크가 제한 시간 안에 끝나지 않았다.
    TimedOut,
}

/// 띄운 서버.
pub struct Server {
    runtime: Running<()>,
    pub addr: SocketAddr,
    pub stats: Arc<Stats>,
    ends: mpsc::Receiver<End>,
}

impl Server {
    pub fn start(options: Options) -> Server {
        let stats = Arc::new(Stats::default());
        let (ended, ends) = mpsc::channel();
        let builder = Builder::new()
            .threads(options.threads)
            .turn_budget(options.turn_budget)
            .listen("127.0.0.1:0".parse().unwrap());
        let (options, counters) = (Arc::new(options), Arc::clone(&stats));
        let runtime = builder
            .start(move |_cx| Echo {
                options: Arc::clone(&options),
                stats: Arc::clone(&counters),
                ended: ended.clone(),
                conns: HashMap::new(),
            })
            .unwrap();
        let addr = runtime.local_addrs()[0];
        Server {
            runtime: Running::new(runtime),
            addr,
            stats,
            ends,
        }
    }

    /// 다음으로 끝난 연결이 어떻게 끝났는지. 제한 시간 안에 끝나는 연결이 없으면 패닉한다.
    pub fn end(&self) -> End {
        self.ends
            .recv_timeout(TIMEOUT)
            .expect("no connection ended in time")
    }

    /// 런타임을 멈추고 끝나기를 기다린다. 핸들러가 패닉했으면 여기서 다시 일어난다.
    pub fn stop(self) {
        self.runtime.stop();
    }
}

// 한 차례가 어떻게 끝났는지.
enum Turn {
    // 소켓의 다음 이벤트를 기다린다.
    Wait,
    // 차례 예산을 다 썼다.
    Yield,
    // 양쪽이 보내기를 끝냈고, 이쪽의 FIN까지 나갔다.
    Done,
}

// 연결 하나. 읽어 놓고 아직 다 돌려보내지 못한 평문은 buf[start..end]다.
struct Conn {
    id: Id,
    tls: TlsStream,
    // 지금 등록해 둔 이벤트.
    registered: Interest,
    // 핸드셰이크가 끝났을 때 세션에서 읽은 것. 끝나기 전에는 없다.
    negotiated: Option<Negotiated>,
    // 핸드셰이크 제한 시간.
    timer: Option<TimerId>,
    buf: Vec<u8>,
    start: usize,
    end: usize,
    // 상대가 보내기를 끝냈다.
    eof: bool,
    // 소켓의 읽기와 쓰기를 해 볼 만한가. `WouldBlock`을 받은 쪽은 내려 두고, 그 방향의 이벤트가 오면
    // 올린다(`TlsStream`의 6번 규칙).
    readable: bool,
    writable: bool,
}

impl Conn {
    // 쓰기 이벤트가 왔다. 세션에 남은 암호문을 내보낸다. 소켓이 아직 다 받지 않으면 다음 쓰기 이벤트를 기다린다.
    fn flush(&mut self) -> io::Result<()> {
        match self.tls.flush() {
            Err(e) if e.kind() == ErrorKind::WouldBlock => self.writable = false,
            result => result?,
        }
        Ok(())
    }

    // 쓰기가 막혀 있는가: 스트림이 `WouldBlock`을 돌려준 뒤로 쓰기 이벤트가 오지 않았고, 소켓이 받지 않은
    // 암호문이 세션에 그대로 있다. 그사이 읽는 호출이 암호문을 다 내보냈다면 막혀 있지 않다. 그때는
    // `interest`에서 쓰기가 빠지므로, `interest`를 따라 등록을 바꾸는 핸들러에게는 쓰기 이벤트가 오지 않는다.
    fn blocked(&self) -> bool {
        !self.writable && self.tls.interest().is_writable()
    }

    fn pump(&mut self, mut budget: usize, stats: &Stats) -> io::Result<Turn> {
        if self.negotiated.is_none() {
            // 보낼 것을 소켓이 받지 않았으면 쓰기 이벤트가, 아니면 읽기 이벤트가 와야 핸드셰이크가 나아간다.
            let waits_for_write = self.tls.interest().is_writable();
            if (waits_for_write && !self.writable) || (!waits_for_write && !self.readable) {
                return Ok(Turn::Wait);
            }
            if !self.tls.handshake()? {
                // 답을 소켓이 받지 않았거나, 상대의 다음 메시지가 아직 오지 않았다.
                if self.tls.interest().is_writable() {
                    self.writable = false;
                } else {
                    self.readable = false;
                }
                return Ok(Turn::Wait);
            }
            let Connection::Server(session) = self.tls.connection() else {
                unreachable!("made with TlsStream::server");
            };
            self.negotiated = Some(Negotiated {
                version: session.protocol_version(),
                alpn: session.alpn_protocol().map(<[u8]>::to_vec),
                sni: session.server_name().map(str::to_string),
            });
            if self.tls.buffered_plaintext() > 0 {
                stats.early_plaintext.fetch_add(1, Relaxed);
            }
            // 돌아가지 않고 바로 읽어 본다. 핸드셰이크와 함께 온 평문에는 이벤트가 다시 오지 않는다.
        }
        loop {
            // 돌려보낼 것이나 끝낼 것이 남았는데 쓰기가 막혀 있으면, 쓰기 이벤트를 기다린다.
            if self.blocked() && (self.start < self.end || self.eof) {
                return Ok(Turn::Wait);
            }
            while self.start < self.end {
                match self.tls.write(&self.buf[self.start..self.end]) {
                    Ok(n) => self.start += n,
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {
                        stats.blocked_writes.fetch_add(1, Relaxed);
                        self.writable = false;
                        return Ok(Turn::Wait);
                    }
                    Err(e) => return Err(e),
                }
            }
            if self.eof {
                // 받은 것을 다 돌려보냈다. 이쪽도 보내기를 끝낸다.
                return match self.tls.close_write() {
                    Ok(()) => Ok(Turn::Done),
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {
                        self.writable = false;
                        Ok(Turn::Wait)
                    }
                    Err(e) => Err(e),
                };
            }
            if budget == 0 {
                return Ok(Turn::Yield);
            }
            if !self.readable {
                return Ok(Turn::Wait);
            }
            let max = budget.min(self.buf.len());
            match self.tls.read(&mut self.buf[..max]) {
                Ok(0) => self.eof = true,
                Ok(n) => {
                    (self.start, self.end) = (0, n);
                    budget -= n;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    self.readable = false;
                    return Ok(Turn::Wait);
                }
                Err(e) => return Err(e),
            }
        }
    }
}

struct Echo {
    options: Arc<Options>,
    stats: Arc<Stats>,
    ended: mpsc::Sender<End>,
    // 열쇠는 소켓 번호의 자리(Id::slot)다. 타이머에도 이 값을 싣는다.
    conns: HashMap<usize, Conn>,
}

impl Echo {
    // `flush`면 일하기 전에 세션에 남은 암호문을 내보낸다(쓰기 이벤트의 몫).
    fn pump(&mut self, cx: &mut Context<'_, ()>, id: Id, flush: bool) {
        let Some(conn) = self.conns.get_mut(&id.slot()) else {
            return;
        };
        let handshaking = conn.negotiated.is_none();
        let flushed = match flush {
            true => conn.flush(),
            false => Ok(()),
        };
        let turn = flushed.and_then(|()| conn.pump(cx.turn_budget(), &self.stats));
        if handshaking && conn.negotiated.is_some() {
            if let Some(timer) = conn.timer.take() {
                cx.cancel_timer(timer);
            }
        }
        match turn {
            Ok(Turn::Wait) => {}
            Ok(Turn::Yield) => {
                self.stats.yields.fetch_add(1, Relaxed);
                if conn.tls.buffered_plaintext() > 0 {
                    self.stats.buffered_yields.fetch_add(1, Relaxed);
                }
                cx.request_turn(id);
            }
            Ok(Turn::Done) => {
                let negotiated = conn.negotiated.take().expect("handshake is complete");
                return self.close(cx, id, End::Clean(negotiated));
            }
            Err(e) => return self.close(cx, id, End::Failed(e)),
        }
        if self.options.tracked {
            let wanted = conn.tls.interest();
            if wanted != conn.registered {
                cx.reregister(id, conn.tls.socket_mut(), wanted).unwrap();
                conn.registered = wanted;
                if wanted.is_writable() {
                    let counter = match conn.negotiated {
                        None => &self.stats.handshake_writable,
                        Some(_) => &self.stats.stream_writable,
                    };
                    // 이 수를 본 쪽이 그 앞에 적힌 값(preface)도 보도록 SeqCst로 올린다.
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
            }
        }
    }

    // 등록을 해제하고 연결을 버린 뒤, 어떻게 끝났는지 알린다.
    fn close(&mut self, cx: &mut Context<'_, ()>, id: Id, end: End) {
        let mut conn = self.conns.remove(&id.slot()).expect("a live connection");
        cx.deregister(id, conn.tls.socket_mut()).unwrap();
        if let Some(timer) = conn.timer {
            cx.cancel_timer(timer);
        }
        // 테스트가 먼저 끝나 받는 쪽이 없을 수 있다.
        let _ = self.ended.send(end);
    }
}

impl Handler for Echo {
    type Message = ();

    fn accepted(
        &mut self,
        cx: &mut Context<'_, ()>,
        _listener: usize,
        mut stream: TcpStream,
        _peer: SocketAddr,
    ) {
        SockRef::from(&stream)
            .set_send_buffer_size(SOCKET_BUFFER)
            .unwrap();
        if self.options.fill_socket {
            let chunk = [0; 16 * 1024];
            let mut taken = 0;
            loop {
                match stream.write(&chunk) {
                    Ok(n) => taken += n,
                    Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                    Err(e) => panic!("fill the socket: {e}"),
                }
                assert!(taken < 256 * 1024 * 1024, "the socket never refused");
            }
            self.stats.preface.store(taken, Relaxed);
        }
        let config = Arc::clone(&self.options.config);
        let mut tls = TlsStream::server(stream, config, &[]).unwrap();
        let registered = match self.options.tracked {
            true => Interest::READABLE,
            false => Interest::READABLE | Interest::WRITABLE,
        };
        let id = cx.register(tls.socket_mut(), registered).unwrap();
        let timer = cx.set_timer_after(self.options.handshake_timeout, id.slot());
        let conn = Conn {
            id,
            tls,
            registered,
            negotiated: None,
            timer: Some(timer),
            buf: vec![0; 16 * 1024],
            start: 0,
            end: 0,
            eof: false,
            readable: true,
            writable: true,
        };
        self.conns.insert(id.slot(), conn);
        // 이벤트를 기다리지 않고 핸드셰이크를 한 번 해 본다.
        self.pump(cx, id, false);
    }

    fn ready(&mut self, cx: &mut Context<'_, ()>, id: Id, ready: Ready) {
        self.stats.events.fetch_add(1, Relaxed);
        if let Some(conn) = self.conns.get_mut(&id.slot()) {
            conn.readable |= ready.is_readable();
            conn.writable |= ready.is_writable();
        }
        self.pump(cx, id, ready.is_writable());
    }

    fn turn(&mut self, cx: &mut Context<'_, ()>, id: Id) {
        self.pump(cx, id, false);
    }

    // 핸드셰이크 제한 시간이 다 됐다. `slot`은 타이머를 걸 때 실은 연결의 열쇠다.
    fn timer(&mut self, cx: &mut Context<'_, ()>, timer: TimerId, slot: usize) {
        match self.conns.get(&slot) {
            Some(conn) if conn.timer == Some(timer) => {
                let id = conn.id;
                self.close(cx, id, End::TimedOut);
            }
            // 그 자리의 연결이 이미 닫혔거나, 다른 연결이 그 자리를 쓰고 있다.
            _ => {}
        }
    }
}
