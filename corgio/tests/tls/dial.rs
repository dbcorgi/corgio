//! 런타임 쪽 TLS 클라이언트. 메시지로 받은 주소에 붙어 TLS를 맺고, 준 바이트를 다 보낸 뒤 보내기를
//! 끝내고, 상대가 끝낼 때까지 받은 평문을 모아 런타임 밖으로 돌려준다. 소켓의 보내는 버퍼는
//! `SOCKET_BUFFER`로 줄여 쓰기가 쉽게 막히게 한다.

use crate::common::{self, Running, SOCKET_BUFFER, TIMEOUT};
use corgio::mio::net::TcpStream;
use corgio::mio::Interest;
use corgio::tls::rustls::pki_types::CertificateDer;
use corgio::tls::rustls::{ClientConfig, ProtocolVersion};
use corgio::tls::TlsStream;
use corgio::{Builder, Context, Handler, Id, Ready, TimerId};
use socket2::SockRef;
use std::collections::HashMap;
use std::io::{self, ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{mpsc, Arc};
use std::time::Duration;

// 런타임에 보내는 메시지: 이 연결을 하나 열어라.
struct Dial {
    addr: SocketAddr,
    config: Arc<ClientConfig>,
    name: &'static str,
    send: Vec<u8>,
    // 연결과 핸드셰이크가 이 시간 안에 끝나지 않으면 닫는다.
    timeout: Duration,
    reply: mpsc::Sender<Outcome>,
}

/// 연결 하나의 결과.
#[derive(Debug)]
pub struct Outcome {
    /// 끝날 때까지 받은 평문.
    pub received: Vec<u8>,
    /// 상대가 `close_notify`로 끝냈으면 `Ok`. 오류로 끝났으면 그 오류이고, 연결과 핸드셰이크가 제한
    /// 시간을 넘겼으면 `TimedOut`이다.
    pub end: io::Result<()>,
    /// 핸드셰이크가 끝났을 때 세션에서 읽은 것. 끝나지 못했으면 없다.
    pub negotiated: Option<Negotiated>,
}

/// 핸드셰이크가 끝났을 때 세션에서 읽은 것.
#[derive(Debug)]
pub struct Negotiated {
    pub version: Option<ProtocolVersion>,
    pub alpn: Option<Vec<u8>>,
    pub peer_certificates: Vec<CertificateDer<'static>>,
}

/// 띄운 클라이언트 런타임.
pub struct Client {
    runtime: Running<Dial>,
    /// 차례 예산을 다 써서 물러난 횟수.
    pub yields: Arc<AtomicUsize>,
    /// 쓰는 호출(`write`, `flush`, `close_write`)이 `WouldBlock`을 돌려준 횟수. 소켓이 암호문을 받지
    /// 않은 것이 이 셋 가운데 어느 호출에서 드러날지는 스트림이 세션에 쌓아 둔 양과 이벤트의 때에
    /// 달렸으므로 모두 센다.
    pub blocked_writes: Arc<AtomicUsize>,
}

impl Client {
    /// 스레드 하나, 차례 예산 4096바이트로 띄운다.
    pub fn start() -> Client {
        let yields = Arc::new(AtomicUsize::new(0));
        let blocked_writes = Arc::new(AtomicUsize::new(0));
        let counters = (Arc::clone(&yields), Arc::clone(&blocked_writes));
        let runtime = Builder::new()
            .threads(1)
            .turn_budget(4096)
            .start(move |_cx| Dialer {
                yields: Arc::clone(&counters.0),
                blocked_writes: Arc::clone(&counters.1),
                conns: HashMap::new(),
            })
            .unwrap();
        Client {
            runtime: Running::new(runtime),
            yields,
            blocked_writes,
        }
    }

    /// `addr`에 붙어 `name`으로 TLS를 맺고 `send`를 보낸다. 결과는 돌려받은 통로로 한 번 온다.
    pub fn dial(
        &self,
        addr: SocketAddr,
        config: Arc<ClientConfig>,
        name: &'static str,
        send: Vec<u8>,
        timeout: Duration,
    ) -> mpsc::Receiver<Outcome> {
        let (reply, outcome) = mpsc::channel();
        let dial = Dial {
            addr,
            config,
            name,
            send,
            timeout,
            reply,
        };
        assert!(self.runtime.runtime().handle().send(0, dial).is_ok());
        outcome
    }

    /// 런타임을 멈추고 끝나기를 기다린다. 핸들러가 패닉했으면 여기서 다시 일어난다.
    pub fn stop(self) {
        self.runtime.stop();
    }
}

/// 결과를 기다린다. 제한 시간 안에 오지 않으면 패닉한다.
pub fn outcome(receiver: &mpsc::Receiver<Outcome>) -> Outcome {
    receiver
        .recv_timeout(6 * TIMEOUT)
        .expect("the connection did not end in time")
}

// 한 차례가 어떻게 끝났는지.
enum Turn {
    // 소켓의 다음 이벤트를 기다린다.
    Wait,
    // 차례 예산을 다 썼다.
    Yield,
    // 상대가 보내기를 끝냈다.
    Done,
}

struct Conn {
    id: Id,
    tls: TlsStream,
    // TCP 연결이 맺어졌다.
    connected: bool,
    negotiated: Option<Negotiated>,
    // 연결과 핸드셰이크의 제한 시간.
    timer: Option<TimerId>,
    send: Vec<u8>,
    sent: usize,
    received: Vec<u8>,
    reply: mpsc::Sender<Outcome>,
    // 소켓의 읽기와 쓰기를 해 볼 만한가. `WouldBlock`을 받은 쪽은 내려 두고, 그 방향의 이벤트가 오면
    // 올린다(`TlsStream`의 6번 규칙).
    readable: bool,
    writable: bool,
}

impl Conn {
    // 쓰기 이벤트가 왔다. 세션에 남은 암호문을 내보낸다. 소켓이 아직 다 받지 않으면 다음 쓰기 이벤트를 기다린다.
    // 맺어지기 전의 소켓에는 쓰지 않는다. 그때의 쓰기 이벤트는 맺어졌다는 뜻이고 내보낼 것도 아직 없다.
    fn flush(&mut self, blocked_writes: &AtomicUsize) -> io::Result<()> {
        if self.connected {
            match self.tls.flush() {
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    blocked_writes.fetch_add(1, Relaxed);
                    self.writable = false;
                }
                result => result?,
            }
        }
        Ok(())
    }

    // 쓰기가 막혀 있는가: 스트림이 `WouldBlock`을 돌려준 뒤로 쓰기 이벤트가 오지 않았고, 소켓이 받지 않은
    // 암호문이 세션에 그대로 있다. 그사이 읽는 호출이 암호문을 다 내보냈다면 막혀 있지 않다.
    fn blocked(&self) -> bool {
        !self.writable && self.tls.interest().is_writable()
    }

    fn pump(&mut self, mut budget: usize, blocked_writes: &AtomicUsize) -> io::Result<Turn> {
        if self.negotiated.is_none() {
            if !self.connected {
                // 맺어지기 전의 소켓에는 쓰지 않는다. 맺어졌다는 사실은 쓰기 이벤트 뒤에 확인된다.
                if !common::connected(self.tls.socket())? {
                    return Ok(Turn::Wait);
                }
                self.connected = true;
            }
            // 보낼 것이 소켓에 막혀 있으면 쓰기 이벤트가, 아니면 읽기 이벤트가 와야 핸드셰이크가 나아간다.
            let waiting_for_write = self.tls.interest().is_writable();
            if (waiting_for_write && !self.writable) || (!waiting_for_write && !self.readable) {
                return Ok(Turn::Wait);
            }
            if !self.tls.handshake()? {
                if self.tls.interest().is_writable() {
                    self.writable = false;
                } else {
                    self.readable = false;
                }
                return Ok(Turn::Wait);
            }
            let session = self.tls.connection();
            self.negotiated = Some(Negotiated {
                version: session.protocol_version(),
                alpn: session.alpn_protocol().map(<[u8]>::to_vec),
                peer_certificates: session.peer_certificates().unwrap_or_default().to_vec(),
            });
            // 돌아가지 않고 바로 쓰고 읽어 본다.
        }
        while !self.blocked() && self.sent < self.send.len() {
            if budget == 0 {
                return Ok(Turn::Yield);
            }
            let max = budget.min(self.send.len() - self.sent);
            match self.tls.write(&self.send[self.sent..self.sent + max]) {
                Ok(n) => {
                    self.sent += n;
                    budget -= n;
                }
                // 쓰기가 막혀도 읽기는 계속한다.
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    blocked_writes.fetch_add(1, Relaxed);
                    self.writable = false;
                }
                Err(e) => return Err(e),
            }
        }
        if !self.blocked() && self.sent == self.send.len() {
            // 다 보냈다. 보내기를 끝낸다. 암호문이 남았으면 쓰기 이벤트에 부르는 flush가 마저 내보낸다.
            match self.tls.close_write() {
                Ok(()) => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    blocked_writes.fetch_add(1, Relaxed);
                    self.writable = false;
                }
                Err(e) => return Err(e),
            }
        }
        let mut buf = [0; 16 * 1024];
        loop {
            if budget == 0 {
                return Ok(Turn::Yield);
            }
            if !self.readable {
                return Ok(Turn::Wait);
            }
            let max = budget.min(buf.len());
            match self.tls.read(&mut buf[..max]) {
                Ok(0) => return Ok(Turn::Done),
                Ok(n) => {
                    self.received.extend_from_slice(&buf[..n]);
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

struct Dialer {
    yields: Arc<AtomicUsize>,
    blocked_writes: Arc<AtomicUsize>,
    // 열쇠는 소켓 번호의 자리(Id::slot)다. 타이머에도 이 값을 싣는다.
    conns: HashMap<usize, Conn>,
}

impl Dialer {
    // `flush`면 일하기 전에 세션에 남은 암호문을 내보낸다(쓰기 이벤트의 몫).
    fn pump(&mut self, cx: &mut Context<'_, Dial>, id: Id, flush: bool) {
        let Some(conn) = self.conns.get_mut(&id.slot()) else {
            return;
        };
        let handshaking = conn.negotiated.is_none();
        let flushed = match flush {
            true => conn.flush(&self.blocked_writes),
            false => Ok(()),
        };
        let turn = flushed.and_then(|()| conn.pump(cx.turn_budget(), &self.blocked_writes));
        if handshaking && conn.negotiated.is_some() {
            if let Some(timer) = conn.timer.take() {
                cx.cancel_timer(timer);
            }
        }
        match turn {
            Ok(Turn::Wait) => {}
            Ok(Turn::Yield) => {
                self.yields.fetch_add(1, Relaxed);
                cx.request_turn(id);
            }
            Ok(Turn::Done) => self.close(cx, id, Ok(())),
            Err(e) => self.close(cx, id, Err(e)),
        }
    }

    // 등록을 해제하고 연결을 버린 뒤, 결과를 알린다.
    fn close(&mut self, cx: &mut Context<'_, Dial>, id: Id, end: io::Result<()>) {
        let mut conn = self.conns.remove(&id.slot()).expect("a live connection");
        cx.deregister(id, conn.tls.socket_mut()).unwrap();
        if let Some(timer) = conn.timer {
            cx.cancel_timer(timer);
        }
        let outcome = Outcome {
            received: conn.received,
            end,
            negotiated: conn.negotiated,
        };
        // 테스트가 먼저 끝나 받는 쪽이 없을 수 있다.
        let _ = conn.reply.send(outcome);
    }
}

impl Handler for Dialer {
    type Message = Dial;

    fn message(&mut self, cx: &mut Context<'_, Dial>, dial: Dial) {
        let socket = TcpStream::connect(dial.addr).unwrap();
        socket.set_nodelay(true).unwrap();
        SockRef::from(&socket)
            .set_send_buffer_size(SOCKET_BUFFER)
            .unwrap();
        let name = common::server_name(dial.name);
        let mut tls = TlsStream::client(socket, dial.config, name, &[]).unwrap();
        let both = Interest::READABLE | Interest::WRITABLE;
        let id = cx.register(tls.socket_mut(), both).unwrap();
        let conn = Conn {
            id,
            tls,
            connected: false,
            negotiated: None,
            timer: Some(cx.set_timer_after(dial.timeout, id.slot())),
            send: dial.send,
            sent: 0,
            received: Vec::new(),
            reply: dial.reply,
            readable: true,
            writable: true,
        };
        self.conns.insert(id.slot(), conn);
    }

    fn ready(&mut self, cx: &mut Context<'_, Dial>, id: Id, ready: Ready) {
        if let Some(conn) = self.conns.get_mut(&id.slot()) {
            conn.tls.ready(ready);
            conn.readable |= ready.is_readable();
            conn.writable |= ready.is_writable();
        }
        self.pump(cx, id, ready.is_writable());
    }

    fn turn(&mut self, cx: &mut Context<'_, Dial>, id: Id) {
        self.pump(cx, id, false);
    }

    // 연결과 핸드셰이크의 제한 시간이 다 됐다. `slot`은 타이머를 걸 때 실은 연결의 열쇠다.
    fn timer(&mut self, cx: &mut Context<'_, Dial>, timer: TimerId, slot: usize) {
        match self.conns.get(&slot) {
            Some(conn) if conn.timer == Some(timer) => {
                let id = conn.id;
                self.close(cx, id, Err(ErrorKind::TimedOut.into()));
            }
            // 그 자리의 연결이 이미 닫혔거나, 다른 연결이 그 자리를 쓰고 있다.
            _ => {}
        }
    }
}
