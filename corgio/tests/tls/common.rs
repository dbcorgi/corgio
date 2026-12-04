//! 테스트가 함께 쓰는 것: 테스트할 때 만드는 인증서와 설정, 스트림을 돌리는 핸들러 [`Host`], 런타임 밖의
//! 블로킹 상대, 보낼 데이터. 인증서·설정·블로킹 상대는 옛 준비 방식 TLS 테스트의 도우미에서 필요한 것만 옮겼다.

#![allow(dead_code)]

use corgio::tls::rustls::pki_types::{
    CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName,
};
use corgio::tls::rustls::{
    self, ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection,
    StreamOwned, SupportedProtocolVersion,
};
use corgio::tls::{Progress, StartError, TlsStream};
use corgio::{Buf, Completion, Context, Handler, Sock};
use corgio::{Builder, Io, Runtime};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
use socket2::{Domain, SockRef, Socket, Type};
use std::collections::HashMap;
use std::io::{self, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{mpsc, Arc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// 상대가 답하지 않을 때 테스트가 멈춰 서지 않고 실패하게 하는 제한 시간.
pub const TIMEOUT: Duration = Duration::from_secs(10);

/// 테스트가 고른 길로 설정한 [`Builder`]. 길은 `CORGIO_TEST_IO`(`poll`, `uring`, `auto`, 없으면 `auto`)로
/// 고른다. `tests/runtime/common`의 같은 이름 함수와 같다.
pub fn builder() -> Builder {
    let io = match std::env::var("CORGIO_TEST_IO").as_deref() {
        Err(_) | Ok("auto") => Io::Auto,
        Ok("poll") => Io::Poll,
        Ok("uring") => Io::Uring,
        Ok(other) => panic!("CORGIO_TEST_IO must be poll, uring or auto, not {other:?}"),
    };
    Builder::new().io(io)
}

/// 런타임이 테스트가 요구한 길로 도는지 단언한다(`CORGIO_TEST_REQUIRE_URING=1`이면 io_uring 길,
/// `CORGIO_TEST_IO=poll`이면 poll 길).
pub fn check_io<M>(runtime: &Runtime<M>) {
    if std::env::var("CORGIO_TEST_REQUIRE_URING").as_deref() == Ok("1") {
        assert_eq!(runtime.io(), Io::Uring, "CORGIO_TEST_REQUIRE_URING=1");
    }
    if std::env::var("CORGIO_TEST_IO").as_deref() == Ok("poll") {
        assert_eq!(runtime.io(), Io::Poll, "CORGIO_TEST_IO=poll");
    }
}

/// 블로킹 상대 소켓의 받는 버퍼 크기. 줄여 두어야 루프백에서도 런타임의 보내기가 덜 보내고 끝난다.
pub const SOCKET_BUFFER: usize = 4096;

/// 인증서에 적힌 이름.
pub const NAME: &str = "localhost";

/// 닫기 요청의 토큰에 더하는 비트. 스트림 토큰과 겹치지 않는다.
pub const CLOSE: u64 = 1 << 40;

/// 핸들러가 직접 건 평문 받기의 토큰.
pub const PLAIN: u64 = 1 << 41;

/// 설정에 주는 프로토콜 버전 목록.
pub type Versions = &'static [&'static SupportedProtocolVersion];

/// 켜져 있는 버전을 하나씩. 테스트는 이 목록을 돌며 버전마다 한 번씩 한다.
pub fn versions() -> Vec<Versions> {
    static TLS13: Versions = &[&rustls::version::TLS13];
    #[cfg(feature = "tls12")]
    static TLS12: Versions = &[&rustls::version::TLS12];
    let all = [
        TLS13,
        #[cfg(feature = "tls12")]
        TLS12,
    ];
    all.to_vec()
}

/// 테스트용 인증 기관 하나와 그것이 서명한 [`NAME`]의 인증서 하나.
pub struct Pki {
    ca: CertificateDer<'static>,
    leaf: CertificateDer<'static>,
    key: Vec<u8>,
}

impl Pki {
    pub fn new() -> Pki {
        // 인증 기관마다 이름이 달라야 한다. 이름이 같으면 검증하는 쪽이 다른 기관의 인증서를 "모르는
        // 발급자"가 아니라 "서명이 틀린 것"으로 본다.
        static SERIAL: AtomicUsize = AtomicUsize::new(0);
        let name = format!(
            "corgio completion tls test ca {}",
            SERIAL.fetch_add(1, Relaxed)
        );
        let ca_key = KeyPair::generate().unwrap();
        let mut ca = CertificateParams::new(Vec::new()).unwrap();
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca.distinguished_name.push(DnType::CommonName, name);
        let ca_der = ca.self_signed(&ca_key).unwrap().der().clone();
        let issuer = Issuer::new(ca, ca_key);
        let key = KeyPair::generate().unwrap();
        let leaf = CertificateParams::new(vec![NAME.to_string()]).unwrap();
        let leaf_der = leaf.signed_by(&key, &issuer).unwrap().der().clone();
        Pki {
            ca: ca_der,
            leaf: leaf_der,
            key: key.serialize_der(),
        }
    }

    /// 이 인증서를 내미는 서버 설정.
    pub fn server_config(&self, versions: Versions) -> Arc<ServerConfig> {
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.key.clone()));
        let config = ServerConfig::builder_with_protocol_versions(versions)
            .with_no_client_auth()
            .with_single_cert(vec![self.leaf.clone()], key)
            .unwrap();
        Arc::new(config)
    }

    /// 이 인증 기관만 믿는 클라이언트 설정.
    pub fn client_config(&self, versions: Versions) -> Arc<ClientConfig> {
        let mut roots = RootCertStore::empty();
        roots.add(self.ca.clone()).unwrap();
        let config = ClientConfig::builder_with_protocol_versions(versions)
            .with_root_certificates(roots)
            .with_no_client_auth();
        Arc::new(config)
    }
}

/// 핸들러가 TLS 쪽에서 읽는 법.
#[derive(Clone, Copy, Debug)]
pub struct Policy {
    /// `readable`·`established_now`를 받으면 스스로 읽는다. 거짓이면 테스트가 직접 읽는다.
    pub auto: bool,
    /// 한 번에 읽는 평문의 상한.
    pub chunk: usize,
    /// 한 번 읽으면 다음 차례(`request_turn` 뒤의 `after_completions`)로 넘긴다.
    pub per_turn: bool,
    /// `read`가 `WouldBlock`이면 `resume`을 부른다.
    pub resume: bool,
    /// 읽은 것을 그대로 돌려보내고, 상대의 `close_notify`를 받으면 이쪽도 `close_write`로 끝낸다.
    pub echo: bool,
}

impl Policy {
    pub const ECHO: Policy = Policy {
        auto: true,
        chunk: 64 * 1024,
        per_turn: false,
        resume: true,
        echo: true,
    };
    pub const COLLECT: Policy = Policy {
        echo: false,
        ..Policy::ECHO
    };
    pub const MANUAL: Policy = Policy {
        auto: false,
        ..Policy::COLLECT
    };
}

/// TLS 연결 하나와 그 핸들러 쪽 상태.
pub struct Conn {
    /// 스트림 토큰. 이 연결의 열쇠다.
    pub id: u64,
    pub sock: Sock,
    pub tls: Option<TlsStream>,
    pub policy: Policy,
    /// 연결이 맺어지기를 기다리는 클라이언트 쪽의 설정과 이름.
    pub connecting: Option<(Arc<ClientConfig>, ServerName<'static>)>,
    pub established: bool,
    /// 읽은 평문.
    pub got: Vec<u8>,
    /// `read`가 끝(`Ok(0)`이면 `Ok`)이나 오류로 끝났으면 그 결과.
    pub end: Option<io::Result<()>>,
    /// `connect`, `on_recv`, `resume`이 돌려준 오류.
    pub failed: Option<io::Error>,
    /// 쓸 평문. 맺어진 뒤에, 그리고 `Sent`가 올 때마다 쓴다.
    pub out: Vec<u8>,
    /// 다 쓰면 `close_write`를 부른다.
    pub close_when_drained: bool,
    /// `close_write`를 부른 횟수와 그 결과들.
    pub closed_write: Vec<io::Result<()>>,
    pub write_error: Option<io::Error>,
    /// `needs_buffers`를 받은 횟수.
    pub needs_buffers: usize,
    /// 버퍼가 돌아오면 `resume`한다.
    pub starved: bool,
    /// 다음 차례에 더 읽는다.
    pub more: bool,
    /// `on_done`의 결과.
    pub done: Option<io::Result<()>>,
}

impl Conn {
    fn new(id: u64, sock: Sock, tls: Option<TlsStream>, policy: Policy) -> Conn {
        Conn {
            id,
            sock,
            tls,
            policy,
            connecting: None,
            established: false,
            got: Vec::new(),
            end: None,
            failed: None,
            out: Vec::new(),
            close_when_drained: false,
            closed_write: Vec::new(),
            write_error: None,
            needs_buffers: 0,
            starved: false,
            more: false,
            done: None,
        }
    }

    pub fn tls(&mut self) -> &mut TlsStream {
        self.tls.as_mut().expect("the stream exists")
    }

    fn complete(&mut self, cx: &mut Context<'_, Job>, completion: Completion) {
        if let Some((config, name)) = self.connecting.take() {
            let Completion::Done(result) = completion else {
                panic!("expected the connect result, got {completion:?}");
            };
            match result {
                Ok(()) => {
                    let tls = TlsStream::client(self.sock, config, name, &[], self.id).unwrap();
                    self.tls = Some(tls);
                    let progress = self.tls().start(cx).unwrap();
                    self.apply(cx, progress);
                }
                Err(e) => self.failed = Some(e),
            }
            return;
        }
        let tls = self.tls();
        match completion {
            Completion::Recv(result, _) => match tls.on_recv(cx, result) {
                Ok(progress) => self.apply(cx, progress),
                Err(e) => {
                    self.failed.get_or_insert(e);
                }
            },
            Completion::Sent(result) => {
                let progress = tls.on_sent(cx, result);
                self.write_out(cx);
                self.apply(cx, progress);
            }
            Completion::Done(result) => self.done = Some(tls.on_done(cx, result)),
        }
    }

    pub fn apply(&mut self, cx: &mut Context<'_, Job>, progress: Progress) {
        if progress.needs_buffers {
            self.needs_buffers += 1;
            self.starved = true;
        }
        if progress.established_now {
            self.established = true;
            self.write_out(cx);
        }
        if self.policy.auto && (progress.established_now || progress.readable) {
            self.pump(cx);
        }
    }

    /// 정책대로 읽는다.
    pub fn pump(&mut self, cx: &mut Context<'_, Job>) {
        let mut buf = vec![0; self.policy.chunk];
        while self.end.is_none() && self.failed.is_none() {
            let tls = self.tls.as_mut().expect("the stream exists");
            match tls.read(&mut buf) {
                Ok(0) => {
                    self.end = Some(Ok(()));
                    if self.policy.echo {
                        self.close_when_drained = true;
                        self.write_out(cx);
                    }
                }
                Ok(n) => {
                    self.got.extend_from_slice(&buf[..n]);
                    if self.policy.echo {
                        self.out.extend_from_slice(&buf[..n]);
                        self.write_out(cx);
                    }
                    if self.policy.per_turn {
                        self.more = true;
                        cx.request_turn();
                        return;
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    if !self.policy.resume {
                        return;
                    }
                    match tls.resume(cx) {
                        Ok(progress) => {
                            if progress.needs_buffers {
                                self.needs_buffers += 1;
                                self.starved = true;
                            }
                            if !progress.readable {
                                return;
                            }
                        }
                        Err(e) => self.failed = Some(e),
                    }
                }
                Err(e) => self.end = Some(Err(e)),
            }
        }
    }

    /// 쓸 평문을 쓴다. 다 썼고 `close_when_drained`면 `close_write`를 두 번 부른다(두 번째는 아무것도 더
    /// 보내지 않아야 한다).
    pub fn write_out(&mut self, cx: &mut Context<'_, Job>) {
        let Some(tls) = self.tls.as_mut() else { return };
        if tls.is_handshaking() || self.write_error.is_some() {
            return;
        }
        while !self.out.is_empty() {
            match tls.write(cx, &self.out) {
                Ok(n) => {
                    self.out.drain(..n);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if is_no_buffers(&e) => {
                    self.starved = true;
                    return;
                }
                Err(e) => {
                    self.write_error = Some(e);
                    return;
                }
            }
        }
        if self.close_when_drained && self.closed_write.is_empty() {
            self.closed_write.push(tls.close_write(cx));
            self.closed_write.push(tls.close_write(cx));
        }
    }
}

/// 스레드에서 돌릴 일.
pub struct Job(pub Box<Work>);

pub type Work = dyn for<'a> FnOnce(&mut Host, &mut Context<'a, Job>) + Send;

/// TLS 연결들을 돌리는 핸들러. 받은 연결은 `server`가 있으면 TLS 서버 쪽으로 돌리고, 없으면 `accepted`에
/// 모아 테스트가 다룬다.
pub struct Host {
    pub server: Option<(Arc<ServerConfig>, Policy)>,
    pub conns: HashMap<u64, Conn>,
    next: u64,
    pub accepted: Vec<Sock>,
    /// 닫기 요청의 결과. 열쇠는 그 토큰에서 [`CLOSE`]를 뺀 값이다.
    pub closed: HashMap<u64, io::Result<()>>,
    /// 평문 받기(`PLAIN`)로 받은 바이트.
    pub plain: Option<Vec<u8>>,
    /// 테스트가 쥐고 있는 버퍼.
    pub held: Vec<Buf>,
}

impl Host {
    /// `sock`에 TLS 서버 쪽을 얹고 시작한다. 스트림 토큰(연결의 열쇠)을 돌려준다.
    pub fn serve(
        &mut self,
        cx: &mut Context<'_, Job>,
        sock: Sock,
        config: Arc<ServerConfig>,
        prefix: &[u8],
        policy: Policy,
    ) -> Result<u64, StartError> {
        self.next += 1;
        let id = self.next;
        let tls = TlsStream::server(sock, config, prefix, id)?;
        let mut conn = Conn::new(id, sock, Some(tls), policy);
        let progress = conn.tls().start(cx).unwrap();
        conn.apply(cx, progress);
        self.conns.insert(id, conn);
        Ok(id)
    }

    /// `addr`에 연결하고, 맺어지면 TLS 클라이언트 쪽을 얹어 시작한다. 스트림 토큰을 돌려준다.
    pub fn dial(
        &mut self,
        cx: &mut Context<'_, Job>,
        addr: SocketAddr,
        config: Arc<ClientConfig>,
        name: &str,
        policy: Policy,
    ) -> u64 {
        self.next += 1;
        let id = self.next;
        let sock = cx.connect(addr, id);
        let mut conn = Conn::new(id, sock, None, policy);
        conn.connecting = Some((config, server_name(name)));
        self.conns.insert(id, conn);
        id
    }

    pub fn conn(&mut self, id: u64) -> &mut Conn {
        self.conns.get_mut(&id).expect("a connection with this id")
    }

    /// 연결의 소켓을 닫는다(스트림 토큰이 아닌 토큰으로). 결과는 `closed[&id]`에 온다.
    pub fn close(&mut self, cx: &mut Context<'_, Job>, id: u64) {
        let sock = self.conn(id).sock;
        cx.close(sock, id | CLOSE);
    }
}

impl Handler for Host {
    type Message = Job;

    fn accepted(&mut self, cx: &mut Context<'_, Job>, _listener: usize, sock: Sock) {
        match self.server.clone() {
            Some((config, policy)) => {
                self.serve(cx, sock, config, &[], policy).unwrap();
            }
            None => self.accepted.push(sock),
        }
    }

    fn completed(&mut self, cx: &mut Context<'_, Job>, token: u64, completion: Completion) {
        if token & CLOSE != 0 {
            let Completion::Done(result) = completion else {
                panic!("expected the close result, got {completion:?}");
            };
            self.closed.insert(token & !CLOSE, result);
            return;
        }
        if token == PLAIN {
            if let Completion::Recv(Ok(Some(buf)), _) = completion {
                self.plain = Some(cx.bytes(&buf).to_vec());
                cx.release(buf);
            }
            return;
        }
        self.conn(token).complete(cx, completion);
    }

    fn after_completions(&mut self, cx: &mut Context<'_, Job>) {
        for conn in self.conns.values_mut() {
            if std::mem::take(&mut conn.more) {
                conn.pump(cx);
            }
            if conn.starved && cx.free_buffers() > 0 {
                conn.starved = false;
                match conn.tls().resume(cx) {
                    Ok(progress) => {
                        conn.write_out(cx);
                        conn.apply(cx, progress);
                    }
                    Err(e) => conn.failed = Some(e),
                }
            }
        }
    }

    fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
        (job.0)(self, cx);
    }
}

/// 테스트가 띄운 런타임(스레드 하나, 리슨 소켓 하나). 멈추고 기다리는 데 제한 시간이 있고, 테스트가 실패해
/// 그냥 버려질 때는 기다리지 않는다.
pub struct Server(Option<Runtime<Job>>);

impl Server {
    /// 받은 연결을 `server`대로 다루는 런타임을 띄운다.
    pub fn start(server: Option<(Arc<ServerConfig>, Policy)>) -> Server {
        let started = Server::launch(builder(), server);
        check_io(started.runtime());
        started
    }

    /// poll 길로 띄운다. 길에 따라 달라지는 것에 기대는 poll 전용 테스트가 쓴다.
    pub fn start_poll(server: Option<(Arc<ServerConfig>, Policy)>) -> Server {
        Server::launch(Builder::new().io(Io::Poll), server)
    }

    fn launch(builder: Builder, server: Option<(Arc<ServerConfig>, Policy)>) -> Server {
        let runtime = builder
            .threads(1)
            .listen("127.0.0.1:0".parse().unwrap())
            .start(move |_cx| Host {
                server: server.clone(),
                conns: HashMap::new(),
                next: 0,
                accepted: Vec::new(),
                closed: HashMap::new(),
                plain: None,
                held: Vec::new(),
            })
            .unwrap();
        Server(Some(runtime))
    }

    fn runtime(&self) -> &Runtime<Job> {
        self.0.as_ref().expect("the runtime is running")
    }

    pub fn addr(&self) -> SocketAddr {
        self.runtime().local_addrs()[0]
    }

    /// 런타임 스레드에서 `f`를 돌리고 그 값을 받아 온다.
    pub fn call<R: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Host, &mut Context<'_, Job>) -> R + Send + 'static,
    ) -> R {
        let (reply, answer) = mpsc::channel();
        let job = Job(Box::new(move |host, cx| reply.send(f(host, cx)).unwrap()));
        assert!(self.runtime().handle().send(0, job).is_ok());
        answer.recv_timeout(TIMEOUT).unwrap()
    }

    /// `done`이 참이 될 때까지 런타임 스레드에 묻는다.
    pub fn wait(&self, what: &str, done: impl Fn(&mut Host) -> bool + Clone + Send + 'static) {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let done = done.clone();
            if self.call(move |host, _cx| done(host)) {
                return;
            }
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            thread::sleep(Duration::from_millis(2));
        }
    }

    /// 연결 하나가 생길 때까지 기다려 그 열쇠를 돌려준다.
    pub fn first_conn(&self) -> u64 {
        self.wait("a connection", |host| !host.conns.is_empty());
        self.call(|host, _cx| *host.conns.keys().min().unwrap())
    }

    /// 받은 소켓 하나를 기다린다(`server`가 없을 때).
    pub fn accepted(&self) -> Sock {
        self.wait("an accepted socket", |host| !host.accepted.is_empty());
        self.call(|host, _cx| host.accepted[0])
    }

    /// 런타임을 멈추고 끝나기를 기다린다.
    pub fn stop(mut self) {
        let runtime = self.0.take().expect("the runtime is running");
        runtime.stop();
        let (finished, joined) = mpsc::channel();
        let waiter = thread::spawn(move || {
            let _ = finished.send(runtime.join());
        });
        match joined.recv_timeout(TIMEOUT) {
            Ok(result) => result.unwrap(),
            Err(mpsc::RecvTimeoutError::Timeout) => panic!("the runtime did not stop in time"),
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                std::panic::resume_unwind(waiter.join().unwrap_err())
            }
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            thread::spawn(move || drop(runtime));
        }
    }
}

/// [`ServerName`]으로 바꾼다.
pub fn server_name(name: &str) -> ServerName<'static> {
    ServerName::try_from(name.to_string()).unwrap()
}

/// TCP로 연결한다. 받는 버퍼는 [`SOCKET_BUFFER`]이고, 연결, 읽기, 쓰기에 모두 제한 시간이 걸려 있다.
pub fn connect(addr: SocketAddr) -> TcpStream {
    let socket = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
    socket.set_recv_buffer_size(SOCKET_BUFFER).unwrap();
    socket.connect_timeout(&addr.into(), TIMEOUT).unwrap();
    let stream = TcpStream::from(socket);
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(TIMEOUT)).unwrap();
    stream
}

pub type BlockingClient = StreamOwned<ClientConnection, TcpStream>;
pub type BlockingServer = StreamOwned<ServerConnection, TcpStream>;

/// 런타임에 TCP로 붙고 그 위에 블로킹 TLS 클라이언트를 얹는다. 핸드셰이크는 첫 읽기나 쓰기에서 일어난다.
pub fn client(addr: SocketAddr, config: Arc<ClientConfig>) -> BlockingClient {
    let conn = ClientConnection::new(config, server_name(NAME)).unwrap();
    StreamOwned::new(conn, connect(addr))
}

/// 블로킹 클라이언트의 핸드셰이크를 끝낸다.
pub fn finish_handshake(client: &mut BlockingClient) -> io::Result<()> {
    while client.conn.is_handshaking() {
        client.conn.complete_io(&mut client.sock)?;
    }
    Ok(())
}

/// `send`를 다 보내고 `close_notify`로 보내기를 끝낸 뒤, 상대가 `close_notify`로 끝낼 때까지 받은 평문을 모두
/// 돌려준다. 쓸 수 있는 동안에는 쓰기만 하고, 쓰기가 막혔을 때만 조금 읽는다.
pub fn exchange(client: &mut BlockingClient, send: &[u8]) -> io::Result<Vec<u8>> {
    finish_handshake(client)?;
    let (conn, sock) = (&mut client.conn, &mut client.sock);
    sock.set_nonblocking(true)?;
    let deadline = Instant::now() + 6 * TIMEOUT;
    let mut received = Vec::new();
    let mut buf = vec![0; 64 * 1024];
    let mut sent = 0;
    let mut closed = false;
    loop {
        let mut progress = false;
        if sent < send.len() {
            let taken = conn.writer().write(&send[sent..])?;
            sent += taken;
            progress |= taken > 0;
        } else if !closed {
            conn.send_close_notify();
            closed = true;
        }
        while conn.wants_write() {
            match conn.write_tls(sock) {
                Ok(_) => progress = true,
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) => return Err(e),
            }
        }
        if progress {
            continue;
        }
        match conn.read_tls(sock) {
            Ok(0) => {}
            Ok(_) => {
                conn.process_new_packets()
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, e))?;
                progress = true;
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => {}
            Err(e) => return Err(e),
        }
        loop {
            match conn.reader().read(&mut buf) {
                Ok(0) => return Ok(received),
                Ok(n) => received.extend_from_slice(&buf[..n]),
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) => return Err(e),
            }
        }
        if !progress {
            assert!(
                Instant::now() < deadline,
                "the peer stopped making progress"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }
}

/// 런타임 밖의 블로킹 TLS 서버. 연결을 하나 받아 `serve`에 넘기고, 그 결과를 스레드의 결과로 돌려준다.
pub fn blocking_server<T, F>(
    config: Arc<ServerConfig>,
    serve: F,
) -> (SocketAddr, JoinHandle<io::Result<T>>)
where
    T: Send + 'static,
    F: FnOnce(&mut BlockingServer) -> io::Result<T> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    SockRef::from(&listener)
        .set_recv_buffer_size(SOCKET_BUFFER)
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let thread = thread::spawn(move || {
        let (stream, _) = listener.accept()?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        let conn = ServerConnection::new(config).unwrap();
        serve(&mut StreamOwned::new(conn, stream))
    });
    (addr, thread)
}

/// 받은 것을 그대로 돌려보내다가, 상대가 `close_notify`로 끝내면 이쪽도 `close_notify`로 끝내는 블로킹
/// 서버의 몸통. 돌려보낸 바이트 수를 돌려준다.
pub fn echo_until_closed(server: &mut BlockingServer) -> io::Result<usize> {
    let mut buf = vec![0; 16 * 1024];
    let mut echoed = 0;
    loop {
        match server.read(&mut buf)? {
            0 => break,
            n => {
                server.write_all(&buf[..n])?;
                echoed += n;
            }
        }
    }
    server.conn.send_close_notify();
    server.flush()?;
    Ok(echoed)
}

/// 테스트마다 같은 내용이 나오는 의사 난수 바이트(xorshift).
pub fn payload(len: usize) -> Vec<u8> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

/// 4바이트마다 순서 번호(빅 엔디언)를 적은 `len`바이트. 바이트를 잃거나 겹치면 그 자리에서 번호가 어긋난다.
pub fn numbered(len: usize) -> Vec<u8> {
    (0..len.div_ceil(4) as u32)
        .flat_map(u32::to_be_bytes)
        .take(len)
        .collect()
}

/// 오류에 싸인 TLS 오류를 꺼낸다.
pub fn tls_error(error: &io::Error) -> Option<&rustls::Error> {
    error.get_ref()?.downcast_ref()
}

/// 오류가 버퍼 부족(`ENOBUFS`, Windows에서는 `WSAENOBUFS`)인가.
pub fn is_no_buffers(error: &io::Error) -> bool {
    #[cfg(unix)]
    let code = libc::ENOBUFS;
    #[cfg(windows)]
    let code = windows_sys::Win32::Networking::WinSock::WSAENOBUFS;
    error.raw_os_error() == Some(code)
}

/// 평문, `close_notify`, TLS가 아닌 16바이트를 이은 바이트열과 그 평문. `aligned`면 `close_notify` 레코드가
/// 4096바이트(세션이 `read_tls` 한 번에 받는 양)에서 끝나도록 평문의 길이를 맞춘다. 레코드 하나에 덧붙는 크기는
/// 평문 길이와 상관없으므로 첫 레코드로 잰다. `aligned`가 아니면 rustls가 `close_notify`와 같은 `read_tls`에 든
/// 16바이트를 말없이 버리고, `aligned`면 16바이트가 다음 `read_tls`로 남아 스트림의 `Ok(0)` 갈래를 탄다.
pub fn close_notify_then_junk(conn: &mut ClientConnection, aligned: bool) -> (Vec<u8>, Vec<u8>) {
    const FIRST: usize = 1000;
    let mut plain = payload(FIRST);
    conn.writer().write_all(&plain).unwrap();
    let mut wire = Vec::new();
    while conn.wants_write() {
        conn.write_tls(&mut wire).unwrap();
    }
    if aligned {
        let overhead = wire.len() - FIRST;
        // 둘째 레코드(평문 rest)와 close_notify 레코드(경보 2바이트)를 더해 4096이 되게 한다.
        let rest = 4096 - wire.len() - overhead - (overhead + 2);
        let second = vec![b'p'; rest];
        conn.writer().write_all(&second).unwrap();
        plain.extend_from_slice(&second);
    }
    conn.send_close_notify();
    while conn.wants_write() {
        conn.write_tls(&mut wire).unwrap();
    }
    if aligned {
        assert_eq!(wire.len(), 4096, "records grow by a fixed size");
    }
    wire.extend_from_slice(&[0xab; 16]);
    (wire, plain)
}
