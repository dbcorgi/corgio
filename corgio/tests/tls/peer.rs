//! 옛 준비 방식 TLS 테스트에서 옮긴 테스트(`handshake`, `midstream`, `pair`)가 쓰는 것: 인증서를 키우고 ALPN을
//! 고를 수 있는 [`Certs`], 핸드셰이크 제한 시간과 핸드셰이크 중의 보내기 수를 적는 핸들러 [`Peer`]와 그것을
//! 돌리는 런타임 [`PeerRuntime`]. [`crate::common::Host`]는 이것들을 적지 않아 따로 둔다.

#![allow(dead_code)]

use crate::common::{
    builder, check_io, is_no_buffers, server_name, BlockingClient, Versions, CLOSE, NAME,
    SOCKET_BUFFER, TIMEOUT,
};
use corgio::tls::rustls::pki_types::{
    CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName,
};
use corgio::tls::rustls::{ClientConfig, RootCertStore, ServerConfig};
use corgio::tls::{Progress, TlsStream};
use corgio::{Completion, Context, Handler, Runtime, Sock, TimerId};
use rcgen::{BasicConstraints, CertificateParams, CustomExtension, DnType, IsCa, Issuer, KeyPair};
use socket2::SockRef;
use std::collections::HashMap;
use std::io::{self, ErrorKind, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

/// 테스트용 인증 기관 하나와 그것이 서명한 [`NAME`]의 인증서 하나.
pub struct Certs {
    ca: CertificateDer<'static>,
    /// 서버가 내미는 인증서.
    pub leaf: CertificateDer<'static>,
    key: Vec<u8>,
}

impl Certs {
    /// 새로 만든다. `padding`이 0이 아니면 인증서에 그만큼의 확장을 넣어 인증서를 키운다. 그러면
    /// 핸드셰이크에서 서버가 보내는 답이 그만큼 커진다.
    pub fn new(padding: usize) -> Certs {
        // 인증 기관마다 이름이 달라야 한다. 이름이 같으면 검증하는 쪽이 다른 기관의 인증서를 "모르는
        // 발급자"가 아니라 "서명이 틀린 것"으로 본다.
        static SERIAL: AtomicUsize = AtomicUsize::new(0);
        let name = format!("corgio moved tls test ca {}", SERIAL.fetch_add(1, Relaxed));
        let ca_key = KeyPair::generate().unwrap();
        let mut ca = CertificateParams::new(Vec::new()).unwrap();
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca.distinguished_name.push(DnType::CommonName, name);
        let ca_der = ca.self_signed(&ca_key).unwrap().der().clone();
        let issuer = Issuer::new(ca, ca_key);

        let key = KeyPair::generate().unwrap();
        let mut leaf = CertificateParams::new(vec![NAME.to_string()]).unwrap();
        if padding > 0 {
            // 아무도 쓰지 않는 사설 OID다. 검증하는 쪽은 모르는 확장을 건너뛴다.
            let oid = [1, 3, 6, 1, 4, 1, 55555, 1];
            let extension = CustomExtension::from_oid_content(&oid, vec![0; padding]);
            leaf.custom_extensions.push(extension);
        }
        let leaf_der = leaf.signed_by(&key, &issuer).unwrap().der().clone();
        Certs {
            ca: ca_der,
            leaf: leaf_der,
            key: key.serialize_der(),
        }
    }

    /// 이 인증서를 내미는 서버 설정. ALPN으로 `alpn`을 받는다.
    pub fn server_config(&self, versions: Versions, alpn: &[&[u8]]) -> Arc<ServerConfig> {
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.key.clone()));
        let mut config = ServerConfig::builder_with_protocol_versions(versions)
            .with_no_client_auth()
            .with_single_cert(vec![self.leaf.clone()], key)
            .unwrap();
        config.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();
        Arc::new(config)
    }

    /// 이 인증 기관만 믿는 클라이언트 설정. ALPN으로 `alpn`을 내민다.
    pub fn client_config(&self, versions: Versions, alpn: &[&[u8]]) -> Arc<ClientConfig> {
        let mut roots = RootCertStore::empty();
        roots.add(self.ca.clone()).unwrap();
        let mut config = ClientConfig::builder_with_protocol_versions(versions)
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();
        Arc::new(config)
    }
}

/// 맺어진 연결에서 핸들러가 하는 일.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// 읽은 것을 그대로 돌려보내고, 상대의 `close_notify`를 받으면 이쪽도 `close_write`로 끝낸다.
    Echo,
    /// 읽은 것을 모은다.
    Collect,
    /// 읽지 않는다. 테스트가 스트림을 직접 다룬다.
    Manual,
}

/// TLS 연결 하나와 그 핸들러 쪽 상태.
pub struct Link {
    pub sock: Sock,
    pub tls: Option<TlsStream>,
    pub mode: Mode,
    /// 연결이 맺어지기를 기다리는 클라이언트 쪽의 설정과 이름.
    connecting: Option<(Arc<ClientConfig>, ServerName<'static>)>,
    pub established: bool,
    /// 읽은 평문.
    pub got: Vec<u8>,
    /// `read`가 끝(`Ok(0)`이면 `Ok`)이나 오류로 끝났으면 그 결과.
    pub end: Option<io::Result<()>>,
    /// 연결 맺기, `start`, `on_recv`, `resume`이 돌려준 오류.
    pub failed: Option<io::Error>,
    /// 쓸 평문. 맺어진 뒤에, 그리고 `Sent`가 올 때마다 쓴다.
    pub out: Vec<u8>,
    /// 다 쓰면 `close_write`를 부른다.
    pub close_when_drained: bool,
    closed_write: bool,
    pub write_error: Option<io::Error>,
    /// `on_done`의 결과.
    pub done: Option<io::Result<()>>,
    /// 핸드셰이크 제한 시간에 걸려 닫았다.
    pub timed_out: bool,
    /// 핸드셰이크 중에 온 `Sent` 완료의 수.
    pub handshake_sends: usize,
    /// `established_now`를 받았을 때 세션에 평문이 이미 들어 있던 횟수.
    pub plaintext_at_establish: usize,
    /// 버퍼가 돌아오면 `resume`한다.
    starved: bool,
}

impl Link {
    fn new(sock: Sock, tls: Option<TlsStream>, mode: Mode) -> Link {
        Link {
            sock,
            tls,
            mode,
            connecting: None,
            established: false,
            got: Vec::new(),
            end: None,
            failed: None,
            out: Vec::new(),
            close_when_drained: false,
            closed_write: false,
            write_error: None,
            done: None,
            timed_out: false,
            handshake_sends: 0,
            plaintext_at_establish: 0,
            starved: false,
        }
    }

    pub fn tls(&mut self) -> &mut TlsStream {
        self.tls.as_mut().expect("the stream exists")
    }

    // 스트림 토큰으로 온 완료를 넘긴다(핸들러 규칙 1번).
    fn complete(&mut self, cx: &mut Context<'_, PeerJob>, id: u64, completion: Completion) {
        if let Some((config, name)) = self.connecting.take() {
            let Completion::Done(result) = completion else {
                panic!("expected the connect result, got {completion:?}");
            };
            match result {
                Ok(()) => {
                    let tls = TlsStream::client(self.sock, config, name, &[], id).unwrap();
                    self.tls = Some(tls);
                    let progress = self.tls().start(cx);
                    self.progress(cx, progress);
                }
                Err(e) => self.failed = Some(e),
            }
            return;
        }
        match completion {
            Completion::Recv(result, _) => {
                let progress = self.tls().on_recv(cx, result);
                self.progress(cx, progress);
            }
            Completion::Sent(result) => {
                if self.tls().is_handshaking() {
                    self.handshake_sends += 1;
                }
                let progress = self.tls().on_sent(cx, result);
                self.write_out(cx);
                self.apply(cx, progress);
            }
            Completion::Done(result) => self.done = Some(self.tls().on_done(cx, result)),
        }
    }

    fn progress(&mut self, cx: &mut Context<'_, PeerJob>, progress: io::Result<Progress>) {
        match progress {
            Ok(progress) => self.apply(cx, progress),
            Err(e) => {
                self.failed.get_or_insert(e);
            }
        }
    }

    fn apply(&mut self, cx: &mut Context<'_, PeerJob>, progress: Progress) {
        self.starved |= progress.needs_buffers;
        if progress.established_now {
            if self.tls().buffered_plaintext() > 0 {
                self.plaintext_at_establish += 1;
            }
            // 핸들러 규칙 2번: 맺어진 자리에서 읽고 미뤄 둔 것을 쓴다.
            self.established = true;
            self.write_out(cx);
        }
        if self.mode != Mode::Manual && (progress.established_now || progress.readable) {
            self.pump(cx);
        }
    }

    // 핸들러 규칙 3번: `WouldBlock`까지 읽고 `resume`한다.
    fn pump(&mut self, cx: &mut Context<'_, PeerJob>) {
        let mut buf = vec![0; 64 * 1024];
        while self.end.is_none() && self.failed.is_none() {
            match self.tls().read(&mut buf) {
                Ok(0) => {
                    self.end = Some(Ok(()));
                    if self.mode == Mode::Echo {
                        self.close_when_drained = true;
                        self.write_out(cx);
                    }
                }
                Ok(n) => {
                    self.got.extend_from_slice(&buf[..n]);
                    if self.mode == Mode::Echo {
                        self.out.extend_from_slice(&buf[..n]);
                        self.write_out(cx);
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => match self.tls().resume(cx) {
                    Ok(progress) => {
                        self.starved |= progress.needs_buffers;
                        if !progress.readable {
                            return;
                        }
                    }
                    Err(e) => self.failed = Some(e),
                },
                Err(e) => self.end = Some(Err(e)),
            }
        }
    }

    /// 쓸 평문을 쓴다. 다 썼고 `close_when_drained`면 `close_write`를 부른다.
    pub fn write_out(&mut self, cx: &mut Context<'_, PeerJob>) {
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
        if self.close_when_drained && !self.closed_write {
            match tls.close_write(cx) {
                Err(e) if is_no_buffers(&e) => self.starved = true,
                Err(e) => {
                    self.closed_write = true;
                    self.write_error = Some(e);
                }
                Ok(()) => self.closed_write = true,
            }
        }
    }
}

/// 스레드에서 돌릴 일.
pub struct PeerJob(pub Box<PeerWork>);

pub type PeerWork = dyn for<'a> FnOnce(&mut Peer, &mut Context<'a, PeerJob>) + Send;

/// TLS 연결들을 돌리는 핸들러. 받은 연결은 `server`가 있으면 TLS 서버 쪽으로 돌리고, 없으면 `accepted`에
/// 모아 테스트가 다룬다. 연결의 열쇠는 그 스트림 토큰이다.
pub struct Peer {
    pub server: Option<(Arc<ServerConfig>, Mode)>,
    pub links: HashMap<u64, Link>,
    next: u64,
    pub accepted: Vec<Sock>,
    /// 닫기 요청의 결과. 열쇠는 그 토큰에서 [`CLOSE`]를 뺀 값이다.
    pub closed: HashMap<u64, io::Result<()>>,
    /// 있으면 연결마다 이만큼 뒤에 울릴 핸드셰이크 제한 시간 타이머를 건다.
    pub handshake_timeout: Option<Duration>,
}

impl Peer {
    /// `sock`에 TLS 서버 쪽을 얹고 시작한다. 스트림 토큰(연결의 열쇠)을 돌려준다.
    pub fn serve(
        &mut self,
        cx: &mut Context<'_, PeerJob>,
        sock: Sock,
        config: Arc<ServerConfig>,
        mode: Mode,
    ) -> u64 {
        self.next += 1;
        let id = self.next;
        let tls = TlsStream::server(sock, config, &[], id).unwrap();
        let mut link = Link::new(sock, Some(tls), mode);
        self.arm(cx, id);
        let progress = link.tls().start(cx);
        link.progress(cx, progress);
        self.links.insert(id, link);
        id
    }

    /// `addr`에 연결하고, 맺어지면 TLS 클라이언트 쪽을 얹어 시작한다. 스트림 토큰을 돌려준다.
    pub fn dial(
        &mut self,
        cx: &mut Context<'_, PeerJob>,
        addr: SocketAddr,
        config: Arc<ClientConfig>,
        name: &str,
        mode: Mode,
    ) -> u64 {
        self.next += 1;
        let id = self.next;
        let sock = cx.connect(addr, id);
        let mut link = Link::new(sock, None, mode);
        link.connecting = Some((config, server_name(name)));
        self.arm(cx, id);
        self.links.insert(id, link);
        id
    }

    // 핸드셰이크 제한 시간 타이머를 건다.
    fn arm(&self, cx: &mut Context<'_, PeerJob>, id: u64) {
        if let Some(timeout) = self.handshake_timeout {
            cx.set_timer_after(timeout, id as usize);
        }
    }

    pub fn link(&mut self, id: u64) -> &mut Link {
        self.links.get_mut(&id).expect("a connection with this id")
    }

    /// 연결의 소켓을 닫는다(스트림 토큰이 아닌 토큰으로). 결과는 `closed[&id]`에 온다.
    pub fn close(&mut self, cx: &mut Context<'_, PeerJob>, id: u64) {
        let sock = self.link(id).sock;
        cx.close(sock, id | CLOSE);
    }
}

impl Handler for Peer {
    type Message = PeerJob;

    fn accepted(&mut self, cx: &mut Context<'_, PeerJob>, _listener: usize, sock: Sock) {
        match self.server.clone() {
            Some((config, mode)) => {
                self.serve(cx, sock, config, mode);
            }
            None => self.accepted.push(sock),
        }
    }

    fn completed(&mut self, cx: &mut Context<'_, PeerJob>, token: u64, completion: Completion) {
        if token & CLOSE != 0 {
            let Completion::Done(result) = completion else {
                panic!("expected the close result, got {completion:?}");
            };
            self.closed.insert(token & !CLOSE, result);
            return;
        }
        self.link(token).complete(cx, token, completion);
    }

    // 핸들러 규칙 4번: 버퍼가 돌아온 뒤 `resume`한다.
    fn after_completions(&mut self, cx: &mut Context<'_, PeerJob>) {
        for link in self.links.values_mut() {
            if link.starved && link.tls.is_some() && cx.free_buffers() > 0 {
                link.starved = false;
                let progress = link.tls().resume(cx);
                link.write_out(cx);
                link.progress(cx, progress);
            }
        }
    }

    fn message(&mut self, cx: &mut Context<'_, PeerJob>, job: PeerJob) {
        (job.0)(self, cx);
    }

    // 핸드셰이크 제한 시간. 그때까지 맺어지지 않은 연결의 소켓을 닫는다.
    fn timer(&mut self, cx: &mut Context<'_, PeerJob>, _timer: TimerId, id: usize) {
        let id = id as u64;
        let link = self.link(id);
        if !link.established && link.failed.is_none() {
            link.timed_out = true;
            self.close(cx, id);
        }
    }
}

/// 테스트가 띄운 런타임(스레드 하나, 리슨 소켓 하나). 멈추고 기다리는 데 제한 시간이 있고, 테스트가 실패해
/// 그냥 버려질 때는 기다리지 않는다.
pub struct PeerRuntime(Option<Runtime<PeerJob>>);

impl PeerRuntime {
    /// 받은 연결을 `server`대로 다루는 런타임을 띄운다.
    pub fn start(server: Option<(Arc<ServerConfig>, Mode)>) -> PeerRuntime {
        let runtime = builder()
            .threads(1)
            .listen("127.0.0.1:0".parse().unwrap())
            .start(move |_cx| Peer {
                server: server.clone(),
                links: HashMap::new(),
                next: 0,
                accepted: Vec::new(),
                closed: HashMap::new(),
                handshake_timeout: None,
            })
            .unwrap();
        check_io(&runtime);
        PeerRuntime(Some(runtime))
    }

    fn runtime(&self) -> &Runtime<PeerJob> {
        self.0.as_ref().expect("the runtime is running")
    }

    pub fn addr(&self) -> SocketAddr {
        self.runtime().local_addrs()[0]
    }

    /// 런타임 스레드에서 `f`를 돌리고 그 값을 받아 온다.
    pub fn call<R: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Peer, &mut Context<'_, PeerJob>) -> R + Send + 'static,
    ) -> R {
        let (reply, answer) = mpsc::channel();
        let job = PeerJob(Box::new(move |peer, cx| reply.send(f(peer, cx)).unwrap()));
        assert!(self.runtime().handle().send(0, job).is_ok());
        answer.recv_timeout(TIMEOUT).unwrap()
    }

    /// `done`이 참이 될 때까지 런타임 스레드에 묻는다.
    pub fn wait(&self, what: &str, done: impl Fn(&mut Peer) -> bool + Clone + Send + 'static) {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let done = done.clone();
            if self.call(move |peer, _cx| done(peer)) {
                return;
            }
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            thread::sleep(Duration::from_millis(2));
        }
    }

    /// 연결 하나가 생길 때까지 기다려 그 열쇠를 돌려준다.
    pub fn first_link(&self) -> u64 {
        self.wait("a connection", |peer| !peer.links.is_empty());
        self.call(|peer, _cx| *peer.links.keys().min().unwrap())
    }

    /// 받은 소켓 하나를 기다린다(`server`가 없을 때).
    pub fn accepted(&self) -> Sock {
        self.wait("an accepted socket", |peer| !peer.accepted.is_empty());
        self.call(|peer, _cx| peer.accepted[0])
    }

    /// 연결의 실패를 기다려 그 오류의 종류와 TLS 오류를 돌려준다.
    pub fn failure(&self, id: u64) -> (ErrorKind, Option<corgio::tls::rustls::Error>) {
        self.wait("the failure", move |peer| peer.link(id).failed.is_some());
        self.call(move |peer, _cx| {
            let error = peer.link(id).failed.as_ref().unwrap();
            (error.kind(), crate::common::tls_error(error).cloned())
        })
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

impl Drop for PeerRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            thread::spawn(move || drop(runtime));
        }
    }
}

/// 블로킹 클라이언트의 핸드셰이크를 끝낸다. 이쪽 차례에 보낼 것은 모아서 한 번의 쓰기로 보낸다. 그래서
/// 핸드셰이크 전에 써 둔 평문이 있으면 클라이언트의 마지막 핸드셰이크 메시지와 같은 세그먼트로 간다.
pub fn finish_handshake_in_one_write(client: &mut BlockingClient) -> io::Result<()> {
    let (conn, sock) = (&mut client.conn, &mut client.sock);
    loop {
        let mut flight = Vec::new();
        while conn.wants_write() {
            conn.write_tls(&mut flight)?;
        }
        sock.write_all(&flight)?;
        if !conn.is_handshaking() {
            return Ok(());
        }
        if conn.read_tls(sock)? == 0 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        if let Err(error) = conn.process_new_packets() {
            // 세션이 넣어 둔 경보를 보내고 나서 실패를 알린다.
            let _ = conn.write_tls(sock);
            return Err(io::Error::new(ErrorKind::InvalidData, error));
        }
    }
}

/// 루프백에서 리슨 소켓을 열고, 그 주소와 연결 하나를 받아 오는 함수를 돌려준다. 제한 시간 안에
/// 연결이 오지 않으면 그 함수가 패닉한다. 받은 연결의 받는 버퍼는 [`SOCKET_BUFFER`]이고, 읽기와 쓰기에
/// 제한 시간이 걸려 있다.
pub fn blocking_listener() -> (SocketAddr, impl FnOnce() -> TcpStream + Send + 'static) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    // 수락한 연결은 리슨 소켓의 버퍼 크기를 물려받는다.
    SockRef::from(&listener)
        .set_recv_buffer_size(SOCKET_BUFFER)
        .unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let accepting = move || {
        let deadline = Instant::now() + TIMEOUT;
        let stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline, "nobody connected in time");
                    thread::sleep(Duration::from_millis(1));
                }
                Err(e) => panic!("accept: {e}"),
            }
        };
        stream.set_nonblocking(false).unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        stream
    };
    (addr, accepting)
}
