//! 테스트가 함께 쓰는 것: 테스트할 때 만드는 인증서와 설정, 런타임 밖의 블로킹 상대, 보낼 데이터.

use corgio::tls::rustls::pki_types::{
    CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName,
};
use corgio::tls::rustls::{
    self, ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection,
    StreamOwned, SupportedProtocolVersion,
};
use corgio::{mio, Runtime};
use rcgen::{BasicConstraints, CertificateParams, CustomExtension, DnType, IsCa, Issuer, KeyPair};
use socket2::{Domain, SockRef, Socket, Type};
use std::io::{self, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{mpsc, Arc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// 상대가 답하지 않을 때 테스트가 멈춰 서지 않고 실패하게 하는 제한 시간.
pub const TIMEOUT: Duration = Duration::from_secs(10);

/// 테스트가 쓰는 소켓의 버퍼 크기. 런타임 쪽 소켓은 보내는 버퍼를, 블로킹 상대의 소켓은 받는 버퍼를 이
/// 크기로 줄인다. 그래야 루프백에서도 런타임의 쓰기가 막힌다. 줄이지 않으면 OS가 버퍼를 몇 MiB까지
/// 키워, 테스트가 보내는 것을 통째로 받아 버린다.
pub const SOCKET_BUFFER: usize = 4096;

/// 인증서에 적힌 이름.
pub const NAME: &str = "localhost";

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
    /// 서버가 내미는 인증서.
    pub leaf: CertificateDer<'static>,
    key: Vec<u8>,
}

impl Pki {
    /// 새로 만든다. `padding`이 0이 아니면 인증서에 그만큼의 확장을 넣어 인증서를 키운다. 그러면
    /// 핸드셰이크에서 서버가 보내는 답이 그만큼 커진다.
    pub fn new(padding: usize) -> Pki {
        // 인증 기관마다 이름이 달라야 한다. 이름이 같으면 검증하는 쪽이 다른 기관의 인증서를 "모르는
        // 발급자"가 아니라 "서명이 틀린 것"으로 본다.
        static SERIAL: AtomicUsize = AtomicUsize::new(0);
        let name = format!("corgio tls test ca {}", SERIAL.fetch_add(1, Relaxed));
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
        Pki {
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

/// 테스트가 띄운 런타임. 멈추고 기다리는 데 제한 시간이 있고, 테스트가 실패해 그냥 버려질 때는 기다리지
/// 않는다. 그래서 핸들러가 돌아오지 않아도 테스트는 멈춰 서지 않고 실패한다.
pub struct Running<M: Send + 'static>(Option<Runtime<M>>);

impl<M: Send + 'static> Running<M> {
    pub fn new(runtime: Runtime<M>) -> Running<M> {
        Running(Some(runtime))
    }

    pub fn runtime(&self) -> &Runtime<M> {
        self.0.as_ref().expect("the runtime is running")
    }

    /// 런타임을 멈추고 끝나기를 기다린다. 핸들러가 패닉했으면 여기서 다시 일어나고, 제한 시간 안에
    /// 끝나지 않으면 패닉한다.
    pub fn stop(mut self) {
        let runtime = self.0.take().expect("the runtime is running");
        runtime.stop();
        // 기다리는 일은 다른 스레드에 맡기고, 그 결과를 제한 시간을 두고 기다린다.
        let (finished, joined) = mpsc::channel();
        let waiter = thread::spawn(move || {
            let _ = finished.send(runtime.join());
        });
        match joined.recv_timeout(TIMEOUT) {
            Ok(result) => result.unwrap(),
            Err(mpsc::RecvTimeoutError::Timeout) => panic!("the runtime did not stop in time"),
            // 기다리던 스레드가 결과를 보내지 못하고 끝났다. 핸들러의 패닉이 거기서 다시 일어난 것이다.
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                std::panic::resume_unwind(waiter.join().unwrap_err())
            }
        }
    }
}

impl<M: Send + 'static> Drop for Running<M> {
    fn drop(&mut self) {
        // 멈추지 않고 버려졌다(테스트가 실패했다). 런타임은 버려질 때 스레드가 끝나기를 기다리므로, 그
        // 일을 다른 스레드에 넘겨 테스트 스레드가 붙잡히지 않게 한다.
        if let Some(runtime) = self.0.take() {
            thread::spawn(move || drop(runtime));
        }
    }
}

/// [`ServerName`]으로 바꾼다.
pub fn server_name(name: &str) -> ServerName<'static> {
    ServerName::try_from(name.to_string()).unwrap()
}

/// TCP로 연결한다. 받는 버퍼는 [`SOCKET_BUFFER`]이고, 연결, 읽기, 쓰기에 모두 제한 시간이 걸려 있어
/// 넘기면 그 호출이 오류로 끝난다.
pub fn connect(addr: SocketAddr) -> TcpStream {
    // 받는 버퍼는 연결하기 전에 줄여야 상대에게 알리는 창에 반영된다.
    let socket = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
    socket.set_recv_buffer_size(SOCKET_BUFFER).unwrap();
    socket.connect_timeout(&addr.into(), TIMEOUT).unwrap();
    let stream = TcpStream::from(socket);
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(TIMEOUT)).unwrap();
    stream
}

/// 런타임 밖의 블로킹 TLS 클라이언트.
pub type BlockingClient = StreamOwned<ClientConnection, TcpStream>;

/// 런타임 밖의 블로킹 TLS 서버 쪽 연결.
pub type BlockingServer = StreamOwned<ServerConnection, TcpStream>;

/// TCP로 연결하고 그 위에 블로킹 TLS 클라이언트를 얹는다. 핸드셰이크는 첫 읽기나 쓰기에서 일어난다.
pub fn client(addr: SocketAddr, config: Arc<ClientConfig>, name: &str) -> BlockingClient {
    let conn = ClientConnection::new(config, server_name(name)).unwrap();
    StreamOwned::new(conn, connect(addr))
}

/// 블로킹 클라이언트의 핸드셰이크를 끝낸다. 이쪽 차례에 보낼 것은 모아서 한 번의 쓰기로 보낸다. 그래서
/// 핸드셰이크 전에 써 둔 평문이 있으면 클라이언트의 마지막 핸드셰이크 메시지와 같은 세그먼트로 간다.
pub fn finish_handshake(client: &mut BlockingClient) -> io::Result<()> {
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

/// `send`를 다 보내고 `close_notify`로 보내기를 끝낸 뒤, 상대가 `close_notify`로 끝낼 때까지 받은
/// 평문을 모두 돌려준다. 상대가 `close_notify` 없이 TCP를 닫으면 `UnexpectedEof` 오류다.
///
/// 쓸 수 있는 동안에는 쓰기만 하고, 쓰기가 막혔을 때만 조금 읽는다. 그래서 받은 것을 돌려보내는
/// 상대는 쓰기가 자주 막힌다(부분 쓰기).
pub fn exchange(client: &mut BlockingClient, send: &[u8]) -> io::Result<Vec<u8>> {
    // 핸드셰이크가 끝나기 전에 close_notify를 보내면 핸드셰이크가 깨진다.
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
            // 세션은 버퍼 한도까지만 받는다.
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
            // TCP가 끝났다. 세션이 적어 두었으니 아래의 읽기가 끝을 알린다.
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
/// 핸드셰이크는 `serve`의 첫 읽기나 쓰기에서 일어난다.
pub fn blocking_server<T, F>(
    config: Arc<ServerConfig>,
    serve: F,
) -> (SocketAddr, JoinHandle<io::Result<T>>)
where
    T: Send + 'static,
    F: FnOnce(&mut BlockingServer) -> io::Result<T> + Send + 'static,
{
    let (addr, accepting) = blocking_listener();
    let thread = thread::spawn(move || {
        let conn = ServerConnection::new(config).unwrap();
        serve(&mut StreamOwned::new(conn, accepting()))
    });
    (addr, thread)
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

/// 받은 것을 그대로 돌려보내다가, 상대가 `close_notify`로 끝내면 이쪽도 `close_notify`로 끝내는
/// 블로킹 서버의 몸통. 돌려보낸 바이트 수를 돌려준다.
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

/// 논블로킹 connect가 끝났는지 본다(`mio::net::TcpStream::connect` 문서의 절차). 맺어졌으면 `true`,
/// 아직이면 `false`다.
pub fn connected(stream: &mio::net::TcpStream) -> io::Result<bool> {
    if let Some(e) = stream.take_error()? {
        return Err(e);
    }
    match stream.peer_addr() {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotConnected => Ok(false),
        #[cfg(unix)]
        Err(e) if e.raw_os_error() == Some(libc::EINPROGRESS) => Ok(false),
        Err(e) => Err(e),
    }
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

/// 오류에 싸인 TLS 오류를 꺼낸다.
pub fn tls_error(error: &io::Error) -> Option<&rustls::Error> {
    error.get_ref()?.downcast_ref()
}
