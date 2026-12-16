//! What the tests share: the engines the runtime side runs on ([`Engine`], [`Accept`], [`Connect`]),
//! certificates and configs created at test time, the handler [`Host`] that runs streams, blocking peers outside
//! the runtime, and data to send. Of the certificates, configs, and blocking peers, only what is needed was moved
//! from the helpers of the old readiness-based TLS tests.

#![allow(dead_code)]

#[cfg(feature = "openssl")]
use corgio::tls::openssl::{
    pkey::PKey,
    ssl::{
        self as openssl_ssl, Ssl, SslContext, SslContextBuilder, SslMethod, SslSessionCacheMode,
        SslVerifyMode, SslVersion,
    },
    x509::X509,
};
use corgio::tls::rustls::pki_types::{
    CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName,
};
#[cfg(feature = "openssl")]
use corgio::tls::rustls::ProtocolVersion;
use corgio::tls::rustls::{
    self, ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection,
    StreamOwned, SupportedProtocolVersion,
};
use corgio::tls::{Progress, Session, StartError, TlsStream};
use corgio::{Buf, Completion, Context, Handler, Sock};
use corgio::{Builder, Runtime};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
use socket2::{Domain, SockRef, Socket, Type};
use std::collections::HashMap;
use std::io::{self, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{mpsc, Arc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// The time limit that makes a test fail instead of hanging when the peer does not answer.
pub const TIMEOUT: Duration = Duration::from_secs(10);

/// The receive buffer size of the blocking peer's socket. It must be kept small so that, even over loopback, the
/// runtime's send finishes having sent less.
pub const SOCKET_BUFFER: usize = 4096;

/// The name written in the certificate.
pub const NAME: &str = "localhost";

/// The bit added to the token of a close request. It does not collide with stream tokens.
pub const CLOSE: u64 = 1 << 40;

/// The token of a plaintext receive the handler armed itself.
pub const PLAIN: u64 = 1 << 41;

/// The bit added to the token of a `cancel_recv`. It does not collide with stream tokens.
pub const CANCEL: u64 = 1 << 42;

/// The list of protocol versions given to a config.
pub type Versions = &'static [&'static SupportedProtocolVersion];

/// The enabled versions, one at a time. Tests go through this list and run once per version.
pub fn versions() -> Vec<Versions> {
    static TLS13: Versions = &[&rustls::version::TLS13];
    static TLS12: Versions = &[&rustls::version::TLS12];
    vec![TLS13, TLS12]
}

/// The engine the runtime side of a test runs on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Engine {
    Rustls,
    #[cfg(feature = "openssl")]
    Openssl,
}

/// The enabled engines. Tests whose behavior does not depend on the engine go through this list.
pub fn engines() -> Vec<Engine> {
    vec![
        Engine::Rustls,
        #[cfg(feature = "openssl")]
        Engine::Openssl,
    ]
}

/// Every enabled engine with every version.
pub fn matrix() -> Vec<(Engine, Versions)> {
    let mut all = Vec::new();
    for engine in engines() {
        for versions in versions() {
            all.push((engine, versions));
        }
    }
    all
}

/// How the runtime side accepts TLS: the config of one engine.
#[derive(Clone)]
pub enum Accept {
    Rustls(Arc<ServerConfig>),
    #[cfg(feature = "openssl")]
    Openssl(SslContext),
}

impl Accept {
    /// Creates the server side of a stream on `sock`.
    pub fn stream(&self, sock: Sock, prefix: &[u8], token: u64) -> Result<TlsStream, StartError> {
        match self {
            Accept::Rustls(config) => TlsStream::server(sock, Arc::clone(config), prefix, token),
            #[cfg(feature = "openssl")]
            Accept::Openssl(context) => {
                TlsStream::openssl_server(sock, Ssl::new(context).unwrap(), prefix, token)
            }
        }
    }
}

/// How the runtime side connects over TLS: the config of one engine.
#[derive(Clone)]
pub enum Connect {
    Rustls(Arc<ClientConfig>),
    #[cfg(feature = "openssl")]
    Openssl(SslContext),
}

impl Connect {
    /// Creates the client side of a stream on `sock` that sends `name` as SNI and verifies it in the certificate.
    pub fn stream(&self, sock: Sock, name: &str, token: u64) -> Result<TlsStream, StartError> {
        match self {
            Connect::Rustls(config) => {
                TlsStream::client(sock, Arc::clone(config), server_name(name), &[], token)
            }
            #[cfg(feature = "openssl")]
            Connect::Openssl(context) => {
                let mut ssl = Ssl::new(context).unwrap();
                ssl.set_hostname(name).unwrap();
                ssl.param_mut().set_host(name).unwrap();
                TlsStream::openssl_client(sock, ssl, &[], token)
            }
        }
    }
}

/// The OpenSSL version matching a rustls protocol version.
#[cfg(feature = "openssl")]
pub fn openssl_version(version: ProtocolVersion) -> SslVersion {
    match version {
        ProtocolVersion::TLSv1_3 => SslVersion::TLS1_3,
        ProtocolVersion::TLSv1_2 => SslVersion::TLS1_2,
        other => panic!("no test uses {other:?}"),
    }
}

/// An OpenSSL server context that presents `leaf` (DER) with `key` (PKCS #8 DER), allows only `versions`, and
/// accepts `alpn`.
#[cfg(feature = "openssl")]
pub fn openssl_server_context(
    leaf: &[u8],
    key: &[u8],
    versions: Versions,
    alpn: &[&[u8]],
) -> SslContext {
    let mut builder = SslContext::builder(SslMethod::tls_server()).unwrap();
    let version = Some(openssl_version(versions[0].version));
    builder.set_min_proto_version(version).unwrap();
    builder.set_max_proto_version(version).unwrap();
    builder
        .set_certificate(&X509::from_der(leaf).unwrap())
        .unwrap();
    builder
        .set_private_key(&PKey::private_key_from_pkcs8(key).unwrap())
        .unwrap();
    let wire = alpn_wire(alpn);
    if !wire.is_empty() {
        builder.set_alpn_select_callback(move |_ssl, client| {
            let chosen = openssl_ssl::select_next_proto(&wire, client);
            // The callback must return a slice of `client`; `select_next_proto` returns one of `wire`.
            let chosen = chosen.and_then(|chosen| find(client, chosen));
            chosen.ok_or(openssl_ssl::AlpnError::NOACK)
        });
    }
    builder.build()
}

/// An OpenSSL client context that trusts only `ca` (DER), allows only `versions`, and offers `alpn`.
#[cfg(feature = "openssl")]
pub fn openssl_client_context(ca: &[u8], versions: Versions, alpn: &[&[u8]]) -> SslContext {
    openssl_client_builder(ca, versions, alpn).build()
}

// The builder of `openssl_client_context`.
#[cfg(feature = "openssl")]
fn openssl_client_builder(ca: &[u8], versions: Versions, alpn: &[&[u8]]) -> SslContextBuilder {
    let mut builder = SslContext::builder(SslMethod::tls_client()).unwrap();
    let version = Some(openssl_version(versions[0].version));
    builder.set_min_proto_version(version).unwrap();
    builder.set_max_proto_version(version).unwrap();
    builder
        .cert_store_mut()
        .add_cert(X509::from_der(ca).unwrap())
        .unwrap();
    builder.set_verify(SslVerifyMode::PEER);
    let wire = alpn_wire(alpn);
    if !wire.is_empty() {
        builder.set_alpn_protos(&wire).unwrap();
    }
    builder
}

// ALPN protocol names in wire format (each prefixed with its length).
#[cfg(feature = "openssl")]
fn alpn_wire(alpn: &[&[u8]]) -> Vec<u8> {
    let mut wire = Vec::new();
    for protocol in alpn {
        wire.push(u8::try_from(protocol.len()).unwrap());
        wire.extend_from_slice(protocol);
    }
    wire
}

// The same bytes as `part`, found inside `whole`.
#[cfg(feature = "openssl")]
fn find<'a>(whole: &'a [u8], part: &[u8]) -> Option<&'a [u8]> {
    whole.windows(part.len()).find(|window| *window == part)
}

/// One test certificate authority and one certificate for [`NAME`] signed by it.
pub struct Pki {
    ca: CertificateDer<'static>,
    leaf: CertificateDer<'static>,
    key: Vec<u8>,
}

impl Pki {
    #[cfg(feature = "openssl")]
    pub fn from_der(ca: Vec<u8>, leaf: Vec<u8>, key: Vec<u8>) -> Self {
        Self {
            ca: ca.into(),
            leaf: leaf.into(),
            key,
        }
    }

    pub fn new() -> Pki {
        // Each certificate authority must have a different name. With the same name, the verifier sees another
        // authority's certificate not as "unknown issuer" but as "bad signature".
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

    /// A server config that presents this certificate.
    pub fn server_config(&self, versions: Versions) -> Arc<ServerConfig> {
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.key.clone()));
        let config = ServerConfig::builder_with_protocol_versions(versions)
            .with_no_client_auth()
            .with_single_cert(vec![self.leaf.clone()], key)
            .unwrap();
        Arc::new(config)
    }

    /// A client config that trusts only this certificate authority.
    pub fn client_config(&self, versions: Versions) -> Arc<ClientConfig> {
        let mut roots = RootCertStore::empty();
        roots.add(self.ca.clone()).unwrap();
        let config = ClientConfig::builder_with_protocol_versions(versions)
            .with_root_certificates(roots)
            .with_no_client_auth();
        Arc::new(config)
    }

    /// How the runtime side accepts with `engine`, presenting this certificate.
    pub fn accept(&self, engine: Engine, versions: Versions) -> Accept {
        match engine {
            Engine::Rustls => Accept::Rustls(self.server_config(versions)),
            #[cfg(feature = "openssl")]
            Engine::Openssl => {
                Accept::Openssl(openssl_server_context(&self.leaf, &self.key, versions, &[]))
            }
        }
    }

    /// How the runtime side connects with `engine`, trusting only this certificate authority.
    pub fn connect(&self, engine: Engine, versions: Versions) -> Connect {
        match engine {
            Engine::Rustls => Connect::Rustls(self.client_config(versions)),
            #[cfg(feature = "openssl")]
            Engine::Openssl => Connect::Openssl(openssl_client_context(&self.ca, versions, &[])),
        }
    }

    /// The same as [`connect`](Pki::connect), except that an OpenSSL client counts in `tickets` each session
    /// ticket it receives (its new-session callback, with the client session cache on). A rustls client counts
    /// them itself (`tls13_tickets_received`), so `tickets` is not used for it.
    pub fn connect_counting_tickets(
        &self,
        engine: Engine,
        versions: Versions,
        tickets: &Arc<AtomicUsize>,
    ) -> Connect {
        match engine {
            Engine::Rustls => {
                let _ = tickets;
                Connect::Rustls(self.client_config(versions))
            }
            #[cfg(feature = "openssl")]
            Engine::Openssl => {
                let mut builder = openssl_client_builder(&self.ca, versions, &[]);
                builder.set_session_cache_mode(SslSessionCacheMode::CLIENT);
                let tickets = Arc::clone(tickets);
                builder.set_new_session_callback(move |_ssl, _session| {
                    tickets.fetch_add(1, Relaxed);
                });
                Connect::Openssl(builder.build())
            }
        }
    }
}

/// How the handler reads from the TLS side.
#[derive(Clone, Copy, Debug)]
pub struct Policy {
    /// Reads by itself on `readable` and `established_now`. If false, the test reads directly.
    pub auto: bool,
    /// The limit on plaintext read at once.
    pub chunk: usize,
    /// After one read, defers to the next turn (`after_completions` after `request_turn`).
    pub per_turn: bool,
    /// Calls `resume` when `read` returns `WouldBlock`.
    pub resume: bool,
    /// Sends back what it reads unchanged, and when it receives the peer's `close_notify`, this side also finishes
    /// with `close_write`.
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

/// One TLS connection and its handler-side state.
pub struct Conn {
    /// The stream token. It is this connection's key.
    pub id: u64,
    pub sock: Sock,
    pub tls: Option<TlsStream>,
    pub policy: Policy,
    /// The config and name of the client side waiting for the connection to be established.
    pub connecting: Option<(Connect, String)>,
    pub established: bool,
    /// The plaintext read.
    pub got: Vec<u8>,
    /// The result, if `read` ended with the end (`Ok` for `Ok(0)`) or an error.
    pub end: Option<io::Result<()>>,
    /// An error returned by `connect`, `on_recv`, or `resume`.
    pub failed: Option<io::Error>,
    /// How many times `on_recv` returned an error.
    pub recv_failures: usize,
    /// Plaintext to write. Written after the connection is established, and each time `Sent` arrives.
    pub out: Vec<u8>,
    /// Calls `close_write` once everything is written.
    pub close_when_drained: bool,
    /// How many times `close_write` was called, and its results.
    pub closed_write: Vec<io::Result<()>>,
    pub write_error: Option<io::Error>,
    /// Calls `resume` when a buffer comes back.
    pub starved: bool,
    /// Reads more on the next turn.
    pub more: bool,
    /// The result of `on_done`.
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
            recv_failures: 0,
            out: Vec::new(),
            close_when_drained: false,
            closed_write: Vec::new(),
            write_error: None,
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
                    let tls = config.stream(self.sock, &name, self.id).unwrap();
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
            Completion::Recv(result, more) => match tls.on_recv(cx, result, more) {
                Ok(progress) => self.apply(cx, progress),
                Err(e) => {
                    self.recv_failures += 1;
                    self.failed.get_or_insert(e);
                }
            },
            Completion::Sent(result, None) => {
                let progress = tls.on_sent(cx, result);
                self.write_out(cx);
                self.apply(cx, progress);
            }
            Completion::Done(result) => self.done = Some(tls.on_done(cx, result)),
            other => panic!("unexpected completion: {other:?}"),
        }
    }

    pub fn apply(&mut self, cx: &mut Context<'_, Job>, progress: Progress) {
        if progress.needs_buffers {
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

    /// Reads according to the policy.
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

    /// Writes the plaintext to write. Once everything is written and `close_when_drained` is set, calls
    /// `close_write` twice (the second must send nothing more).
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

/// Work to run on the thread.
pub struct Job(pub Box<Work>);

pub type Work = dyn for<'a> FnOnce(&mut Host, &mut Context<'a, Job>) + Send;

/// The handler that runs TLS connections. An accepted connection runs as the TLS server side if `server` is set;
/// otherwise it is collected in `accepted` for the test to handle.
pub struct Host {
    pub server: Option<(Accept, Policy)>,
    pub conns: HashMap<u64, Conn>,
    next: u64,
    pub accepted: Vec<Sock>,
    /// The results of close requests. The key is the token with [`CLOSE`] subtracted.
    pub closed: HashMap<u64, io::Result<()>>,
    /// The results of `cancel_recv` requests. The key is the token with [`CANCEL`] subtracted.
    pub canceled: HashMap<u64, io::Result<()>>,
    /// The bytes received by plaintext receives (`PLAIN`).
    pub plain: Option<Vec<u8>>,
    /// Buffers the test holds.
    pub held: Vec<Buf>,
    /// Work to call after each completion is handled, with its token. It stays set while it returns `true`. Set
    /// on the runtime thread.
    pub react: Option<Box<React>>,
}

/// The work of [`Host::react`].
pub type React = dyn FnMut(&mut Host, &mut Context<'_, Job>, u64) -> bool;

impl Host {
    /// Puts the TLS server side on `sock` and starts it. Returns the stream token (the connection's key).
    pub fn serve(
        &mut self,
        cx: &mut Context<'_, Job>,
        sock: Sock,
        accept: &Accept,
        prefix: &[u8],
        policy: Policy,
    ) -> Result<u64, StartError> {
        let id = self.take_id();
        let tls = accept.stream(sock, prefix, id)?;
        self.run(cx, id, tls, policy);
        Ok(id)
    }

    /// A new stream token (connection key).
    pub fn take_id(&mut self) -> u64 {
        self.next += 1;
        self.next
    }

    /// Starts `tls`, made with the token `id`, and keeps it as a connection. Returns what `start` reported.
    pub fn run(
        &mut self,
        cx: &mut Context<'_, Job>,
        id: u64,
        tls: TlsStream,
        policy: Policy,
    ) -> Progress {
        let established = !tls.is_handshaking();
        let mut conn = Conn::new(id, tls.sock(), Some(tls), policy);
        conn.established = established;
        let progress = conn.tls().start(cx).unwrap();
        conn.apply(cx, progress);
        self.conns.insert(id, conn);
        progress
    }

    /// Connects to `addr`, and once established, puts the TLS client side on it and starts it. Returns the stream
    /// token.
    pub fn dial(
        &mut self,
        cx: &mut Context<'_, Job>,
        addr: SocketAddr,
        config: Connect,
        name: &str,
        policy: Policy,
    ) -> u64 {
        self.next += 1;
        let id = self.next;
        let sock = cx.connect(addr, id);
        let mut conn = Conn::new(id, sock, None, policy);
        conn.connecting = Some((config, name.to_string()));
        self.conns.insert(id, conn);
        id
    }

    pub fn conn(&mut self, id: u64) -> &mut Conn {
        self.conns.get_mut(&id).expect("a connection with this id")
    }

    /// Closes the connection's socket (with a token other than the stream token). The result arrives in
    /// `closed[&id]`.
    pub fn close(&mut self, cx: &mut Context<'_, Job>, id: u64) {
        let sock = self.conn(id).sock;
        cx.close(sock, id | CLOSE);
    }

    // Records the result of a close, a cancel, or a plaintext receive, or passes the completion to its stream.
    fn handle(&mut self, cx: &mut Context<'_, Job>, token: u64, completion: Completion) {
        if token & CLOSE != 0 {
            let Completion::Done(result) = completion else {
                panic!("expected the close result, got {completion:?}");
            };
            self.closed.insert(token & !CLOSE, result);
            return;
        }
        if token & CANCEL != 0 {
            let Completion::Done(result) = completion else {
                panic!("expected the cancel result, got {completion:?}");
            };
            self.canceled.insert(token & !CANCEL, result);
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
}

impl Handler for Host {
    type Message = Job;

    fn accepted(&mut self, cx: &mut Context<'_, Job>, _listener: usize, sock: Sock) {
        match self.server.clone() {
            Some((accept, policy)) => {
                self.serve(cx, sock, &accept, &[], policy).unwrap();
            }
            None => self.accepted.push(sock),
        }
    }

    fn completed(&mut self, cx: &mut Context<'_, Job>, token: u64, completion: Completion) {
        self.handle(cx, token, completion);
        if let Some(mut react) = self.react.take() {
            if react(self, cx, token) {
                self.react = Some(react);
            }
        }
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

/// A runtime the test started (one thread, one listening socket). Stopping and waiting have a time limit, and
/// when it is simply dropped because the test failed, it does not wait.
pub struct Server(Option<Runtime<Job>>);

impl Server {
    /// Starts a runtime that handles accepted connections according to `server`.
    pub fn start(server: Option<(Accept, Policy)>) -> Server {
        Server::with(Builder::new().threads(1), server)
    }

    /// Starts a runtime from `builder` with one listening socket. Accepted connections are handled according to
    /// `server`; the first one goes to thread 0.
    pub fn with(builder: Builder, server: Option<(Accept, Policy)>) -> Server {
        let runtime = builder
            .listen("127.0.0.1:0".parse().unwrap())
            .start(move |_cx| Host {
                server: server.clone(),
                conns: HashMap::new(),
                next: 0,
                accepted: Vec::new(),
                closed: HashMap::new(),
                canceled: HashMap::new(),
                plain: None,
                held: Vec::new(),
                react: None,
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

    /// Runs `f` on thread 0 and fetches its value.
    pub fn call<R: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Host, &mut Context<'_, Job>) -> R + Send + 'static,
    ) -> R {
        self.call_on(0, f)
    }

    /// Runs `f` on thread `thread` and fetches its value.
    pub fn call_on<R: Send + 'static>(
        &self,
        thread: usize,
        f: impl FnOnce(&mut Host, &mut Context<'_, Job>) -> R + Send + 'static,
    ) -> R {
        let (reply, answer) = mpsc::channel();
        let job = Job(Box::new(move |host, cx| reply.send(f(host, cx)).unwrap()));
        assert!(self.runtime().handle().send(thread, job).is_ok());
        answer.recv_timeout(TIMEOUT).unwrap()
    }

    /// Asks thread 0 until `done` becomes true.
    pub fn wait(&self, what: &str, done: impl Fn(&mut Host) -> bool + Clone + Send + 'static) {
        self.wait_on(0, what, done)
    }

    /// Asks thread `thread` until `done` becomes true.
    pub fn wait_on(
        &self,
        thread: usize,
        what: &str,
        done: impl Fn(&mut Host) -> bool + Clone + Send + 'static,
    ) {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let done = done.clone();
            if self.call_on(thread, move |host, _cx| done(host)) {
                return;
            }
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            thread::sleep(Duration::from_millis(2));
        }
    }

    /// Waits until a connection appears and returns its key.
    pub fn first_conn(&self) -> u64 {
        self.wait("a connection", |host| !host.conns.is_empty());
        self.call(|host, _cx| *host.conns.keys().min().unwrap())
    }

    /// Waits for one accepted socket (when `server` is not set).
    pub fn accepted(&self) -> Sock {
        self.wait("an accepted socket", |host| !host.accepted.is_empty());
        self.call(|host, _cx| host.accepted[0])
    }

    /// Stops the runtime and waits for it to finish.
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

/// Converts to a [`ServerName`].
pub fn server_name(name: &str) -> ServerName<'static> {
    ServerName::try_from(name.to_string()).unwrap()
}

/// Connects over TCP. The receive buffer is [`SOCKET_BUFFER`], and connecting, reading, and writing all have a
/// time limit.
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

/// Connects to the runtime over TCP and puts a blocking TLS client on top. The handshake happens on the first read
/// or write.
pub fn client(addr: SocketAddr, config: Arc<ClientConfig>) -> BlockingClient {
    let conn = ClientConnection::new(config, server_name(NAME)).unwrap();
    StreamOwned::new(conn, connect(addr))
}

/// Completes the blocking client's handshake.
pub fn finish_handshake(client: &mut BlockingClient) -> io::Result<()> {
    while client.conn.is_handshaking() {
        client.conn.complete_io(&mut client.sock)?;
    }
    Ok(())
}

/// Sends all of `send` and ends sending with `close_notify`, then returns all the plaintext received until the
/// peer ends with `close_notify`. While it can write it only writes, and reads a little only when writing blocks.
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

/// A blocking TLS server outside the runtime. Accepts one connection, hands it to `serve`, and returns that result
/// as the thread's result.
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

/// The body of a blocking server that sends back what it receives unchanged, and when the peer ends with
/// `close_notify`, also ends with `close_notify`. Returns the number of bytes sent back.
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

/// Pseudo-random bytes (xorshift) with the same content in every test.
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

/// `len` bytes with a sequence number (big endian) every 4 bytes. If bytes are lost or duplicated, the numbers go
/// wrong at that spot.
pub fn numbered(len: usize) -> Vec<u8> {
    (0..len.div_ceil(4) as u32)
        .flat_map(u32::to_be_bytes)
        .take(len)
        .collect()
}

/// Extracts the rustls error wrapped in an error.
pub fn tls_error(error: &io::Error) -> Option<&rustls::Error> {
    error.get_ref()?.downcast_ref()
}

/// Whether the error wraps a TLS error of either engine.
pub fn is_tls_error(error: &io::Error) -> bool {
    let Some(inner) = error.get_ref() else {
        return false;
    };
    #[cfg(feature = "openssl")]
    if inner.is::<corgio::tls::openssl::ssl::Error>() {
        return true;
    }
    inner.is::<rustls::Error>()
}

/// The number of ciphertext bytes the session produced and the stream did not send.
pub fn pending_ciphertext(session: Session) -> usize {
    match session {
        Session::Rustls(mut session) => {
            let mut pending = Vec::new();
            while session.wants_write() {
                session.write_tls(&mut pending).unwrap();
            }
            pending.len()
        }
        #[cfg(feature = "openssl")]
        Session::Openssl(session) => session.ciphertext().len(),
        _ => unreachable!("only the enabled engines make sessions"),
    }
}

/// The plaintext the session decrypted and the handler did not read.
pub fn unread_plaintext(session: Session) -> Vec<u8> {
    match session {
        Session::Rustls(mut session) => {
            // When there is no more, the session's read ends with WouldBlock.
            let mut rest = Vec::new();
            let end = session.reader().read_to_end(&mut rest).unwrap_err();
            assert_eq!(end.kind(), ErrorKind::WouldBlock);
            rest
        }
        #[cfg(feature = "openssl")]
        Session::Openssl(session) => session.plaintext().to_vec(),
        _ => unreachable!("only the enabled engines make sessions"),
    }
}

/// Whether the error is a lack of buffers (`ENOBUFS`, `WSAENOBUFS` on Windows).
pub fn is_no_buffers(error: &io::Error) -> bool {
    #[cfg(unix)]
    let code = libc::ENOBUFS;
    #[cfg(windows)]
    let code = windows_sys::Win32::Networking::WinSock::WSAENOBUFS;
    error.raw_os_error() == Some(code)
}

/// Bytes concatenating plaintext, `close_notify`, and 16 non-TLS bytes, and that plaintext. With `aligned`, the
/// plaintext length is adjusted so the `close_notify` record ends at 4096 bytes (the amount a session takes in one
/// `read_tls`). The overhead added to a record does not depend on the plaintext length, so it is measured with the
/// first record. Without `aligned`, rustls silently discards the 16 bytes that came in the same `read_tls` as
/// `close_notify`; with `aligned`, the 16 bytes remain for the next `read_tls` and take the stream's `Ok(0)`
/// branch.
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
        // Makes the second record (plaintext rest) plus the close_notify record (a 2-byte alert) add up to 4096.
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
