//! What the tests moved from the old readiness-based TLS tests (`handshake`, `midstream`, `pair`) use: [`Certs`],
//! which can enlarge the certificate and choose ALPN, the handler [`Peer`], which records the handshake timeout
//! and the number of sends during the handshake, and the runtime [`PeerRuntime`] that runs it.
//! [`crate::common::Host`] does not record these, so they are kept separately.

#![allow(dead_code)]

use crate::common::{
    is_no_buffers, Accept, BlockingClient, Connect, Engine, Versions, CLOSE, NAME, SOCKET_BUFFER,
    TIMEOUT,
};
#[cfg(feature = "openssl")]
use crate::common::{openssl_client_context, openssl_server_context};
use corgio::tls::rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use corgio::tls::rustls::{ClientConfig, RootCertStore, ServerConfig};
use corgio::tls::{Progress, TlsStream};
use corgio::{Builder, Completion, Context, Handler, Runtime, Sock, TimerId};
use rcgen::{BasicConstraints, CertificateParams, CustomExtension, DnType, IsCa, Issuer, KeyPair};
use socket2::SockRef;
use std::collections::HashMap;
use std::io::{self, ErrorKind, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

/// One test certificate authority and one certificate for [`NAME`] signed by it.
pub struct Certs {
    ca: CertificateDer<'static>,
    /// The certificate the server presents.
    pub leaf: CertificateDer<'static>,
    key: Vec<u8>,
}

impl Certs {
    /// Creates a new one. If `padding` is not 0, it enlarges the certificate by adding an extension of that size.
    /// The server's reply in the handshake then grows by that much.
    pub fn new(padding: usize) -> Certs {
        // Each certificate authority must have a different name. With the same name, the verifier treats another
        // authority's certificate as "a bad signature" rather than "an unknown issuer".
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
            // A private OID nobody uses. The verifier skips unknown extensions.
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

    /// A server configuration that presents this certificate. It accepts `alpn` via ALPN.
    pub fn server_config(&self, versions: Versions, alpn: &[&[u8]]) -> Arc<ServerConfig> {
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.key.clone()));
        let mut config = ServerConfig::builder_with_protocol_versions(versions)
            .with_no_client_auth()
            .with_single_cert(vec![self.leaf.clone()], key)
            .unwrap();
        config.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();
        Arc::new(config)
    }

    /// A client configuration that trusts only this certificate authority. It offers `alpn` via ALPN.
    pub fn client_config(&self, versions: Versions, alpn: &[&[u8]]) -> Arc<ClientConfig> {
        let mut roots = RootCertStore::empty();
        roots.add(self.ca.clone()).unwrap();
        let mut config = ClientConfig::builder_with_protocol_versions(versions)
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();
        Arc::new(config)
    }

    /// How the runtime side accepts with `engine`, presenting this certificate and accepting `alpn`.
    pub fn accept(&self, engine: Engine, versions: Versions, alpn: &[&[u8]]) -> Accept {
        match engine {
            Engine::Rustls => Accept::Rustls(self.server_config(versions, alpn)),
            #[cfg(feature = "openssl")]
            Engine::Openssl => Accept::Openssl(openssl_server_context(
                &self.leaf, &self.key, versions, alpn,
            )),
        }
    }

    /// How the runtime side connects with `engine`, trusting only this certificate authority and offering
    /// `alpn`.
    pub fn connect(&self, engine: Engine, versions: Versions, alpn: &[&[u8]]) -> Connect {
        match engine {
            Engine::Rustls => Connect::Rustls(self.client_config(versions, alpn)),
            #[cfg(feature = "openssl")]
            Engine::Openssl => Connect::Openssl(openssl_client_context(&self.ca, versions, alpn)),
        }
    }
}

/// What the handler does on an established connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Sends back what it reads as is, and when the peer's `close_notify` arrives, ends this side with
    /// `close_write` too.
    Echo,
    /// Collects what it reads.
    Collect,
    /// Does not read. The test handles the stream directly.
    Manual,
}

/// One TLS connection and its handler-side state.
pub struct Link {
    pub sock: Sock,
    pub tls: Option<TlsStream>,
    pub mode: Mode,
    /// The configuration and name of a client side waiting for its connection to be established.
    connecting: Option<(Connect, String)>,
    pub established: bool,
    /// The plaintext read.
    pub got: Vec<u8>,
    /// The result if `read` ended with the end (`Ok` for `Ok(0)`) or an error.
    pub end: Option<io::Result<()>>,
    /// The error returned by connecting, `start`, `on_recv`, or `resume`.
    pub failed: Option<io::Error>,
    /// The plaintext to write. It is written once established, and again whenever `Sent` arrives.
    pub out: Vec<u8>,
    /// Calls `close_write` once everything is written.
    pub close_when_drained: bool,
    closed_write: bool,
    pub write_error: Option<io::Error>,
    /// The result of `on_done`.
    pub done: Option<io::Result<()>>,
    /// It was closed because the handshake timeout ran out.
    pub timed_out: bool,
    /// The number of `Sent` completions that arrived during the handshake.
    pub handshake_sends: usize,
    /// The number of times the session already held plaintext when `established_now` was received.
    pub plaintext_at_establish: usize,
    /// Calls `resume` when buffers come back.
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

    // Passes on completions that arrived with the stream token (handler rule 1).
    fn complete(&mut self, cx: &mut Context<'_, PeerJob>, id: u64, completion: Completion) {
        if let Some((config, name)) = self.connecting.take() {
            let Completion::Done(result) = completion else {
                panic!("expected the connect result, got {completion:?}");
            };
            match result {
                Ok(()) => {
                    let tls = config.stream(self.sock, &name, id).unwrap();
                    self.tls = Some(tls);
                    let progress = self.tls().start(cx);
                    self.progress(cx, progress);
                }
                Err(e) => self.failed = Some(e),
            }
            return;
        }
        match completion {
            Completion::Recv(result, more) => {
                let progress = self.tls().on_recv(cx, result, more);
                self.progress(cx, progress);
            }
            Completion::Sent(result, None) => {
                if self.tls().is_handshaking() {
                    self.handshake_sends += 1;
                }
                let progress = self.tls().on_sent(cx, result);
                self.write_out(cx);
                self.apply(cx, progress);
            }
            Completion::Done(result) => self.done = Some(self.tls().on_done(cx, result)),
            other => panic!("unexpected completion: {other:?}"),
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
            // Handler rule 2: reads right where it is established and writes what was deferred.
            self.established = true;
            self.write_out(cx);
        }
        if self.mode != Mode::Manual && (progress.established_now || progress.readable) {
            self.pump(cx);
        }
    }

    // Handler rule 3: reads until `WouldBlock` and calls `resume`.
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

    /// Writes the plaintext to write. Once everything is written and `close_when_drained` is set, calls
    /// `close_write`.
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

/// Work to run on the thread.
pub struct PeerJob(pub Box<PeerWork>);

pub type PeerWork = dyn for<'a> FnOnce(&mut Peer, &mut Context<'a, PeerJob>) + Send;

/// A handler that runs TLS connections. With `server`, accepted connections run as the TLS server side; without
/// it, they are collected in `accepted` for the test to handle. A connection's key is its stream token.
pub struct Peer {
    pub server: Option<(Accept, Mode)>,
    pub links: HashMap<u64, Link>,
    next: u64,
    pub accepted: Vec<Sock>,
    /// The results of close requests. The key is the token minus [`CLOSE`].
    pub closed: HashMap<u64, io::Result<()>>,
    /// If set, a handshake timeout timer that fires this long later is set for each connection.
    pub handshake_timeout: Option<Duration>,
}

impl Peer {
    /// Puts a TLS server side on `sock` and starts it. Returns the stream token (the connection's key).
    pub fn serve(
        &mut self,
        cx: &mut Context<'_, PeerJob>,
        sock: Sock,
        accept: &Accept,
        mode: Mode,
    ) -> u64 {
        self.next += 1;
        let id = self.next;
        let tls = accept.stream(sock, &[], id).unwrap();
        let mut link = Link::new(sock, Some(tls), mode);
        self.arm(cx, id);
        let progress = link.tls().start(cx);
        link.progress(cx, progress);
        self.links.insert(id, link);
        id
    }

    /// Connects to `addr` and, once established, puts a TLS client side on it and starts it. Returns the stream
    /// token.
    pub fn dial(
        &mut self,
        cx: &mut Context<'_, PeerJob>,
        addr: SocketAddr,
        config: Connect,
        name: &str,
        mode: Mode,
    ) -> u64 {
        self.next += 1;
        let id = self.next;
        let sock = cx.connect(addr, id);
        let mut link = Link::new(sock, None, mode);
        link.connecting = Some((config, name.to_string()));
        self.arm(cx, id);
        self.links.insert(id, link);
        id
    }

    // Sets the handshake timeout timer.
    fn arm(&self, cx: &mut Context<'_, PeerJob>, id: u64) {
        if let Some(timeout) = self.handshake_timeout {
            cx.set_timer_after(timeout, id as usize);
        }
    }

    pub fn link(&mut self, id: u64) -> &mut Link {
        self.links.get_mut(&id).expect("a connection with this id")
    }

    /// Closes the connection's socket (with a token other than the stream token). The result arrives in
    /// `closed[&id]`.
    pub fn close(&mut self, cx: &mut Context<'_, PeerJob>, id: u64) {
        let sock = self.link(id).sock;
        cx.close(sock, id | CLOSE);
    }
}

impl Handler for Peer {
    type Message = PeerJob;

    fn accepted(&mut self, cx: &mut Context<'_, PeerJob>, _listener: usize, sock: Sock) {
        match self.server.clone() {
            Some((accept, mode)) => {
                self.serve(cx, sock, &accept, mode);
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

    // Handler rule 4: calls `resume` after buffers come back.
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

    // The handshake timeout. Closes the socket of a connection not established by then.
    fn timer(&mut self, cx: &mut Context<'_, PeerJob>, _timer: TimerId, id: usize) {
        let id = id as u64;
        let link = self.link(id);
        if !link.established && link.failed.is_none() {
            link.timed_out = true;
            self.close(cx, id);
        }
    }
}

/// A runtime the test started (one thread, one listening socket). Stopping and waiting have a timeout, and when it
/// is simply dropped because the test failed, it does not wait.
pub struct PeerRuntime(Option<Runtime<PeerJob>>);

impl PeerRuntime {
    /// Starts a runtime that handles accepted connections according to `server`.
    pub fn start(server: Option<(Accept, Mode)>) -> PeerRuntime {
        let runtime = Builder::new()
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
        PeerRuntime(Some(runtime))
    }

    fn runtime(&self) -> &Runtime<PeerJob> {
        self.0.as_ref().expect("the runtime is running")
    }

    pub fn addr(&self) -> SocketAddr {
        self.runtime().local_addrs()[0]
    }

    /// Runs `f` on the runtime thread and fetches its value.
    pub fn call<R: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Peer, &mut Context<'_, PeerJob>) -> R + Send + 'static,
    ) -> R {
        let (reply, answer) = mpsc::channel();
        let job = PeerJob(Box::new(move |peer, cx| reply.send(f(peer, cx)).unwrap()));
        assert!(self.runtime().handle().send(0, job).is_ok());
        answer.recv_timeout(TIMEOUT).unwrap()
    }

    /// Asks the runtime thread until `done` is true.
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

    /// Waits until a connection appears and returns its key.
    pub fn first_link(&self) -> u64 {
        self.wait("a connection", |peer| !peer.links.is_empty());
        self.call(|peer, _cx| *peer.links.keys().min().unwrap())
    }

    /// Waits for one accepted socket (when there is no `server`).
    pub fn accepted(&self) -> Sock {
        self.wait("an accepted socket", |peer| !peer.accepted.is_empty());
        self.call(|peer, _cx| peer.accepted[0])
    }

    /// Waits for a connection to fail and returns the error kind, the rustls error, and whether it wraps a TLS
    /// error of either engine.
    pub fn failure(&self, id: u64) -> (ErrorKind, Option<corgio::tls::rustls::Error>, bool) {
        self.wait("the failure", move |peer| peer.link(id).failed.is_some());
        self.call(move |peer, _cx| {
            let error = peer.link(id).failed.as_ref().unwrap();
            let is_tls = crate::common::is_tls_error(error);
            (
                error.kind(),
                crate::common::tls_error(error).cloned(),
                is_tls,
            )
        })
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

impl Drop for PeerRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            thread::spawn(move || drop(runtime));
        }
    }
}

/// Completes a blocking client's handshake. What this side sends on its turn is gathered and sent in one write.
/// So plaintext written before the handshake goes in the same segment as the client's last handshake message.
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
            // Sends the alert the session queued, then reports the failure.
            let _ = conn.write_tls(sock);
            return Err(io::Error::new(ErrorKind::InvalidData, error));
        }
    }
}

/// Opens a listening socket on loopback and returns its address and a function that fetches one accepted connection.
/// That function panics if no connection arrives within the timeout. The accepted connection's receive buffer is
/// [`SOCKET_BUFFER`], and reads and writes have a timeout.
pub fn blocking_listener() -> (SocketAddr, impl FnOnce() -> TcpStream + Send + 'static) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    // An accepted connection inherits the listening socket's buffer sizes.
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
