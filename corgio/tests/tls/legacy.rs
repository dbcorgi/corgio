//! Old peers, the reason for the OpenSSL engine: a client or a server that speaks only TLS 1.0 with an RSA key
//! exchange suite. The OpenSSL engine, given a context that allows them, talks to them in both roles; the rustls
//! engine cannot. The peers are blocking OpenSSL sockets outside the runtime, limited to TLS 1.0 and one suite.
//!
//! `AES128-SHA` (RSA key exchange, AES-CBC) runs with any OpenSSL. `DES-CBC3-SHA` and `SEED-SHA` run with
//! `openssl-vendored`, which builds them in; a system OpenSSL may not have them.
//!
//! Old servers also renegotiate (TLS 1.2 and below), so a write made while one is in progress is checked here.

#![cfg(feature = "openssl")]

use crate::common::*;
use corgio::tls::openssl::asn1::Asn1Time;
use corgio::tls::openssl::bn::{BigNum, MsbOption};
use corgio::tls::openssl::hash::MessageDigest;
use corgio::tls::openssl::pkey::{PKey, Private};
use corgio::tls::openssl::provider::Provider;
use corgio::tls::openssl::rsa::Rsa;
use corgio::tls::openssl::ssl::{
    Ssl, SslContext, SslContextBuilder, SslMethod, SslStream, SslVerifyMode, SslVersion,
};
use corgio::tls::openssl::ssl::{SslOptions, SslRef};
use corgio::tls::openssl::x509::extension::{BasicConstraints, SubjectAlternativeName};
use corgio::tls::openssl::x509::{X509Name, X509};
use corgio::tls::rustls::{AlertDescription, Error as TlsError};
use foreign_types::ForeignTypeRef;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{mpsc, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// The suites the old peers offer, one at a time.
fn suites() -> Vec<&'static str> {
    vec![
        "AES128-SHA",
        #[cfg(feature = "openssl-vendored")]
        "DES-CBC3-SHA",
        #[cfg(feature = "openssl-vendored")]
        "SEED-SHA",
    ]
}

const MESSAGE: &[u8] = b"a message over TLS 1.0";

/// The protocol version and the suite a side settled on, by OpenSSL's names (`TLSv1`, `AES128-SHA`).
type Settled = (String, String);

// Loads OpenSSL's legacy provider (SEED lives there) next to the default one, once for the process. Loading it
// with the fallbacks kept leaves the default provider in place.
fn legacy_provider() {
    static LEGACY: OnceLock<Provider> = OnceLock::new();
    LEGACY.get_or_init(|| Provider::try_load(None, "legacy", true).unwrap());
}

/// An RSA certificate authority and an RSA certificate for [`NAME`] signed by it. RSA key exchange needs an RSA
/// key.
struct RsaPki {
    ca: X509,
    leaf: X509,
    key: PKey<Private>,
}

impl RsaPki {
    fn new() -> RsaPki {
        let ca_key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
        let ca = certificate("corgio legacy test ca", &ca_key, None, true);
        let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
        let leaf = certificate(NAME, &key, Some((&ca, &ca_key)), false);
        RsaPki { ca, leaf, key }
    }

    /// A context exactly as the documentation recommends for old peers: TLS 1.0 and up, security level 0, and the
    /// cipher list given there. It does not use the `SslAcceptor` / `SslConnector` presets.
    fn legacy(&self, method: SslMethod) -> SslContextBuilder {
        legacy_provider();
        let mut builder = SslContext::builder(method).unwrap();
        builder
            .set_min_proto_version(Some(SslVersion::TLS1))
            .unwrap();
        builder.set_security_level(0);
        builder
            .set_cipher_list("ALL:!aNULL:!eNULL:@SECLEVEL=0")
            .unwrap();
        builder
    }

    /// The runtime's server context.
    fn server(&self) -> SslContext {
        let mut builder = self.legacy(SslMethod::tls_server());
        self.present(&mut builder);
        builder.build()
    }

    /// The runtime's client context.
    fn client(&self) -> SslContext {
        let mut builder = self.legacy(SslMethod::tls_client());
        self.trust(&mut builder);
        builder.build()
    }

    /// The context of an old peer: TLS 1.0 only, and only `suite`.
    fn old(&self, method: SslMethod, suite: &str) -> SslContextBuilder {
        legacy_provider();
        let mut builder = SslContext::builder(method).unwrap();
        builder
            .set_min_proto_version(Some(SslVersion::TLS1))
            .unwrap();
        builder
            .set_max_proto_version(Some(SslVersion::TLS1))
            .unwrap();
        builder.set_security_level(0);
        builder.set_cipher_list(suite).unwrap();
        builder
    }

    fn present(&self, builder: &mut SslContextBuilder) {
        builder.set_certificate(&self.leaf).unwrap();
        builder.set_private_key(&self.key).unwrap();
    }

    fn trust(&self, builder: &mut SslContextBuilder) {
        builder.cert_store_mut().add_cert(self.ca.clone()).unwrap();
        builder.set_verify(SslVerifyMode::PEER);
    }
}

// A certificate for `name` with `key`, signed by `issuer` (self-signed without one).
fn certificate(
    name: &str,
    key: &PKey<Private>,
    issuer: Option<(&X509, &PKey<Private>)>,
    ca: bool,
) -> X509 {
    let mut subject = X509Name::builder().unwrap();
    subject.append_entry_by_text("CN", name).unwrap();
    let subject = subject.build();
    let mut builder = X509::builder().unwrap();
    builder.set_version(2).unwrap();
    let mut serial = BigNum::new().unwrap();
    serial.rand(64, MsbOption::MAYBE_ZERO, false).unwrap();
    builder
        .set_serial_number(&serial.to_asn1_integer().unwrap())
        .unwrap();
    builder.set_subject_name(&subject).unwrap();
    builder.set_pubkey(key).unwrap();
    builder
        .set_not_before(&Asn1Time::days_from_now(0).unwrap())
        .unwrap();
    builder
        .set_not_after(&Asn1Time::days_from_now(2).unwrap())
        .unwrap();
    if ca {
        let constraints = BasicConstraints::new().critical().ca().build().unwrap();
        builder.append_extension(constraints).unwrap();
    } else {
        let context = builder.x509v3_context(issuer.map(|(ca, _)| &**ca), None);
        let names = SubjectAlternativeName::new()
            .dns(name)
            .build(&context)
            .unwrap();
        builder.append_extension(names).unwrap();
    }
    let (issuer_name, signer) = match issuer {
        Some((ca, ca_key)) => (ca.subject_name().to_owned().unwrap(), ca_key),
        None => (subject, key),
    };
    builder.set_issuer_name(&issuer_name).unwrap();
    builder.sign(signer, MessageDigest::sha256()).unwrap();
    builder.build()
}

// The version and suite a blocking OpenSSL socket settled on.
fn settled<S>(stream: &SslStream<S>) -> Settled {
    let ssl = stream.ssl();
    let suite = ssl.current_cipher().map(|cipher| cipher.name().to_string());
    (ssl.version_str().to_string(), suite.unwrap_or_default())
}

// The version and suite the runtime side's stream settled on.
fn stream_settled(host: &mut Host, id: u64) -> Settled {
    let ssl = host
        .conn(id)
        .tls()
        .connection()
        .openssl()
        .expect("an OpenSSL stream");
    let suite = ssl.current_cipher().map(|cipher| cipher.name().to_string());
    (ssl.version_str().to_string(), suite.unwrap_or_default())
}

// An old client: connects, sends `MESSAGE`, reads the echo, and ends with close_notify. Returns what it read and
// what it settled on.
fn old_client(context: SslContext, addr: SocketAddr) -> io::Result<(Vec<u8>, Settled)> {
    let sock = TcpStream::connect_timeout(&addr, TIMEOUT)?;
    sock.set_read_timeout(Some(TIMEOUT))?;
    let mut ssl = Ssl::new(&context).unwrap();
    ssl.set_hostname(NAME).unwrap();
    ssl.param_mut().set_host(NAME).unwrap();
    let mut stream = ssl.connect(sock).map_err(io::Error::other)?;
    stream.write_all(MESSAGE)?;
    let mut echoed = vec![0; MESSAGE.len()];
    stream.read_exact(&mut echoed)?;
    stream.shutdown().map_err(io::Error::other)?;
    Ok((echoed, settled(&stream)))
}

// An old server: accepts one connection, sends back what it reads until the peer's close_notify, then ends with
// close_notify too. Returns the bytes it echoed and what it settled on.
fn old_server(context: SslContext) -> (SocketAddr, JoinHandle<io::Result<(usize, Settled)>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let thread = thread::spawn(move || {
        let (sock, _) = listener.accept()?;
        sock.set_read_timeout(Some(TIMEOUT))?;
        let mut stream = Ssl::new(&context)
            .unwrap()
            .accept(sock)
            .map_err(io::Error::other)?;
        let mut buf = [0; 1024];
        let mut echoed = 0;
        loop {
            match stream.read(&mut buf)? {
                0 => break,
                n => {
                    stream.write_all(&buf[..n])?;
                    echoed += n;
                }
            }
        }
        stream.shutdown().map_err(io::Error::other)?;
        Ok((echoed, settled(&stream)))
    });
    (addr, thread)
}

// Defect this test catches: the OpenSSL engine (or the context shape the documentation recommends) cannot accept
// a client that offers only TLS 1.0 and an RSA key exchange suite. Data goes both ways, and both sides report
// TLS 1.0 and that suite.
#[test]
fn the_openssl_engine_accepts_an_old_client() {
    let pki = RsaPki::new();
    for suite in suites() {
        let server = Server::start(Some((Accept::Openssl(pki.server()), Policy::ECHO)));
        let mut client = pki.old(SslMethod::tls_client(), suite);
        pki.trust(&mut client);
        let (echoed, client_settled) = old_client(client.build(), server.addr()).unwrap();
        assert_eq!(echoed, MESSAGE, "{suite}");
        let expected = ("TLSv1".to_string(), suite.to_string());
        assert_eq!(client_settled, expected);
        let id = server.first_conn();
        server.wait("the client's close_notify", move |host| {
            host.conn(id).end.is_some()
        });
        let (server_settled, got) =
            server.call(move |host, _cx| (stream_settled(host, id), host.conn(id).got.clone()));
        assert_eq!(server_settled, expected);
        assert_eq!(got, MESSAGE, "{suite}");
        server.stop();
    }
}

// Defect this test catches: the OpenSSL engine cannot connect to a server that speaks only TLS 1.0 and an RSA key
// exchange suite.
#[test]
fn the_openssl_engine_connects_to_an_old_server() {
    let pki = RsaPki::new();
    for suite in suites() {
        let mut server = pki.old(SslMethod::tls_server(), suite);
        pki.present(&mut server);
        let (addr, peer) = old_server(server.build());
        let runtime = Server::start(None);
        let config = Connect::Openssl(pki.client());
        let id = runtime.call(move |host, cx| {
            let id = host.dial(cx, addr, config, NAME, Policy::COLLECT);
            let conn = host.conn(id);
            conn.out = MESSAGE.to_vec();
            conn.close_when_drained = true;
            id
        });
        runtime.wait("the server's close_notify", move |host| {
            let conn = host.conn(id);
            conn.end.is_some() || conn.failed.is_some()
        });
        let (got, clean, client_settled) = runtime.call(move |host, _cx| {
            let settled = stream_settled(host, id);
            let conn = host.conn(id);
            let clean = conn.end.as_ref().is_some_and(Result::is_ok);
            (conn.got.clone(), clean, settled)
        });
        assert!(clean, "the read did not end with close_notify ({suite})");
        assert_eq!(got, MESSAGE, "{suite}");
        let expected = ("TLSv1".to_string(), suite.to_string());
        assert_eq!(client_settled, expected);
        let (echoed, server_settled) = peer.join().unwrap().unwrap();
        assert_eq!(echoed, MESSAGE.len(), "{suite}");
        assert_eq!(server_settled, expected);
        runtime.stop();
    }
}

// The same old peers fail against the rustls engine, which has neither TLS 1.0 nor these suites. This is why
// the OpenSSL engine exists; if it passed, the tests above would prove nothing about the engine choice.
#[test]
fn the_rustls_engine_cannot_talk_to_old_peers() {
    let pki = RsaPki::new();
    let modern = Pki::from_der(
        pki.ca.to_der().unwrap(),
        pki.leaf.to_der().unwrap(),
        pki.key.private_key_to_pkcs8().unwrap(),
    );
    let versions = versions()[1];
    for suite in suites() {
        // An old client against the rustls server side.
        let server = Server::start(Some((
            modern.accept(Engine::Rustls, versions),
            Policy::ECHO,
        )));
        let mut client = pki.old(SslMethod::tls_client(), suite);
        pki.trust(&mut client);
        assert!(
            old_client(client.build(), server.addr()).is_err(),
            "{suite}"
        );
        let id = server.first_conn();
        server.wait("the handshake failure", move |host| {
            host.conn(id).failed.is_some()
        });
        server.call(move |host, _cx| {
            let err = tls_error(host.conn(id).failed.as_ref().unwrap());
            assert!(
                matches!(err, Some(TlsError::PeerIncompatible(_))),
                "{suite}: {err:?}"
            );
        });
        server.stop();

        // The rustls client side against an old server.
        let mut old = pki.old(SslMethod::tls_server(), suite);
        pki.present(&mut old);
        let (addr, peer) = old_server(old.build());
        let runtime = Server::start(None);
        let config = modern.connect(Engine::Rustls, versions);
        let id = runtime.call(move |host, cx| host.dial(cx, addr, config, NAME, Policy::COLLECT));
        runtime.wait("the handshake failure", move |host| {
            host.conn(id).failed.is_some()
        });
        runtime.call(move |host, _cx| {
            let err = tls_error(host.conn(id).failed.as_ref().unwrap());
            assert!(
                matches!(
                    err,
                    Some(TlsError::AlertReceived(AlertDescription::ProtocolVersion))
                ),
                "{suite}: {err:?}"
            );
        });
        assert!(peer.join().unwrap().is_err(), "{suite}");
        runtime.stop();
    }
}

// What `openssl-vendored` builds in: the 3DES and SEED suites exist at security level 0. A cipher list that
// matches no suite is an error, so each suite is set alone.
#[cfg(feature = "openssl-vendored")]
#[test]
fn the_vendored_build_has_the_old_suites() {
    legacy_provider();
    for suite in [
        "DES-CBC3-SHA",
        "SEED-SHA",
        "CAMELLIA128-SHA",
        "IDEA-CBC-SHA",
        "RC4-SHA",
    ] {
        let mut builder = SslContext::builder(SslMethod::tls()).unwrap();
        builder.set_security_level(0);
        assert!(builder.set_cipher_list(suite).is_ok(), "{suite} is missing");
    }
}

// Neither the openssl crate nor openssl-sys binds SSL_renegotiate, so the test declares it. The library itself
// stays free of unsafe code; only this test asks a server to renegotiate.
extern "C" {
    fn SSL_renegotiate(ssl: *mut std::ffi::c_void) -> std::ffi::c_int;
}

// Makes the server ask for a renegotiation: its next handshake step sends HelloRequest.
fn request_renegotiation(ssl: &SslRef) {
    let ssl = ForeignTypeRef::as_ptr(ssl).cast();
    // SAFETY: `ssl` points to the live SSL of a stream borrowed for this call; SSL_renegotiate only marks it.
    let requested = unsafe { SSL_renegotiate(ssl) };
    assert_eq!(requested, 1, "SSL_renegotiate refused");
}

// Defect this test catches: a write made while a renegotiation the server started is in progress takes nothing
// and returns `WouldBlock`, and the renegotiation then ends on a receive. A handler that writes again only after
// `on_sent` (like `Conn::write_out`) then holds its data for good. The server asks for a full renegotiation (no
// session resumption), so its flight is the last one. The runtime's client writes once it is inside the
// renegotiation, and every byte, then close_notify, must reach the server. With 100 KB the write fills the
// buffer limit and the rest waits for `on_sent`; with 1000 bytes everything is taken at once and `close_write`
// comes while the renegotiation is still going, so close_notify (and the FIN) must wait behind the held bytes.
#[test]
fn a_write_during_a_renegotiation_the_server_started_goes_out() {
    for len in [100_000, 1000] {
        write_during_renegotiation(len);
    }
}

fn write_during_renegotiation(len: usize) {
    let pki = RsaPki::new();
    let mut server = pki.legacy(SslMethod::tls_server());
    pki.present(&mut server);
    server
        .set_max_proto_version(Some(SslVersion::TLS1_2))
        .unwrap();
    server.set_options(SslOptions::NO_SESSION_RESUMPTION_ON_RENEGOTIATION);
    let context = server.build();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (requested, wait_requested) = mpsc::channel::<()>();
    let (go, wait_go) = mpsc::channel::<()>();
    let peer = thread::spawn(move || -> io::Result<usize> {
        let (sock, _) = listener.accept()?;
        // Without the fix the data never comes; this read timeout turns the hang into a failure.
        sock.set_read_timeout(Some(Duration::from_secs(3)))?;
        let mut stream = Ssl::new(&context)
            .unwrap()
            .accept(sock)
            .map_err(io::Error::other)?;
        request_renegotiation(stream.ssl());
        // Sends HelloRequest.
        stream.do_handshake().map_err(io::Error::other)?;
        requested.send(()).unwrap();
        // Holds the rest of the renegotiation until the client has written.
        wait_go.recv_timeout(TIMEOUT).unwrap();
        let mut buf = [0; 16 * 1024];
        let mut got = 0;
        loop {
            match stream.read(&mut buf)? {
                0 => break,
                n => got += n,
            }
        }
        stream.shutdown().map_err(io::Error::other)?;
        Ok(got)
    });

    let runtime = Server::start(None);
    let config = Connect::Openssl(pki.client());
    let id = runtime.call(move |host, cx| host.dial(cx, addr, config, NAME, Policy::COLLECT));
    wait_requested.recv_timeout(TIMEOUT).unwrap();
    // The client took HelloRequest and sent its ClientHello: it is inside the renegotiation.
    runtime.wait("the renegotiation", move |host| {
        let conn = host.conn(id);
        let ssl = conn.tls.as_ref().and_then(|tls| tls.connection().openssl());
        conn.established && ssl.is_some_and(|ssl| !ssl.is_init_finished())
    });
    runtime.call(move |host, cx| {
        let conn = host.conn(id);
        conn.out = payload(len);
        conn.close_when_drained = true;
        conn.write_out(cx);
    });
    go.send(()).unwrap();
    let got = peer.join().unwrap();
    let got = got.map_err(|e| e.kind());
    assert_eq!(got, Ok(len), "the server did not get every byte ({len})");
    runtime.wait("the write shutdown", move |host| {
        host.conn(id).done.is_some()
    });
    let (closed, done) = runtime.call(move |host, _cx| {
        let conn = host.conn(id);
        let closed: Vec<bool> = conn.closed_write.iter().map(Result::is_ok).collect();
        (closed, conn.done.as_ref().unwrap().is_ok())
    });
    assert_eq!(closed, [true, true], "close_write ({len})");
    assert!(done, "the write side did not close cleanly ({len})");
    runtime.stop();
}
