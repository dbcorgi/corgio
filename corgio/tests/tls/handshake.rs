//! The handshake: an untrusted certificate and a wrong name, non-TLS bytes, a stalled peer and the timeout, the
//! TCP stream ending during the handshake, a reply that does not fit in the socket, and what the handshake settles
//! (version, ALPN, SNI, certificate). Moved from the old readiness-based TLS tests (`server`, `client`, `direct`,
//! `interest`).

use crate::common::{
    blocking_server, client, connect, exchange, finish_handshake, server_name, tls_error, versions,
    NAME, SOCKET_BUFFER,
};
use crate::peer::{blocking_listener, Certs, Mode, PeerRuntime};
use corgio::tls::rustls::pki_types::CertificateDer;
use corgio::tls::rustls::{
    AlertDescription, CertificateError, ClientConnection, Connection, Error, NamedGroup,
    ProtocolVersion,
};
use socket2::SockRef;
use std::io::{ErrorKind, Read, Write};
use std::slice;
use std::time::{Duration, Instant};

#[test]
fn untrusted_certificate_fails_the_handshake_on_both_sides() {
    let (pki, other) = (Certs::new(0), Certs::new(0));
    for versions in versions() {
        let server = PeerRuntime::start(Some((pki.server_config(versions, &[]), Mode::Echo)));
        // The client trusts only a different certificate authority.
        let mut client = client(server.addr(), other.client_config(versions, &[]));
        let error = finish_handshake(&mut client).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(matches!(
            tls_error(&error),
            Some(Error::InvalidCertificate(CertificateError::UnknownIssuer))
        ));

        // The server learns of the failure from the alert the client sent.
        let (kind, error) = server.failure(server.first_link());
        assert_eq!(kind, ErrorKind::InvalidData);
        assert!(matches!(
            error,
            Some(Error::AlertReceived(AlertDescription::UnknownCA))
        ));
        server.stop();
    }
}

#[test]
fn garbage_instead_of_a_handshake_is_answered_with_an_alert() {
    let pki = Certs::new(0);
    let config = pki.server_config(versions()[0], &[]);
    let server = PeerRuntime::start(Some((config, Mode::Echo)));
    let mut client = connect(server.addr());
    client.write_all(b"GET / HTTP/1.1\r\n\r\n").unwrap();

    let id = server.first_link();
    let (kind, error) = server.failure(id);
    assert_eq!(kind, ErrorKind::InvalidData);
    assert!(error.is_some());
    // Closes after sending the alert. Closing while sending would cancel the alert.
    server.wait("the alert", move |peer| {
        peer.link(id).tls().in_flight() == 0
    });
    server.call(move |peer, cx| peer.close(cx, id));
    // The server sends an alert record before closing: type 21 (alert), length 2, level 2 (fatal).
    let mut reply = Vec::new();
    client.read_to_end(&mut reply).unwrap();
    assert_eq!(reply.len(), 7, "not a single alert record: {reply:?}");
    assert_eq!((reply[0], &reply[3..6]), (21, &[0, 2, 2][..]));
    server.stop();
}

#[test]
fn stalled_handshake_is_closed_by_a_timer() {
    const HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(200);
    let pki = Certs::new(0);
    let versions = versions()[0];
    let server = PeerRuntime::start(Some((pki.server_config(versions, &[]), Mode::Echo)));
    server.call(|peer, _cx| peer.handshake_timeout = Some(HANDSHAKE_TIMEOUT));

    // Sends only the first part of the first message and stops.
    let mut session =
        ClientConnection::new(pki.client_config(versions, &[]), server_name(NAME)).unwrap();
    let mut hello = Vec::new();
    session.write_tls(&mut hello).unwrap();
    let mut client = connect(server.addr());
    let started = Instant::now();
    client.write_all(&hello[..hello.len() / 2]).unwrap();

    // If the server closes, the read ends with 0 bytes. If it does not, the read hits its timeout and fails.
    let mut rest = Vec::new();
    client.read_to_end(&mut rest).unwrap();
    assert!(rest.is_empty());
    assert!(started.elapsed() >= HANDSHAKE_TIMEOUT);
    let id = server.first_link();
    assert!(server.call(move |peer, _cx| peer.link(id).timed_out));
    server.stop();
}

#[test]
fn handshake_results_are_read_from_the_connection() {
    let pki = Certs::new(0);
    for versions in versions() {
        let config = pki.server_config(versions, &[b"redis", b"mysql"]);
        let server = PeerRuntime::start(Some((config, Mode::Echo)));
        let config = pki.client_config(versions, &[b"mysql"]);
        let mut client = client(server.addr(), config);
        assert_eq!(exchange(&mut client, b"hello").unwrap(), b"hello");

        // The server certificate and ALPN the client saw.
        let certificates: &[CertificateDer<'_>] = client.conn.peer_certificates().unwrap();
        assert_eq!(certificates, slice::from_ref(&pki.leaf));
        assert_eq!(client.conn.alpn_protocol(), Some(&b"mysql"[..]));
        // With only aws-lc-rs enabled, TLS 1.3 exchanges keys with a post-quantum hybrid group.
        if cfg!(all(feature = "aws-lc-rs", not(feature = "ring")))
            && versions[0].version == ProtocolVersion::TLSv1_3
        {
            let group = client.conn.negotiated_key_exchange_group().unwrap().name();
            assert_eq!(group, NamedGroup::X25519MLKEM768);
        }
        // What the server handler read through `TlsStream::connection`.
        let id = server.first_link();
        let (version, alpn, sni) = server.call(move |peer, _cx| {
            let Connection::Server(session) = peer.link(id).tls().connection() else {
                panic!("not a server session");
            };
            (
                session.protocol_version(),
                session.alpn_protocol().map(<[u8]>::to_vec),
                session.server_name().map(str::to_string),
            )
        });
        assert_eq!(version, Some(versions[0].version));
        assert_eq!(alpn, Some(b"mysql".to_vec()));
        assert_eq!(sni.as_deref(), Some(NAME));
        server.stop();
    }
}

#[test]
fn wrong_name_fails_the_handshake_on_both_sides() {
    let pki = Certs::new(0);
    for versions in versions() {
        let (addr, peer) = blocking_server(pki.server_config(versions, &[]), |server| {
            let mut byte = [0];
            server.read(&mut byte)
        });
        let runtime = PeerRuntime::start(None);
        // Connects with a name not in the certificate.
        let config = pki.client_config(versions, &[]);
        let id =
            runtime.call(move |peer, cx| peer.dial(cx, addr, config, "wrong.test", Mode::Collect));

        let (kind, error) = runtime.failure(id);
        assert_eq!(kind, ErrorKind::InvalidData);
        assert!(matches!(
            error,
            Some(Error::InvalidCertificate(
                CertificateError::NotValidForNameContext { .. }
            ))
        ));
        let (established, got) = runtime.call(move |peer, _cx| {
            let conn = peer.link(id);
            (conn.established, conn.got.len())
        });
        assert!(!established);
        assert_eq!(got, 0);
        // The server learns of the failure from the alert the client sent before closing.
        let error = peer.join().unwrap().unwrap_err();
        assert!(matches!(
            tls_error(&error),
            Some(Error::AlertReceived(AlertDescription::BadCertificate))
        ));
        runtime.stop();
    }
}

#[test]
fn server_that_never_answers_is_closed_by_a_timer() {
    const HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(200);
    let pki = Certs::new(0);
    let runtime = PeerRuntime::start(None);
    runtime.call(|peer, _cx| peer.handshake_timeout = Some(HANDSHAKE_TIMEOUT));
    // A server that accepts the TCP connection but sends nothing over TLS.
    let (addr, accepting) = blocking_listener();
    let config = pki.client_config(versions()[0], &[]);
    let started = Instant::now();
    let id = runtime.call(move |peer, cx| peer.dial(cx, addr, config, NAME, Mode::Collect));
    let mut silent = accepting();

    runtime.wait("the handshake timeout", move |peer| {
        peer.closed.contains_key(&id)
    });
    assert!(runtime.call(move |peer, _cx| peer.link(id).timed_out));
    assert!(started.elapsed() >= HANDSHAKE_TIMEOUT);
    // The client closed, so the TCP stream ends after the first message it sent.
    let mut hello = Vec::new();
    silent.read_to_end(&mut hello).unwrap();
    assert!(!hello.is_empty());
    runtime.stop();
}

#[test]
fn peer_closing_during_the_handshake_is_unexpected_eof() {
    let pki = Certs::new(0);
    for versions in versions() {
        let server = PeerRuntime::start(Some((pki.server_config(versions, &[]), Mode::Echo)));
        // Sends only the first part of the first message and closes TCP.
        let mut session =
            ClientConnection::new(pki.client_config(versions, &[]), server_name(NAME)).unwrap();
        let mut hello = Vec::new();
        session.write_tls(&mut hello).unwrap();
        let mut peer = connect(server.addr());
        peer.write_all(&hello[..hello.len() / 2]).unwrap();
        drop(peer);

        let (kind, _) = server.failure(server.first_link());
        assert_eq!(kind, ErrorKind::UnexpectedEof);
        server.stop();
    }
}

// The server's handshake reply does not fit in the socket. The client sends nothing until it has received the
// whole reply, so the handshake makes progress only if the stream sends the rest again after a short `Sent`.
#[test]
fn handshake_answer_that_does_not_fit_the_socket_is_sent_in_parts() {
    // Enlarges the certificate so that the server's reply is larger than both socket buffers (`SOCKET_BUFFER`)
    // combined.
    let pki = Certs::new(40 * 1024);
    for versions in versions() {
        let server = PeerRuntime::start(None);
        let mut client = client(server.addr(), pki.client_config(versions, &[]));
        // Shrinks the send buffer of the runtime's socket. Detaches the socket, shrinks the buffer, attaches it
        // again, and puts TLS on top.
        let sock = server.accepted();
        let config = pki.server_config(versions, &[]);
        let id = server.call(move |peer, cx| {
            let stream = cx.detach(sock).unwrap();
            SockRef::from(&stream)
                .set_send_buffer_size(SOCKET_BUFFER)
                .unwrap();
            let sock = cx.attach(stream).unwrap();
            peer.serve(cx, sock, config, Mode::Echo)
        });

        // Sends only the first message, and does not read the reply until the server starts sending it.
        client.conn.write_tls(&mut client.sock).unwrap();
        server.wait("the handshake answer", move |peer| {
            peer.link(id).tls().in_flight() > 0 && peer.link(id).tls().is_handshaking()
        });

        // Now reads. The handshake finishes only if the server sends the rest.
        client.write_all(b"ping").unwrap();
        let mut reply = [0; 4];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"ping");
        // The reply goes as one buffer, so two or more `Sent` mean a short send followed by sending the rest.
        // Windows can accept far more than the send buffer ("Platform" in `corgio`), so the send is sometimes not
        // short.
        #[cfg(not(windows))]
        {
            let sends = server.call(move |peer, _cx| peer.link(id).handshake_sends);
            assert!(sends >= 2, "the answer went out in {sends} send(s)");
        }
        drop(client);
        server.stop();
    }
}
