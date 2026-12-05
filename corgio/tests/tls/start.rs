//! Start: getting the socket back when the stream could not start, handshake failure, and switching from
//! plaintext to TLS (`prefix`).

use crate::common::*;
use corgio::tls::rustls::{self, ClientConnection, ServerConfig, StreamOwned};
use std::io::{ErrorKind, Read, Write};
use std::sync::Arc;
use std::thread;

// The token that closes the socket of a stream that could not start (plus `CLOSE`).
const FAILED: u64 = 1000;

// Defect this test catches: a failed start closes or loses the socket. The `Sock` returned by `StartError` is
// the same as the one passed in, and `close` on that `Sock` ends with `Done(Ok)`, not `NotFound`.
#[test]
fn a_failed_start_hands_the_socket_back() {
    let pki = Pki::new();
    let mut early = ServerConfig::clone(&pki.server_config(versions()[0]));
    early.max_early_data_size = 1024;
    // A rustls configuration that accepts 0-RTT data.
    let mut cases = vec![(
        Accept::Rustls(Arc::new(early)),
        &b""[..],
        ErrorKind::InvalidInput,
    )];
    // A prefix that is not TLS, for each engine.
    for engine in engines() {
        let accept = pki.accept(engine, versions()[0]);
        cases.push((accept, b"GET / HTTP/1.1\r\n\r\n", ErrorKind::InvalidData));
    }
    for (at, (accept, prefix, kind)) in cases.into_iter().enumerate() {
        let server = Server::start(None);
        let _client = connect(server.addr());
        let sock = server.accepted();
        let (error, is_tls, back) = server.call(move |_host, cx| {
            let error = accept.stream(sock, prefix, 1).unwrap_err();
            let is_tls = is_tls_error(error.error());
            let (error, back) = error.into_parts();
            cx.close(back, FAILED | CLOSE);
            (error.kind(), is_tls, back)
        });
        assert_eq!(error, kind, "case {at}");
        // The 0-RTT configuration is not a TLS error, and an unreadable prefix is a TLS error.
        assert_eq!(is_tls, kind == ErrorKind::InvalidData, "case {at}");
        assert_eq!(back, sock, "case {at}");
        server.wait("the close", |host| host.closed.contains_key(&FAILED));
        let closed =
            server.call(|host, _cx| host.closed[&FAILED].as_ref().map_err(|e| e.kind()).copied());
        assert_eq!(closed, Ok(()), "case {at}");
        server.stop();
    }
}

// Defect this test catches: no alert is sent on handshake failure, and the socket disappears after the
// failure. The client side connects to a blocking server that presents a certificate the runtime does not
// trust.
#[test]
fn a_failed_handshake_sends_an_alert_and_keeps_the_socket() {
    for (engine, versions) in matrix() {
        let trusted = Pki::new();
        let other = Pki::new();
        let (addr, peer) = blocking_server(other.server_config(versions), |server| {
            while server.conn.is_handshaking() {
                server.conn.complete_io(&mut server.sock)?;
            }
            Ok(())
        });
        let runtime = Server::start(None);
        let config = trusted.connect(engine, versions);
        let id = runtime.call(move |host, cx| host.dial(cx, addr, config, NAME, Policy::COLLECT));
        runtime.wait("the handshake failure", move |host| {
            host.conn(id).failed.is_some()
        });
        let (kind, is_tls) = runtime.call(move |host, _cx| {
            let error = host.conn(id).failed.as_ref().unwrap();
            (error.kind(), is_tls_error(error))
        });
        assert_eq!(kind, ErrorKind::InvalidData, "{engine:?}");
        assert!(
            is_tls,
            "the error does not carry the engine's TLS error ({engine:?})"
        );
        // The peer received the alert.
        let error = peer.join().unwrap().unwrap_err();
        assert!(
            matches!(tls_error(&error), Some(rustls::Error::AlertReceived(_))),
            "the peer got {error}"
        );
        runtime.call(move |host, cx| host.close(cx, id));
        runtime.wait("the close", move |host| host.closed.contains_key(&id));
        let closed =
            runtime.call(move |host, _cx| host.closed[&id].as_ref().map_err(|e| e.kind()).copied());
        assert_eq!(closed, Ok(()));
        runtime.stop();
    }
}

// Defect this test catches: `prefix` is dropped, or an empty `prefix` is passed and recorded as a TCP end. The
// peer sends a plaintext line followed by the first TLS bytes (ClientHello) in the same write. The handler
// receives both with one plaintext receive and passes the bytes after the plaintext as `prefix`.
#[test]
fn tls_bytes_received_with_the_plaintext_start_the_session() {
    const LINE: &[u8] = b"STARTTLS\r\n";
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let server = Server::start(None);
        let config = pki.client_config(versions);
        let addr = server.addr();
        let peer = thread::spawn(move || {
            let mut conn = ClientConnection::new(config, server_name(NAME)).unwrap();
            let mut first = LINE.to_vec();
            conn.write_tls(&mut first).unwrap();
            let mut sock = connect(addr);
            sock.write_all(&first).unwrap();
            let mut client = StreamOwned::new(conn, sock);
            client.write_all(b"after the switch").unwrap();
            let mut echoed = [0; 16];
            client.read_exact(&mut echoed).unwrap();
            echoed
        });
        let sock = server.accepted();
        server.call(move |_host, cx| cx.recv_once(sock, PLAIN));
        server.wait("the plaintext", |host| host.plain.is_some());
        let accept = pki.accept(engine, versions);
        let prefix_len = server.call(move |host, cx| {
            let bytes = host.plain.take().unwrap();
            assert!(bytes.starts_with(LINE));
            let prefix = &bytes[LINE.len()..];
            host.serve(cx, sock, &accept, prefix, Policy::ECHO).unwrap();
            prefix.len()
        });
        assert!(prefix_len > 0, "the TLS bytes came in another receive");
        assert_eq!(&peer.join().unwrap(), b"after the switch");
        server.stop();
    }
}
