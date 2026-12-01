//! 런타임의 TLS 서버와 런타임 밖의 블로킹 rustls 클라이언트.

use crate::common::{self, Pki, NAME};
use crate::echo::{End, Negotiated, Options, Server};
use dbcorgi_pool_tls::rustls::pki_types::CertificateDer;
use dbcorgi_pool_tls::rustls::{AlertDescription, CertificateError, ClientConnection, Error};
use std::io::{ErrorKind, Read, Write};
use std::slice;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};

#[test]
fn small_messages_round_trip_on_every_thread() {
    const THREADS: usize = 3;
    let pki = Pki::new(0);
    for versions in common::versions() {
        let mut options = Options::new(pki.server_config(versions, &[]));
        options.threads = THREADS;
        let server = Server::start(options);
        // 연결은 스레드에 돌아가며 맡겨지므로 스레드 수의 두 배면 모든 스레드를 두 번씩 거친다.
        let mut clients: Vec<_> = (0..2 * THREADS)
            .map(|_| common::client(server.addr, pki.client_config(versions, &[]), NAME))
            .collect();
        for round in 0..3 {
            for (i, client) in clients.iter_mut().enumerate() {
                let message = format!("round {round} client {i}");
                client.write_all(message.as_bytes()).unwrap();
                let mut reply = vec![0; message.len()];
                client.read_exact(&mut reply).unwrap();
                assert_eq!(reply, message.as_bytes());
                assert_eq!(client.conn.protocol_version(), Some(versions[0].version));
            }
        }
        drop(clients);
        server.stop();
    }
}

#[test]
fn multi_megabyte_payload_is_intact_in_both_directions() {
    const LEN: usize = 4 * 1024 * 1024;
    let pki = Pki::new(0);
    let sent = common::payload(LEN);
    for versions in common::versions() {
        // 읽기와 쓰기 소식을 함께 등록해 둔 서버와, interest()를 따라 등록을 바꾸는 서버.
        for tracked in [false, true] {
            let mut options = Options::new(pki.server_config(versions, &[]));
            options.tracked = tracked;
            let server = Server::start(options);
            let mut client = common::client(server.addr, pki.client_config(versions, &[]), NAME);
            let received = common::exchange(&mut client, &sent).unwrap();

            assert_eq!(received.len(), sent.len());
            assert!(
                received == sent,
                "echoed payload differs from what was sent"
            );
            assert!(matches!(server.end(), End::Clean(_)));
            let stats = &server.stats;
            // 예산이 4096바이트이므로 여러 번 물러났어야 하고, 레코드 하나가 그보다 크므로 물러날 때
            // 세션에 평문이 남아 있던 적이 있어야 한다.
            assert!(stats.yields.load(Relaxed) > 0);
            assert!(stats.buffered_yields.load(Relaxed) > 0);
            // 클라이언트는 쓰기가 막혀야 읽으므로 서버의 쓰기도 막혔어야 한다.
            assert!(stats.blocked_writes.load(Relaxed) > 0);
            if tracked {
                // 쓰기가 막혔을 때 쓰기 소식을 청하지 않았다면 여기까지 오지 못한다.
                assert!(stats.stream_writable.load(Relaxed) > 0);
            }
            server.stop();
        }
    }
}

#[test]
fn orderly_close_sends_close_notify_then_fin() {
    let pki = Pki::new(0);
    for versions in common::versions() {
        let server = Server::start(Options::new(pki.server_config(versions, &[])));
        let mut client = common::client(server.addr, pki.client_config(versions, &[]), NAME);
        // 클라이언트가 close_notify로 보내기를 끝낸다. 서버는 받은 것을 다 돌려보낸 뒤에 끝내야 한다.
        // exchange는 서버의 close_notify를 받아야 Ok를 돌려준다.
        let received = common::exchange(&mut client, b"last words").unwrap();
        assert_eq!(received, b"last words");
        assert!(matches!(server.end(), End::Clean(_)));

        // close_notify 뒤에는 TCP FIN이 와 있어야 한다. 그 사이에 다른 바이트는 없다.
        client.sock.set_nonblocking(false).unwrap();
        let mut rest = Vec::new();
        client.sock.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty(), "bytes after close_notify: {rest:?}");
        server.stop();
    }
}

#[test]
fn tcp_close_without_close_notify_is_an_error() {
    let pki = Pki::new(0);
    for versions in common::versions() {
        let server = Server::start(Options::new(pki.server_config(versions, &[])));
        let mut client = common::client(server.addr, pki.client_config(versions, &[]), NAME);
        client.write_all(b"ping").unwrap();
        let mut reply = [0; 4];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"ping");
        // close_notify를 보내지 않고 TCP를 닫는다.
        drop(client);

        let End::Failed(error) = server.end() else {
            panic!("the connection did not end with an error");
        };
        assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
        server.stop();
    }
}

#[test]
fn untrusted_certificate_fails_the_handshake_on_both_sides() {
    let (pki, other) = (Pki::new(0), Pki::new(0));
    for versions in common::versions() {
        let server = Server::start(Options::new(pki.server_config(versions, &[])));
        // 클라이언트는 다른 인증 기관만 믿는다.
        let mut client = common::client(server.addr, other.client_config(versions, &[]), NAME);
        let error = common::finish_handshake(&mut client).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(matches!(
            common::tls_error(&error),
            Some(Error::InvalidCertificate(CertificateError::UnknownIssuer))
        ));

        // 서버는 클라이언트가 보낸 경보로 실패를 안다.
        let End::Failed(error) = server.end() else {
            panic!("the handshake did not fail on the server");
        };
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(matches!(
            common::tls_error(&error),
            Some(Error::AlertReceived(AlertDescription::UnknownCA))
        ));
        server.stop();
    }
}

#[test]
fn garbage_instead_of_a_handshake_is_answered_with_an_alert() {
    let pki = Pki::new(0);
    let server = Server::start(Options::new(pki.server_config(common::versions()[0], &[])));
    let mut client = common::connect(server.addr);
    client.write_all(b"GET / HTTP/1.1\r\n\r\n").unwrap();

    let End::Failed(error) = server.end() else {
        panic!("the handshake did not fail on the server");
    };
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert!(common::tls_error(&error).is_some());
    // 서버는 닫기 전에 경보 레코드를 보낸다: 종류 21(alert), 길이 2, 수준 2(fatal).
    let mut reply = Vec::new();
    client.read_to_end(&mut reply).unwrap();
    assert_eq!(reply.len(), 7, "not a single alert record: {reply:?}");
    assert_eq!((reply[0], &reply[3..6]), (21, &[0, 2, 2][..]));
    server.stop();
}

#[test]
fn stalled_handshake_is_closed_by_a_timer() {
    const HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(200);
    let pki = Pki::new(0);
    let versions = common::versions()[0];
    let mut options = Options::new(pki.server_config(versions, &[]));
    options.handshake_timeout = HANDSHAKE_TIMEOUT;
    let server = Server::start(options);

    // 첫 메시지의 앞부분만 보내고 멈춘다.
    let mut session =
        ClientConnection::new(pki.client_config(versions, &[]), common::server_name(NAME)).unwrap();
    let mut hello = Vec::new();
    session.write_tls(&mut hello).unwrap();
    let mut client = common::connect(server.addr);
    let started = Instant::now();
    client.write_all(&hello[..hello.len() / 2]).unwrap();

    // 서버가 닫으면 읽기가 0바이트로 끝난다. 닫지 않으면 읽기 제한 시간에 걸려 오류가 난다.
    let mut rest = Vec::new();
    client.read_to_end(&mut rest).unwrap();
    assert!(rest.is_empty());
    assert!(started.elapsed() >= HANDSHAKE_TIMEOUT);
    assert!(matches!(server.end(), End::TimedOut));
    server.stop();
}

#[test]
fn handshake_results_are_read_from_the_connection() {
    let pki = Pki::new(0);
    for versions in common::versions() {
        let config = pki.server_config(versions, &[b"redis", b"mysql"]);
        let server = Server::start(Options::new(config));
        let config = pki.client_config(versions, &[b"mysql"]);
        let mut client = common::client(server.addr, config, NAME);
        assert_eq!(common::exchange(&mut client, b"hello").unwrap(), b"hello");

        // 클라이언트가 본 서버 인증서와 ALPN.
        let certificates: &[CertificateDer<'_>] = client.conn.peer_certificates().unwrap();
        assert_eq!(certificates, slice::from_ref(&pki.leaf));
        assert_eq!(client.conn.alpn_protocol(), Some(&b"mysql"[..]));
        // 서버 핸들러가 TlsStream::connection으로 읽은 것.
        let End::Clean(negotiated) = server.end() else {
            panic!("the connection did not end cleanly");
        };
        let expected = Negotiated {
            version: Some(versions[0].version),
            alpn: Some(b"mysql".to_vec()),
            sni: Some(NAME.to_string()),
        };
        assert_eq!(negotiated, expected);
        server.stop();
    }
}
