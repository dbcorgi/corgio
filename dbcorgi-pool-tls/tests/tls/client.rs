//! 런타임의 TLS 클라이언트와 런타임 밖의 블로킹 rustls 서버.

use crate::common::{self, Pki, NAME, TIMEOUT};
use crate::dial::{self, Client};
use dbcorgi_pool_tls::rustls::{AlertDescription, CertificateError, Error};
use std::io::{ErrorKind, Read, Write};
use std::slice;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};

#[test]
fn multi_megabyte_payload_is_intact_in_both_directions() {
    const LEN: usize = 4 * 1024 * 1024;
    let pki = Pki::new(0);
    let sent = common::payload(LEN);
    let client = Client::start();
    for versions in common::versions() {
        let config = pki.server_config(versions, &[b"redis"]);
        let (addr, server) = common::blocking_server(config, common::echo_until_closed);
        let config = pki.client_config(versions, &[b"redis"]);
        let outcome = dial::outcome(&client.dial(addr, config, NAME, sent.clone(), TIMEOUT));

        outcome.end.unwrap();
        assert_eq!(outcome.received.len(), sent.len());
        assert!(
            outcome.received == sent,
            "echoed payload differs from what was sent"
        );
        assert_eq!(server.join().unwrap().unwrap(), LEN);
        // 핸들러가 TlsStream::connection으로 읽은 것.
        let negotiated = outcome.negotiated.unwrap();
        assert_eq!(negotiated.version, Some(versions[0].version));
        assert_eq!(negotiated.alpn, Some(b"redis".to_vec()));
        assert_eq!(negotiated.peer_certificates, slice::from_ref(&pki.leaf));
    }
    // 예산이 4096바이트이므로 여러 번 물러났어야 하고, 서버는 돌려보내는 동안 읽지 않으므로 쓰기가
    // 막힌 적이 있어야 한다.
    assert!(client.yields.load(Relaxed) > 0);
    assert!(client.blocked_writes.load(Relaxed) > 0);
    client.stop();
}

#[test]
fn wrong_name_fails_the_handshake_on_both_sides() {
    let pki = Pki::new(0);
    let client = Client::start();
    for versions in common::versions() {
        let config = pki.server_config(versions, &[]);
        let (addr, server) = common::blocking_server(config, |server| {
            let mut byte = [0];
            server.read(&mut byte)
        });
        // 인증서에 없는 이름으로 붙는다.
        let config = pki.client_config(versions, &[]);
        let dialed = client.dial(addr, config, "wrong.test", b"hello".to_vec(), TIMEOUT);
        let outcome = dial::outcome(&dialed);

        let error = outcome.end.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(matches!(
            common::tls_error(&error),
            Some(Error::InvalidCertificate(
                CertificateError::NotValidForNameContext { .. }
            ))
        ));
        assert!(outcome.negotiated.is_none());
        assert!(outcome.received.is_empty());
        // 서버는 클라이언트가 닫기 전에 보낸 경보로 실패를 안다.
        let error = server.join().unwrap().unwrap_err();
        assert!(matches!(
            common::tls_error(&error),
            Some(Error::AlertReceived(AlertDescription::BadCertificate))
        ));
    }
    client.stop();
}

#[test]
fn untrusted_certificate_fails_the_handshake() {
    let (pki, other) = (Pki::new(0), Pki::new(0));
    let client = Client::start();
    for versions in common::versions() {
        let config = pki.server_config(versions, &[]);
        let (addr, server) = common::blocking_server(config, |server| {
            let mut byte = [0];
            server.read(&mut byte)
        });
        // 클라이언트는 다른 인증 기관만 믿는다.
        let config = other.client_config(versions, &[]);
        let outcome = dial::outcome(&client.dial(addr, config, NAME, Vec::new(), TIMEOUT));

        let error = outcome.end.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(matches!(
            common::tls_error(&error),
            Some(Error::InvalidCertificate(CertificateError::UnknownIssuer))
        ));
        assert!(server.join().unwrap().is_err());
    }
    client.stop();
}

#[test]
fn tcp_close_without_close_notify_is_an_error_after_the_data() {
    let pki = Pki::new(0);
    let client = Client::start();
    for versions in common::versions() {
        let config = pki.server_config(versions, &[]);
        let (addr, server) = common::blocking_server(config, |server| {
            let mut request = [0; 5];
            server.read_exact(&mut request)?;
            // 클라이언트의 close_notify까지 읽고 나서 닫는다. 읽지 않은 바이트를 두고 닫으면 TCP가
            // FIN 대신 RST를 보낸다.
            assert_eq!(server.read(&mut request)?, 0);
            server.write_all(b"partial answer")?;
            // close_notify를 보내지 않고 돌아간다. 연결은 버려지면서 TCP만 닫힌다.
            Ok(())
        });
        let config = pki.client_config(versions, &[]);
        let outcome = dial::outcome(&client.dial(addr, config, NAME, b"hello".to_vec(), TIMEOUT));

        // 닫히기 전에 온 평문은 다 받고, 그다음에 오류를 본다.
        assert_eq!(outcome.received, b"partial answer");
        assert_eq!(outcome.end.unwrap_err().kind(), ErrorKind::UnexpectedEof);
        server.join().unwrap().unwrap();
    }
    client.stop();
}

#[test]
fn server_that_never_answers_is_closed_by_a_timer() {
    const HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(200);
    let pki = Pki::new(0);
    let client = Client::start();
    // TCP 연결은 받지만 TLS로는 아무것도 보내지 않는 서버.
    let (addr, accepting) = common::blocking_listener();
    let config = pki.client_config(common::versions()[0], &[]);
    let started = Instant::now();
    let dialed = client.dial(addr, config, NAME, Vec::new(), HANDSHAKE_TIMEOUT);
    let mut silent = accepting();

    let outcome = dial::outcome(&dialed);
    assert_eq!(outcome.end.unwrap_err().kind(), ErrorKind::TimedOut);
    assert!(started.elapsed() >= HANDSHAKE_TIMEOUT);
    // 클라이언트가 닫았으므로, 보내 둔 첫 메시지 뒤에 TCP가 끝난다.
    let mut hello = Vec::new();
    silent.read_to_end(&mut hello).unwrap();
    assert!(!hello.is_empty());
    client.stop();
}
