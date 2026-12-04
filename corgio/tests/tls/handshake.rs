//! 핸드셰이크: 믿지 않는 인증서와 틀린 이름, TLS가 아닌 바이트, 멈춘 상대와 제한 시간, 핸드셰이크 중의 TCP
//! 끝, 소켓에 다 들어가지 않는 답, 핸드셰이크로 정해진 것(버전, ALPN, SNI, 인증서). 옛 준비 방식 TLS 테스트
//! (`server`, `client`, `direct`, `interest`)에서 옮겼다.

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
        // 클라이언트는 다른 인증 기관만 믿는다.
        let mut client = client(server.addr(), other.client_config(versions, &[]));
        let error = finish_handshake(&mut client).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(matches!(
            tls_error(&error),
            Some(Error::InvalidCertificate(CertificateError::UnknownIssuer))
        ));

        // 서버는 클라이언트가 보낸 경보로 실패를 안다.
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
    // 경보를 보낸 뒤에 닫는다. 보내는 중에 닫으면 경보가 취소된다.
    server.wait("the alert", move |peer| {
        peer.link(id).tls().in_flight() == 0
    });
    server.call(move |peer, cx| peer.close(cx, id));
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
    let pki = Certs::new(0);
    let versions = versions()[0];
    let server = PeerRuntime::start(Some((pki.server_config(versions, &[]), Mode::Echo)));
    server.call(|peer, _cx| peer.handshake_timeout = Some(HANDSHAKE_TIMEOUT));

    // 첫 메시지의 앞부분만 보내고 멈춘다.
    let mut session =
        ClientConnection::new(pki.client_config(versions, &[]), server_name(NAME)).unwrap();
    let mut hello = Vec::new();
    session.write_tls(&mut hello).unwrap();
    let mut client = connect(server.addr());
    let started = Instant::now();
    client.write_all(&hello[..hello.len() / 2]).unwrap();

    // 서버가 닫으면 읽기가 0바이트로 끝난다. 닫지 않으면 읽기 제한 시간에 걸려 오류가 난다.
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

        // 클라이언트가 본 서버 인증서와 ALPN.
        let certificates: &[CertificateDer<'_>] = client.conn.peer_certificates().unwrap();
        assert_eq!(certificates, slice::from_ref(&pki.leaf));
        assert_eq!(client.conn.alpn_protocol(), Some(&b"mysql"[..]));
        // aws-lc-rs만 켜면 TLS 1.3은 양자내성 하이브리드 그룹으로 키를 나눈다.
        if cfg!(all(feature = "aws-lc-rs", not(feature = "ring")))
            && versions[0].version == ProtocolVersion::TLSv1_3
        {
            let group = client.conn.negotiated_key_exchange_group().unwrap().name();
            assert_eq!(group, NamedGroup::X25519MLKEM768);
        }
        // 서버 핸들러가 `TlsStream::connection`으로 읽은 것.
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
        // 인증서에 없는 이름으로 붙는다.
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
        // 서버는 클라이언트가 닫기 전에 보낸 경보로 실패를 안다.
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
    // TCP 연결은 받지만 TLS로는 아무것도 보내지 않는 서버.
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
    // 클라이언트가 닫았으므로, 보내 둔 첫 메시지 뒤에 TCP가 끝난다.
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
        // 첫 메시지의 앞부분만 보내고 TCP를 닫는다.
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

// 서버의 핸드셰이크 답이 소켓에 다 들어가지 않는 경우. 클라이언트는 그 답을 다 받기 전에는 아무것도 보내지
// 않으므로, 덜 보낸 `Sent` 뒤에 스트림이 나머지를 다시 보내야만 핸드셰이크가 나아간다.
#[test]
fn handshake_answer_that_does_not_fit_the_socket_is_sent_in_parts() {
    // 인증서를 키워 서버의 답이 양쪽 소켓 버퍼(`SOCKET_BUFFER`)를 합친 것보다 크게 한다.
    let pki = Certs::new(40 * 1024);
    for versions in versions() {
        let server = PeerRuntime::start(None);
        let mut client = client(server.addr(), pki.client_config(versions, &[]));
        // 런타임 쪽 소켓의 보내는 버퍼를 줄인다. 떼어 내 줄인 뒤 다시 붙이고 TLS를 얹는다.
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

        // 첫 메시지만 보내고, 서버가 답을 보내기 시작할 때까지 답을 읽지 않는다.
        client.conn.write_tls(&mut client.sock).unwrap();
        server.wait("the handshake answer", move |peer| {
            peer.link(id).tls().in_flight() > 0 && peer.link(id).tls().is_handshaking()
        });

        // 이제 읽는다. 서버가 나머지를 보내야 핸드셰이크가 끝난다.
        client.write_all(b"ping").unwrap();
        let mut reply = [0; 4];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"ping");
        // 답은 버퍼 하나로 가므로, `Sent`가 둘 이상이면 덜 보낸 뒤 나머지를 다시 보낸 것이다. Windows는 보내는
        // 버퍼보다 훨씬 많이 받아 줄 수 있어(`corgio`의 「플랫폼」) 덜 보내지 않을 때가 있다.
        #[cfg(not(windows))]
        {
            let sends = server.call(move |peer, _cx| peer.link(id).handshake_sends);
            assert!(sends >= 2, "the answer went out in {sends} send(s)");
        }
        drop(client);
        server.stop();
    }
}
