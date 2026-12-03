//! 시작: 시작하지 못했을 때 소켓 돌려받기, 핸드셰이크 실패, 평문에서 TLS로 넘어가기(`prefix`).

use crate::common::*;
use corgio::tls::rustls::{self, ClientConnection, ServerConfig, StreamOwned};
use corgio::tls::TlsStream;
use std::io::{ErrorKind, Read, Write};
use std::sync::Arc;
use std::thread;

// 시작하지 못한 스트림의 소켓을 닫는 토큰(에 `CLOSE`를 더한 것).
const FAILED: u64 = 1000;

// 이 테스트가 잡는 결함: 실패한 시작이 소켓을 닫거나 잃음. `StartError`가 돌려준 `Sock`은 넘긴 것과 같고, 그
// `Sock`의 `close`는 `NotFound`가 아니라 `Done(Ok)`로 끝난다.
#[test]
fn a_failed_start_hands_the_socket_back() {
    let pki = Pki::new();
    let config = pki.server_config(versions()[0]);
    let mut early = ServerConfig::clone(&config);
    early.max_early_data_size = 1024;
    let early = Arc::new(early);
    let cases: [(Arc<ServerConfig>, &'static [u8], ErrorKind); 2] = [
        // 0-RTT 데이터를 받게 한 설정.
        (early, b"", ErrorKind::InvalidInput),
        // TLS가 아닌 prefix.
        (config, b"GET / HTTP/1.1\r\n\r\n", ErrorKind::InvalidData),
    ];
    for (at, (config, prefix, kind)) in cases.into_iter().enumerate() {
        let server = Server::start(None);
        let _client = connect(server.addr());
        let sock = server.accepted();
        let (error, is_tls, back) = server.call(move |_host, cx| {
            let error = TlsStream::server(sock, config, prefix, 1).unwrap_err();
            let is_tls = tls_error(error.error()).is_some();
            let (error, back) = error.into_parts();
            cx.close(back, FAILED | CLOSE);
            (error.kind(), is_tls, back)
        });
        assert_eq!(error, kind, "case {at}");
        // 0-RTT 설정은 TLS 오류가 아니고, 읽히지 않는 prefix는 TLS 오류다.
        assert_eq!(is_tls, kind == ErrorKind::InvalidData, "case {at}");
        assert_eq!(back, sock, "case {at}");
        server.wait("the close", |host| host.closed.contains_key(&FAILED));
        let closed =
            server.call(|host, _cx| host.closed[&FAILED].as_ref().map_err(|e| e.kind()).copied());
        assert_eq!(closed, Ok(()), "case {at}");
        server.stop();
    }
}

// 이 테스트가 잡는 결함: 핸드셰이크 실패에 경보를 보내지 않음, 실패 뒤 소켓이 사라짐. 런타임이 믿지 않는
// 인증서를 내미는 블로킹 서버에 클라이언트 쪽으로 붙는다.
#[test]
fn a_failed_handshake_sends_an_alert_and_keeps_the_socket() {
    for versions in versions() {
        let trusted = Pki::new();
        let other = Pki::new();
        let (addr, peer) = blocking_server(other.server_config(versions), |server| {
            while server.conn.is_handshaking() {
                server.conn.complete_io(&mut server.sock)?;
            }
            Ok(())
        });
        let runtime = Server::start(None);
        let config = trusted.client_config(versions);
        let id = runtime.call(move |host, cx| host.dial(cx, addr, config, NAME, Policy::COLLECT));
        runtime.wait("the handshake failure", move |host| {
            host.conn(id).failed.is_some()
        });
        let (kind, is_tls) = runtime.call(move |host, _cx| {
            let error = host.conn(id).failed.as_ref().unwrap();
            (error.kind(), tls_error(error).is_some())
        });
        assert_eq!(kind, ErrorKind::InvalidData);
        assert!(is_tls, "the error does not carry a rustls::Error");
        // 상대는 경보를 받았다.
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

// 이 테스트가 잡는 결함: `prefix`를 버림, 빈 `prefix`를 넣어 TCP 끝으로 적힘. 상대가 평문 한 줄 뒤에 같은
// 쓰기로 첫 TLS 바이트(ClientHello)를 보낸다. 핸들러는 평문 받기 하나로 둘을 함께 받고, 평문 뒤의 바이트를
// `prefix`로 준다.
#[test]
fn tls_bytes_received_with_the_plaintext_start_the_session() {
    const LINE: &[u8] = b"STARTTLS\r\n";
    let pki = Pki::new();
    for versions in versions() {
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
        let server_config = pki.server_config(versions);
        let prefix_len = server.call(move |host, cx| {
            let bytes = host.plain.take().unwrap();
            assert!(bytes.starts_with(LINE));
            let prefix = &bytes[LINE.len()..];
            host.serve(cx, sock, server_config, prefix, Policy::ECHO)
                .unwrap();
            prefix.len()
        });
        assert!(prefix_len > 0, "the TLS bytes came in another receive");
        assert_eq!(&peer.join().unwrap(), b"after the switch");
        server.stop();
    }
}
