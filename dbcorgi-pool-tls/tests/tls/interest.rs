//! 소켓의 소식이 다시 오지 않는 경우들. 스트림이나 핸들러가 이 경우를 놓치면 연결이 멈춰 서고,
//! 시험은 클라이언트의 읽기 제한 시간에 걸려 실패한다.

use crate::common::{self, Pki, NAME, TIMEOUT};
use crate::echo::{Options, Server};
use std::io::{Read, Write};
use std::sync::atomic::Ordering::Relaxed;
use std::thread;
use std::time::{Duration, Instant};

// 읽기 소식만 등록해 둔 서버가 핸드셰이크의 답을 다 쓰지 못하는 경우. 클라이언트는 그 답을 다 받기
// 전에는 아무것도 보내지 않으므로 읽기 소식은 오지 않는다. 서버가 `TlsStream::interest`를 보고 쓰기
// 소식을 청해야만 핸드셰이크가 나아간다.
#[test]
fn handshake_answer_that_does_not_fit_the_socket_needs_writable() {
    // 인증서를 키워 서버의 답이 양쪽 소켓 버퍼(`common::SOCKET_BUFFER`)를 합친 것보다 크게 한다.
    let pki = Pki::new(40 * 1024);
    for versions in common::versions() {
        let mut options = Options::new(pki.server_config(versions, &[]));
        options.tracked = true;
        let server = Server::start(options);
        let mut client = common::client(server.addr, pki.client_config(versions, &[]), NAME);

        // 첫 메시지만 보내고, 서버의 쓰기가 막힐 때까지 답을 읽지 않는다.
        client.conn.write_tls(&mut client.sock).unwrap();
        let deadline = Instant::now() + TIMEOUT;
        while server.stats.handshake_writable.load(Relaxed) == 0 {
            assert!(
                Instant::now() < deadline,
                "the server's handshake answer never filled the socket"
            );
            thread::sleep(Duration::from_millis(1));
        }

        // 이제 읽는다. 서버가 쓰기 소식을 받아 나머지를 보내야 핸드셰이크가 끝난다.
        client.write_all(b"ping").unwrap();
        let mut reply = [0; 4];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"ping");
        drop(client);
        server.stop();
    }
}

// 클라이언트가 한 번에 보내고 멈추는 경우. 서버는 차례 예산이 작아 한 번에 조금씩만 읽으므로, 소켓이
// 빈 뒤에도 복호화된 평문이 세션에 남는다. 그 평문에는 읽기 소식이 오지 않는다. 남은 평문을 청한
// 차례에서 마저 읽어야 한다.
#[test]
fn buffered_plaintext_is_read_without_new_readiness() {
    const LEN: usize = 3 * 16 * 1024;
    let pki = Pki::new(0);
    let sent = common::payload(LEN);
    for versions in common::versions() {
        let mut options = Options::new(pki.server_config(versions, &[]));
        options.turn_budget = 1024;
        let server = Server::start(options);
        let mut client = common::client(server.addr, pki.client_config(versions, &[]), NAME);
        common::finish_handshake(&mut client).unwrap();

        // 가장 큰 레코드(16 KiB) 셋으로 간다. 이 뒤로 클라이언트는 아무것도 보내지 않는다.
        client.write_all(&sent).unwrap();
        let mut received = vec![0; LEN];
        client.read_exact(&mut received).unwrap();
        assert!(
            received == sent,
            "echoed payload differs from what was sent"
        );
        // 물러날 때 세션에 평문이 남아 있던 적이 있다.
        assert!(server.stats.buffered_yields.load(Relaxed) > 0);
        drop(client);
        server.stop();
    }
}

// 클라이언트의 첫 평문이 핸드셰이크의 마지막 메시지와 같은 세그먼트로 오는 경우. 서버의 `handshake`가
// `true`를 돌려줄 때 그 평문은 이미 세션에 들어 있고, 읽기 소식은 다시 오지 않는다. 핸들러가 그
// 자리에서 읽어야 한다.
#[test]
fn plaintext_that_arrives_with_the_handshake_is_read_without_new_readiness() {
    let pki = Pki::new(0);
    // TLS 1.3이다. TLS 1.2의 클라이언트는 서버의 마지막 메시지를 받은 뒤에야 평문을 보낼 수 있다.
    let versions = common::versions()[0];
    let server = Server::start(Options::new(pki.server_config(versions, &[])));
    let mut client = common::client(server.addr, pki.client_config(versions, &[]), NAME);
    // 핸드셰이크 전에 쓴 평문은 세션이 들고 있다가, 핸드셰이크의 마지막 메시지와 함께 내보낸다.
    client.conn.writer().write_all(b"early").unwrap();
    common::finish_handshake(&mut client).unwrap();

    let mut reply = [0; 5];
    client.read_exact(&mut reply).unwrap();
    assert_eq!(&reply, b"early");
    assert_eq!(server.stats.early_plaintext.load(Relaxed), 1);
    drop(client);
    server.stop();
}

// 읽다가 세션이 답을 만드는 경우. TLS 1.2의 서버는 핸드셰이크 뒤에 온 재협상 요청(ClientHello)을 경고
// 경보로 거절한다. 그 요청에는 평문이 없어 핸들러는 쓸 것이 없고, 소켓은 줄곧 쓸 수 있었으므로 쓰기
// 소식도 새로 오지 않는다. 경보는 요청을 읽은 그 `read`가 내보내야 한다.
//
// rustls는 재협상을 청하지 못하므로, 클라이언트의 키를 꺼내 그 레코드를 직접 만든다.
#[cfg(feature = "tls12")]
#[test]
fn answer_made_while_reading_is_sent_without_new_readiness() {
    use dbcorgi_pool_tls::rustls::crypto::cipher::{OutboundChunks, OutboundPlainMessage};
    use dbcorgi_pool_tls::rustls::{
        ClientConfig, ClientConnection, ConnectionTrafficSecrets, ContentType, ProtocolVersion,
        StreamOwned, SupportedCipherSuite,
    };
    use std::sync::Arc;

    const RECORD_HEADER: usize = 5;
    let pki = Pki::new(0);
    let versions = common::versions()[1];
    assert_eq!(versions[0].version, ProtocolVersion::TLSv1_2);
    let server = Server::start(Options::new(pki.server_config(versions, &[])));
    let mut config = ClientConfig::clone(&pki.client_config(versions, &[]));
    config.enable_secret_extraction = true;
    let mut client = common::client(server.addr, Arc::new(config), NAME);
    common::finish_handshake(&mut client).unwrap();

    // 재협상을 청하는 메시지: 새 세션이 처음 보내는 ClientHello에서 레코드 머리를 뗀 것.
    let name = common::server_name(NAME);
    let mut fresh = ClientConnection::new(pki.client_config(versions, &[]), name).unwrap();
    let mut hello = Vec::new();
    fresh.write_tls(&mut hello).unwrap();
    // 그것을 이 연결의 다음 레코드로 암호화한다. 키와 순번은 세션에서 꺼낸다.
    let StreamOwned { conn, mut sock } = client;
    let Some(SupportedCipherSuite::Tls12(suite)) = conn.negotiated_cipher_suite() else {
        panic!("not a TLS 1.2 cipher suite");
    };
    let (sequence, secrets) = conn.dangerous_extract_secrets().unwrap().tx;
    let (key, iv) = match secrets {
        ConnectionTrafficSecrets::Aes128Gcm { key, iv }
        | ConnectionTrafficSecrets::Aes256Gcm { key, iv }
        | ConnectionTrafficSecrets::Chacha20Poly1305 { key, iv } => (key, iv),
        _ => panic!("unexpected kind of traffic secrets"),
    };
    let (fixed, explicit) = iv
        .as_ref()
        .split_at(suite.aead_alg.key_block_shape().fixed_iv_len);
    let request = OutboundPlainMessage {
        typ: ContentType::Handshake,
        version: ProtocolVersion::TLSv1_2,
        payload: OutboundChunks::Single(&hello[RECORD_HEADER..]),
    };
    let record = suite
        .aead_alg
        .encrypter(key, fixed, explicit)
        .encrypt(request, sequence)
        .unwrap()
        .encode();
    sock.write_all(&record).unwrap();

    // 서버의 답은 경보 레코드다(TLS 1.2에서는 레코드 머리의 종류가 드러난다). 서버가 내보내지 않으면
    // 이 읽기는 제한 시간에 걸린다.
    let mut header = [0; RECORD_HEADER];
    sock.read_exact(&mut header).unwrap();
    assert_eq!(ContentType::from(header[0]), ContentType::Alert);
    drop(sock);
    server.stop();
}
