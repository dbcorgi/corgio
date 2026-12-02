//! 소켓의 이벤트가 다시 오지 않는 경우들. 스트림이나 핸들러가 이 경우를 놓치면 연결이 멈춰 서고,
//! 테스트는 클라이언트의 읽기 제한 시간에 걸려 실패한다.

use crate::common::{self, Pki, NAME, TIMEOUT};
use crate::echo::{Options, Server};
use std::io::{Read, Write};
use std::sync::atomic::Ordering::{Relaxed, SeqCst};
use std::thread;
use std::time::{Duration, Instant};

// 읽기 이벤트만 등록해 둔 서버가 핸드셰이크의 답을 다 쓰지 못하는 경우. 클라이언트는 그 답을 다 받기
// 전에는 아무것도 보내지 않으므로 읽기 이벤트는 오지 않는다. 서버가 `TlsStream::interest`를 보고 쓰기
// 이벤트를 요청해야만 핸드셰이크가 나아간다.
#[test]
fn handshake_answer_that_does_not_fit_the_socket_needs_writable() {
    // 인증서를 키워 서버의 답이 양쪽 소켓 버퍼(`common::SOCKET_BUFFER`)를 합친 것보다 크게 한다.
    let pki = Pki::new(40 * 1024);
    for versions in common::versions() {
        let mut options = Options::new(pki.server_config(versions, &[]));
        options.tracked = true;
        // 답이 큰 것만으로는 Windows에서 쓰기가 막히지 않는다. Windows는 보내는 버퍼에 쌓인 것이 한도보다
        // 적으면 논블로킹 쓰기 한 번을 크기와 상관없이 통째로 받고, rustls는 답을 한 번의 쓰기로
        // 내보낸다. 그래서 서버가 TLS를 시작하기 전에 소켓이 더 받지 않을 때까지 평문을 써 둔다. 그러면
        // 어느 OS에서든 답이 소켓에 들어가지 못한다.
        options.fill_socket = true;
        let server = Server::start(options);
        let mut client = common::client(server.addr, pki.client_config(versions, &[]), NAME);

        // 첫 메시지만 보내고, 서버의 쓰기가 막힐 때까지 답을 읽지 않는다.
        client.conn.write_tls(&mut client.sock).unwrap();
        let deadline = Instant::now() + TIMEOUT;
        // 서버는 preface를 적은 뒤에 이 수를 올린다. SeqCst로 읽어 그 순서를 그대로 본다.
        while server.stats.handshake_writable.load(SeqCst) == 0 {
            assert!(
                Instant::now() < deadline,
                "the server's handshake answer never filled the socket"
            );
            thread::sleep(Duration::from_millis(1));
        }

        // 이제 읽는다. 먼저 서버가 TLS 앞에 써 둔 평문을 걷어 낸다. 서버가 쓰기 이벤트를 받아 나머지를
        // 보내야 핸드셰이크가 끝난다.
        let mut preface = vec![0; server.stats.preface.load(SeqCst)];
        client.sock.read_exact(&mut preface).unwrap();
        client.write_all(b"ping").unwrap();
        let mut reply = [0; 4];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"ping");
        drop(client);
        server.stop();
    }
}

// 한가한 연결의 핸들러는 거듭 불리지 않는다. Windows에서는 소켓의 읽기가 `WouldBlock`으로 끝날 때마다
// 등록된 방향이 모두 다시 켜져서, 읽기와 쓰기 이벤트를 함께 등록해 둔 소켓에는 쓰기 이벤트가 또 온다. 그
// 이벤트에 소켓을 또 읽으면 `WouldBlock`이 또 이벤트를 부르고, 스레드가 헛돈다. 이 테스트의 핸들러는
// 막힌 방향을 따로 적어 두지 않고 이벤트마다 `ready`를 부른 뒤 `flush`와 `read`를 모두 부른다. 막힌
// 읽기는 스트림이 소켓을 건드리지 않으므로(`TlsStream`의 0번과 6번) 헛돌지 않아야 한다.
#[test]
fn idle_connection_does_not_wake_the_thread() {
    // 연결을 한가한 채로 두는 시간과, 그동안 받아도 되는 준비 이벤트의 수. 이유 없는 이벤트 한두 번은 약속에
    // 어긋나지 않는다. 헛도는 핸들러는 이 시간에 수천 번 불린다.
    const IDLE: Duration = Duration::from_millis(500);
    const IDLE_EVENTS: usize = 4;
    let pki = Pki::new(0);
    let versions = common::versions()[0];
    // 읽기와 쓰기 이벤트를 함께 등록해 둔 서버와, interest()를 따라 등록을 바꾸는 서버.
    for tracked in [false, true] {
        let mut options = Options::new(pki.server_config(versions, &[]));
        options.tracked = tracked;
        let server = Server::start(options);
        let mut client = common::client(server.addr, pki.client_config(versions, &[]), NAME);
        let mut exchange = |message: &[u8; 4]| {
            client.write_all(message).unwrap();
            let mut reply = [0; 4];
            client.read_exact(&mut reply).unwrap();
            assert_eq!(&reply, message);
        };

        exchange(b"ping");
        // 왕복에 딸린 이벤트가 다 전해질 시간을 준다.
        thread::sleep(Duration::from_millis(50));
        let before = server.stats.events.load(Relaxed);
        thread::sleep(IDLE);
        let idle = server.stats.events.load(Relaxed) - before;
        assert!(
            idle <= IDLE_EVENTS,
            "{idle} events while idle (tracked: {tracked})"
        );
        // 그 뒤에도 이벤트는 제대로 온다.
        exchange(b"pong");
        drop(client);
        server.stop();
    }
}

// 클라이언트가 한 번에 보내고 멈추는 경우. 서버는 차례 예산이 작아 한 번에 조금씩만 읽으므로, 소켓이
// 빈 뒤에도 복호화된 평문이 세션에 남는다. 그 평문에는 읽기 이벤트가 오지 않는다. 남은 평문을 요청한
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
// `true`를 돌려줄 때 그 평문은 이미 세션에 들어 있고, 읽기 이벤트는 다시 오지 않는다. 핸들러가 그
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
// 이벤트도 새로 오지 않는다. 경보는 요청을 읽은 그 `read`가 내보내야 한다.
//
// rustls는 재협상을 요청하지 못하므로, 클라이언트의 키를 꺼내 그 레코드를 직접 만든다.
#[cfg(feature = "tls12")]
#[test]
fn answer_made_while_reading_is_sent_without_new_readiness() {
    use corgio::tls::rustls::crypto::cipher::{OutboundChunks, OutboundPlainMessage};
    use corgio::tls::rustls::{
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

    // 재협상을 요청하는 메시지: 새 세션이 처음 보내는 ClientHello에서 레코드 머리를 뗀 것.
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
