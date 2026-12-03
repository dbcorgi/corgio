//! 핸드셰이크와 맺어진 뒤 사이: 핸드셰이크와 함께 온 평문, 읽다가 세션이 만든 답, 스트림을 나눈 뒤 남은 평문.
//! 옛 준비 방식 TLS 테스트(`interest`, `midstream`)에서 옮겼다.

use crate::common::{client, finish_handshake, server_name, versions, NAME};
use crate::peer::{finish_handshake_in_one_write, Certs, Mode, PeerRuntime};
use std::io::{ErrorKind, Read, Write};

// 클라이언트의 첫 평문이 핸드셰이크의 마지막 메시지와 같은 세그먼트로 오는 경우. 서버가 `established_now`를
// 받을 때 그 평문은 이미 세션에 들어 있고, 그 소켓에는 받기 완료가 다시 오지 않는다(받을 것이 없다). 핸들러가
// 그 자리에서 읽어야 한다(핸들러 규칙 2번).
#[test]
fn plaintext_that_arrives_with_the_handshake_is_read_at_once() {
    let pki = Certs::new(0);
    // TLS 1.3이다. TLS 1.2의 클라이언트는 서버의 마지막 메시지를 받은 뒤에야 평문을 보낼 수 있다.
    let versions = versions()[0];
    let server = PeerRuntime::start(Some((pki.server_config(versions, &[]), Mode::Echo)));
    let mut client = client(server.addr(), pki.client_config(versions, &[]));
    // 핸드셰이크 전에 쓴 평문은 세션이 들고 있다가, 핸드셰이크의 마지막 메시지와 함께 내보낸다.
    client.conn.writer().write_all(b"early").unwrap();
    finish_handshake_in_one_write(&mut client).unwrap();

    let mut reply = [0; 5];
    client.read_exact(&mut reply).unwrap();
    assert_eq!(&reply, b"early");
    let id = server.first_link();
    let together = server.call(move |peer, _cx| peer.link(id).plaintext_at_establish);
    assert_eq!(together, 1);
    drop(client);
    server.stop();
}

// 읽다가 세션이 답을 만드는 경우. TLS 1.2의 서버는 핸드셰이크 뒤에 온 재협상 요청(ClientHello)을 경고
// 경보로 거절한다. 그 요청에는 평문이 없어 핸들러는 쓸 것이 없다. 경보는 요청을 받은 그 `on_recv`가 내보내야
// 한다.
//
// rustls는 재협상을 요청하지 못하므로, 클라이언트의 키를 꺼내 그 레코드를 직접 만든다.
#[cfg(feature = "tls12")]
#[test]
fn answer_made_while_reading_is_sent_without_a_new_completion() {
    use corgio::tls::rustls::crypto::cipher::{OutboundChunks, OutboundPlainMessage};
    use corgio::tls::rustls::{
        ClientConfig, ClientConnection, ConnectionTrafficSecrets, ContentType, ProtocolVersion,
        StreamOwned, SupportedCipherSuite,
    };
    use std::sync::Arc;

    const RECORD_HEADER: usize = 5;
    let pki = Certs::new(0);
    let versions = versions()[1];
    assert_eq!(versions[0].version, ProtocolVersion::TLSv1_2);
    let server = PeerRuntime::start(Some((pki.server_config(versions, &[]), Mode::Echo)));
    let mut config = ClientConfig::clone(&pki.client_config(versions, &[]));
    config.enable_secret_extraction = true;
    let mut client = client(server.addr(), Arc::new(config));
    finish_handshake(&mut client).unwrap();

    // 재협상을 요청하는 메시지: 새 세션이 처음 보내는 ClientHello에서 레코드 머리를 뗀 것.
    let name = server_name(NAME);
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

    // 서버의 답은 경보 레코드다(TLS 1.2에서는 레코드 머리의 종류가 드러난다). 요청을 받은 그 `on_recv`가
    // 내보내지 않으면 이 읽기는 제한 시간에 걸린다.
    let mut header = [0; RECORD_HEADER];
    sock.read_exact(&mut header).unwrap();
    assert_eq!(ContentType::from(header[0]), ContentType::Alert);
    drop(sock);
    server.stop();
}

// 스트림을 나누면(`into_parts`) 아직 읽지 않은 평문이 세션에 남아 있다.
#[test]
fn into_parts_keeps_the_plaintext_that_was_not_read() {
    let pki = Certs::new(0);
    let versions = versions()[0];
    let server = PeerRuntime::start(None);
    let mut client = client(server.addr(), pki.client_config(versions, &[]));
    let sock = server.accepted();
    let config = pki.server_config(versions, &[]);
    let id = server.call(move |peer, cx| peer.serve(cx, sock, config, Mode::Manual));
    finish_handshake(&mut client).unwrap();
    // 레코드 하나로 간다. 서버는 한 바이트만 읽고 스트림을 나눈다.
    client.write_all(b"abcdef").unwrap();
    server.wait("the plaintext", move |peer| {
        let tls = peer.link(id).tls();
        tls.buffered_plaintext() == 6 && tls.in_flight() == 0
    });

    let (first, buffered, rest) = server.call(move |peer, cx| {
        let link = peer.link(id);
        let mut first = [0];
        assert_eq!(link.tls().read(&mut first).unwrap(), 1);
        let buffered = link.tls().buffered_plaintext();
        let (_sock, mut session, held) = link.tls.take().unwrap().into_parts();
        if let Some(buf) = held {
            cx.release(buf);
        }
        // 세션에 남은 평문을 끝까지 읽는다. 더 없으면 세션의 읽기는 WouldBlock으로 끝난다.
        let mut rest = Vec::new();
        let end = session.reader().read_to_end(&mut rest).unwrap_err();
        assert_eq!(end.kind(), ErrorKind::WouldBlock);
        (first[0], buffered, rest)
    });
    assert_eq!(first, b'a');
    assert_eq!(buffered, 5);
    assert_eq!(rest, b"bcdef");
    drop(client);
    server.stop();
}
