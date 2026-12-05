//! Between the handshake and the established state: plaintext that came with the handshake, a reply the session
//! made while reading, and plaintext left after splitting the stream.
//! Moved from the old readiness-based TLS tests (`interest`, `midstream`).

use crate::common::{
    client, engines, finish_handshake, server_name, unread_plaintext, versions, Engine, NAME,
};
use crate::peer::{finish_handshake_in_one_write, Certs, Mode, PeerRuntime};
use std::io::{Read, Write};

// The client's first plaintext arrives in the same segment as the last handshake message. When the server gets
// `established_now`, that plaintext is already in the session, and no further receive completion comes for that
// socket (there is nothing to receive). The handler must read it right there (handler rule 2).
#[test]
fn plaintext_that_arrives_with_the_handshake_is_read_at_once() {
    let pki = Certs::new(0);
    // This is TLS 1.3. A TLS 1.2 client can send plaintext only after receiving the server's last message.
    let versions = versions()[0];
    for engine in engines() {
        let accept = pki.accept(engine, versions, &[]);
        let server = PeerRuntime::start(Some((accept, Mode::Echo)));
        let mut client = client(server.addr(), pki.client_config(versions, &[]));
        // The session holds plaintext written before the handshake and sends it out with the last handshake
        // message.
        client.conn.writer().write_all(b"early").unwrap();
        finish_handshake_in_one_write(&mut client).unwrap();

        let mut reply = [0; 5];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"early");
        let id = server.first_link();
        let together = server.call(move |peer, _cx| peer.link(id).plaintext_at_establish);
        assert_eq!(together, 1, "{engine:?}");
        drop(client);
        server.stop();
    }
}

// The session makes a reply while reading. A TLS 1.2 server rejects a renegotiation request (ClientHello) that
// arrives after the handshake with a warning alert. The request carries no plaintext, so the handler has nothing
// to write. The alert must be sent out by the same `on_recv` that received the request.
//
// rustls cannot request renegotiation, so the test extracts the client's keys and builds that record itself.
// OpenSSL 3 refuses renegotiation a client starts unless the context allows it, so it answers with the same alert.
#[test]
fn answer_made_while_reading_is_sent_without_a_new_completion() {
    for engine in engines() {
        answer_made_while_reading(engine);
    }
}

fn answer_made_while_reading(engine: Engine) {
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
    let server = PeerRuntime::start(Some((pki.accept(engine, versions, &[]), Mode::Echo)));
    let mut config = ClientConfig::clone(&pki.client_config(versions, &[]));
    config.enable_secret_extraction = true;
    let mut client = client(server.addr(), Arc::new(config));
    finish_handshake(&mut client).unwrap();

    // The message requesting renegotiation: the first ClientHello a new session sends, with the record header
    // removed.
    let name = server_name(NAME);
    let mut fresh = ClientConnection::new(pki.client_config(versions, &[]), name).unwrap();
    let mut hello = Vec::new();
    fresh.write_tls(&mut hello).unwrap();
    // Encrypts it as the next record of this connection. The keys and the sequence number come from the session.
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

    // The server's reply is an alert record (in TLS 1.2 the record header shows the content type). If the same
    // `on_recv` that received the request does not send it out, this read hits the timeout.
    let mut header = [0; RECORD_HEADER];
    sock.read_exact(&mut header).unwrap();
    assert_eq!(
        ContentType::from(header[0]),
        ContentType::Alert,
        "{engine:?}"
    );
    drop(sock);
    server.stop();
}

// After the stream is split (`into_parts`), plaintext not yet read stays in the session.
#[test]
fn into_parts_keeps_the_plaintext_that_was_not_read() {
    for engine in engines() {
        into_parts_keeps_unread(engine);
    }
}

fn into_parts_keeps_unread(engine: Engine) {
    let pki = Certs::new(0);
    let versions = versions()[0];
    let server = PeerRuntime::start(None);
    let mut client = client(server.addr(), pki.client_config(versions, &[]));
    let sock = server.accepted();
    let accept = pki.accept(engine, versions, &[]);
    let id = server.call(move |peer, cx| peer.serve(cx, sock, &accept, Mode::Manual));
    finish_handshake(&mut client).unwrap();
    // This goes as one record. The server reads only one byte and splits the stream.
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
        let (_sock, session, held) = link.tls.take().unwrap().into_parts();
        if let Some(buf) = held {
            cx.release(buf);
        }
        (first[0], buffered, unread_plaintext(session))
    });
    assert_eq!(first, b'a');
    assert_eq!(buffered, 5);
    assert_eq!(rest, b"bcdef");
    drop(client);
    server.stop();
}
