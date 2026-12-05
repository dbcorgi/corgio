//! Exchange: round trips on the server side and the client side, and byte accuracy for large data.

use crate::common::*;
use std::io::{Read, Write};

// Defects this test catches: the server side does not send its first flight (the reply to `prefix` and the
// handshake messages after it), or does not re-arm the receive after the handshake.
#[test]
fn server_side_round_trips() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let server = Server::start(Some((pki.accept(engine, versions), Policy::ECHO)));
        let mut client = client(server.addr(), pki.client_config(versions));
        for at in 0..10 {
            let message = format!("message {at}").into_bytes();
            client.write_all(&message).unwrap();
            let mut echoed = vec![0; message.len()];
            client.read_exact(&mut echoed).unwrap();
            assert_eq!(echoed, message);
        }
        // When this side finishes, the runtime finishes too with close_write. read_to_end ends on receiving
        // close_notify.
        client.conn.send_close_notify();
        client.flush().unwrap();
        let mut rest = Vec::new();
        assert_eq!(client.read_to_end(&mut rest).unwrap(), 0);
        let id = server.first_conn();
        server.wait("on_done", move |host| host.conn(id).done.is_some());
        let done = server.call(move |host, _cx| host.conn(id).done.as_ref().unwrap().is_ok());
        assert!(done, "the write side did not close cleanly");
        server.stop();
    }
}

// Defects this test catches: the first flight is sent before the connection is established, or the name (SNI)
// is not included.
#[test]
fn client_side_round_trips_with_the_server_name() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let (addr, peer) = blocking_server(pki.server_config(versions), |server| {
            let echoed = echo_until_closed(server)?;
            Ok((server.conn.server_name().map(str::to_string), echoed))
        });
        let runtime = Server::start(None);
        let config = pki.connect(engine, versions);
        let id = runtime.call(move |host, cx| host.dial(cx, addr, config, NAME, Policy::COLLECT));
        let mut expected = Vec::new();
        for at in 0..5 {
            let message = format!("request {at}").into_bytes();
            expected.extend_from_slice(&message);
            // Plaintext put in before the connection is established is written once it is established.
            runtime.call(move |host, cx| {
                let conn = host.conn(id);
                conn.out.extend_from_slice(&message);
                conn.write_out(cx);
            });
            let len = expected.len();
            runtime.wait("the echo", move |host| host.conn(id).got.len() >= len);
        }
        runtime.call(move |host, cx| {
            let conn = host.conn(id);
            conn.close_when_drained = true;
            conn.write_out(cx);
        });
        runtime.wait("the server's close_notify", move |host| {
            host.conn(id).end.is_some()
        });
        let (got, clean) = runtime.call(move |host, _cx| {
            let conn = host.conn(id);
            (conn.got.clone(), conn.end.as_ref().unwrap().is_ok())
        });
        assert_eq!(got, expected);
        assert!(clean, "the read did not end with close_notify");
        let (name, echoed) = peer.join().unwrap().unwrap();
        assert_eq!(name.as_deref(), Some(NAME));
        assert_eq!(echoed, expected.len());
        runtime.stop();
    }
}

// Defects this test catches: after `read_tls` takes only part, a wrong `advance` loses or duplicates bytes, or
// the rest is not sent again after a partial `Sent`. The peer's receive buffer is small, so the runtime's sends
// often end partially sent.
#[test]
fn a_mebibyte_each_way_keeps_every_byte() {
    let pki = Pki::new();
    let data = numbered(1024 * 1024);
    for (engine, versions) in matrix() {
        let server = Server::start(Some((pki.accept(engine, versions), Policy::ECHO)));
        let mut client = client(server.addr(), pki.client_config(versions));
        let received = exchange(&mut client, &data).unwrap();
        assert_eq!(received.len(), data.len());
        assert!(received == data, "the echoed bytes differ");
        server.stop();
    }
}

// Defects this test catches: the rest is not sent again after a partial `Sent`, or bytes written again after a
// `write` that hit the limit are misaligned. A single 300 KB reply is written at once.
#[test]
fn a_300_kb_reply_written_at_once_arrives_whole() {
    let pki = Pki::new();
    let reply = numbered(300_000);
    for (engine, versions) in matrix() {
        let server = Server::start(Some((pki.accept(engine, versions), Policy::COLLECT)));
        let mut client = client(server.addr(), pki.client_config(versions));
        finish_handshake(&mut client).unwrap();
        let id = server.first_conn();
        server.wait("the handshake", move |host| host.conn(id).established);
        let sent = reply.clone();
        server.call(move |host, cx| {
            let conn = host.conn(id);
            conn.out = sent;
            conn.write_out(cx);
        });
        let mut got = vec![0; reply.len()];
        client.read_exact(&mut got).unwrap();
        assert!(got == reply, "the reply differs");
        server.stop();
    }
}
