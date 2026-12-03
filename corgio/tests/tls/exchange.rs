//! 주고받기: 서버 쪽과 클라이언트 쪽 왕복, 큰 데이터의 바이트 정확성.

use crate::common::*;
use std::io::{Read, Write};

// 이 테스트가 잡는 결함: 서버 쪽이 첫 비행(`prefix`의 답, 그 뒤의 핸드셰이크 메시지)을 보내지 않음, 핸드셰이크
// 뒤 받기를 다시 걸지 않음.
#[test]
fn server_side_round_trips() {
    let pki = Pki::new();
    for versions in versions() {
        let server = Server::start(Some((pki.server_config(versions), Policy::ECHO)));
        let mut client = client(server.addr(), pki.client_config(versions));
        for at in 0..10 {
            let message = format!("message {at}").into_bytes();
            client.write_all(&message).unwrap();
            let mut echoed = vec![0; message.len()];
            client.read_exact(&mut echoed).unwrap();
            assert_eq!(echoed, message);
        }
        // 이쪽이 끝내면 런타임도 close_write로 끝낸다. close_notify를 받으면 read_to_end가 끝난다.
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

// 이 테스트가 잡는 결함: 연결이 맺어지기 전에 첫 비행을 보냄, 이름(SNI)을 싣지 않음.
#[test]
fn client_side_round_trips_with_the_server_name() {
    let pki = Pki::new();
    for versions in versions() {
        let (addr, peer) = blocking_server(pki.server_config(versions), |server| {
            let echoed = echo_until_closed(server)?;
            Ok((server.conn.server_name().map(str::to_string), echoed))
        });
        let runtime = Server::start(None);
        let config = pki.client_config(versions);
        let id = runtime.call(move |host, cx| host.dial(cx, addr, config, NAME, Policy::COLLECT));
        let mut expected = Vec::new();
        for at in 0..5 {
            let message = format!("request {at}").into_bytes();
            expected.extend_from_slice(&message);
            // 맺어지기 전에 넣은 평문은 맺어진 자리에서 쓴다.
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

// 이 테스트가 잡는 결함: `read_tls`가 덜 받은 뒤 `advance`를 잘못해 바이트를 잃거나 겹침, 덜 보낸 `Sent` 뒤
// 나머지를 다시 보내지 않음. 상대의 받는 버퍼가 작아 런타임의 보내기는 덜 보내고 끝나는 일이 잦다.
#[test]
fn a_mebibyte_each_way_keeps_every_byte() {
    let pki = Pki::new();
    let data = numbered(1024 * 1024);
    for versions in versions() {
        let server = Server::start(Some((pki.server_config(versions), Policy::ECHO)));
        let mut client = client(server.addr(), pki.client_config(versions));
        let received = exchange(&mut client, &data).unwrap();
        assert_eq!(received.len(), data.len());
        assert!(received == data, "the echoed bytes differ");
        server.stop();
    }
}

// 이 테스트가 잡는 결함: 덜 보낸 `Sent` 뒤 나머지를 다시 보내지 않음, 한도에 찬 `write` 뒤 다시 쓴 바이트가
// 어긋남. 300 KB 응답 하나를 한 번에 쓴다.
#[test]
fn a_300_kb_reply_written_at_once_arrives_whole() {
    let pki = Pki::new();
    let reply = numbered(300_000);
    for versions in versions() {
        let server = Server::start(Some((pki.server_config(versions), Policy::COLLECT)));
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
