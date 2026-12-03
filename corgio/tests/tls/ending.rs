//! 끝과 오류: `close_notify` 뒤 바이트, TCP만 닫힘, 보내기 오류와 읽기, `close_write`.

use crate::common::*;
use socket2::SockRef;
use std::io::{ErrorKind, Read, Write};
use std::net::Shutdown;
use std::thread;
use std::time::Duration;

// 연결의 읽기가 끝나기를 기다려 읽은 평문과 끝(오류면 그 종류)을 받아 온다.
fn ended(server: &Server, id: u64) -> (Vec<u8>, Result<(), ErrorKind>) {
    server.wait("the end of the read", move |host| {
        let conn = host.conn(id);
        conn.end.is_some() || conn.failed.is_some()
    });
    server.call(move |host, _cx| {
        let conn = host.conn(id);
        if let Some(e) = &conn.failed {
            panic!("the stream failed: {e}");
        }
        let end = conn.end.as_ref().unwrap().as_ref().map_err(|e| e.kind());
        (conn.got.clone(), end.copied())
    })
}

// 이 테스트가 잡는 결함: `close_notify` 뒤 바이트에서 `read_tls`의 `Ok(0)`을 되풀이하는 헛돌기(그때는 제한
// 시간 안에 끝나지 않는다), `close_notify` 앞의 평문을 잃음. 상대는 평문, `close_notify`, TLS가 아닌 16바이트를
// 버퍼 하나로 만들어 한 번에 쓴다. `close_notify` 뒤의 바이트는 rustls처럼 말없이 버리므로(RFC 8446 6.1) 읽기는
// `Ok(0)`으로 끝난다. `close_notify`가 rustls의 `read_tls` 한 조각(4096바이트) 안에서 끝나는 판과, 그 경계에서
// 끝나 `Ok(0)` 갈래를 타는 판을 둘 다 본다.
#[test]
fn bytes_after_close_notify_are_dropped_after_the_plaintext() {
    let pki = Pki::new();
    for aligned in [false, true] {
        for versions in versions() {
            let server = Server::start(Some((pki.server_config(versions), Policy::COLLECT)));
            let mut client = client(server.addr(), pki.client_config(versions));
            finish_handshake(&mut client).unwrap();
            let (wire, plain) = close_notify_then_junk(&mut client.conn, aligned);
            client.sock.write_all(&wire).unwrap();
            let id = server.first_conn();
            let (got, end) = ended(&server, id);
            assert!(got == plain, "the plaintext differs (aligned {aligned})");
            assert_eq!(end, Ok(()), "aligned {aligned}");
            server.stop();
        }
    }
}

// 이 테스트가 잡는 결함: 받기의 EOF를 세션에 알리지 않아 `WouldBlock`으로 멈춤. 상대가 `close_notify` 없이
// 평문 뒤에 TCP를 닫는다.
#[test]
fn a_tcp_close_without_close_notify_is_unexpected_eof() {
    let pki = Pki::new();
    for versions in versions() {
        let server = Server::start(Some((pki.server_config(versions), Policy::COLLECT)));
        let mut client = client(server.addr(), pki.client_config(versions));
        let plain = payload(10_000);
        client.write_all(&plain).unwrap();
        client.flush().unwrap();
        // close_notify 없이 TCP FIN만 보낸다. 소켓을 버리면 읽지 않은 바이트(TLS 1.3 세션 티켓) 때문에 RST가
        // 나가므로, 보내기만 닫고 끝날 때까지 쥐고 있는다.
        client.sock.shutdown(Shutdown::Write).unwrap();
        let id = server.first_conn();
        let (got, end) = ended(&server, id);
        assert!(got == plain, "the plaintext differs");
        assert_eq!(end, Err(ErrorKind::UnexpectedEof));
        drop(client);
        server.stop();
    }
}

// 이 테스트가 잡는 결함: 보내기 오류를 `read`가 돌려줌. 상대가 평문과 `close_notify`를 보내고 소켓을 RST로
// 닫는다. 런타임이 쓰려다 보내기 오류가 나도, `read`는 평문과 `Ok(0)`을 먼저 내주고 다음 `write`가 오류를
// 돌려준다.
#[test]
fn a_send_error_does_not_hide_what_was_received() {
    const WORDS: &[u8] = b"last words";
    let pki = Pki::new();
    for versions in versions() {
        let server = Server::start(Some((pki.server_config(versions), Policy::MANUAL)));
        let mut client = client(server.addr(), pki.client_config(versions));
        finish_handshake(&mut client).unwrap();
        // 평문과 close_notify를 한 번의 쓰기로 보내 한 번의 받기에 함께 오게 한다.
        client.conn.writer().write_all(WORDS).unwrap();
        client.conn.send_close_notify();
        let mut wire = Vec::new();
        while client.conn.wants_write() {
            client.conn.write_tls(&mut wire).unwrap();
        }
        client.sock.write_all(&wire).unwrap();
        let id = server.first_conn();
        // 평문과 close_notify가 세션에 들어왔다. 받기는 더 걸리지 않는다.
        server.wait("the plaintext", move |host| {
            let tls = host.conn(id).tls();
            tls.buffered_plaintext() == WORDS.len() && tls.in_flight() == 0
        });
        SockRef::from(&client.sock)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(client);
        // RST가 닿을 시간을 준다.
        thread::sleep(Duration::from_millis(100));

        // 받아 준다. 보내기는 그 뒤 오류로 끝난다.
        let taken = server.call(move |host, cx| host.conn(id).tls().write(cx, b"reply").unwrap());
        assert_eq!(taken, 5);
        server.wait("the failed send", move |host| {
            host.conn(id).tls().in_flight() == 0
        });

        let (first, second, write) = server.call(move |host, cx| {
            let tls = host.conn(id).tls();
            let mut buf = [0; 64];
            let first = tls.read(&mut buf).map(|n| buf[..n].to_vec());
            let second = tls.read(&mut buf);
            let write = tls.write(cx, b"more").map_err(|e| e.kind());
            (
                first.map_err(|e| e.kind()),
                second.map_err(|e| e.kind()),
                write,
            )
        });
        assert_eq!(first, Ok(WORDS.to_vec()));
        assert_eq!(second, Ok(0));
        let error = write.expect_err("the write after a failed send");
        assert_ne!(error, ErrorKind::WouldBlock);
        server.stop();
    }
}

// 이 테스트가 잡는 결함: FIN이 남은 암호문보다 먼저 나감(보내는 중에 `shutdown_write`를 넣으면 패닉한다),
// `close_notify`가 두 번 나감. 런타임이 300 KiB를 쓰고 곧바로 `close_write`를 두 번 부른다. 상대는 천천히 읽어
// 평문을 다 받은 뒤 `close_notify`를 보고, 그 뒤 소켓에는 TCP 끝만 있다.
//
// 상대는 레코드 머리 5바이트와 몸통을 따로 읽어 `read_tls`에 넣는다. 한 번에 넣으면 rustls가 `close_notify`와 같은
// 조각에 든 두 번째 `close_notify`를 말없이 버려, 두 번 나간 것을 알아채지 못한다.
#[test]
fn close_write_sends_close_notify_once_after_the_data_and_then_fin() {
    let pki = Pki::new();
    let data = payload(300 * 1024);
    for versions in versions() {
        let server = Server::start(Some((pki.server_config(versions), Policy::COLLECT)));
        let mut client = client(server.addr(), pki.client_config(versions));
        finish_handshake(&mut client).unwrap();
        let id = server.first_conn();
        server.wait("the handshake", move |host| host.conn(id).established);
        let sent = data.clone();
        server.call(move |host, cx| {
            let conn = host.conn(id);
            conn.out = sent;
            conn.close_when_drained = true;
            conn.write_out(cx);
        });
        let mut received = Vec::new();
        let mut plain = vec![0; 32 * 1024];
        'records: loop {
            let mut head = [0; 5];
            client.sock.read_exact(&mut head).unwrap();
            let mut body = vec![0; usize::from(u16::from_be_bytes([head[3], head[4]]))];
            client.sock.read_exact(&mut body).unwrap();
            for part in [&head[..], &body[..]] {
                let mut part = part;
                while !part.is_empty() {
                    assert!(client.conn.read_tls(&mut part).unwrap() > 0);
                }
            }
            client.conn.process_new_packets().unwrap();
            loop {
                match client.conn.reader().read(&mut plain) {
                    // close_notify를 받았다.
                    Ok(0) => break 'records,
                    Ok(n) => received.extend_from_slice(&plain[..n]),
                    Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                    Err(e) => panic!("read: {e}"),
                }
            }
            thread::sleep(Duration::from_millis(2));
        }
        assert!(
            received == data,
            "the peer did not receive exactly the data"
        );
        // close_notify 뒤에는 TCP 끝만 온다. close_notify가 한 번 더 나갔다면 그 레코드가 소켓에 남아 읽힌다.
        assert_eq!(client.sock.read(&mut [0; 64]).unwrap(), 0);
        server.wait("on_done", move |host| host.conn(id).done.is_some());
        let (done, closes) = server.call(move |host, _cx| {
            let conn = host.conn(id);
            let closes: Vec<bool> = conn.closed_write.iter().map(Result::is_ok).collect();
            (conn.done.as_ref().unwrap().is_ok(), closes)
        });
        assert!(done, "the write side did not close cleanly");
        assert_eq!(closes, [true, true]);
        server.stop();
    }
}
