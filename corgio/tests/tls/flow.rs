//! 받기 흐름과 버퍼: 평문 줄이 찬 경로, `resume`, 버퍼 부족, 보내기 한도.

use crate::common::*;
use corgio::tls::DEFAULT_BUFFER_LIMIT;
use socket2::SockRef;
use std::io::{ErrorKind, Write};
use std::thread;
use std::time::Duration;

const LEN: usize = 200 * 1024;

// 이 테스트가 잡는 결함: 「received plaintext buffer full」을 오류로 다룸, 쥔 암호문을 다시 넣지 않아 멈춤.
// 상대가 평문 200 KiB를 한 번에 보내고, 핸들러는 차례마다 1 KiB만 읽고 `request_turn`으로 넘긴다. 그래서
// rustls의 평문 줄(16 KiB)이 차고 스트림이 받은 암호문을 쥔다.
#[test]
fn a_full_plaintext_line_holds_the_buffer_and_keeps_every_byte() {
    let pki = Pki::new();
    let policy = Policy {
        chunk: 1024,
        per_turn: true,
        ..Policy::COLLECT
    };
    let data = payload(LEN);
    for versions in versions() {
        let server = Server::start(Some((pki.server_config(versions), policy)));
        let mut client = client(server.addr(), pki.client_config(versions));
        client.write_all(&data).unwrap();
        client.flush().unwrap();
        let id = server.first_conn();
        server.wait("the plaintext", move |host| {
            let conn = host.conn(id);
            conn.got.len() >= LEN || conn.end.is_some() || conn.failed.is_some()
        });
        let (got, ended) = server.call(move |host, _cx| {
            let conn = host.conn(id);
            (
                conn.got.clone(),
                conn.end.is_some() || conn.failed.is_some(),
            )
        });
        assert!(!ended, "the connection ended");
        assert!(got == data, "the plaintext differs");
        server.stop();
    }
}

// 이 테스트가 잡는 결함: `read`만으로 받기를 다시 거는 구현(쥔 암호문 위에 또 받아 순서가 바뀜), `resume` 없이
// 멈추는 것을 문서와 다르게 둠. 핸들러는 `WouldBlock`까지 읽되 `resume`을 부르지 않는다. 그러면 평문이 더 오지
// 않는다. `resume`을 부르면 끝까지 온다.
#[test]
fn without_resume_nothing_more_arrives_and_with_it_everything_does() {
    let pki = Pki::new();
    let policy = Policy {
        resume: false,
        ..Policy::COLLECT
    };
    let data = payload(LEN);
    for versions in versions() {
        let server = Server::start(Some((pki.server_config(versions), policy)));
        let mut client = client(server.addr(), pki.client_config(versions));
        finish_handshake(&mut client).unwrap();
        let sent = data.clone();
        // 런타임이 받지 않는 동안 쓰기가 막히므로 다른 스레드에서 쓴다.
        let writer = thread::spawn(move || {
            client.write_all(&sent).unwrap();
            client.flush().unwrap();
            client
        });
        let id = server.first_conn();
        server.wait("the first plaintext", move |host| {
            !host.conn(id).got.is_empty()
        });
        thread::sleep(Duration::from_millis(200));
        let stalled = server.call(move |host, _cx| host.conn(id).got.len());
        thread::sleep(Duration::from_millis(200));
        let later = server.call(move |host, _cx| host.conn(id).got.len());
        assert_eq!(later, stalled, "plaintext arrived without resume");
        assert!(stalled < LEN, "everything arrived without resume");

        server.call(move |host, cx| {
            let conn = host.conn(id);
            conn.policy.resume = true;
            let progress = conn.tls().resume(cx).unwrap();
            conn.apply(cx, progress);
        });
        server.wait("the rest", move |host| {
            let conn = host.conn(id);
            conn.got.len() >= LEN || conn.end.is_some() || conn.failed.is_some()
        });
        let got = server.call(move |host, _cx| host.conn(id).got.clone());
        assert!(got == data, "the plaintext differs");
        drop(writer.join().unwrap());
        server.stop();
    }
}

// 이 테스트가 잡는 결함: `ENOBUFS`로 끝난 받기를 연결 오류로 다룸, 버퍼가 돌아온 뒤 다시 걸지 않음. 핸들러가
// 스레드의 버퍼를 모두 쥔 채 상대가 보낸다.
//
// poll 전용: `alloc`으로 버퍼를 다 꺼내 받기를 굶긴다. io_uring 길은 그룹 묶음에 넣어 둔 버퍼를 `alloc`이 꺼내지
// 못하고, 핸들러가 받은 버퍼를 돌려주면 그것이 다시 묶음으로 가므로 받기가 굶지 않는다(공용 풀 바닥은
// `uring::run`의 A-9가 본다).
#[test]
fn running_out_of_buffers_then_resuming_keeps_every_byte() {
    let pki = Pki::new();
    let data = payload(LEN);
    for versions in versions() {
        let server = Server::start_poll(Some((pki.server_config(versions), Policy::COLLECT)));
        let mut client = client(server.addr(), pki.client_config(versions));
        finish_handshake(&mut client).unwrap();
        let id = server.first_conn();
        server.wait("the handshake", move |host| host.conn(id).established);
        // 핸드셰이크 뒤에 서버가 보내는 것(TLS 1.3 세션 티켓)이 다 나간 뒤에 버퍼를 모두 쥔다.
        server.wait("the last flight", move |host| {
            host.conn(id).tls().in_flight() == 1
        });
        server.call(|host, cx| {
            while let Some(buf) = cx.alloc() {
                host.held.push(buf);
            }
        });
        let sent = data.clone();
        let writer = thread::spawn(move || {
            client.write_all(&sent).unwrap();
            client.flush().unwrap();
            client
        });
        server.wait("needs_buffers", move |host| host.conn(id).needs_buffers > 0);
        let (got, ended) = server.call(move |host, _cx| {
            let conn = host.conn(id);
            (conn.got.len(), conn.end.is_some() || conn.failed.is_some())
        });
        assert_eq!(got, 0, "plaintext arrived without a buffer");
        assert!(!ended, "running out of buffers ended the connection");
        // 버퍼를 돌려준다. 그 바퀴의 after_completions가 resume한다.
        server.call(|host, cx| {
            for buf in host.held.drain(..) {
                cx.release(buf);
            }
        });
        server.wait("the plaintext", move |host| {
            let conn = host.conn(id);
            conn.got.len() >= LEN || conn.end.is_some() || conn.failed.is_some()
        });
        let got = server.call(move |host, _cx| host.conn(id).got.clone());
        assert!(got == data, "the plaintext differs");
        drop(writer.join().unwrap());
        server.stop();
    }
}

// 이 테스트가 잡는 결함: 읽지 않는 상대가 세션에 끝없이 쌓게 함. 상대가 읽지 않으면 `write`가 `WouldBlock`이
// 되고, 그때 세션에 쌓인 암호문은 한도(64 KiB) 남짓이다(옛 준비 방식 `tests/tls/direct.rs`의
// `pending_ciphertext_is_bounded_by_the_buffer_limit`과 같은 범위). 쌓인 양은 소켓을 닫아 보내기를 끝낸 뒤
// 스트림을 나눠 세션에서 직접 꺼내어 잰다.
#[test]
fn a_peer_that_does_not_read_bounds_what_write_takes() {
    // 한도는 평문 바이트로 세므로, 마지막으로 받은 레코드의 머리와 인증 태그만큼은 넘을 수 있다.
    const RECORD_OVERHEAD: usize = 64;
    let pki = Pki::new();
    for versions in versions() {
        let server = Server::start(None);
        let mut client = client(server.addr(), pki.client_config(versions));
        let sock = server.accepted();
        let config = pki.server_config(versions);
        // 런타임 쪽 소켓의 보내는 버퍼를 줄여 소켓이 곧 받지 않게 한다. 떼어 내 줄이고 다시 붙인다.
        let id = server.call(move |host, cx| {
            let stream = cx.detach(sock).unwrap();
            SockRef::from(&stream)
                .set_send_buffer_size(SOCKET_BUFFER)
                .unwrap();
            let sock = cx.attach(stream).unwrap();
            host.serve(cx, sock, config, &[], Policy::MANUAL).unwrap()
        });
        finish_handshake(&mut client).unwrap();
        server.wait("the handshake", move |host| host.conn(id).established);
        // 보내기가 나아갈 틈을 주며 여러 번, 받아 주지 않을 때까지 쓴다.
        let mut taken = 0;
        for _ in 0..10 {
            taken += server.call(move |host, cx| {
                let tls = host.conn(id).tls();
                let chunk = [7; 1024];
                let mut taken = 0;
                loop {
                    match tls.write(cx, &chunk) {
                        Ok(n) => taken += n,
                        Err(e) if e.kind() == ErrorKind::WouldBlock => return taken,
                        Err(e) => panic!("write: {e}"),
                    }
                    assert!(taken < 64 * 1024 * 1024, "the stream never refused");
                }
            });
            thread::sleep(Duration::from_millis(10));
        }
        assert!(taken > 0);
        // 소켓을 닫으면 걸린 보내기가 취소로 끝난다. 그 뒤 세션에 남은 암호문을 꺼낸다.
        server.call(move |host, cx| host.close(cx, id));
        server.wait("the canceled send", move |host| {
            host.conn(id).tls().in_flight() == 0
        });
        let pending = server.call(move |host, cx| {
            let tls = host.conn(id).tls.take().unwrap();
            let (_sock, mut session, held) = tls.into_parts();
            if let Some(buf) = held {
                cx.release(buf);
            }
            let mut pending = Vec::new();
            while session.wants_write() {
                session.write_tls(&mut pending).unwrap();
            }
            pending.len()
        });
        assert!(pending > 0, "nothing was pending");
        assert!(
            pending <= DEFAULT_BUFFER_LIMIT + RECORD_OVERHEAD,
            "{pending} bytes of ciphertext were pending with a limit of {DEFAULT_BUFFER_LIMIT}"
        );
        drop(client);
        server.stop();
    }
}
