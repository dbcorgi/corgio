//! 런타임 부품: 타이머, 멈춤, 요청한 차례와 `after_completions`, 소켓을 떼어 다른 스레드에 붙이기, 길 고르기.

use crate::common::*;
use corgio::Io;
use corgio::{Completion, Context, Handler, Sock};
use std::io::{ErrorKind, Write};
use std::time::{Duration, Instant};

#[test]
fn a_timer_fires_and_a_cancelled_one_does_not() {
    let server = Server::start(1);
    server.post(0, |_t, cx| {
        let cancelled = cx.set_timer_after(Duration::from_millis(5), 1);
        assert!(cx.cancel_timer(cancelled));
        cx.set_timer_after(Duration::from_millis(10), 7);
    });
    assert!(matches!(server.next(), Seen::Timer(7)));
    assert!(server.quiet(Duration::from_millis(100)).is_none());
}

#[test]
fn stop_ends_idle_threads_promptly() {
    let server = Server::start(4);
    // 모든 스레드가 핸들러를 만들고 잠들 때까지 한 번씩 부른다.
    for thread in 0..4 {
        assert_eq!(server.call(thread, |_t, cx| cx.thread()), thread);
    }
    let started = Instant::now();
    server.runtime.stop();
    server.runtime.join().unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[test]
fn request_turn_calls_after_completions_on_the_next_round() {
    let server = Server::start(1);
    // 메시지를 전한 바퀴의 끝에 한 번 불린다.
    server.post(0, |t, _cx| t.after = true);
    assert!(matches!(server.next(), Seen::After));
    assert!(server.quiet(Duration::from_millis(200)).is_none());

    // 차례를 요청하면 다음 바퀴에 한 번 더 불린다. 그 뒤에는 불리지 않는다.
    server.post(0, |_t, cx| cx.request_turn());
    assert!(matches!(server.next(), Seen::After));
    assert!(matches!(server.next(), Seen::After));
    assert!(server.quiet(Duration::from_millis(200)).is_none());
}

#[test]
fn a_detached_socket_is_attached_on_another_thread() {
    let server = Server::start(2);
    // 첫 연결을 맡은 스레드를 찾는다. poll 길은 0번(돌아가며 맡김)이고, io_uring 길은 커널이 SO_REUSEPORT로
    // 고른다. 다른 스레드의 표는 비어 있으므로 그 번호를 모른다.
    let (mut client, sock) = server.accept();
    let owner = if server.call(0, move |_t, cx| cx.peer_addr(sock).is_ok()) {
        0
    } else {
        1
    };
    let other = 1 - owner;

    // 받기가 걸린 소켓은 떼어 낼 수 없다.
    let busy = server.call(owner, move |_t, cx| {
        cx.recv(sock, 1);
        cx.detach(sock).unwrap_err().kind()
    });
    assert_eq!(busy, ErrorKind::ResourceBusy);
    server.post(owner, move |_t, cx| cx.cancel_recv(sock, 2));
    assert!(matches!(server.next(), Seen::Recv(1, Err(_), false)));
    expect_done(server.next(), 2).unwrap();

    let stream = server.call(owner, move |_t, cx| cx.detach(sock).unwrap());
    // 떼어 낸 번호는 죽었다.
    let dead = server.call(owner, move |_t, cx| cx.peer_addr(sock).unwrap_err().kind());
    assert_eq!(dead, ErrorKind::NotFound);

    let attached: Sock = server.call(other, move |_t, cx| {
        let attached = cx.attach(stream).unwrap();
        cx.recv(attached, 3);
        attached
    });
    client.write_all(b"moved").unwrap();
    match server.next() {
        Seen::Recv(3, Ok(Some(bytes)), true) => assert_eq!(bytes, b"moved"),
        other => panic!("{other:?}"),
    }
    // 걸린 받기가 취소된 뒤에 닫기가 끝난다.
    server.post(other, move |_t, cx| cx.close(attached, 4));
    assert!(matches!(server.next(), Seen::Recv(3, Err(_), false)));
    expect_done(server.next(), 4).unwrap();
}

struct Idle;

impl Handler for Idle {
    type Message = ();

    fn accepted(&mut self, _cx: &mut Context<'_, ()>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, _cx: &mut Context<'_, ()>, _token: u64, _completion: Completion) {}
}

// 고른 길로 띄워 그 런타임이 도는 길을 돌려준다. 띄우지 못하면 그 오류다.
fn chosen(io: Io) -> std::io::Result<Io> {
    let runtime = builder().threads(1).io(io).start(|_cx| Idle)?;
    let chosen = runtime.io();
    runtime.stop();
    runtime.join().unwrap();
    Ok(chosen)
}

/// 이 테스트가 잡는 결함: `Auto`가 io_uring을 쓸 수 있는데도 poll을 고르거나, `Uring` 강제가 실패를 숨기고
/// poll로 돈다.
#[test]
fn io_choice_follows_the_build_and_the_kernel() {
    assert_eq!(chosen(Io::Poll).unwrap(), Io::Poll);
    if cfg!(all(target_os = "linux", feature = "uring")) {
        // io_uring을 쓸 수 있는지는 `Uring` 강제가 알려 준다. 안 되면 단계와 이유를 단 오류다.
        let available = match chosen(Io::Uring) {
            Ok(io) => {
                assert_eq!(io, Io::Uring);
                true
            }
            Err(error) => {
                let text = error.to_string();
                assert!(text.starts_with("io_uring unavailable: "), "{text}");
                false
            }
        };
        let auto = chosen(Io::Auto).unwrap();
        assert_eq!(auto, if available { Io::Uring } else { Io::Poll });
        if require_uring() {
            assert!(
                available,
                "CORGIO_TEST_REQUIRE_URING=1 but io_uring is unavailable"
            );
            // io_uring 길의 스레드는 링에 들어간다(`enters`). poll 길은 0이다.
            let server = Server::with(builder().threads(1).io(Io::Uring));
            assert!(server.call(0, |_t, cx| cx.enters()) > 0);
            server.runtime.stop();
            server.runtime.join().unwrap();
        }
    } else {
        assert_eq!(chosen(Io::Auto).unwrap(), Io::Poll);
        let error = chosen(Io::Uring).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
        assert_eq!(
            error.to_string(),
            "io_uring is not available in this build (Linux with the uring feature only)"
        );
    }
}
