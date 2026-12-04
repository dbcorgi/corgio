//! Runtime parts: timers, stop, requested turns and `after_completions`, detaching a socket and attaching it to
//! another thread, and choosing the path.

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
    // Calls each thread once, waiting until every thread has created its handler and gone to sleep.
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
    // Called once at the end of the round that delivered the message.
    server.post(0, |t, _cx| t.after = true);
    assert!(matches!(server.next(), Seen::After));
    assert!(server.quiet(Duration::from_millis(200)).is_none());

    // Requesting a turn makes it called once more in the next round. After that it is not called.
    server.post(0, |_t, cx| cx.request_turn());
    assert!(matches!(server.next(), Seen::After));
    assert!(matches!(server.next(), Seen::After));
    assert!(server.quiet(Duration::from_millis(200)).is_none());
}

#[test]
fn a_detached_socket_is_attached_on_another_thread() {
    let server = Server::start(2);
    // Finds the thread that took the first connection. On the poll path it is thread 0 (assigned in turn); on the
    // io_uring path the kernel picks it with SO_REUSEPORT. The other thread's table is empty, so it does not know
    // that number.
    let (mut client, sock) = server.accept();
    let owner = if server.call(0, move |_t, cx| cx.peer_addr(sock).is_ok()) {
        0
    } else {
        1
    };
    let other = 1 - owner;

    // A socket with a receive armed cannot be detached.
    let busy = server.call(owner, move |_t, cx| {
        cx.recv(sock, 1);
        cx.detach(sock).unwrap_err().kind()
    });
    assert_eq!(busy, ErrorKind::ResourceBusy);
    server.post(owner, move |_t, cx| cx.cancel_recv(sock, 2));
    assert!(matches!(server.next(), Seen::Recv(1, Err(_), false)));
    expect_done(server.next(), 2).unwrap();

    let stream = server.call(owner, move |_t, cx| cx.detach(sock).unwrap());
    // The detached number is dead.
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
    // The close finishes after the armed receive is cancelled.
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

// Starts on the chosen path and returns the path the runtime runs on. If it cannot start, returns that error.
fn chosen(io: Io) -> std::io::Result<Io> {
    let runtime = builder().threads(1).io(io).start(|_cx| Idle)?;
    let chosen = runtime.io();
    runtime.stop();
    runtime.join().unwrap();
    Ok(chosen)
}

/// The defects this test catches: `Auto` picks poll even though io_uring is available, or forcing `Uring` hides
/// the failure and runs on poll.
#[test]
fn io_choice_follows_the_build_and_the_kernel() {
    assert_eq!(chosen(Io::Poll).unwrap(), Io::Poll);
    if cfg!(all(target_os = "linux", feature = "uring")) {
        // Forcing `Uring` tells whether io_uring is available. If it is not, the error carries the stage and the
        // reason.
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
            // A thread on the io_uring path enters the ring (`enters`). On the poll path it is 0.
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
