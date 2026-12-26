//! Runtime parts: timers, stop, requested turns and `after_completions`, detaching a socket and attaching it to
//! another thread (`attach`, `attach_nonblocking`), `TCP_NODELAY` on accepted connections, and socket options
//! through `Context::socket`.

use crate::common::*;
use corgio::Sock;
use socket2::SockRef;
use std::io::{ErrorKind, Read, Write};
use std::net::TcpListener;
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
    // Finds the thread that took the first connection. The other thread's table is empty, so it does not know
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
        cx.recv_vectored(sock, 1);
        let Err(corgio::DetachError::Retained(error)) = cx.detach(sock) else {
            panic!("busy socket was not retained");
        };
        error.kind()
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
        cx.recv_vectored(attached, 3);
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

#[test]
fn an_accepted_connection_has_nodelay_on() {
    let server = Server::start(1);
    let (_client, sock) = server.accept();
    let stream = server.call(0, move |_t, cx| cx.detach(sock).unwrap());
    assert!(stream.nodelay().unwrap());
}

#[test]
fn a_detached_socket_is_attached_without_the_mode_call_on_another_thread() {
    let server = Server::start(2);
    let (mut client, sock) = server.accept();
    let owner = if server.call(0, move |_t, cx| cx.peer_addr(sock).is_ok()) {
        0
    } else {
        1
    };
    let stream = server.call(owner, move |_t, cx| cx.detach(sock).unwrap());
    let attached: Sock = server.call(1 - owner, move |t, cx| {
        let attached = cx.attach_nonblocking(stream).unwrap();
        cx.recv_vectored(attached, 3);
        send_bytes(t, cx, attached, b"there", 4);
        attached
    });
    assert!(matches!(server.next(), Seen::Sent(4, Ok(5))));
    let mut got = [0; 5];
    client.read_exact(&mut got).unwrap();
    assert_eq!(&got, b"there");
    client.write_all(b"moved").unwrap();
    match server.next() {
        Seen::Recv(3, Ok(Some(bytes)), true) => assert_eq!(bytes, b"moved"),
        other => panic!("{other:?}"),
    }
    server.post(1 - owner, move |_t, cx| cx.close(attached, 5));
    assert!(matches!(server.next(), Seen::Recv(3, Err(_), false)));
    expect_done(server.next(), 5).unwrap();
}

// `attach` switches a blocking stream to non-blocking; `attach_nonblocking` leaves the mode as it is. The streams
// are only put in the table and read through `Context::socket`; nothing reads or writes them. Windows has no call
// that reads the mode.
#[cfg(unix)]
#[test]
fn only_attach_switches_the_stream_to_non_blocking() {
    let server = Server::start(1);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let [switched, kept] = [(); 2].map(|()| connect(addr));
    let modes = server.call(0, move |_t, cx| {
        let switched = cx.attach(switched).unwrap();
        let kept = cx.attach_nonblocking(kept).unwrap();
        [switched, kept].map(|sock| {
            SockRef::from(&cx.socket(sock).unwrap())
                .nonblocking()
                .unwrap()
        })
    });
    assert_eq!(modes, [true, false]);
}

// Keepalive is off on a new socket, so reading it back on shows that the option reached the runtime's socket.
#[test]
fn socket_options_are_set_through_the_lent_socket() {
    let server = Server::start(1);
    let (_client, accepted) = server.accept();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    // The connected socket gets the option while its connection is still being established.
    let connected = server.call(0, move |_t, cx| {
        let sock = cx.connect(addr, 1);
        SockRef::from(&cx.socket(sock).unwrap())
            .set_keepalive(true)
            .unwrap();
        sock
    });
    expect_done(server.next(), 1).unwrap();
    let _peer = listener.accept().unwrap();
    let keepalive = server.call(0, move |_t, cx| {
        SockRef::from(&cx.socket(accepted).unwrap())
            .set_keepalive(true)
            .unwrap();
        [accepted, connected].map(|sock| {
            SockRef::from(&cx.socket(sock).unwrap())
                .keepalive()
                .unwrap()
        })
    });
    assert_eq!(keepalive, [true, true]);
    let streams = server.call(0, move |_t, cx| {
        [accepted, connected].map(|sock| cx.detach(sock).unwrap())
    });
    for stream in &streams {
        assert!(SockRef::from(stream).keepalive().unwrap());
    }
}

#[test]
fn a_dead_number_lends_no_socket() {
    let server = Server::start(1);
    let (_client, sock) = server.accept();
    server.post(0, move |_t, cx| cx.close(sock, 1));
    expect_done(server.next(), 1).unwrap();
    let kind = server.call(0, move |_t, cx| cx.socket(sock).unwrap_err().kind());
    assert_eq!(kind, ErrorKind::NotFound);
}
