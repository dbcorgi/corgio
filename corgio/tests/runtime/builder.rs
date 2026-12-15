//! Settings: defaults, invalid values, and how the function that makes the handler is called. Moved from the
//! old readiness-based test (`tests/builder.rs`).

use crate::common::{connect, TIMEOUT};
use corgio::{Buf, Builder, Completion, Context, Handler, Sock};
use std::collections::HashSet;
use std::io::{ErrorKind, Read, Write};
use std::net::TcpListener;
use std::sync::{mpsc, Mutex};
use std::thread::{self, ThreadId};

struct Idle;

impl Handler for Idle {
    type Message = ();

    fn accepted(&mut self, _cx: &mut Context<'_, ()>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, _cx: &mut Context<'_, ()>, _token: u64, _completion: Completion) {}
}

#[test]
fn zero_values_are_rejected() {
    for builder in [
        Builder::new().threads(0),
        Builder::new().threads(1).event_capacity(0),
        Builder::new().threads(1).listen_backlog(0),
    ] {
        let error = builder.start(|_cx| Idle).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
    }
}

/// Defect caught: a backlog at either end of the range is rejected, or a value beyond a C int reaches `listen`
/// as a negative or truncated number and fails there.
#[test]
fn any_backlog_from_one_up_starts() {
    for backlog in [1, 128, u32::MAX] {
        let runtime = Builder::new()
            .threads(1)
            .listen("127.0.0.1:0".parse().unwrap())
            .listen_backlog(backlog)
            .start(|_cx| Idle)
            .unwrap();
        runtime.stop();
        runtime.join().unwrap();
    }
}

/// Defect caught: the rules for buffer size, read size, and buffer memory are not checked, or boundary
/// values are rejected.
#[test]
fn buffer_settings_are_checked_at_start() {
    const KIB: usize = 1024;
    let base = || Builder::new().threads(1);
    let rejected = [
        // Buffer size: out of range, not a power of two.
        ("buffer_size", base().buffer_size(8 * KIB)),
        (
            "buffer_size",
            base().buffer_size(1024 * KIB).read_size(1024 * KIB),
        ),
        (
            "buffer_size",
            base().buffer_size(48 * KIB).read_size(96 * KIB),
        ),
        // Read size: smaller than the buffer, not a multiple, over 512 KiB.
        ("read_size", base().read_size(8 * KIB)),
        ("read_size", base().read_size(40 * KIB)),
        ("read_size", base().read_size(1024 * KIB)),
        // Buffer count: fewer than 64, more than 65536.
        ("buffer_memory", base().buffer_memory(63 * 16 * KIB)),
        ("buffer_memory", base().buffer_memory(65537 * 16 * KIB)),
    ];
    for (rule, builder) in rejected {
        let error = builder.start(|_cx| Idle).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput, "{rule}: {error}");
        assert!(error.to_string().contains(rule), "{rule}: {error}");
    }
    let accepted = [
        base().buffer_size(16 * KIB).read_size(16 * KIB),
        base()
            .buffer_size(512 * KIB)
            .read_size(512 * KIB)
            .buffer_memory(64 * 512 * KIB),
        // If `read_size` is not set it is `max(64 KiB, buffer_size)`, so setting only a large buffer is fine.
        base().buffer_size(128 * KIB),
        base().buffer_memory(64 * 16 * KIB),
        base().buffer_memory(65536 * 16 * KIB),
    ];
    for builder in accepted {
        let runtime = builder.start(|_cx| Idle).unwrap();
        runtime.stop();
        runtime.join().unwrap();
    }
}

#[test]
fn bind_failure_is_returned_from_start() {
    // An address already in use cannot be bound. When the error is returned, no threads are left.
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let result = Builder::new()
        .threads(2)
        .listen(taken.local_addr().unwrap())
        .start(|_cx| Idle);
    assert_eq!(result.unwrap_err().kind(), ErrorKind::AddrInUse);
}

#[test]
fn defaults_and_factory_calls() {
    // The thread the function was called on, and the thread number and thread count at that time.
    let (seen, reports) = mpsc::channel::<(ThreadId, usize, usize)>();
    let runtime = Builder::default()
        .start(move |cx| {
            seen.send((thread::current().id(), cx.thread(), cx.threads()))
                .unwrap();
            Idle
        })
        .unwrap();

    let threads = thread::available_parallelism().unwrap().get();
    assert_eq!(runtime.handle().threads(), threads);
    assert!(runtime.local_addrs().is_empty());

    let mut calls: Vec<_> = (0..threads)
        .map(|_| reports.recv_timeout(TIMEOUT).unwrap())
        .collect();
    calls.sort_unstable_by_key(|call| call.1);
    for (index, (_, thread, total)) in calls.iter().enumerate() {
        assert_eq!((*thread, *total), (index, threads));
    }
    // It was called once per thread, each on a different thread, and not on the thread that started the runtime.
    let ids: HashSet<ThreadId> = calls.iter().map(|call| call.0).collect();
    assert!(!ids.contains(&thread::current().id()));
    assert_eq!(ids.len(), threads);

    runtime.stop();
    runtime.join().unwrap();
    assert!(
        reports.try_recv().is_err(),
        "the factory was called more than once per thread"
    );
}

// The tokens for the result of the connection made and for receive completions.
const DIALED: u64 = 0;
const ATTACHED: u64 = 1;
// A send token is the receive token plus this value.
const SEND: u64 = 2;

// A handler that sends received bytes back on the same socket. The two sockets are the ones the function that
// makes the handler connected (`connect`) and attached (`attach`).
struct Echo {
    socks: [Sock; 2],
    sending: [Option<Buf>; 2],
}

impl Handler for Echo {
    type Message = ();

    fn accepted(&mut self, _cx: &mut Context<'_, ()>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
        match completion {
            // Connected. Arms a receive.
            Completion::Done(result) => {
                assert_eq!(token, DIALED);
                result.unwrap();
                cx.recv_vectored(self.socks[0], DIALED);
            }
            Completion::Recv(Ok(Some(buf)), _) => {
                let at = token as usize;
                cx.send(self.socks[at], &buf, token + SEND);
                self.sending[at] = Some(buf);
            }
            Completion::Sent(result, None) => {
                let at = (token - SEND) as usize;
                let buf = self.sending[at].take().unwrap();
                assert_eq!(result.unwrap(), buf.len());
                cx.release(buf);
            }
            other => panic!("unexpected completion for {token}: {other:?}"),
        }
    }
}

#[test]
fn factory_can_connect_and_attach() {
    // Where the function that makes the handler connects to, and the peer of the connection to attach.
    let target = TcpListener::bind("127.0.0.1:0").unwrap();
    let dial_to = target.local_addr().unwrap();
    let other = TcpListener::bind("127.0.0.1:0").unwrap();
    let to_attach = Mutex::new(Some(connect(other.local_addr().unwrap())));
    let mut attached_peer = other.accept().unwrap().0;
    attached_peer.set_read_timeout(Some(TIMEOUT)).unwrap();

    let runtime = Builder::new()
        .threads(1)
        .start(move |cx| {
            let dialed = cx.connect(dial_to, DIALED);
            let stream = to_attach.lock().unwrap().take().unwrap();
            let attached = cx.attach(stream).unwrap();
            cx.recv_vectored(attached, ATTACHED);
            Echo {
                socks: [dialed, attached],
                sending: [None, None],
            }
        })
        .unwrap();

    let mut dialed_peer = target.accept().unwrap().0;
    dialed_peer.set_read_timeout(Some(TIMEOUT)).unwrap();
    for (peer, message) in [(&mut dialed_peer, b"hello"), (&mut attached_peer, b"world")] {
        peer.write_all(message).unwrap();
        let mut reply = [0; 5];
        peer.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, message);
    }

    runtime.stop();
    runtime.join().unwrap();
}
