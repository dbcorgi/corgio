//! Receiving: a receive that ended for lack of buffers receives when re-armed even without new data, EOF always
//! comes after the data once the peer finishes sending, and a reset ends with an error. One-shot receive and
//! receive cancellation.

use crate::common::*;
use corgio::{BufferStats, Group, Sock, DEFAULT_SHARE};
use std::io::{ErrorKind, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

#[test]
fn a_receive_rearmed_after_enobufs_reads_without_new_data() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    client.write_all(b"data").unwrap();
    thread::sleep(Duration::from_millis(50));

    // Arming a receive while holding every buffer ends it for lack of buffers.
    server.post(0, move |t, cx| {
        while let Some(buf) = cx.alloc() {
            t.held.push(buf);
        }
        assert_eq!(cx.free_buffers(), 0);
        cx.recv(sock, 1);
    });
    match server.next() {
        Seen::Recv(1, Err(error), false) => assert!(is_no_buffers(&error), "{error}"),
        other => panic!("{other:?}"),
    }

    // Re-arming after returning the buffers receives the remaining data even if nothing new arrived meanwhile.
    server.post(0, move |t, cx| {
        for buf in t.held.drain(..) {
            cx.release(buf);
        }
        cx.recv(sock, 2);
    });
    match server.next() {
        Seen::Recv(2, Ok(Some(bytes)), true) => assert_eq!(bytes, b"data"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn data_followed_by_a_shutdown_ends_with_eof() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    client.write_all(b"hello").unwrap();
    client.shutdown(Shutdown::Write).unwrap();
    server.post(0, move |_t, cx| cx.recv(sock, 1));
    let (bytes, last) = server.drain_recv(1);
    assert_eq!(bytes, b"hello");
    assert!(matches!(last, Ok(None)), "{last:?}");
}

#[test]
fn data_followed_by_a_reset_ends_with_an_error() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    client.write_all(b"lost").unwrap();
    // Sends RST instead of FIN on close.
    socket2::SockRef::from(&client)
        .set_linger(Some(Duration::ZERO))
        .unwrap();
    drop(client);
    thread::sleep(Duration::from_millis(50));
    server.post(0, move |_t, cx| cx.recv(sock, 1));
    let (_bytes, last) = server.drain_recv(1);
    assert!(last.is_err(), "{last:?}");
}

#[test]
fn a_single_receive_ends_with_its_buffer_and_a_receive_can_be_canceled() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    server.post(0, move |_t, cx| cx.recv_once(sock, 1));
    client.write_all(b"a").unwrap();
    match server.next() {
        Seen::Recv(1, Ok(Some(bytes)), false) => assert_eq!(bytes, b"a"),
        other => panic!("{other:?}"),
    }

    // With no armed receive, the cancel request ends with NotFound.
    server.post(0, move |_t, cx| cx.cancel_recv(sock, 2));
    let error = expect_done(server.next(), 2).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotFound);

    // The armed receive ends as cancelled, and after that the cancel request ends.
    server.post(0, move |_t, cx| {
        cx.recv(sock, 3);
        cx.cancel_recv(sock, 4);
    });
    match server.next() {
        Seen::Recv(3, Err(error), false) => assert!(is_canceled(&error), "{error}"),
        other => panic!("{other:?}"),
    }
    expect_done(server.next(), 4).unwrap();

    // Re-arming after the cancel receives the data that arrived meanwhile.
    client.write_all(b"b").unwrap();
    server.post(0, move |_t, cx| cx.recv(sock, 5));
    match server.next() {
        Seen::Recv(5, Ok(Some(bytes)), true) => assert_eq!(bytes, b"b"),
        other => panic!("{other:?}"),
    }
}

/// Review P3. Defect caught: a receive re-armed on the same socket right after `cancel_recv` panics with "a
/// receive is already pending" (io_uring path), or bytes received before the cancel or after it are lost or
/// reordered. While data flows, cancel and re-arm are repeated many times, so that it passes through both times
/// when the receive is armed in the kernel and times when it is not.
#[test]
fn a_receive_rearmed_right_after_cancel_recv_keeps_every_byte() {
    const LEN: usize = 8 << 20;
    const CYCLES: u64 = 50;
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    // Once before data arrives: arm a receive, let the round pass (on the io_uring path the receive is armed in
    // the kernel), cancel, and re-arm right away. There is no data to receive, so the old receive ends only with
    // `ECANCELED`.
    server.post(0, move |_t, cx| cx.recv(sock, 1));
    thread::sleep(Duration::from_millis(50));
    server.post(0, move |_t, cx| {
        cx.cancel_recv(sock, 2);
        cx.recv(sock, 3);
    });
    match server.next() {
        Seen::Recv(1, Err(error), false) => assert!(is_canceled(&error), "{error}"),
        other => panic!("{other:?}"),
    }
    expect_done(server.next(), 2).unwrap();
    let data: Vec<u8> = (0..LEN).map(|at| (at % 251) as u8).collect();
    let sent = data.clone();
    let writer = thread::spawn(move || {
        client.write_all(&sent).unwrap();
        client
    });
    let mut got = Vec::with_capacity(LEN);
    // The token of the current receive, the token of the old receive waiting to end after the cancel, and the
    // token of the cancel request not yet completed.
    let (mut current, mut old, mut cancel) = (3u64, None::<u64>, None::<u64>);
    let mut cycles = 0;
    while got.len() < LEN {
        match server.next() {
            // The old receive's remaining data (received before the cancel arrived, on the io_uring path) comes
            // before the re-armed receive.
            Seen::Recv(t, Ok(Some(bytes)), true) if Some(t) == old => got.extend_from_slice(&bytes),
            Seen::Recv(t, Err(error), false) if Some(t) == old => {
                assert!(is_canceled(&error), "{error}");
                old = None;
            }
            Seen::Done(t, result) if Some(t) == cancel => {
                result.unwrap();
                cancel = None;
            }
            Seen::Recv(t, Ok(Some(bytes)), true) if t == current => {
                assert!(old.is_none(), "the new receive overtook the canceled one");
                got.extend_from_slice(&bytes);
                if cancel.is_none() && cycles < CYCLES {
                    cycles += 1;
                    let (canceled, next, done) = (current, current + 2, current + 1);
                    server.post(0, move |_t, cx| {
                        cx.cancel_recv(sock, done);
                        cx.recv(sock, next);
                    });
                    (old, cancel, current) = (Some(canceled), Some(done), next);
                }
            }
            other => panic!("after {} bytes: {other:?}", got.len()),
        }
    }
    // On the io_uring path the buffers received before the cancel arrives come all at once, so the number of
    // repetitions can be small. It must go through a few.
    assert!(cycles >= 2, "{cycles} cycles");
    assert!(got == data, "the bytes differ");
    drop(writer.join().unwrap());
}

/// Review P3-6. Defect caught: a cancelled receive drops data received before the cancel arrived, or the data of
/// the re-armed receive comes before it. **Inside** every eighth data completion, the receive is cancelled and
/// re-armed right away. So data completions of the old receive armed in the kernel remain after the cancel
/// (cancelling from a message would let the loop reap all completions first, leaving nothing).
#[test]
fn a_receive_canceled_inside_its_own_completion_keeps_every_byte() {
    const LEN: usize = 16 << 20;
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    // Tokens: receives are 1, 3, 5…, and the `Done` of the cancel that ends a receive is the receive token + 1.
    server.post(0, move |t, cx| {
        let (mut current, mut seen) = (1u64, 0u32);
        t.react = Some(Box::new(move |cx, token, data| {
            if token != current || !data {
                return;
            }
            seen += 1;
            if seen % 8 == 0 {
                cx.cancel_recv(sock, current + 1);
                current += 2;
                cx.recv(sock, current);
            }
        }));
        cx.recv(sock, 1);
    });
    let data: Vec<u8> = (0..LEN).map(|at| (at % 251) as u8).collect();
    let sent = data.clone();
    let writer = thread::spawn(move || {
        client.write_all(&sent).unwrap();
        client
    });
    let mut got = Vec::with_capacity(LEN);
    // The test side follows the runtime's order exactly.
    let (mut current, mut seen, mut old) = (1u64, 0u32, Vec::<u64>::new());
    let mut cancels = 0;
    while got.len() < LEN {
        match server.next() {
            Seen::Recv(t, Ok(Some(bytes)), true) if old.contains(&t) => {
                assert_eq!(Some(&t), old.first(), "an older receive is still open");
                got.extend_from_slice(&bytes);
            }
            Seen::Recv(t, Err(error), false) if old.first() == Some(&t) => {
                assert!(is_canceled(&error), "{error}");
                old.remove(0);
            }
            Seen::Done(t, result) if t % 2 == 0 => result.unwrap(),
            Seen::Recv(t, Ok(Some(bytes)), true) if t == current => {
                assert!(old.is_empty(), "the new receive overtook the canceled one");
                got.extend_from_slice(&bytes);
                seen += 1;
                if seen % 8 == 0 {
                    old.push(current);
                    current += 2;
                    cancels += 1;
                }
            }
            other => panic!("after {} bytes: {other:?}", got.len()),
        }
    }
    assert!(cancels >= 2, "{cancels} cancels");
    assert!(got == data, "the bytes differ");
    drop(writer.join().unwrap());
}

/// Review P2-4. Defect caught: a peer reset that arrives together with the cancel is dropped and the old receive
/// ends as "cancelled", so the re-armed receive sees EOF instead of the reset (a socket error is cleared once
/// read). X's data and Y's reset are made to arrive in the same round, and Y is cancelled and re-armed inside
/// X's data completion. Y is put in a separate group. On the io_uring path, if Y shared X's buffer ring, X would
/// use up the ring's buffers and Y's receive would end with `ENOBUFS` before reading the reset.
#[test]
fn a_reset_racing_a_cancel_ends_the_old_receive_with_the_reset() {
    let server = Server::start(1);
    let (mut client_x, x) = server.accept();
    let (client_y, y) = server.accept();
    server.post(0, move |t, cx| {
        let group = cx.create_group(corgio::DEFAULT_SHARE).unwrap();
        cx.set_group(y, group).unwrap();
        cx.recv(x, 1);
        cx.recv(y, 2);
        let mut fired = false;
        t.react = Some(Box::new(move |cx, token, data| {
            if token == 1 && data && !fired {
                fired = true;
                cx.cancel_recv(y, 10);
                cx.recv(y, 3);
            }
        }));
    });
    thread::sleep(Duration::from_millis(50));
    // While the runtime thread is held for a moment, writes one byte to X and resets Y.
    server.post(0, |_t, _cx| thread::sleep(Duration::from_millis(200)));
    thread::sleep(Duration::from_millis(50));
    client_x.write_all(b"x").unwrap();
    socket2::SockRef::from(&client_y)
        .set_linger(Some(Duration::ZERO))
        .unwrap();
    drop(client_y);
    let (mut old, mut done, mut new) = (None, None, None);
    while old.is_none() || done.is_none() || new.is_none() {
        match server.next() {
            Seen::Recv(1, Ok(Some(bytes)), true) => assert_eq!(bytes, b"x"),
            Seen::Recv(2, result, false) => old = Some(result),
            Seen::Done(10, result) => done = Some(result),
            Seen::Recv(3, result, false) => new = Some(result),
            other => panic!("{other:?}"),
        }
    }
    let old = old.unwrap();
    assert!(
        matches!(&old, Err(error) if error.kind() == ErrorKind::ConnectionReset),
        "the old receive ended with {old:?}"
    );
    // On the io_uring path the cancel ended the receive; on the poll path the reset ended the receive first, so
    // there is no receive to cancel.
    let done = done.unwrap();
    if server.runtime.io() == corgio::Io::Uring {
        done.unwrap();
    } else {
        assert_eq!(done.unwrap_err().kind(), ErrorKind::NotFound);
    }
    drop(client_x);
}

/// Defect caught: the handler holds every received buffer and the shared pool is exhausted, but this is taken as
/// being at the group limit (the buffer count when there is one group with flow), so the receive is silently
/// deferred and the handler waits forever. An exhausted shared pool gives `ENOBUFS` before the limit does.
#[test]
fn receiving_until_the_pool_is_empty_ends_with_enobufs() {
    // Starts with 64 buffers (1 MiB) so that they run out quickly.
    let server = Server::with(
        builder()
            .threads(1)
            .buffer_memory(64 * 16 * 1024)
            .listen("127.0.0.1:0".parse().unwrap()),
    );
    let (mut client, sock) = server.accept();
    server.call(0, move |t, cx| {
        t.keep = Some(1);
        cx.recv(sock, 1);
    });
    let writer = thread::spawn(move || {
        let _ = client.write_all(&vec![7; 4 << 20]);
        client
    });
    loop {
        match server.next() {
            Seen::Recv(1, Ok(Some(_)), true) => {}
            Seen::Recv(1, Err(error), false) => {
                assert!(is_no_buffers(&error), "{error}");
                break;
            }
            other => panic!("{other:?}"),
        }
    }
    let free = server.call(0, |t, cx| {
        t.keep = None;
        for buf in t.held.drain(..) {
            cx.release(buf);
        }
        cx.free_buffers()
    });
    assert_eq!(free, 64);
    drop(writer);
}

// The setup for the group limit tests: one thread with 64 buffers (1 MiB), `n` groups with equal shares, and one
// connection with a receive per group (tokens from 1, A = 1, B = 2). With two groups, each group's limit is 32
// buffers.
struct Limits {
    server: Server,
    groups: Vec<Group>,
    clients: Vec<TcpStream>,
    socks: Vec<Sock>,
}

fn limits(n: usize) -> Limits {
    let server = Server::with(
        builder()
            .threads(1)
            .buffer_memory(64 * 16 * 1024)
            .listen("127.0.0.1:0".parse().unwrap()),
    );
    let (clients, socks): (Vec<_>, Vec<_>) = (0..n).map(|_| server.accept()).unzip();
    let at = socks.clone();
    let groups = server.call(0, move |_t, cx| {
        let mut groups = Vec::new();
        for (token, sock) in at.into_iter().enumerate() {
            let group = cx.create_group(DEFAULT_SHARE).unwrap();
            cx.set_group(sock, group).unwrap();
            cx.recv(sock, token as u64 + 1);
            groups.push(group);
        }
        groups
    });
    Limits {
        server,
        groups,
        clients,
        socks,
    }
}

impl Limits {
    fn stats(&self, at: usize) -> BufferStats {
        let group = self.groups[at];
        self.server
            .call(0, move |_t, cx| cx.buffer_stats(group).unwrap())
    }

    // Drains the receives the handler saw and waits until `done` is true. Bytes A received are appended to `a`,
    // and the number of completions B received is added to `b`.
    fn pump(
        &self,
        a: &mut Vec<u8>,
        b: &mut usize,
        mut done: impl FnMut(&Self, &[u8], usize) -> bool,
    ) {
        let deadline = Instant::now() + TIMEOUT;
        while !done(self, a, *b) {
            assert!(
                Instant::now() < deadline,
                "timed out: A {} bytes {:?}, B {} receives {:?}",
                a.len(),
                self.stats(0),
                b,
                self.stats(1)
            );
            match self.server.quiet(Duration::from_millis(10)) {
                Some(Seen::Recv(1, Ok(Some(bytes)), true)) => a.extend_from_slice(&bytes),
                Some(Seen::Recv(2, Ok(Some(_)), true)) => *b += 1,
                Some(Seen::Recv(2, Err(_), false) | Seen::Done(_, Ok(()))) | None => {}
                Some(other) => panic!("{other:?}"),
            }
        }
    }

    // Drains the receives the handler saw until things settle.
    fn drain(&self, a: &mut Vec<u8>, b: &mut usize) {
        while let Some(seen) = self.server.quiet(Duration::from_millis(100)) {
            match seen {
                Seen::Recv(1, Ok(Some(bytes)), true) => a.extend_from_slice(&bytes),
                Seen::Recv(2, Ok(Some(_)), true) => *b += 1,
                Seen::Recv(2, Err(_), false) | Seen::Done(_, Ok(())) => {}
                other => panic!("{other:?}"),
            }
        }
    }
}

// A thread where A's peer writes `len` bytes of the pattern. The connection is left open.
fn pour_a(client: &TcpStream, len: usize) -> thread::JoinHandle<()> {
    let mut client = client.try_clone().unwrap();
    thread::spawn(move || {
        let data: Vec<u8> = (0..len).map(|at| (at % 251) as u8).collect();
        client.write_all(&data).unwrap();
    })
}

// A thread where the peer writes without pause until `stop` is set (or the connection drops). After preparing
// all the data to write, it starts writing at `start` together with the other writer threads. The connection is
// left open.
fn pour_until(
    client: &TcpStream,
    start: &Arc<Barrier>,
    stop: &Arc<AtomicBool>,
) -> thread::JoinHandle<()> {
    let mut client = client.try_clone().unwrap();
    let (start, stop) = (Arc::clone(start), Arc::clone(stop));
    thread::spawn(move || {
        let chunk = vec![7u8; 64 << 10];
        start.wait();
        while !stop.load(Relaxed) && client.write_all(&chunk).is_ok() {}
    })
}

/// B-1. Defect caught: there is no group limit, a receive at the limit ends, or nothing is read again after the
/// buffers are returned. A holds its received buffers and reaches the limit. Meanwhile B keeps receiving. When A
/// returns what it holds, it continues receiving without new data, and A's bytes are complete and in order.
#[test]
fn a_group_at_its_limit_waits_and_the_other_keeps_receiving() {
    const LEN: usize = 4 << 20;
    let fixture = limits(2);
    fixture.server.call(0, |t, _cx| t.keep = Some(1));
    let writer = pour_a(&fixture.clients[0], LEN);
    let (mut a, mut b) = (Vec::new(), 0);
    fixture.pump(&mut a, &mut b, |f, _, _| f.stats(0).deferred > 0);
    let stats = fixture.stats(0);
    assert!(stats.held <= stats.limit, "{stats:?}");
    assert!(stats.limit < 64, "{stats:?}");
    // B keeps receiving below the limit.
    let mut client_b = fixture.clients[1].try_clone().unwrap();
    for at in 0..20 {
        client_b.write_all(b"b").unwrap();
        fixture.pump(&mut a, &mut b, |_, _, b| b > at);
    }
    let stats = fixture.stats(0);
    assert!(stats.held <= stats.limit, "{stats:?}");
    // When A returns what it holds, it continues receiving.
    fixture.server.call(0, |t, cx| {
        t.keep = None;
        for buf in t.held.drain(..) {
            cx.release(buf);
        }
    });
    fixture.pump(&mut a, &mut b, |_, a, _| a.len() == LEN);
    writer.join().unwrap();
    assert!(
        a.iter()
            .enumerate()
            .all(|(at, &byte)| byte == (at % 251) as u8),
        "A's bytes differ"
    );
}

/// B-4. Defect caught: a receive at the limit is not counted in `deferred`, or receiving does not continue after
/// the buffers are returned. It is 0 while both groups receive without pause below the limit, rises when A holds
/// buffers and reaches the limit, and receiving continues when A returns the held buffers. Both peers start
/// writing together and write until told to stop (so that one side does not finish sending first and leave no
/// data coming to A). Whether work pushed to the next round by share splitting is left uncounted is caught not
/// by this test but by `a_light_group_beside_a_heavy_one_keeps_receiving` (this scenario does not reach the
/// round budget).
#[test]
fn deferred_counts_only_buffer_shortage() {
    let fixture = limits(2);
    let start = Arc::new(Barrier::new(2));
    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = fixture
        .clients
        .iter()
        .map(|client| pour_until(client, &start, &stop))
        .collect();
    let (mut a, mut b) = (Vec::new(), 0);
    fixture.pump(&mut a, &mut b, |_, a, b| a.len() > (1 << 20) && b > 64);
    assert_eq!(fixture.stats(0).deferred, 0);
    assert_eq!(fixture.stats(1).deferred, 0);
    fixture.server.call(0, |t, _cx| t.keep = Some(1));
    fixture.pump(&mut a, &mut b, |f, _, _| f.stats(0).deferred > 0);
    fixture.server.call(0, |t, cx| {
        t.keep = None;
        for buf in t.held.drain(..) {
            cx.release(buf);
        }
    });
    let before = a.len();
    fixture.pump(&mut a, &mut b, |_, a, _| a.len() > before + (1 << 20));
    stop.store(true, Relaxed);
    for writer in writers {
        writer.join().unwrap();
    }
}

/// Defect caught: even when the share total of the groups with receives drops and the limit goes up, a group at
/// the limit is looked at again only when its buffers come back, so it stays stuck. With three groups (limit
/// 21), A holds buffers and reaches the limit, and when B's receive ends (limit 32), A receives more even though
/// it has returned no buffer. The third group only has a receive armed, so that A does not use up the shared
/// pool even after the limit goes up.
#[test]
fn a_deferred_group_resumes_when_its_limit_rises() {
    let fixture = limits(3);
    fixture.server.call(0, |t, _cx| t.keep = Some(1));
    let writer = pour_a(&fixture.clients[0], 4 << 20);
    let (mut a, mut b) = (Vec::new(), 0);
    fixture.pump(&mut a, &mut b, |f, _, _| f.stats(0).deferred > 0);
    // Drains everything already received after reaching the limit.
    fixture.drain(&mut a, &mut b);
    let (before, deferred) = (a.len(), fixture.stats(0).deferred);
    assert!(deferred > 0);
    let sock_b = fixture.socks[1];
    fixture
        .server
        .call(0, move |_t, cx| cx.cancel_recv(sock_b, 20));
    fixture.pump(&mut a, &mut b, |_, a, _| a.len() > before);
    fixture.server.call(0, |t, cx| {
        t.keep = None;
        for buf in t.held.drain(..) {
            cx.release(buf);
        }
    });
    fixture.pump(&mut a, &mut b, |_, a, _| a.len() == 4 << 20);
    writer.join().unwrap();
}

/// Defect caught: a buffer's owner is recorded only by group slot number, so after a group is removed and a new
/// group is created in the same slot, the old group's buffers coming back reduce the new group's held count.
#[test]
fn a_buffer_of_a_removed_group_does_not_count_against_its_slot_successor() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    let old = server.call(0, move |t, cx| {
        let group = cx.create_group(DEFAULT_SHARE).unwrap();
        cx.set_group(sock, group).unwrap();
        t.keep = Some(1);
        cx.recv_once(sock, 1);
        group
    });
    client.write_all(b"old").unwrap();
    assert!(matches!(server.next(), Seen::Recv(1, Ok(Some(_)), false)));
    let new = server.call(0, move |_t, cx| {
        cx.set_group(sock, Group::default()).unwrap();
        cx.remove_group(old).unwrap();
        let new = cx.create_group(DEFAULT_SHARE).unwrap();
        cx.set_group(sock, new).unwrap();
        cx.recv_once(sock, 1);
        new
    });
    client.write_all(b"new").unwrap();
    assert!(matches!(server.next(), Seen::Recv(1, Ok(Some(_)), false)));
    let (before, after) = server.call(0, move |t, cx| {
        let before = cx.buffer_stats(new).unwrap().held;
        // Returns the buffers the old group received (the ones held first).
        let old_buf = t.held.remove(0);
        cx.release(old_buf);
        (before, cx.buffer_stats(new).unwrap().held)
    });
    assert_eq!(before, 1);
    assert_eq!(
        after, 1,
        "the old group's buffer was charged to its successor"
    );
}

/// Defect caught: in io_uring share mode, a buffer ring that got no buffer because of the round budget is taken
/// as "at the limit", so its receive is deferred and never looked at again. With 64 buffers, group A with share 1
/// (limit 1) receives without pause beside group B with share 100. A still receives in the last second, and what
/// was pushed back by the budget is not counted in `deferred`.
#[test]
fn a_light_group_beside_a_heavy_one_keeps_receiving() {
    let server = Server::with(
        builder()
            .threads(1)
            .buffer_memory(64 * 16 * 1024)
            .listen("127.0.0.1:0".parse().unwrap()),
    );
    let (client_a, a) = server.accept();
    let (client_b, b) = server.accept();
    let (ga, gb) = server.call(0, move |_t, cx| {
        let ga = cx.create_group(1).unwrap();
        let gb = cx.create_group(100).unwrap();
        cx.set_group(a, ga).unwrap();
        cx.set_group(b, gb).unwrap();
        cx.recv(a, 1);
        cx.recv(b, 2);
        (ga, gb)
    });
    let start = Arc::new(Barrier::new(2));
    let stop = Arc::new(AtomicBool::new(false));
    let writers = [
        pour_until(&client_a, &start, &stop),
        pour_until(&client_b, &start, &stop),
    ];
    let (mut got_a, mut got_b) = (0usize, 0usize);
    // The bytes (A, B) received every 0.5 seconds.
    let mut marks = Vec::new();
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(3) {
        match server.quiet(Duration::from_millis(50)) {
            Some(Seen::Recv(1, Ok(Some(bytes)), true)) => got_a += bytes.len(),
            Some(Seen::Recv(2, Ok(Some(bytes)), true)) => got_b += bytes.len(),
            Some(other) => panic!("{other:?}"),
            None => {}
        }
        if marks.len() < (started.elapsed().as_millis() / 500) as usize {
            marks.push((got_a, got_b));
        }
    }
    let (stats_a, stats_b) = server.call(0, move |_t, cx| {
        (cx.buffer_stats(ga).unwrap(), cx.buffer_stats(gb).unwrap())
    });
    let (last_a, last_b) = marks[marks.len() - 2];
    assert!(
        got_a > last_a,
        "A received nothing in the last second while B received {}; every 0.5 s (A, B) {marks:?}, A {stats_a:?}, B {stats_b:?}",
        got_b - last_b
    );
    assert_eq!(
        stats_a.deferred, 0,
        "receives held back by the round budget were counted: A {stats_a:?}"
    );
    // Stops the writers while the runtime is still receiving, so that no writer thread is left blocked.
    stop.store(true, Relaxed);
    for writer in writers {
        writer.join().unwrap();
    }
}

/// Defect caught: in io_uring share mode, a receive below the group limit that got no buffer because the shared
/// pool was exhausted is taken as "at the limit" and silently deferred without `ENOBUFS`. With two groups of
/// equal shares (limit 32), buffers are held separately to shrink the shared pool to 22, and when A holds its
/// received buffers, A's receive ends with `ENOBUFS` below the limit.
#[test]
fn the_pool_running_dry_below_the_group_limit_ends_with_enobufs() {
    let fixture = limits(2);
    fixture.server.call(0, |t, cx| {
        t.keep = Some(1);
        while cx.free_buffers() > 22 {
            let buf = cx.alloc().unwrap();
            t.sending.push((99, buf));
        }
    });
    let _writer = pour_a(&fixture.clients[0], 4 << 20);
    let ended = loop {
        match fixture.server.quiet(TIMEOUT) {
            Some(Seen::Recv(1, Ok(Some(_)), true)) => {}
            Some(Seen::Recv(1, Err(error), false)) => break error,
            Some(other) => panic!("{other:?}"),
            None => panic!("A waits silently: {:?}", fixture.stats(0)),
        }
    };
    assert!(is_no_buffers(&ended), "{ended}");
    let stats = fixture.stats(0);
    assert!(stats.held < stats.limit, "{stats:?}");
}

/// Defect caught: even when changing a share raises the limit, a group at the limit is not looked at again. After
/// A holds buffers and reaches the limit (32), lowering B's share to 1 (A's limit 63) lets A receive more even
/// though it has returned no buffer.
#[test]
fn a_deferred_group_resumes_when_set_share_raises_its_limit() {
    let fixture = limits(2);
    fixture.server.call(0, |t, _cx| t.keep = Some(1));
    let writer = pour_a(&fixture.clients[0], 4 << 20);
    let (mut a, mut b) = (Vec::new(), 0);
    fixture.pump(&mut a, &mut b, |f, _, _| f.stats(0).deferred > 0);
    fixture.drain(&mut a, &mut b);
    let (before, stats) = (a.len(), fixture.stats(0));
    let group_b = fixture.groups[1];
    fixture
        .server
        .call(0, move |_t, cx| cx.set_share(group_b, 1).unwrap());
    let raised = fixture.stats(0);
    assert!(raised.limit > stats.limit, "{stats:?} then {raised:?}");
    fixture.pump(&mut a, &mut b, |_, a, _| a.len() > before);
    fixture.server.call(0, |t, cx| {
        t.keep = None;
        for buf in t.held.drain(..) {
            cx.release(buf);
        }
    });
    fixture.pump(&mut a, &mut b, |_, a, _| a.len() == 4 << 20);
    writer.join().unwrap();
}

/// Defect caught: in a group at the limit, `deferred` is not counted when another socket's receive is first
/// deferred (on the io_uring path a buffer ring had only one "counted" flag). After a1 is deferred and the count
/// becomes 1, arming a receive on a2 in the same group and sending data makes it 2.
#[test]
fn a_second_socket_deferred_at_the_limit_is_counted() {
    let server = Server::with(
        builder()
            .threads(1)
            .buffer_memory(64 * 16 * 1024)
            .listen("127.0.0.1:0".parse().unwrap()),
    );
    let (client_a1, a1) = server.accept();
    let (mut client_a2, a2) = server.accept();
    let (_client_b, b) = server.accept();
    let ga = server.call(0, move |t, cx| {
        let ga = cx.create_group(DEFAULT_SHARE).unwrap();
        let gb = cx.create_group(DEFAULT_SHARE).unwrap();
        cx.set_group(a1, ga).unwrap();
        cx.set_group(a2, ga).unwrap();
        cx.set_group(b, gb).unwrap();
        t.keep = Some(1);
        cx.recv(a1, 1);
        cx.recv(b, 2);
        ga
    });
    let _writer = pour_a(&client_a1, 4 << 20);
    let stats = |server: &Server| server.call(0, move |_t, cx| cx.buffer_stats(ga).unwrap());
    let deadline = Instant::now() + TIMEOUT;
    while stats(&server).deferred == 0 {
        assert!(Instant::now() < deadline, "A never reached its limit");
        let _ = server.quiet(Duration::from_millis(10));
    }
    while server.quiet(Duration::from_millis(200)).is_some() {}
    let first = stats(&server);
    server.call(0, move |_t, cx| cx.recv(a2, 3));
    client_a2.write_all(b"second").unwrap();
    while server.quiet(Duration::from_millis(500)).is_some() {}
    let second = stats(&server);
    assert_eq!(
        second.deferred,
        first.deferred + 1,
        "a2's first deferral was not counted: {first:?} then {second:?}"
    );
}
