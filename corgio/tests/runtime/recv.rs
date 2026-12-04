//! 받기: 버퍼가 모자라 끝난 받기는 다시 걸면 새 데이터 없이도 받고, 상대가 보내기를 끝내면 데이터 뒤에 꼭
//! EOF가 오며, 리셋은 오류로 끝난다. 한 번 받기와 받기 취소.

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

    // 버퍼를 모두 쥔 채 받기를 걸면 버퍼 부족으로 끝난다.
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

    // 버퍼를 돌려준 뒤 다시 걸면, 그사이 새로 온 것이 없어도 남은 데이터를 받는다.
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
    // 닫을 때 FIN 대신 RST를 보낸다.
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

    // 걸린 받기가 없으면 취소 요청이 NotFound로 끝난다.
    server.post(0, move |_t, cx| cx.cancel_recv(sock, 2));
    let error = expect_done(server.next(), 2).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotFound);

    // 걸린 받기는 취소로 끝나고, 그 뒤에 취소 요청이 끝난다.
    server.post(0, move |_t, cx| {
        cx.recv(sock, 3);
        cx.cancel_recv(sock, 4);
    });
    match server.next() {
        Seen::Recv(3, Err(error), false) => assert!(is_canceled(&error), "{error}"),
        other => panic!("{other:?}"),
    }
    expect_done(server.next(), 4).unwrap();

    // 취소한 뒤에 다시 걸면 그사이 온 데이터를 받는다.
    client.write_all(b"b").unwrap();
    server.post(0, move |_t, cx| cx.recv(sock, 5));
    match server.next() {
        Seen::Recv(5, Ok(Some(bytes)), true) => assert_eq!(bytes, b"b"),
        other => panic!("{other:?}"),
    }
}

/// 검수 P3. 잡는 결함: `cancel_recv` 직후 같은 소켓에 다시 건 받기가 「a receive is already pending」으로
/// 패닉하거나(io_uring 길), 취소 전에 받은 바이트나 그 뒤의 바이트를 잃거나 차례가 바뀐다. 데이터가 흐르는 동안
/// 취소와 다시 걸기를 여러 번 되풀이해, 받기가 커널에 걸려 있는 때와 걸려 있지 않은 때를 모두 지나게 한다.
#[test]
fn a_receive_rearmed_right_after_cancel_recv_keeps_every_byte() {
    const LEN: usize = 8 << 20;
    const CYCLES: u64 = 50;
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    // 데이터가 오기 전에 한 번: 받기를 걸고 그 바퀴가 지나(io_uring 길은 받기가 커널에 걸린다) 취소하고 곧바로
    // 다시 건다. 받을 데이터가 없으므로 옛 받기는 `ECANCELED`로만 끝난다.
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
    // 지금 받기의 토큰, 취소해 끝나기를 기다리는 옛 받기의 토큰, 아직 오지 않은 취소 요청의 토큰.
    let (mut current, mut old, mut cancel) = (3u64, None::<u64>, None::<u64>);
    let mut cycles = 0;
    while got.len() < LEN {
        match server.next() {
            // 옛 받기의 남은 데이터(io_uring 길에서 취소가 닿기 전에 받은 것)는 다시 건 받기보다 먼저 온다.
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
    // io_uring 길은 취소가 닿기 전에 받은 버퍼가 한꺼번에 오므로 되풀이 수가 적을 수 있다. 몇 번은 지나야 한다.
    assert!(cycles >= 2, "{cycles} cycles");
    assert!(got == data, "the bytes differ");
    drop(writer.join().unwrap());
}

/// 검수 P3-6. 잡는 결함: 취소한 받기가 취소가 닿기 전에 받은 데이터를 버리거나, 다시 건 받기의 데이터가 그보다
/// 먼저 온다. 받은 데이터 완료 **안에서** 여덟 번째마다 취소하고 곧바로 다시 건다. 그래서 커널에 걸린 옛 받기의
/// 데이터 완료가 취소 뒤에 남는다(메시지로 취소하면 루프가 완료를 먼저 다 거둬 남는 것이 없다).
#[test]
fn a_receive_canceled_inside_its_own_completion_keeps_every_byte() {
    const LEN: usize = 16 << 20;
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    // 토큰: 받기는 1, 3, 5…, 그 받기를 끝내는 취소의 `Done`은 받기 토큰 + 1이다.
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
    // 테스트 쪽에서 런타임의 차례를 그대로 따라간다.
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

/// 검수 P2-4. 잡는 결함: 취소와 같은 때 온 상대의 리셋을 버리고 옛 받기를 「취소됨」으로 끝내, 다시 건 받기가
/// 리셋 대신 EOF를 본다(소켓 오류는 한 번 읽으면 지워진다). X의 데이터와 Y의 리셋이 같은 바퀴에 오게 하고, X의
/// 데이터 완료 안에서 Y를 취소하고 다시 건다. Y는 따로 그룹에 둔다. io_uring 길에서 X와 같은 묶음을 쓰면 X가 묶음의
/// 버퍼를 다 써 Y의 받기가 리셋을 읽기 전에 `ENOBUFS`로 끝난다.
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
    // 런타임 스레드를 잠시 붙잡아 두는 동안 X에 한 바이트를 쓰고 Y를 리셋한다.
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
    // io_uring 길은 취소가 받기를 끝냈고, poll 길은 리셋이 먼저 받기를 끝내 취소할 받기가 없다.
    let done = done.unwrap();
    if server.runtime.io() == corgio::Io::Uring {
        done.unwrap();
    } else {
        assert_eq!(done.unwrap_err().kind(), ErrorKind::NotFound);
    }
    drop(client_x);
}

/// 잡는 결함: 받은 버퍼를 핸들러가 모두 쥐어 공용 풀이 바닥났는데, 그룹 한도(흐름 있는 그룹이 하나면 버퍼 수)에
/// 걸린 것으로 보아 받기를 조용히 미뤄 핸들러가 영원히 기다린다. 공용 풀 바닥은 한도보다 먼저 `ENOBUFS`다.
#[test]
fn receiving_until_the_pool_is_empty_ends_with_enobufs() {
    // 버퍼 64개(1 MiB)로 띄워 빨리 바닥나게 한다.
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

// 그룹 한도 테스트의 판: 스레드 하나에 버퍼 64개(1 MiB), 같은 몫의 그룹 `n`개, 그룹마다 연결 하나에 받기(토큰은
// 1부터, A = 1, B = 2). 그룹 둘이면 그룹마다 한도는 버퍼 32개다.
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

    // 핸들러가 본 받기를 비우며 `done`이 참이 될 때까지 기다린다. A가 받은 바이트는 `a`에 붙이고, B가 받은 완료
    // 수를 `b`에 더한다.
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

    // 핸들러가 본 받기를 잠잠해질 때까지 비운다.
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

// A의 상대가 무늬 `len`바이트를 쓰는 스레드. 연결은 열어 둔다.
fn pour_a(client: &TcpStream, len: usize) -> thread::JoinHandle<()> {
    let mut client = client.try_clone().unwrap();
    thread::spawn(move || {
        let data: Vec<u8> = (0..len).map(|at| (at % 251) as u8).collect();
        client.write_all(&data).unwrap();
    })
}

// 상대가 `stop`이 켜질 때까지(또는 연결이 끊길 때까지) 쉬지 않고 쓰는 스레드. 쓸 데이터를 다 만든 뒤 `start`에서
// 다른 쓰는 스레드와 함께 쓰기 시작한다. 연결은 열어 둔다.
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

/// B-1. 잡는 결함: 그룹 한도가 없거나, 한도에 걸린 받기가 끝나거나, 버퍼를 돌려준 뒤 다시 읽지 않는다. A는 받은
/// 버퍼를 쥐어 한도에 걸린다. 그동안 B는 계속 받는다. A가 쥔 것을 돌려주면 새 데이터 없이 이어 받고, A의 바이트는
/// 빠짐없이 차례대로다.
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
    // B는 한도 아래에서 계속 받는다.
    let mut client_b = fixture.clients[1].try_clone().unwrap();
    for at in 0..20 {
        client_b.write_all(b"b").unwrap();
        fixture.pump(&mut a, &mut b, |_, _, b| b > at);
    }
    let stats = fixture.stats(0);
    assert!(stats.held <= stats.limit, "{stats:?}");
    // A가 쥔 것을 돌려주면 이어 받는다.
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

/// B-4. 잡는 결함: 한도에 걸린 받기를 `deferred`로 세지 않는다, 버퍼를 돌려줘도 이어 받지 않는다. 두 그룹이 한도
/// 아래에서 쉬지 않고 받는 동안은 0이고, A가 버퍼를 쥐어 한도에 걸리면 오르고, 쥔 버퍼를 돌려주면 이어 받는다.
/// 두 상대는 함께 쓰기 시작해 멈추라고 할 때까지 쓴다(한쪽이 먼저 다 보내 A에 올 데이터가 없어지지 않게).
/// 몫을 나누느라 다음 바퀴로 밀린 것을 세지 않는지는 이 테스트가 아니라
/// `a_light_group_beside_a_heavy_one_keeps_receiving`이 잡는다(이 시나리오는 바퀴 예산에 닿지 않는다).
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

/// 잡는 결함: 받기가 있는 그룹들의 몫 합이 줄어 한도가 올라가도, 한도에 걸린 그룹을 그 그룹의 버퍼가 돌아올
/// 때만 다시 봐서 계속 멈춘다. 그룹 셋(한도 21개)에서 A는 버퍼를 쥐어 한도에 걸리고, B의 받기를 끝내면(한도
/// 32개) A는 버퍼를 하나도 돌려주지 않았는데도 더 받는다. 셋째 그룹은 받기만 걸어 두어, 한도가 올라간 뒤에도
/// A가 공용 풀을 다 쓰지 않게 한다.
#[test]
fn a_deferred_group_resumes_when_its_limit_rises() {
    let fixture = limits(3);
    fixture.server.call(0, |t, _cx| t.keep = Some(1));
    let writer = pour_a(&fixture.clients[0], 4 << 20);
    let (mut a, mut b) = (Vec::new(), 0);
    fixture.pump(&mut a, &mut b, |f, _, _| f.stats(0).deferred > 0);
    // 한도에 걸린 뒤 이미 받은 것을 다 비운다.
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

/// 잡는 결함: 버퍼의 주인을 그룹 자리 번호로만 적어, 그룹을 없애고 같은 자리에 새 그룹을 만든 뒤 옛 그룹의
/// 버퍼가 돌아오면 새 그룹의 쥔 수가 준다.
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
        // 옛 그룹이 받은 버퍼(먼저 쥔 것)를 돌려준다.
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

/// 잡는 결함: io_uring 몫 모드에서 바퀴 예산 때문에 버퍼를 못 받은 묶음을 「한도에 이름」으로 보아 받기를 미루고
/// 다시 보지 않는다. 버퍼 64개에서 몫 1인 그룹 A(한도 1)가 몫 100인 그룹 B 옆에서 쉬지 않고 받는다. 마지막 1초에도
/// A가 받고, 예산 때문에 밀린 것은 `deferred`로 세지 않는다.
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
    // 0.5초마다 (A, B)가 받은 바이트.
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
    // 런타임이 받는 동안 멈추게 해, 쓰는 스레드가 막힌 채 남지 않게 한다.
    stop.store(true, Relaxed);
    for writer in writers {
        writer.join().unwrap();
    }
}

/// 잡는 결함: io_uring 몫 모드에서 그룹 한도 아래인데 공용 풀이 바닥나 버퍼를 못 받은 받기를 「한도에 이름」으로
/// 보아 `ENOBUFS` 없이 조용히 미룬다. 같은 몫 두 그룹(한도 32)에서 버퍼를 따로 쥐어 공용 풀을 22개로 줄이고 A가
/// 받은 버퍼를 쥐면, A의 받기는 한도 아래에서 `ENOBUFS`로 끝난다.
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

/// 잡는 결함: 몫을 바꿔 한도가 올라가도 한도에 걸린 그룹을 다시 보지 않는다. A가 버퍼를 쥐어 한도(32)에 걸린 뒤
/// B의 몫을 1로 내리면(A의 한도 63) A는 버퍼를 돌려주지 않았는데도 더 받는다.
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

/// 잡는 결함: 한도에 걸린 그룹에서 다른 소켓의 받기가 처음 미뤄질 때 `deferred`를 세지 않는다(io_uring 길은 묶음
/// 하나에 「셌다」 표시가 하나뿐이었다). a1이 미뤄져 1이 된 뒤, 같은 그룹의 a2에 받기를 걸고 데이터를 보내면 2다.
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
