//! 받은 바이트를 그대로 돌려보내는 태스크로 TCP를 끝에서 끝까지 본다: 왕복, 큰 전송과 차례 예산,
//! 한쪽만 닫기, 등록 전에 와 있던 데이터, 같은 방향을 기다리는 태스크가 둘일 때, 연결하기.

mod common;

use common::{connect, payload, serve, yield_now, TIMEOUT};
use corgio::{Builder, Runtime};
use corgio_async::{accept, sleep, spawn, timeout, TcpStream, Wakeup};
use std::cell::Cell;
use std::future::{poll_fn, Future};
use std::io::{self, ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::pin::{pin, Pin};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::thread;
use std::time::Duration;

const THREADS: usize = 3;
// 큰 전송이 차례를 여러 번 넘기도록 작게 잡은 차례 예산.
const TURN_BUDGET: usize = 4096;

// 연결을 수락하는 태스크들이 센 것(모든 스레드의 합).
#[derive(Default)]
struct Stats {
    // 연결 태스크가 한 번의 poll에서 소켓으로 옮긴(읽은 것과 쓴 것을 더한) 바이트 수의 최댓값.
    largest_poll: AtomicUsize,
    // 연결 태스크가 poll된 횟수.
    polls: AtomicUsize,
}

// 연결 태스크를 감싸, poll 하나에서 옮긴 바이트 수를 잰다.
struct Metered<F> {
    future: Pin<Box<F>>,
    // 그 태스크가 지금까지 옮긴 바이트 수.
    moved: Rc<Cell<usize>>,
    stats: Arc<Stats>,
}

impl<F: Future> Future for Metered<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let before = self.moved.get();
        let polled = self.future.as_mut().poll(cx);
        self.stats.polls.fetch_add(1, Relaxed);
        self.stats
            .largest_poll
            .fetch_max(self.moved.get() - before, Relaxed);
        polled
    }
}

// 받은 것을 그대로 돌려보낸다. 상대가 보내기를 끝내면, 받은 것을 모두 돌려보낸 뒤에 끝난다(연결이 닫힌다).
async fn echo(stream: TcpStream, moved: Rc<Cell<usize>>) -> io::Result<()> {
    // 차례 예산보다 큰 버퍼. 한 번에 읽고 쓰는 양은 버퍼가 아니라 예산이 묶어야 한다.
    let mut buf = vec![0; 4 * TURN_BUDGET];
    loop {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            return Ok(());
        }
        moved.set(moved.get() + n);
        let mut rest = &buf[..n];
        while !rest.is_empty() {
            let written = stream.write(rest).await?;
            moved.set(moved.get() + written);
            rest = &rest[written..];
        }
    }
}

fn start(threads: usize, event_capacity: usize) -> (Runtime<Wakeup>, SocketAddr, Arc<Stats>) {
    let stats = Arc::new(Stats::default());
    let shared = Arc::clone(&stats);
    let builder = Builder::new()
        .threads(threads)
        .turn_budget(TURN_BUDGET)
        .event_capacity(event_capacity)
        .listen("127.0.0.1:0".parse().unwrap());
    let runtime = corgio_async::start(builder, move |_| {
        let stats = Arc::clone(&shared);
        async move {
            loop {
                let (stream, _peer) = accept(0).await.unwrap();
                let moved = Rc::new(Cell::new(0));
                let echoing = Metered {
                    future: Box::pin(echo(stream, Rc::clone(&moved))),
                    moved,
                    stats: Arc::clone(&stats),
                };
                // 연결의 오류는 그 태스크의 패닉으로 드러낸다. 테스트가 실패했을 때 이유가 찍힌다.
                spawn(async {
                    if let Err(error) = echoing.await {
                        panic!("echo ended with an error: {error:?}");
                    }
                });
            }
        }
    })
    .unwrap();
    let addr = runtime.local_addrs()[0];
    (runtime, addr, stats)
}

#[test]
fn small_messages_round_trip_on_every_thread() {
    let (runtime, addr, _stats) = start(THREADS, 1024);
    // 연결은 스레드에 돌아가며 맡겨지므로 스레드 수의 두 배면 모든 스레드를 두 번씩 거친다.
    let mut clients: Vec<_> = (0..2 * THREADS).map(|_| connect(addr)).collect();
    for round in 0..3 {
        for (i, client) in clients.iter_mut().enumerate() {
            let message = format!("round {round} client {i}");
            client.write_all(message.as_bytes()).unwrap();
            let mut reply = vec![0; message.len()];
            client.read_exact(&mut reply).unwrap();
            assert_eq!(reply, message.as_bytes());
        }
    }
    drop(clients);
    common::stop(runtime);
}

#[test]
fn multi_megabyte_payload_is_intact_and_no_poll_exceeds_the_budget() {
    const LEN: usize = 8 * 1024 * 1024;
    let (runtime, addr, stats) = start(THREADS, 1024);
    let sent = payload(LEN);

    let mut reader = connect(addr);
    let mut writer = reader.try_clone().unwrap();
    let received = thread::scope(|scope| {
        // 쓰는 쪽과 읽는 쪽을 따로 돌려야 양쪽 버퍼가 차서 서로 기다리는 일이 없다. 클라이언트가 읽는
        // 것보다 빨리 쓰므로 서버의 쓰기는 자주 막힌다(부분 쓰기).
        scope.spawn(|| writer.write_all(&sent).unwrap());
        let mut received = vec![0; LEN];
        reader.read_exact(&mut received).unwrap();
        received
    });
    assert!(
        received == sent,
        "echoed payload differs from what was sent"
    );

    // 어느 poll도 예산보다 많이 옮기지 않았다. 읽은 바이트와 쓴 바이트가 모두 예산에서 깎이므로,
    // 8 MiB를 받아 돌려보내는 데는 적어도 16 MiB / 4096번의 poll이 든다.
    let largest = stats.largest_poll.load(Relaxed);
    assert!(
        (1..=TURN_BUDGET).contains(&largest),
        "a single poll moved {largest} bytes"
    );
    assert!(stats.polls.load(Relaxed) >= 2 * LEN / TURN_BUDGET);
    drop((reader, writer));
    common::stop(runtime);
}

#[test]
fn second_connection_stays_responsive_during_a_large_transfer() {
    // 스레드 하나에서, 끊이지 않는 큰 전송과 작은 왕복이 함께 돈다.
    let (runtime, addr, stats) = start(1, 1024);
    let chunk = payload(64 * 1024);
    let done = AtomicBool::new(false);
    let moved_while_pinging = AtomicUsize::new(0);

    // 소켓 하나를 두 스레드가 함께 쓴다. 복제(`try_clone`)해서 나눠 쓰지 않는다. Windows에서는 연결을 맺은
    // 직후에 복제한 소켓이 아직 맺어지지 않은 소켓으로 다뤄져, 그 소켓으로 보내기를 닫으면
    // 오류(WSAENOTCONN)가 나는 일이 있다.
    let client = connect(addr);
    let mut pinger = connect(addr);
    // 이 스레드가 어떻게 끝나든(실패한 단언도) 쓰는 스레드가 멈추게 한다.
    struct Finish<'a>(&'a AtomicBool);
    impl Drop for Finish<'_> {
        fn drop(&mut self) {
            self.0.store(true, Relaxed);
        }
    }
    let (sent, received) = thread::scope(|scope| {
        let _finish = Finish(&done);
        // 작은 왕복이 끝날 때까지 쉬지 않고 보낸다.
        let writing = scope.spawn(|| {
            let mut sent = 0;
            while !done.load(Relaxed) {
                (&client).write_all(&chunk).unwrap();
                sent += chunk.len();
            }
            client.shutdown(Shutdown::Write).unwrap();
            sent
        });
        let reading = scope.spawn(|| {
            let mut received = 0;
            let mut buf = vec![0; 64 * 1024];
            loop {
                let n = (&client).read(&mut buf).unwrap();
                if n == 0 {
                    return received;
                }
                // 돌아온 바이트는 보낸 바이트와 같은 자리의 것이어야 한다.
                for (at, byte) in buf[..n].iter().enumerate() {
                    assert_eq!(*byte, chunk[(received + at) % chunk.len()]);
                }
                received += n;
                if !done.load(Relaxed) {
                    moved_while_pinging.store(received, Relaxed);
                }
            }
        });

        // 큰 전송이 흐르기 시작한 뒤에 작은 왕복을 한다. 왕복마다 제한 시간이 걸려 있다.
        let deadline = std::time::Instant::now() + TIMEOUT;
        while moved_while_pinging.load(Relaxed) == 0 {
            assert!(
                !reading.is_finished() && !writing.is_finished(),
                "the large transfer ended before it moved anything"
            );
            assert!(
                std::time::Instant::now() < deadline,
                "the large transfer never started"
            );
            thread::sleep(Duration::from_millis(1));
        }
        let before = moved_while_pinging.load(Relaxed);
        for round in 0..200_u32 {
            let message = round.to_be_bytes();
            pinger.write_all(&message).unwrap();
            let mut reply = [0; 4];
            pinger.read_exact(&mut reply).unwrap();
            assert_eq!(reply, message);
        }
        // 왕복하는 동안에도 큰 전송은 흐르고 있었다.
        let during = moved_while_pinging.load(Relaxed) - before;
        assert!(during > 0, "the large transfer stalled during the pings");
        done.store(true, Relaxed);
        (writing.join().unwrap(), reading.join().unwrap())
    });
    assert_eq!(sent, received);

    let largest = stats.largest_poll.load(Relaxed);
    assert!(
        (1..=TURN_BUDGET).contains(&largest),
        "a single poll moved {largest} bytes"
    );
    common::stop(runtime);
}

#[test]
fn half_closed_client_still_receives_the_rest() {
    const LEN: usize = 1024 * 1024;
    let (runtime, addr, _stats) = start(THREADS, 1024);
    let sent = payload(LEN);

    // 소켓 하나를 두 스레드가 함께 쓴다. 복제(`try_clone`)해서 나눠 쓰지 않는다. Windows에서는 연결을 맺은
    // 직후에 복제한 소켓이 아직 맺어지지 않은 소켓으로 다뤄져, 그 소켓으로 보내기를 닫으면
    // 오류(WSAENOTCONN)가 나는 일이 있다.
    let client = connect(addr);
    let received = thread::scope(|scope| {
        scope.spawn(|| {
            (&client).write_all(&sent).unwrap();
            // 보내기만 끝낸다. 받는 쪽은 열려 있다.
            client.shutdown(Shutdown::Write).unwrap();
        });
        // 서버는 받은 것을 모두 돌려보낸 뒤에야 닫으므로, 끝(EOF)까지 읽으면 보낸 것 전부여야 한다.
        let mut received = Vec::new();
        (&client).read_to_end(&mut received).unwrap();
        received
    });

    assert_eq!(received.len(), sent.len());
    assert!(
        received == sent,
        "echoed payload differs from what was sent"
    );
    common::stop(runtime);
}

#[test]
fn events_beyond_the_buffer_capacity_are_not_lost() {
    // 이벤트 버퍼가 하나뿐이면 한 주기에 이벤트 하나만 받는다. 나머지는 다음 주기에 받아야 한다.
    let (runtime, addr, _stats) = start(THREADS, 1);
    let mut clients: Vec<_> = (0..4 * THREADS).map(|_| connect(addr)).collect();
    // 모든 연결에 먼저 써서 이벤트가 한꺼번에 쌓이게 한 뒤에 답을 읽는다.
    for (i, client) in clients.iter_mut().enumerate() {
        client
            .write_all(format!("client {i:02}").as_bytes())
            .unwrap();
    }
    for (i, client) in clients.iter_mut().enumerate() {
        let mut reply = [0; 9];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(reply, format!("client {i:02}").as_bytes());
    }
    drop(clients);
    common::stop(runtime);
}

// 이 스레드의 리슨 소켓에 블로킹 소켓으로 연결하고, 그 연결의 서버 쪽 끝을 수락한다. 스레드가 하나라서
// 연결은 이 스레드에 맡겨진다. 연결은 OS가 대기열에서 맺어 주므로 블로킹 connect는 곧 돌아온다.
async fn pair(addr: SocketAddr) -> (TcpStream, std::net::TcpStream) {
    let peer = connect(addr);
    let (stream, from) = accept(0).await.unwrap();
    assert_eq!(from, peer.local_addr().unwrap());
    assert_eq!(stream.peer_addr().unwrap(), from);
    (stream, peer)
}

#[test]
fn data_that_arrives_before_the_socket_is_registered_is_not_missed() {
    serve(Builder::new(), |addr| async move {
        let (stream, mut peer) = pair(addr).await;
        let mut buf = [0; 16];
        let n = {
            let mut read = pin!(stream.read(&mut buf));
            let mut first = true;
            let reading = poll_fn(|cx| {
                if !first {
                    return read.as_mut().poll(cx);
                }
                first = false;
                // 읽을 것이 아직 없다. 읽기는 `WouldBlock`을 받고, 소켓의 등록을 요청해 둔 채 기다린다.
                // 등록은 이 poll이 돌아간 뒤에야 된다.
                assert!(read.as_mut().poll(cx).is_pending());
                // 그 전에 데이터가 도착한다. 소켓이 읽을 수 있게 된 순간은 등록보다 앞선다.
                peer.write_all(b"before").unwrap();
                thread::sleep(Duration::from_millis(50));
                Poll::Pending
            });
            // 등록할 때 이미 준비돼 있던 것도 이벤트로 와야 한다. 오지 않으면 영영 기다린다.
            timeout(TIMEOUT, reading)
                .await
                .expect("readiness that preceded the registration was missed")
                .unwrap()
        };
        assert_eq!(&buf[..n], b"before");
    });
}

#[test]
fn later_waiter_replaces_the_earlier_one_on_the_same_direction() {
    serve(Builder::new(), |addr| async move {
        let (stream, mut peer) = pair(addr).await;
        let stream = Rc::new(stream);
        let read_one = |stream: Rc<TcpStream>| async move {
            let mut byte = [0];
            stream.read(&mut byte).await.map(|_| byte[0])
        };
        // 두 태스크가 같은 연결의 읽기를 차례로 기다린다.
        let mut earlier = pin!(spawn(read_one(Rc::clone(&stream))));
        yield_now().await;
        let later = spawn(read_one(Rc::clone(&stream)));
        yield_now().await;

        // 깨워지는 것은 나중에 기다린 태스크뿐이다.
        peer.write_all(b"x").unwrap();
        let got = timeout(TIMEOUT, later).await.expect("nobody was woken");
        assert_eq!(got.unwrap().unwrap(), b'x');
        let short = Duration::from_millis(100);
        assert!(timeout(short, earlier.as_mut()).await.is_err());

        // 앞의 태스크의 waker는 대체돼 버려졌으므로, 그 뒤에 온 데이터도 그 태스크를 깨우지 않는다.
        peer.write_all(b"y").unwrap();
        assert!(timeout(short, earlier.as_mut()).await.is_err());
        // 데이터는 소켓에 남아 있고, 다음에 읽는 쪽이 받는다.
        let mut byte = [0];
        assert_eq!(stream.read(&mut byte).await.unwrap(), 1);
        assert_eq!(byte[0], b'y');
        earlier.abort();
    });
}

#[test]
fn reads_and_writes_of_one_connection_run_side_by_side() {
    serve(Builder::new(), |addr| async move {
        const LEN: usize = 512 * 1024;
        let (stream, peer) = pair(addr).await;
        let stream = Rc::new(stream);
        // 상대는 받은 것을 그대로 돌려보낸다.
        let echoing = thread::spawn(move || {
            let (mut from, mut to) = (peer.try_clone().unwrap(), peer);
            io::copy(&mut from, &mut to).unwrap();
        });

        // 한 태스크가 쓰는 동안 다른 태스크가 같은 연결에서 읽는다. 쓰기만 하면 양쪽 버퍼가 차서 멈춘다.
        let sent = payload(LEN);
        let writing = spawn({
            let (stream, sent) = (Rc::clone(&stream), sent.clone());
            async move {
                stream.write_all(&sent).await.unwrap();
                stream.shutdown(Shutdown::Write).unwrap();
            }
        });
        let mut received = Vec::new();
        let mut buf = vec![0; 16 * 1024];
        loop {
            let n = timeout(TIMEOUT, stream.read(&mut buf))
                .await
                .expect("the echo stalled")
                .unwrap();
            if n == 0 {
                break;
            }
            received.extend_from_slice(&buf[..n]);
        }
        writing.await.unwrap();
        assert!(
            received == sent,
            "echoed payload differs from what was sent"
        );
        echoing.join().unwrap();
    });
}

#[test]
fn connect_reaches_a_listener_and_reports_a_refusal() {
    serve(Builder::new(), |addr| async move {
        // 이 런타임의 리슨 소켓에 연결하고, 수락한 쪽 끝과 주고받는다.
        let serving = spawn(async {
            let (stream, _peer) = accept(0).await.unwrap();
            let mut buf = [0; 4];
            let mut filled = 0;
            while filled < buf.len() {
                filled += stream.read(&mut buf[filled..]).await.unwrap();
            }
            stream.write_all(&buf).await.unwrap();
            // 보내기를 끝냈다는 것이 상대에게 0바이트로 보인다.
            stream.shutdown(Shutdown::Write).unwrap();
            assert_eq!(stream.read(&mut buf).await.unwrap(), 0);
        });
        let client = timeout(TIMEOUT, TcpStream::connect(addr))
            .await
            .expect("connect never finished")
            .unwrap();
        assert_eq!(client.peer_addr().unwrap(), addr);
        client.write_all(b"ping").await.unwrap();
        let mut reply = [0; 8];
        let mut filled = 0;
        loop {
            match client.read(&mut reply[filled..]).await.unwrap() {
                0 => break,
                n => filled += n,
            }
        }
        assert_eq!(&reply[..filled], b"ping");
        drop(client);
        serving.await.unwrap();

        // 리슨하는 곳이 없는 포트에는 맺어지지 않는다. 방금까지 리슨하다가 닫은 포트를 쓴다.
        let closed = {
            let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            probe.local_addr().unwrap()
        };
        let refused = timeout(TIMEOUT, TcpStream::connect(closed))
            .await
            .expect("connect to a closed port never finished");
        assert_eq!(refused.unwrap_err().kind(), ErrorKind::ConnectionRefused);
    });
}

#[test]
fn connections_wait_for_a_task_to_accept_them() {
    serve(Builder::new(), |addr| async move {
        // 수락하는 태스크가 없는 동안 맡겨진 연결은 쌓여 있다가, 수락한 순서대로 나온다.
        let mut peers: Vec<_> = (0..3).map(|_| connect(addr)).collect();
        for (i, peer) in peers.iter_mut().enumerate() {
            peer.write_all(&[i as u8]).unwrap();
        }
        sleep(Duration::from_millis(50)).await;
        let mut seen = Vec::new();
        for _ in 0..peers.len() {
            let (stream, _peer) = timeout(TIMEOUT, accept(0)).await.unwrap().unwrap();
            let mut byte = [0];
            assert_eq!(stream.read(&mut byte).await.unwrap(), 1);
            seen.push(byte[0]);
        }
        assert_eq!(seen, [0, 1, 2]);

        // 수락을 기다리다 그만둬도 연결을 잃지 않는다.
        assert!(timeout(Duration::from_millis(20), accept(0)).await.is_err());
        let late = connect(addr);
        let (stream, from) = timeout(TIMEOUT, accept(0)).await.unwrap().unwrap();
        assert_eq!(from, late.local_addr().unwrap());
        drop(stream);
    });
}

#[test]
fn operations_that_move_no_bytes_still_use_up_the_budget() {
    const ROUNDS: usize = 4000;
    // 예산이 8이면 태스크는 연산 여덟 번마다 차례를 넘긴다.
    serve(Builder::new().turn_budget(8), |addr| async move {
        let peer = connect(addr);
        let (stream, _peer) = accept(0).await.unwrap();
        // 상대가 보내기를 끝냈다. 이 뒤의 읽기는 기다리지 않고 0바이트로 끝난다.
        peer.shutdown(Shutdown::Write).unwrap();
        let mut byte = [0];
        assert_eq!(stream.read(&mut byte).await.unwrap(), 0);

        // 끝을 본 뒤에도 계속 읽는 태스크. 0바이트 읽기가 예산을 쓰지 않으면 이 태스크는 한 번의
        // poll에서 끝까지 돌고, 그동안 다른 태스크는 한 번도 돌지 못한다.
        let turns = Rc::new(Cell::new(0));
        let (counter, finished) = (Rc::clone(&turns), Rc::new(Cell::new(false)));
        let flag = Rc::clone(&finished);
        let reading = spawn(async move {
            for _ in 0..ROUNDS {
                assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
            }
            flag.set(true);
        });
        while !finished.get() {
            counter.set(counter.get() + 1);
            yield_now().await;
        }
        reading.await.unwrap();
        let turns = turns.get();
        assert!(turns >= ROUNDS / 8 / 2, "the other task ran {turns} times");

        // 쌓인 연결을 잇달아 수락하는 일도 예산을 쓴다.
        let peers: Vec<_> = (0..40).map(|_| connect(addr)).collect();
        sleep(Duration::from_millis(100)).await;
        let (counter, finished) = (Rc::new(Cell::new(0)), Rc::new(Cell::new(false)));
        let (turns, flag) = (Rc::clone(&counter), Rc::clone(&finished));
        let accepting = spawn(async move {
            for _ in 0..40 {
                accept(0).await.unwrap();
            }
            flag.set(true);
        });
        while !finished.get() {
            counter.set(counter.get() + 1);
            yield_now().await;
        }
        timeout(TIMEOUT, accepting).await.unwrap().unwrap();
        let turns = turns.get();
        assert!(turns >= 40 / 8, "the other task ran {turns} times");
        drop(peers);
    });
}

// 한 방향을 옮긴다: `src`에서 읽어 `dst`에 모두 쓰고, `src`가 보내기를 끝내면 그 사실을 `dst`에 전한다.
async fn forward(src: &TcpStream, dst: &TcpStream) -> io::Result<()> {
    let mut buf = vec![0; 16 * 1024];
    loop {
        let n = src.read(&mut buf).await?;
        if n == 0 {
            return dst.shutdown(Shutdown::Write);
        }
        dst.write_all(&buf[..n]).await?;
    }
}

#[test]
fn relay_task_moves_both_directions_between_two_connections_intact() {
    const LEN: usize = 2 * 1024 * 1024;
    // 0번 리슨 소켓으로 들어온 연결을 1번 리슨 소켓에 이어 붙인다. 1번은 받은 것을 돌려보낸다. 연결은
    // 스레드에 돌아가며 맡겨지므로, 이어 붙인 두 끝은 서로 다른 스레드에서 돌 수 있다.
    let any = "127.0.0.1:0".parse().unwrap();
    let builder = Builder::new()
        .threads(2)
        .turn_budget(TURN_BUDGET)
        .listen(any)
        .listen(any);
    let backend = Arc::new(std::sync::OnceLock::new());
    let known = Arc::clone(&backend);
    let runtime = corgio_async::start(builder, move |_| {
        let known = Arc::clone(&known);
        spawn(async {
            loop {
                let (stream, _peer) = accept(1).await.unwrap();
                spawn(echo(stream, Rc::default()));
            }
        });
        async move {
            loop {
                let (client, _peer) = accept(0).await.unwrap();
                let backend: SocketAddr = *known.get().expect("set before the first client");
                spawn(async move {
                    let backend = TcpStream::connect(backend).await.unwrap();
                    // 한 태스크가 두 방향을 함께 돌린다. 둘 다 끝나면 두 연결이 닫힌다.
                    let mut up = pin!(forward(&client, &backend));
                    let mut down = pin!(forward(&backend, &client));
                    let mut done = [false; 2];
                    poll_fn(|cx| {
                        for (at, direction) in [up.as_mut(), down.as_mut()].into_iter().enumerate()
                        {
                            if !done[at] {
                                done[at] = direction.poll(cx).map(Result::unwrap).is_ready();
                            }
                        }
                        match done {
                            [true, true] => Poll::Ready(()),
                            _ => Poll::Pending,
                        }
                    })
                    .await
                });
            }
        }
    })
    .unwrap();
    backend.set(runtime.local_addrs()[1]).unwrap();

    let sent = payload(LEN);
    let mut reader = connect(runtime.local_addrs()[0]);
    let writer = reader.try_clone().unwrap();
    let received = thread::scope(|scope| {
        scope.spawn(|| {
            let mut writer = writer;
            writer.write_all(&sent).unwrap();
            // 보내기를 끝냈다는 사실이 대상까지 전해지고, 대상의 끝이 다시 여기까지 전해져야 한다.
            writer.shutdown(Shutdown::Write).unwrap();
        });
        let mut received = Vec::new();
        reader.read_to_end(&mut received).unwrap();
        received
    });
    assert_eq!(received.len(), sent.len());
    assert!(
        received == sent,
        "relayed payload differs from what was sent"
    );
    common::stop(runtime);
}
