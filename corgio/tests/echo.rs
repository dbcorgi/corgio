//! 받은 바이트를 그대로 돌려보내는 핸들러로 런타임을 끝에서 끝까지 본다: 왕복, 큰 전송(부분 쓰기와
//! 차례 예산), 한쪽만 닫기.

mod common;

use corgio::mio::net::TcpStream;
use corgio::mio::Interest;
use corgio::{Builder, Context, Handler, Id, Ready, Runtime};
use std::collections::HashMap;
use std::io::{self, ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::thread;

const THREADS: usize = 3;
// 큰 전송이 차례를 여러 번 요청하도록 작게 잡은 차례 예산.
const TURN_BUDGET: usize = 4096;

enum Turn {
    // WouldBlock. 다음 이벤트를 기다린다.
    Wait,
    // 차례 예산을 다 썼다.
    Yield,
    // 상대가 보내기를 끝냈고, 받은 것은 모두 돌려보냈다.
    Done,
}

// 연결 하나. 읽어 놓고 아직 다 돌려보내지 못한 바이트는 buf[start..end]다.
struct Conn {
    stream: TcpStream,
    buf: Vec<u8>,
    start: usize,
    end: usize,
    // 읽기와 쓰기를 해 볼 만한가. `WouldBlock`을 받은 방향은 그 방향의 준비 이벤트가 올 때까지 다시 해
    // 보지 않는다(`Handler`의 "에지 트리거").
    readable: bool,
    writable: bool,
}

impl Conn {
    // 한 차례. 못 쓴 바이트를 먼저 내보내고, 버퍼가 비었을 때만 읽는다.
    fn pump(&mut self, mut budget: usize) -> io::Result<Turn> {
        loop {
            while self.start < self.end {
                if !self.writable {
                    return Ok(Turn::Wait);
                }
                match self.stream.write(&self.buf[self.start..self.end]) {
                    Ok(0) => return Err(ErrorKind::WriteZero.into()),
                    Ok(n) => self.start += n,
                    Err(e) if e.kind() == ErrorKind::WouldBlock => self.writable = false,
                    Err(e) if e.kind() == ErrorKind::Interrupted => {}
                    Err(e) => return Err(e),
                }
            }
            if budget == 0 {
                return Ok(Turn::Yield);
            }
            if !self.readable {
                return Ok(Turn::Wait);
            }
            let max = budget.min(self.buf.len());
            match self.stream.read(&mut self.buf[..max]) {
                Ok(0) => return Ok(Turn::Done),
                Ok(n) => {
                    (self.start, self.end) = (0, n);
                    budget -= n;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => self.readable = false,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
    }
}

struct Echo {
    conns: HashMap<Id, Conn>,
    // 차례 예산을 다 써서 물러난 횟수(모든 스레드의 합).
    yields: Arc<AtomicUsize>,
}

impl Echo {
    fn pump(&mut self, cx: &mut Context<'_, ()>, id: Id) {
        let Some(conn) = self.conns.get_mut(&id) else {
            return;
        };
        match conn.pump(cx.turn_budget()) {
            Ok(Turn::Wait) => {}
            Ok(Turn::Yield) => {
                self.yields.fetch_add(1, Relaxed);
                cx.request_turn(id);
            }
            Ok(Turn::Done) | Err(_) => {
                let mut conn = self.conns.remove(&id).expect("looked up above");
                cx.deregister(id, &mut conn.stream)
                    .expect("deregister a live id");
            }
        }
    }
}

impl Handler for Echo {
    type Message = ();

    fn accepted(
        &mut self,
        cx: &mut Context<'_, ()>,
        _listener: usize,
        mut stream: TcpStream,
        _peer: SocketAddr,
    ) {
        let id = cx
            .register(&mut stream, Interest::READABLE | Interest::WRITABLE)
            .expect("register");
        self.conns.insert(
            id,
            Conn {
                stream,
                buf: vec![0; TURN_BUDGET],
                start: 0,
                end: 0,
                readable: true,
                writable: true,
            },
        );
    }

    fn ready(&mut self, cx: &mut Context<'_, ()>, id: Id, ready: Ready) {
        if let Some(conn) = self.conns.get_mut(&id) {
            conn.readable |= ready.is_readable();
            conn.writable |= ready.is_writable();
        }
        self.pump(cx, id);
    }

    fn turn(&mut self, cx: &mut Context<'_, ()>, id: Id) {
        self.pump(cx, id);
    }
}

fn start(event_capacity: usize) -> (Runtime<()>, SocketAddr, Arc<AtomicUsize>) {
    let yields = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&yields);
    let runtime = Builder::new()
        .threads(THREADS)
        .turn_budget(TURN_BUDGET)
        .event_capacity(event_capacity)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| Echo {
            conns: HashMap::new(),
            yields: Arc::clone(&counter),
        })
        .unwrap();
    let addr = runtime.local_addrs()[0];
    (runtime, addr, yields)
}

// 테스트마다 같은 내용이 나오는 의사 난수 바이트(xorshift).
fn payload(len: usize) -> Vec<u8> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

#[test]
fn small_messages_round_trip_on_every_thread() {
    let (runtime, addr, _yields) = start(1024);
    // 연결은 스레드에 돌아가며 맡겨지므로 스레드 수의 두 배면 모든 스레드를 두 번씩 거친다.
    let mut clients: Vec<_> = (0..2 * THREADS).map(|_| common::connect(addr)).collect();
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
    runtime.stop();
    runtime.join().unwrap();
}

#[test]
fn multi_megabyte_payload_is_intact_in_both_directions() {
    const LEN: usize = 8 * 1024 * 1024;
    let (runtime, addr, yields) = start(1024);
    let sent = payload(LEN);

    let mut reader = common::connect(addr);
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
    // 예산이 4096바이트이므로 8 MiB를 옮기는 동안 여러 번 물러났어야 한다.
    assert!(
        yields.load(Relaxed) > 0,
        "the turn budget was never exhausted"
    );
    drop((reader, writer));
    runtime.stop();
    runtime.join().unwrap();
}

#[test]
fn half_closed_client_still_receives_the_rest() {
    const LEN: usize = 1024 * 1024;
    let (runtime, addr, _yields) = start(1024);
    let sent = payload(LEN);

    // 소켓 하나를 두 스레드가 함께 쓴다. 복제(`try_clone`)해서 나눠 쓰지 않는다. Windows에서는 연결을 맺은
    // 직후에 복제한 소켓이 아직 맺어지지 않은 소켓으로 다뤄져, 그 소켓으로 보내기를 닫으면
    // 오류(WSAENOTCONN)가 나는 일이 있다.
    let client = common::connect(addr);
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
    runtime.stop();
    runtime.join().unwrap();
}

#[test]
fn events_beyond_the_buffer_capacity_are_not_lost() {
    // 이벤트 버퍼가 하나뿐이면 한 주기에 이벤트 하나만 받는다. 나머지는 다음 주기에 받아야 한다.
    let (runtime, addr, _yields) = start(1);
    let mut clients: Vec<_> = (0..4 * THREADS).map(|_| common::connect(addr)).collect();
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
    runtime.stop();
    runtime.join().unwrap();
}
