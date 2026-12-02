//! 그룹을 만든 스레드는 준비 이벤트를 큐에 넣었다가 전한다. 그 길에서도 런타임의 약속이 지켜진다: 받은
//! 바이트가 그대로 돌아오고, 죽은 번호로는 아무것도 오지 않고, 차례와 이벤트가 모두 전해지고, 그룹이
//! 생기거나 없어지는 도중에도 이벤트를 잃지 않는다.
//!
//! 그룹을 만들지 않은 스레드의 같은 약속은 다른 테스트 파일들(`echo`, `stale_id` 등)이 본다. 몫대로 나뉘는지는
//! `shares`가 본다.

mod common;

use corgio::mio::net::{TcpStream, UdpSocket};
use corgio::mio::Interest;
use corgio::{Builder, Context, Group, Handler, Id, Ready, Runtime};
use std::io::{self, ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

// 기다림의 제한 시간. 넘기면 테스트가 멈춰 서지 않고 실패한다.
const TIMEOUT: Duration = Duration::from_secs(10);
// 스레드를 붙들어 두는 시간. 그동안 테스트가 보낸 데이터와 메시지를 스레드가 다음 poll에서 한 묶음으로 받는다.
const HOLD: Duration = Duration::from_millis(300);
// 붙들린 스레드에 데이터를 보내기 전에 기다리는 시간. 스레드가 붙들린 뒤에 보내려는 것이다.
const SETTLE: Duration = Duration::from_millis(50);

// --- 받은 바이트를 그대로 돌려보내는 핸들러 ---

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

// 리슨 소켓 0번의 연결은 기본 그룹에, 1번의 연결은 만든 그룹에 넣는다. 그룹이 있으므로 두 쪽 모두 이벤트가
// 큐에 들어갔다가 전해진다.
struct Echo {
    groups: [Group; 2],
    conns: Vec<Option<Conn>>,
    // 차례 예산을 다 써서 물러난 횟수.
    yields: Arc<AtomicUsize>,
}

impl Echo {
    fn pump(&mut self, cx: &mut Context<'_, ()>, id: Id) {
        let Some(conn) = self.conns[id.slot()].as_mut() else {
            return;
        };
        match conn.pump(cx.turn_budget()) {
            Ok(Turn::Wait) => {}
            Ok(Turn::Yield) => {
                self.yields.fetch_add(1, Relaxed);
                cx.request_turn(id);
            }
            Ok(Turn::Done) | Err(_) => {
                let mut conn = self.conns[id.slot()].take().expect("looked up above");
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
        listener: usize,
        mut stream: TcpStream,
        _peer: SocketAddr,
    ) {
        let both = Interest::READABLE | Interest::WRITABLE;
        let id = cx
            .register_in(self.groups[listener], &mut stream, both)
            .expect("register");
        if self.conns.len() <= id.slot() {
            self.conns.resize_with(id.slot() + 1, || None);
        }
        self.conns[id.slot()] = Some(Conn {
            stream,
            buf: vec![0; TURN_BUDGET],
            start: 0,
            end: 0,
            readable: true,
            writable: true,
        });
    }

    fn ready(&mut self, cx: &mut Context<'_, ()>, id: Id, ready: Ready) {
        if let Some(conn) = self.conns[id.slot()].as_mut() {
            conn.readable |= ready.is_readable();
            conn.writable |= ready.is_writable();
        }
        self.pump(cx, id);
    }

    fn turn(&mut self, cx: &mut Context<'_, ()>, id: Id) {
        self.pump(cx, id);
    }
}

// 테스트마다 같은 내용이 나오는 의사 난수 바이트(xorshift).
fn payload(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed;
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
fn multi_megabyte_payload_is_intact_on_a_thread_with_groups() {
    const LEN: usize = 4 * 1024 * 1024;
    let yields = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&yields);
    let any = "127.0.0.1:0".parse().unwrap();
    let runtime = Builder::new()
        .threads(1)
        .turn_budget(TURN_BUDGET)
        .listen(any)
        .listen(any)
        .start(move |cx| Echo {
            groups: [Group::default(), cx.create_group(300).unwrap()],
            conns: Vec::new(),
            yields: Arc::clone(&counter),
        })
        .unwrap();

    // 기본 그룹의 연결 하나와 만든 그룹의 연결 하나가 같은 스레드에서 한꺼번에 큰 전송을 한다.
    thread::scope(|scope| {
        for (listener, seed) in [(0, 0x9e37_79b9_7f4a_7c15), (1, 0x2545_f491_4f6c_dd1d)] {
            let addr = runtime.local_addrs()[listener];
            scope.spawn(move || {
                let sent = payload(LEN, seed);
                let mut reader = common::connect(addr);
                let mut writer = reader.try_clone().unwrap();
                let received = thread::scope(|scope| {
                    // 쓰는 쪽과 읽는 쪽을 따로 돌려야 양쪽 버퍼가 차서 서로 기다리는 일이 없다.
                    scope.spawn(|| writer.write_all(&sent).unwrap());
                    let mut received = vec![0; LEN];
                    reader.read_exact(&mut received).unwrap();
                    received
                });
                assert!(
                    received == sent,
                    "echoed payload differs from what was sent"
                );
            });
        }
    });
    // 예산이 4096바이트이므로 4 MiB씩을 옮기는 동안 여러 번 물러났어야 한다.
    assert!(
        yields.load(Relaxed) > 0,
        "the turn budget was never exhausted"
    );
    runtime.stop();
    runtime.join().unwrap();
}

// --- 불린 것을 적어 두는 핸들러 ---

// 스레드에서 돌릴 일. 테스트가 메시지로 보낸다.
struct Job(Box<Work>);

type Work = dyn FnOnce(&mut Probe, &mut Context<'_, Job>) + Send;

// 핸들러가 받은 호출.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Call {
    Turn(Id),
    // 번호, 읽기 이벤트인가, 쓰기 이벤트인가.
    Ready(Id, bool, bool),
}

// 호출을 적은 뒤에 부르는 것. 테스트가 정한다.
type Hook = Box<dyn FnMut(&mut Probe, &mut Context<'_, Job>, Call)>;

// 준비 이벤트와 차례를 받은 순서대로 적어 두는 핸들러. 소스는 UDP 소켓이고, 테스트가 데이터그램을 보내면
// 읽기 이벤트가 온다.
#[derive(Default)]
struct Probe {
    log: Vec<Call>,
    sockets: Vec<(Id, UdpSocket)>,
    hook: Option<Hook>,
}

impl Probe {
    // 소켓을 하나 만들어 `group`에 등록한다. 번호와, 데이터그램을 보낼 주소를 돌려준다.
    fn open(&mut self, cx: &mut Context<'_, Job>, group: Group) -> (Id, SocketAddr) {
        let mut socket = UdpSocket::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = socket.local_addr().unwrap();
        let id = cx
            .register_in(group, &mut socket, Interest::READABLE)
            .unwrap();
        self.sockets.push((id, socket));
        (id, addr)
    }

    // 등록을 해제하고 소켓을 닫는다.
    fn close(&mut self, cx: &mut Context<'_, Job>, id: Id) {
        let at = self.sockets.iter().position(|(live, _)| *live == id);
        let (_, mut socket) = self.sockets.remove(at.expect("a live id"));
        cx.deregister(id, &mut socket).unwrap();
    }

    fn record(&mut self, cx: &mut Context<'_, Job>, call: Call) {
        self.log.push(call);
        if let Some(mut hook) = self.hook.take() {
            hook(self, cx, call);
            // 호출 안에서 새로 정하지 않았으면 그대로 둔다.
            if self.hook.is_none() {
                self.hook = Some(hook);
            }
        }
    }
}

impl Handler for Probe {
    type Message = Job;

    fn ready(&mut self, cx: &mut Context<'_, Job>, id: Id, ready: Ready) {
        // 온 데이터그램은 읽어 버린다. 죽은 번호의 이벤트가 왔다면 여기에 소켓이 없고, 적힌 것을 테스트가 본다.
        if let Some((_, socket)) = self.sockets.iter().find(|(live, _)| *live == id) {
            while socket.recv(&mut [0; 8]).is_ok() {}
        }
        self.record(
            cx,
            Call::Ready(id, ready.is_readable(), ready.is_writable()),
        );
    }

    fn turn(&mut self, cx: &mut Context<'_, Job>, id: Id) {
        self.record(cx, Call::Turn(id));
    }

    fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
        (job.0)(self, cx);
    }
}

struct Fixture {
    runtime: Runtime<Job>,
    // 데이터그램을 보내는 소켓.
    sender: std::net::UdpSocket,
}

fn start() -> Fixture {
    let runtime = Builder::new()
        .threads(1)
        .start(|_cx| Probe::default())
        .unwrap();
    let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    Fixture { runtime, sender }
}

impl Fixture {
    // 스레드의 핸들러 안에서 `job`을 돌리고 그 결과를 받는다.
    fn run<T, F>(&self, job: F) -> T
    where
        T: Send + 'static,
        F: FnOnce(&mut Probe, &mut Context<'_, Job>) -> T + Send + 'static,
    {
        self.post(job).recv_timeout(TIMEOUT).unwrap()
    }

    // `job`을 보내 두기만 한다. 결과는 돌려준 통로로 온다.
    fn post<T, F>(&self, job: F) -> mpsc::Receiver<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut Probe, &mut Context<'_, Job>) -> T + Send + 'static,
    {
        let (result, results) = mpsc::channel();
        let job = Job(Box::new(move |probe, cx| {
            // 결과를 기다리지 않는 쪽(`hold`)은 받는 끝을 이미 버렸다.
            let _ = result.send(job(probe, cx));
        }));
        self.runtime.handle().send(0, job).unwrap();
        results
    }

    // 스레드를 [`HOLD`] 동안 붙들어 두고, 붙들린 뒤에 돌아온다. 이 뒤에 곧바로 보내는 데이터그램과
    // 메시지는 스레드가 풀려난 뒤의 poll에서 한 묶음으로 받는다.
    fn hold(&self) {
        drop(self.post(|_probe, _cx| thread::sleep(HOLD)));
        thread::sleep(SETTLE);
    }

    fn send_to(&self, addr: SocketAddr) {
        self.sender.send_to(&[1], addr).unwrap();
    }

    // 적힌 호출이 `count`개가 될 때까지 기다렸다가, 조금 더 기다려 그 뒤에 더 온 것까지 돌려준다.
    fn log(&self, count: usize) -> Vec<Call> {
        let deadline = Instant::now() + TIMEOUT;
        while self.run(|probe, _cx| probe.log.len()) < count {
            assert!(Instant::now() < deadline, "the calls never came");
            thread::sleep(Duration::from_millis(5));
        }
        thread::sleep(Duration::from_millis(50));
        self.run(|probe, _cx| probe.log.clone())
    }

    fn stop(self) {
        self.runtime.stop();
        self.runtime.join().unwrap();
    }
}

// 읽기 이벤트.
fn readable(id: Id) -> Call {
    Call::Ready(id, true, false)
}

#[test]
fn queued_work_of_a_deregistered_source_is_never_delivered() {
    let fixture = start();
    let (a, b) = fixture.run(|probe, cx| {
        let group = cx.create_group(100).unwrap();
        let a = probe.open(cx, group);
        let b = probe.open(cx, group);
        // 이벤트가 먼저 온 쪽이 다른 쪽에 차례까지 요청해 놓고 등록을 해제한 뒤, 그 자리에 새 소켓을 등록한다.
        // 다른 쪽의 이벤트와 차례는 이미 큐에 들어가 있지만 오면 안 된다.
        probe.hook = Some(Box::new(move |probe, cx, call| {
            let Call::Ready(first, ..) = call else {
                return;
            };
            let other = if first == a.0 { b.0 } else { a.0 };
            cx.request_turn(other);
            probe.close(cx, other);
            let (reused, _) = probe.open(cx, group);
            assert_eq!(reused.slot(), other.slot());
            assert_ne!(reused, other);
            // 이 묶음의 남은 일이 지나간 뒤를 보도록 차례를 요청해 둔다. 뒤의 호출은 적기만 한다.
            cx.request_turn(first);
            probe.hook = Some(Box::new(|_probe, _cx, _call| {}));
        }));
        (a, b)
    });

    // 두 소켓에 온 데이터를 스레드가 한 묶음으로 받게 한다.
    fixture.hold();
    fixture.send_to(a.1);
    fixture.send_to(b.1);

    let log = fixture.log(2);
    let Call::Ready(first, ..) = log[0] else {
        panic!("{log:?}");
    };
    assert!(first == a.0 || first == b.0);
    assert_eq!(log, [readable(first), Call::Turn(first)]);

    // 같은 자리를 다시 쓴 새 등록은 제 일만 받는다.
    let reused = fixture.run(move |probe, cx| {
        let reused = probe.sockets.last().unwrap().0;
        cx.request_turn(reused);
        reused
    });
    let log = fixture.log(3);
    assert_eq!(log[2..], [Call::Turn(reused)]);
    fixture.stop();
}

// 차례가 큐에 들어가 있는 소스에 이벤트가 오게 한다. 도우미 소스의 차례 안에서 대상 소스에 데이터그램을 보내고,
// 그것이 도착할 시간을 준 뒤, 대상 소스의 차례를 요청한다. 그 차례는 다음 주기에 오고, 그사이의 poll이
// 이벤트를 받는다. 대상의 차례 안에서는 도우미의 차례를 다시 요청해, 그 뒤에 무엇이 오는지 보이게 한다.
// (도우미, 대상)의 번호를 돌려준다.
fn turn_meets_readiness(fixture: &Fixture, grouped: bool) -> (Id, Id) {
    fixture.run(move |probe, cx| {
        let group = match grouped {
            true => cx.create_group(100).unwrap(),
            false => Group::default(),
        };
        let (helper, _) = probe.open(cx, group);
        let (target, addr) = probe.open(cx, group);
        let mut asked = false;
        probe.hook = Some(Box::new(move |_probe, cx, call| {
            if call == Call::Turn(helper) && !asked {
                asked = true;
                let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
                sender.send_to(&[1], addr).unwrap();
                thread::sleep(SETTLE);
                cx.request_turn(target);
            }
            if call == Call::Turn(target) {
                cx.request_turn(helper);
            }
        }));
        cx.request_turn(helper);
        (helper, target)
    })
}

#[test]
fn turn_and_readiness_of_one_source_come_together_on_a_thread_with_groups() {
    let fixture = start();
    let (helper, target) = turn_meets_readiness(&fixture, true);
    // 차례와 이벤트가 모두, 한 번씩 온다. 차례가 먼저이고 이벤트가 곧바로 뒤따른다. 차례 안에서 요청한 도우미의
    // 차례는 그 뒤다.
    assert_eq!(
        fixture.log(4),
        [
            Call::Turn(helper),
            Call::Turn(target),
            readable(target),
            Call::Turn(helper),
        ]
    );
    fixture.stop();
}

#[test]
fn turn_and_readiness_of_one_source_both_come_on_a_thread_without_groups() {
    let fixture = start();
    let (helper, target) = turn_meets_readiness(&fixture, false);
    // 그룹이 없으면 이벤트는 받은 자리에서 전해지므로 둘이 붙어 오지 않는다. 순서는 약속이 아니고, 모두 한
    // 번씩 오는 것만 본다.
    let log = fixture.log(4);
    let count = |call: Call| log.iter().filter(|logged| **logged == call).count();
    assert_eq!(log.len(), 4, "{log:?}");
    assert_eq!(log[0], Call::Turn(helper));
    assert_eq!(count(Call::Turn(target)), 1, "{log:?}");
    assert_eq!(count(readable(target)), 1, "{log:?}");
    assert_eq!(count(Call::Turn(helper)), 2, "{log:?}");
    fixture.stop();
}

#[test]
fn first_group_created_while_readiness_is_being_delivered_loses_nothing() {
    let fixture = start();
    let (a, b) = fixture.run(|probe, cx| {
        // 아직 그룹이 없다. 이벤트는 받은 자리에서 전해진다.
        let a = probe.open(cx, Group::default());
        let b = probe.open(cx, Group::default());
        probe.hook = Some(Box::new(|probe, cx, call| {
            // 첫 이벤트를 받다가 그룹을 만든다. 같은 묶음의 남은 이벤트는 이제 큐에 들어간다. 먼저 요청해 둔 차례도
            // 남아 있다.
            if let Call::Ready(first, ..) = call {
                cx.request_turn(first);
                cx.create_group(100).unwrap();
                probe.hook = Some(Box::new(|_probe, _cx, _call| {}));
            }
        }));
        (a, b)
    });

    fixture.hold();
    fixture.send_to(a.1);
    fixture.send_to(b.1);

    let log = fixture.log(3);
    let Call::Ready(first, ..) = log[0] else {
        panic!("{log:?}");
    };
    let (second, second_addr) = if first == a.0 { b } else { a };
    assert_eq!(log, [readable(first), Call::Turn(first), readable(second)]);

    // 그 뒤의 이벤트는 큐를 거쳐 전해진다.
    fixture.send_to(second_addr);
    assert_eq!(fixture.log(4)[3..], [readable(second)]);
    fixture.stop();
}

#[test]
fn last_group_removed_while_readiness_is_queued_loses_nothing() {
    let fixture = start();
    let (group, (target, addr)) = fixture.run(|probe, cx| {
        let group = cx.create_group(100).unwrap();
        (group, probe.open(cx, Group::default()))
    });

    // 스레드가 풀려나면 이벤트를 큐에 넣고, 이어서 같은 주기에 온 메시지가 마지막 그룹을 없앤다. 큐에 들어간
    // 이벤트는 그 뒤에 전해져야 한다.
    fixture.hold();
    fixture.send_to(addr);
    fixture.run(move |_probe, cx| cx.remove_group(group).unwrap());
    assert_eq!(fixture.log(1), [readable(target)]);

    // 그룹이 없어진 뒤의 이벤트는 받은 자리에서 전해진다.
    fixture.send_to(addr);
    assert_eq!(fixture.log(2), [readable(target), readable(target)]);
    fixture.stop();
}
