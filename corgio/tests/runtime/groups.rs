//! 그룹과 몫: 받기가 걸린 그룹이 둘 이상인 스레드는 한 바퀴에 받는 바이트를 그룹의 몫대로 나누고, 그룹을
//! 없애거나 소켓을 옮기는 규칙을 지키며, 나누는 방식이 바뀌어도 걸린 받기를 끊거나 바이트를 잃지 않는다.
//!
//! 몫을 나누는 규칙 자체는 입출력 없는 단위 테스트(`flows::tests`)가 보고, 끝나는 받기마다 흐름이
//! 빠지는지는 크레이트 안 테스트(`poll::run::tests`)가 본다. 여기서는 루프백 연결로 끝에서 끝까지
//! 돌려 넉넉한 범위로 본다.

use crate::common::{builder, connect, TIMEOUT};
use corgio::{Completion, Context, Handler, Sock, TimerId};
use corgio::{Group, Runtime, DEFAULT_SHARE};
use std::io::{self, ErrorKind, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

// 몫의 비율을 재는 창.
const WINDOW: Duration = Duration::from_millis(600);
// 상대가 한 번에 쓰는 바이트.
const CHUNK: usize = 64 * 1024;

struct Job(Box<Work>);

type Work = dyn for<'a> FnOnce(&mut Split, &mut Context<'a, Job>) + Send;

// 받은 연결 하나. 번호(`Conns`의 위치)가 그 연결의 받기 토큰이다.
struct Conn {
    listener: usize,
    // 받은 바이트를 모아 둘까.
    keep: bool,
    data: Vec<u8>,
    // 받은 바이트 수.
    received: u64,
}

#[derive(Debug)]
enum Seen {
    // (리슨 소켓 번호, 연결 번호, 소켓)
    Accepted(usize, u64, Sock),
    // 받기가 끝났다(`more`가 거짓). EOF면 `Ok(None)`, 버퍼를 받고 끝났으면 `Ok(Some(바이트 수))`.
    Ended(u64, io::Result<Option<usize>>),
    Done(u64, io::Result<()>),
    // 타이머가 이 시각에 울렸다.
    Fired(Instant),
}

// 리슨 소켓(0번, 1번)마다 그룹을 하나씩 두고, 받은 연결을 그 그룹에 넣는 핸들러. `arm`이 켜진 리슨 소켓의
// 연결에는 곧바로 연속 받기를 건다. 받은 버퍼는 곧바로 돌려주고 리슨 소켓별로 받은 바이트를 센다.
struct Split {
    groups: [Group; 2],
    arm: [bool; 2],
    conns: Vec<Conn>,
    bytes: Arc<[AtomicU64; 2]>,
    seen: Sender<Seen>,
}

impl Handler for Split {
    type Message = Job;

    fn accepted(&mut self, cx: &mut Context<'_, Job>, listener: usize, sock: Sock) {
        cx.set_group(sock, self.groups[listener]).unwrap();
        let token = self.conns.len() as u64;
        self.conns.push(Conn {
            listener,
            keep: false,
            data: Vec::new(),
            received: 0,
        });
        if self.arm[listener] {
            cx.recv(sock, token);
        }
        self.seen
            .send(Seen::Accepted(listener, token, sock))
            .unwrap();
    }

    fn completed(&mut self, cx: &mut Context<'_, Job>, token: u64, completion: Completion) {
        match completion {
            Completion::Recv(result, more) => {
                let conn = &mut self.conns[token as usize];
                let result = result.map(|buf| {
                    buf.map(|buf| {
                        let len = buf.len();
                        if conn.keep {
                            conn.data.extend_from_slice(&cx.bytes(&buf));
                        }
                        cx.release(buf);
                        conn.received += len as u64;
                        self.bytes[conn.listener].fetch_add(len as u64, Relaxed);
                        len
                    })
                });
                if !more {
                    self.seen.send(Seen::Ended(token, result)).unwrap();
                }
            }
            Completion::Sent(_) => unreachable!("nothing is sent"),
            Completion::Done(result) => self.seen.send(Seen::Done(token, result)).unwrap(),
        }
    }

    fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
        (job.0)(self, cx);
    }

    fn timer(&mut self, _cx: &mut Context<'_, Job>, _timer: TimerId, _data: usize) {
        self.seen.send(Seen::Fired(Instant::now())).unwrap();
    }
}

// 이 파일의 테스트는 저마다 루프백 연결로 스레드를 바쁘게 하고 받은 바이트의 비율을 잰다. 한꺼번에 돌면
// CPU가 모자라 상대가 쓰는 속도가 흔들리므로 하나씩 돌린다.
static SERIAL: Mutex<()> = Mutex::new(());

struct Fixture {
    runtime: Runtime<Job>,
    bytes: Arc<[AtomicU64; 2]>,
    seen: Receiver<Seen>,
    // 쉬지 않고 쓰는 상대들을 멈추는 표시.
    stop: Arc<AtomicBool>,
    writers: Vec<JoinHandle<()>>,
    // 아무것도 보내지 않는 상대. 테스트가 끝날 때까지 닫지 않는다.
    silent: Vec<TcpStream>,
    // 런타임이 먼저 버려진 뒤에 풀린다(필드는 적힌 순서대로 버려진다).
    _serial: MutexGuard<'static, ()>,
}

// 스레드 하나, 리슨 소켓 둘로 띄운다. `shares`가 있으면 리슨 소켓마다 그 몫으로 그룹을 만들고, 없으면
// 그룹을 만들지 않아 모든 연결이 기본 그룹에 든다.
fn start(shares: Option<[u32; 2]>, arm: [bool; 2]) -> Fixture {
    // 앞선 테스트가 잠금을 쥔 채 실패해도 뒤의 테스트는 그대로 돈다.
    let serial = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let bytes = Arc::new([AtomicU64::new(0), AtomicU64::new(0)]);
    let (seen, seen_rx) = mpsc::channel();
    let counted = Arc::clone(&bytes);
    let any = "127.0.0.1:0".parse().unwrap();
    let runtime = builder()
        .threads(1)
        .listen(any)
        .listen(any)
        .start(move |cx| Split {
            groups: match shares {
                Some(shares) => shares.map(|share| cx.create_group(share).unwrap()),
                None => [Group::default(); 2],
            },
            arm,
            conns: Vec::new(),
            bytes: Arc::clone(&counted),
            seen: seen.clone(),
        })
        .unwrap();
    Fixture {
        runtime,
        bytes,
        seen: seen_rx,
        stop: Arc::new(AtomicBool::new(false)),
        writers: Vec::new(),
        silent: Vec::new(),
        _serial: serial,
    }
}

impl Fixture {
    fn next(&self) -> Seen {
        self.seen.recv_timeout(TIMEOUT).unwrap()
    }

    // `listener`번 리슨 소켓에 연결하고 런타임이 받은 그 연결의 번호와 소켓을 받아 온다.
    fn accept(&self, listener: usize) -> (TcpStream, u64, Sock) {
        let client = connect(self.runtime.local_addrs()[listener]);
        match self.next() {
            Seen::Accepted(at, token, sock) if at == listener => (client, token, sock),
            other => panic!("expected an accepted connection, got {other:?}"),
        }
    }

    // `listener`번 리슨 소켓에 쉬지 않고 쓰는 연결을 `count`개 맺는다.
    fn pour(&mut self, listener: usize, count: usize) {
        for _ in 0..count {
            let (mut client, _, _) = self.accept(listener);
            let stop = Arc::clone(&self.stop);
            self.writers.push(thread::spawn(move || {
                let chunk = vec![7; CHUNK];
                while !stop.load(Relaxed) {
                    if client.write_all(&chunk).is_err() {
                        return;
                    }
                }
            }));
        }
    }

    fn received(&self) -> [u64; 2] {
        [self.bytes[0].load(Relaxed), self.bytes[1].load(Relaxed)]
    }

    // 받기가 시작된 뒤 창 하나 동안 리슨 소켓별로 받은 바이트.
    fn received_during(&self, window: Duration, both: bool) -> [u64; 2] {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let got = self.received();
            if got[0] > 0 && (!both || got[1] > 0) {
                break;
            }
            assert!(Instant::now() < deadline, "nothing was received");
            thread::sleep(Duration::from_millis(5));
        }
        // 처음 몇 바퀴(연결이 다 받기 시작하기 전)는 빼고 잰다.
        thread::sleep(Duration::from_millis(100));
        let before = self.received();
        thread::sleep(window);
        let after = self.received();
        [after[0] - before[0], after[1] - before[1]]
    }

    fn call<R: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Split, &mut Context<'_, Job>) -> R + Send + 'static,
    ) -> R {
        let (reply, answer) = mpsc::channel();
        let job = Job(Box::new(move |split, cx| reply.send(f(split, cx)).unwrap()));
        assert!(self.runtime.handle().send(0, job).is_ok());
        answer.recv_timeout(TIMEOUT).unwrap()
    }

    fn stop(self) {
        self.stop.store(true, Relaxed);
        self.runtime.stop();
        self.runtime.join().unwrap();
        for writer in self.writers {
            writer.join().unwrap();
        }
    }
}

fn ratio([a, b]: [u64; 2]) -> f64 {
    assert!(a > 0, "group A received nothing");
    b as f64 / a as f64
}

// 이 테스트가 잡는 결함: 몫이 받은 바이트를 나누는 데 쓰이지 않음.
//
// 소켓 하나는 한 바퀴에 한 번(기본 `read_size` 64 KiB)만 읽히므로, 몫은 읽을 소켓이 한 바퀴의 바이트(`R`, 한 번
// 읽기 8개)를 넘을 때 나뉜다. 그래서 그룹마다 연결을 8개 둔다.
#[test]
fn shares_one_to_three_divide_the_bytes_one_to_three() {
    let mut fixture = start(Some([100, 300]), [true; 2]);
    fixture.pour(0, 8);
    fixture.pour(1, 8);
    let got = fixture.received_during(WINDOW, true);
    fixture.stop();
    let shared = ratio(got);

    let mut fixture = start(Some([100, 100]), [true; 2]);
    fixture.pour(0, 8);
    fixture.pour(1, 8);
    let got = fixture.received_during(WINDOW, true);
    fixture.stop();
    let even = ratio(got);

    assert!((2.0..4.5).contains(&shared), "1:3 gave B/A = {shared:.2}");
    assert!((0.6..1.6).contains(&even), "1:1 gave B/A = {even:.2}");
}

// 이 테스트가 잡는 결함: 몫을 나누지 않음, 그룹이 아니라 소켓을 돌아가며 읽음.
//
// B의 연결 수는 한 바퀴에 제 몫(`R`의 절반, 한 번 읽기 4개)을 채울 만큼이다. 연결이 그보다 적은 그룹은 소켓마다
// 바퀴에 한 번 읽기만 받는다.
#[test]
fn equal_shares_divide_the_bytes_by_group_not_by_connection() {
    let mut fixture = start(Some([DEFAULT_SHARE; 2]), [true; 2]);
    fixture.pour(0, 16);
    fixture.pour(1, 4);
    let got = fixture.received_during(WINDOW, true);
    fixture.stop();
    let grouped = ratio(got);

    let mut fixture = start(None, [true; 2]);
    fixture.pour(0, 16);
    fixture.pour(1, 4);
    let got = fixture.received_during(WINDOW, true);
    fixture.stop();
    let ungrouped = ratio(got);

    assert!(
        (0.5..2.0).contains(&grouped),
        "groups gave B/A = {grouped:.2}"
    );
    // 그룹이 없으면 연결마다 한 번 읽기씩이라 연결 수의 비율(4 / 16)에 가깝다.
    assert!(
        (0.15..0.35).contains(&ungrouped),
        "no groups gave B/A = {ungrouped:.2}"
    );
}

// 이 테스트가 잡는 결함: 쉬는 그룹의 몫만큼 한 바퀴의 바이트를 비워 둠.
//
// A의 연결은 한 바퀴의 바이트를 채울 만큼(8개) 둔다. 몫은 같다. 쉬는 B의 몫만큼 비워 두면 A는 절반을 받는다.
// 한 런타임 안에서 B의 받기를 걸었다(몫을 나눔) 끊었다(나누지 않음) 하며 이웃한 창을 번갈아 재고, 이웃한 한
// 쌍마다 비율(나눌 때 / 나누지 않을 때)을 낸 뒤 그 중앙값을 본다. 쌍의 순서는 ABBA로 번갈아(나눔,
// 나누지 않음, 나누지 않음, 나눔, …) 다른 프로세스의 부하가 시간에 따라 바뀌는 추세가 한쪽에 쏠리지 않게 한다.
#[test]
fn a_group_alone_with_data_receives_as_much_as_without_the_other_group() {
    // 이웃한 창의 쌍 수. ABBA가 같은 수만큼 들게 짝수다.
    const PAIRS: usize = 6;
    // B의 받기를 끊는 요청의 토큰.
    const CANCEL: u64 = 1 << 20;
    let mut fixture = start(Some([DEFAULT_SHARE; 2]), [true; 2]);
    fixture.pour(0, 8);
    // B의 상대는 아무것도 보내지 않는다. 받기가 걸려 있으면 두 그룹이 몫을 나눈다.
    let (client, token, sock) = fixture.accept(1);
    fixture.silent.push(client);
    // 받기가 시작될 때까지 기다린다(첫 창이 시작 바퀴를 재지 않게).
    fixture.received_during(Duration::ZERO, false);
    let measure = |fixture: &Fixture| {
        let before = fixture.received()[0];
        thread::sleep(WINDOW);
        fixture.received()[0] - before
    };
    // B의 받기를 끊는다(흐름 있는 그룹이 A 하나라 나누지 않는다).
    let cancel = |fixture: &mut Fixture| {
        fixture.call(move |_split, cx| cx.cancel_recv(sock, CANCEL));
        for _ in 0..2 {
            match fixture.next() {
                Seen::Ended(at, Err(_)) if at == token => {}
                Seen::Done(CANCEL, Ok(())) => {}
                other => panic!("{other:?}"),
            }
        }
    };
    // (나눌 때, 나누지 않을 때)의 쌍. 짝수 번째 쌍은 B의 받기가 걸린 채 시작하고, 홀수 번째는 끊긴 채 시작한다.
    let mut pairs = Vec::new();
    for pair in 0..PAIRS {
        if pair % 2 == 0 {
            let alone = measure(&fixture);
            cancel(&mut fixture);
            pairs.push((alone, measure(&fixture)));
        } else {
            let only = measure(&fixture);
            fixture.call(move |_split, cx| cx.recv(sock, token));
            pairs.push((measure(&fixture), only));
        }
    }
    fixture.stop();
    let mut parts: Vec<f64> = pairs
        .iter()
        .map(|&(alone, only)| alone as f64 / only as f64)
        .collect();
    parts.sort_unstable_by(f64::total_cmp);
    let part = (parts[PAIRS / 2 - 1] + parts[PAIRS / 2]) / 2.0;
    assert!(
        part >= 0.7,
        "with an idle group A got {part:.2} of its bytes (pairs (alone, only) {pairs:?}, parts {parts:.2?})"
    );
}

fn kind<T>(result: io::Result<T>) -> Option<ErrorKind> {
    result.err().map(|error| error.kind())
}

// 이 테스트가 잡는 결함: 소켓이 남은 그룹을 없애 그 그룹 큐가 버려짐, 받기가 걸린 소켓을 옮겨 흐름 수가
// 어긋남.
#[test]
fn groups_are_removed_only_when_empty_and_sockets_move_only_without_a_receive() {
    let fixture = start(Some([DEFAULT_SHARE; 2]), [true, false]);
    let (mut client, token, sock) = fixture.accept(0);

    // 기본 그룹은 없앨 수 없다.
    let refused = fixture.call(|_split, cx| kind(cx.remove_group(Group::default())));
    assert_eq!(refused, Some(ErrorKind::InvalidInput));

    // 소켓이 든 그룹은 없앨 수 없고, 그 소켓은 계속 받는다.
    let refused = fixture.call(|split, cx| kind(cx.remove_group(split.groups[0])));
    assert_eq!(refused, Some(ErrorKind::ResourceBusy));
    client.write_all(b"still").unwrap();
    let deadline = Instant::now() + TIMEOUT;
    while fixture.received()[0] < 5 {
        assert!(Instant::now() < deadline, "the socket stopped receiving");
        thread::sleep(Duration::from_millis(5));
    }

    // 받기가 걸린 소켓은 옮길 수 없고, 받기는 계속된다.
    let refused = fixture.call(move |split, cx| kind(cx.set_group(sock, split.groups[1])));
    assert_eq!(refused, Some(ErrorKind::ResourceBusy));
    client.write_all(b"more").unwrap();
    let deadline = Instant::now() + TIMEOUT;
    while fixture.received()[0] < 9 {
        assert!(
            Instant::now() < deadline,
            "the receive ended after set_group"
        );
        thread::sleep(Duration::from_millis(5));
    }

    // 닫은 뒤에는 없앨 수 있다. 걸린 받기는 취소로 끝난다.
    fixture.call(move |_split, cx| cx.close(sock, 100));
    match fixture.next() {
        Seen::Ended(t, Err(_)) if t == token => {}
        other => panic!("{other:?}"),
    }
    match fixture.next() {
        Seen::Done(100, Ok(())) => {}
        other => panic!("{other:?}"),
    }
    let removed = fixture.call(|split, cx| cx.remove_group(split.groups[0]).is_ok());
    assert!(removed);

    // 없앤 번호로는 몫을 바꾸거나 소켓을 넣지 못한다.
    let (_other, _, other) = fixture.accept(1);
    let dead = fixture.call(move |split, cx| {
        let group = split.groups[0];
        (
            kind(cx.set_share(group, DEFAULT_SHARE)),
            kind(cx.set_group(other, group)),
            kind(cx.remove_group(group)),
        )
    });
    assert_eq!(
        dead,
        (
            Some(ErrorKind::NotFound),
            Some(ErrorKind::NotFound),
            Some(ErrorKind::NotFound)
        )
    );
    fixture.stop();
}

// 이 테스트가 잡는 결함: 나누는 방식이 바뀔 때 걸린 연속 받기를 끝냄, 그룹 큐의 소켓을 잃음, 같은 바퀴에
// 한 소켓을 두 번 읽어 바이트 순서가 바뀜.
#[test]
fn switching_the_way_of_reading_keeps_the_receive_and_every_byte() {
    const LEN: usize = 1024 * 1024;
    let mut fixture = start(Some([DEFAULT_SHARE; 2]), [true, false]);
    let (client, token, _sock) = fixture.accept(0);
    fixture.call(move |split, _cx| split.conns[token as usize].keep = true);
    let (_quiet, quiet_token, quiet) = fixture.accept(1);
    // A 그룹에 쉬지 않고 쓰는 연결을 더 둔다. 나누는 동안 한 바퀴에 다 읽지 못해 그룹 큐에 남는 소켓이 생기고,
    // 나누지 않게 될 때 그 소켓들을 읽을 줄로 되돌려야 한다.
    fixture.pour(0, 16);

    let payload: Vec<u8> = (0..LEN).map(|i| (i % 251) as u8).collect();
    let expected = payload.clone();
    let writer = thread::spawn(move || {
        let mut client = client;
        // 조금씩 나눠 써서, 쓰는 동안 B의 받기가 여러 번 걸리고 풀리게 한다.
        for chunk in payload.chunks(LEN / 64) {
            client.write_all(chunk).unwrap();
            thread::sleep(Duration::from_millis(2));
        }
        client.shutdown(Shutdown::Write).unwrap();
    });

    // B에 받기를 걸고(나눈다) 취소하기(나누지 않는다)를 열 번 한다.
    for round in 0..10u64 {
        fixture.call(move |_split, cx| cx.recv(quiet, quiet_token));
        thread::sleep(Duration::from_millis(5));
        fixture.call(move |_split, cx| cx.cancel_recv(quiet, 1000 + round));
        thread::sleep(Duration::from_millis(5));
    }
    writer.join().unwrap();

    // A의 받기는 EOF 하나로만 끝나고, B의 받기는 취소로만 끝난다.
    let mut a_ended = Vec::new();
    let mut b_canceled = 0;
    let mut cancels = 0;
    while a_ended.is_empty() || b_canceled < 10 || cancels < 10 {
        match fixture.next() {
            Seen::Ended(t, result) if t == token => a_ended.push(result),
            Seen::Ended(t, Err(_)) if t == quiet_token => b_canceled += 1,
            Seen::Done(t, Ok(())) if (1000..1010).contains(&t) => cancels += 1,
            other => panic!("{other:?}"),
        }
    }
    assert!(
        matches!(a_ended.as_slice(), [Ok(None)]),
        "A's receive ended with {a_ended:?}"
    );
    let data =
        fixture.call(move |split, _cx| std::mem::take(&mut split.conns[token as usize].data));
    assert!(
        data.len() == LEN && data == expected,
        "A got {} bytes that differ",
        data.len()
    );

    // 나누지 않게 된 뒤에도 A의 쉬지 않고 쓰는 연결은 모두 계속 받는다. 그룹 큐에 남아 있던 소켓을 잃으면
    // 그 소켓은 다시 읽히지 않는다.
    let counts = |split: &mut Split, _cx: &mut Context<'_, Job>| -> Vec<u64> {
        split.conns.iter().map(|conn| conn.received).collect()
    };
    let before = fixture.call(counts);
    thread::sleep(Duration::from_millis(200));
    let after = fixture.call(counts);
    // 0번은 다 보낸 연결, 1번은 B다.
    let stuck: Vec<usize> = (2..after.len())
        .filter(|&at| after[at] == before[at])
        .collect();
    assert!(stuck.is_empty(), "connections {stuck:?} stopped receiving");
    fixture.stop();
}

// 아래 셋은 옛 준비 방식 테스트(`tests/shares.rs`)에서 옮겼다. 거기서는 핸들러 호출 시간을 나눴고, 여기서는 받은
// 바이트를 나눈다. 같은 곳에서 옮긴 `changed_share_changes_the_division`은 상한에 이른 바퀴만 세야 해서 크레이트
// 안 테스트(`poll::run::group_tests`)에 있다.

// B 그룹이 받은 바이트가 전체에서 차지한 비율.
fn fraction_of_b([a, b]: [u64; 2]) -> f64 {
    assert!(a + b > 0, "nothing was received");
    b as f64 / (a + b) as f64
}

// 가운데 값. 가끔 끼는 긴 지연(스레드가 CPU를 빼앗긴 경우)에 흔들리지 않는다.
fn median(mut delays: Vec<Duration>) -> Duration {
    delays.sort();
    delays[delays.len() / 2]
}

// 몫이 같은 두 그룹에 쉬지 않고 쓰는 연결을 한 바퀴의 바이트(`R`, 한 번 읽기 8개)를 채울 만큼보다 많이(그룹마다
// 16개) 두어, 스레드가 쉬지 않고 몫을 나누며 받게 한다.
fn saturated() -> Fixture {
    let mut fixture = start(Some([DEFAULT_SHARE; 2]), [true; 2]);
    fixture.pour(0, 16);
    fixture.pour(1, 16);
    fixture.received_during(Duration::from_millis(50), true);
    fixture
}

// 이 테스트가 잡는 결함: 몫을 나누는 동안 타이머와 메시지가 받기 뒤로 밀림.
#[test]
fn timer_and_message_are_not_held_up_by_saturated_groups() {
    const LATE: Duration = Duration::from_millis(60);
    let fixture = saturated();

    let mut message_delays = Vec::new();
    let mut timer_delays = Vec::new();
    for _ in 0..9 {
        let sent = Instant::now();
        let handled = fixture.call(|_split, _cx| Instant::now());
        message_delays.push(handled - sent);

        let deadline = fixture.call(|_split, cx| {
            let deadline = Instant::now() + Duration::from_millis(10);
            cx.set_timer(deadline, 0);
            deadline
        });
        let fired = match fixture.next() {
            Seen::Fired(at) => at,
            other => panic!("expected the timer, got {other:?}"),
        };
        assert!(fired >= deadline, "fired {:?} early", deadline - fired);
        timer_delays.push(fired - deadline);
    }
    let (message, timer) = (median(message_delays), median(timer_delays));
    assert!(message < LATE, "messages took {message:?}");
    assert!(timer < LATE, "timers fired {timer:?} late");

    // 그동안 두 그룹은 계속 받았다.
    let single = fraction_of_b(fixture.received_during(Duration::from_millis(300), true));
    assert!((0.3..0.7).contains(&single), "got {single}");
    fixture.stop();
}

// 이 테스트가 잡는 결함: 몫을 나누는 동안 멈춤 표시를 늦게 봄.
#[test]
fn stop_is_not_held_up_by_saturated_groups() {
    const LATE: Duration = Duration::from_millis(150);
    for _ in 0..3 {
        // 받는 쪽과 잠금은 이 바퀴가 끝날 때까지 쥔다.
        let Fixture {
            runtime,
            stop,
            writers,
            bytes: _bytes,
            seen: _seen,
            silent: _silent,
            _serial,
        } = saturated();
        let asked = Instant::now();
        runtime.stop();
        runtime.join().unwrap();
        let took = asked.elapsed();
        stop.store(true, Relaxed);
        for writer in writers {
            writer.join().unwrap();
        }
        assert!(took < LATE, "stopping took {took:?}");
    }
}

// 이 테스트가 잡는 결함: 몫을 나누는 동안 새 연결을 늦게 받음.
#[test]
fn new_connections_are_accepted_while_groups_are_saturated() {
    const LATE: Duration = Duration::from_millis(60);
    let mut fixture = saturated();

    let mut delays = Vec::new();
    for _ in 0..9 {
        let asked = Instant::now();
        // 보내는 것이 없으므로 이 연결은 받은 뒤에 일하지 않는다.
        let (client, _, _) = fixture.accept(0);
        delays.push(asked.elapsed());
        fixture.silent.push(client);
    }
    let delay = median(delays);
    assert!(delay < LATE, "accepting took {delay:?}");

    // 그동안 두 그룹은 계속 받았다.
    let single = fraction_of_b(fixture.received_during(Duration::from_millis(300), true));
    assert!((0.3..0.7).contains(&single), "got {single}");
    fixture.stop();
}
