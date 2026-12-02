//! 그룹과 몫: 일이 끊이지 않는 그룹들이 스레드의 시간을 몫대로 나눠 쓰고, 그동안에도 타이머와 메시지가
//! 제때 전해진다.
//!
//! 고르는 규칙 자체(비례, 쉬던 그룹, 몫 바꾸기, 그룹 없애기)는 시계 없이 값을 넣어 보는 단위 테스트
//! (`shares::tests`, `sources::tests`)가 본다. 여기서는 런타임을 끝에서 끝까지 돌려, 실제 소켓의 준비
//! 이벤트와 요청된 차례가 그 규칙대로 전해지는지를 넉넉한 범위로 본다.

mod common;

use corgio::mio::net::{TcpStream, UdpSocket};
use corgio::mio::Interest;
use corgio::{
    Builder, Context, Group, Handler, Id, Ready, Runtime, TimerId, DEFAULT_SHARE, MAX_SHARE,
};
use std::io::{ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

// 기다림의 제한 시간. 넘기면 테스트가 멈춰 서지 않고 실패한다.
const TIMEOUT: Duration = Duration::from_secs(10);
// 클라이언트가 연결마다 미리 보내 두는 바이트 수. 서버는 호출 하나에 한 바이트만 읽으므로 테스트가 끝날
// 때까지 읽을 것이 남아 있고, 양쪽 소켓 버퍼에 다 들어가므로 보내는 쪽이 막히지 않는다.
const BACKLOG: usize = 32 * 1024;

// 스레드에서 돌릴 일. 테스트가 메시지로 보낸다.
struct Job(Box<Work>);

type Work = dyn FnOnce(&mut Busy, &mut Context<'_, Job>) + Send;

// 리슨 소켓(0번, 1번)마다 그룹을 하나씩 두고, 받은 연결을 그 그룹에 넣는 핸들러. 연결은 호출마다 한
// 바이트를 읽고, 정해진 시간만큼 스레드를 붙들고, 다음 차례를 요청한다. 읽을 것이 남아 있는 연결은 그래서
// 일이 끊이지 않는다.
struct Busy {
    // 리슨 소켓 번호별 그룹.
    groups: [Group; 2],
    // 연결 표. 자리는 번호의 자리(`Id::slot`)이고, 값은 소켓과 그 연결이 들어온 리슨 소켓 번호다.
    conns: Vec<Option<(TcpStream, usize)>>,
    // 리슨 소켓 번호별로, 그 연결의 호출 하나가 스레드를 붙드는 시간.
    work: [Duration; 2],
    // 리슨 소켓 번호별로 연결이 불린 횟수. 호출마다 붙드는 시간이 같으므로 횟수가 곧 쓴 시간이다.
    calls: Arc<[AtomicUsize; 2]>,
    // 받은 연결의 수.
    accepted: Arc<AtomicUsize>,
    // 울린 타이머의 시각.
    fired: mpsc::Sender<Instant>,
    // 그룹을 다루는 테스트가 등록해 두는 소켓.
    socket: Option<UdpSocket>,
}

impl Busy {
    fn step(&mut self, cx: &mut Context<'_, Job>, id: Id) {
        let Some((stream, listener)) = self.conns[id.slot()].as_mut() else {
            return;
        };
        match stream.read(&mut [0]) {
            Ok(1) => {}
            // 읽을 것이 떨어졌다. 다음 이벤트를 기다린다.
            Err(e) if e.kind() == ErrorKind::WouldBlock => return,
            // 상대가 닫았거나 오류가 났다.
            _ => {
                let (mut stream, _) = self.conns[id.slot()].take().expect("looked up above");
                cx.deregister(id, &mut stream)
                    .expect("deregister a live id");
                return;
            }
        }
        self.calls[*listener].fetch_add(1, Relaxed);
        let work = self.work[*listener];
        let started = Instant::now();
        while started.elapsed() < work {
            std::hint::spin_loop();
        }
        cx.request_turn(id);
    }
}

impl Handler for Busy {
    type Message = Job;

    fn accepted(
        &mut self,
        cx: &mut Context<'_, Job>,
        listener: usize,
        mut stream: TcpStream,
        _peer: SocketAddr,
    ) {
        let id = cx
            .register_in(self.groups[listener], &mut stream, Interest::READABLE)
            .expect("register");
        if self.conns.len() <= id.slot() {
            self.conns.resize_with(id.slot() + 1, || None);
        }
        self.conns[id.slot()] = Some((stream, listener));
        self.accepted.fetch_add(1, Relaxed);
    }

    fn ready(&mut self, cx: &mut Context<'_, Job>, id: Id, _ready: Ready) {
        self.step(cx, id);
    }

    fn turn(&mut self, cx: &mut Context<'_, Job>, id: Id) {
        self.step(cx, id);
    }

    fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
        (job.0)(self, cx);
    }

    fn timer(&mut self, _cx: &mut Context<'_, Job>, _timer: TimerId, _data: usize) {
        self.fired.send(Instant::now()).unwrap();
    }
}

struct Fixture {
    runtime: Runtime<Job>,
    calls: Arc<[AtomicUsize; 2]>,
    accepted: Arc<AtomicUsize>,
    fired: mpsc::Receiver<Instant>,
    // 열어 둔 클라이언트 연결. 테스트가 끝날 때까지 닫지 않는다.
    clients: Vec<std::net::TcpStream>,
    // 이 파일의 런타임을 하나씩만 돌게 하는 잠금. 필드는 적힌 순서대로 버려지므로, 런타임이 먼저
    // 버려진 뒤에 풀린다.
    _serial: MutexGuard<'static, ()>,
}

// 이 파일의 테스트는 저마다 CPU를 다 쓰는 스레드를 띄우고 시간을 잰다. 한꺼번에 돌면 CPU가 모자라
// OS가 스레드를 오래 내려놓는다. 그 시간은 그때 돌던 일의 그룹에 매겨져서 몫의 비율이 흔들린다.
// Windows 서버판은 한 번 내려놓으면 오래 기다리므로 특히 그렇다. 그래서 하나씩 돌린다.
static SERIAL: Mutex<()> = Mutex::new(());

// 스레드 하나, 리슨 소켓 둘로 런타임을 띄운다. `shares`가 있으면 리슨 소켓마다 그 몫으로 그룹을 만들고,
// 없으면 그룹을 만들지 않아 모든 연결이 기본 그룹에 든다. 호출 하나가 붙드는 시간은 어느 연결이나 같다.
fn start(shares: Option<[u32; 2]>, work: Duration) -> Fixture {
    start_with(shares, [work; 2])
}

// `start`와 같되, 호출 하나가 붙드는 시간을 리슨 소켓마다 따로 준다.
fn start_with(shares: Option<[u32; 2]>, work: [Duration; 2]) -> Fixture {
    // 앞선 테스트가 잠금을 쥔 채 실패해도 뒤의 테스트는 그대로 돈다.
    let serial = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let calls = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let accepted = Arc::new(AtomicUsize::new(0));
    let (fired, fires) = mpsc::channel();
    let counters = (Arc::clone(&calls), Arc::clone(&accepted));
    let any = "127.0.0.1:0".parse().unwrap();
    let runtime = Builder::new()
        .threads(1)
        .listen(any)
        .listen(any)
        .start(move |cx| Busy {
            groups: match shares {
                Some(shares) => shares.map(|share| cx.create_group(share).unwrap()),
                None => [Group::default(); 2],
            },
            conns: Vec::new(),
            work,
            calls: Arc::clone(&counters.0),
            accepted: Arc::clone(&counters.1),
            fired: fired.clone(),
            socket: None,
        })
        .unwrap();
    Fixture {
        runtime,
        calls,
        accepted,
        fired: fires,
        clients: Vec::new(),
        _serial: serial,
    }
}

impl Fixture {
    // `listener`번 리슨 소켓에 연결을 `count`개 맺고, 연결마다 읽을 것을 미리 보내 둔다.
    fn load(&mut self, listener: usize, count: usize) {
        let addr = self.runtime.local_addrs()[listener];
        for _ in 0..count {
            let mut client = common::connect(addr);
            client.write_all(&[0; BACKLOG]).unwrap();
            self.clients.push(client);
        }
    }

    // 맺은 연결을 서버가 모두 수락하고, 두 리슨 소켓의 연결이 모두 불리기 시작할 때까지 기다린다.
    fn wait_until_busy(&self) {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let accepted = self.accepted.load(Relaxed) == self.clients.len();
            if accepted && self.calls.iter().all(|calls| calls.load(Relaxed) > 0) {
                return;
            }
            assert!(Instant::now() < deadline, "the connections never got busy");
            thread::sleep(Duration::from_millis(5));
        }
    }

    // `window` 동안 리슨 소켓별로 연결들이 불린 횟수.
    fn calls_during(&self, window: Duration) -> [f64; 2] {
        let read = || [0, 1].map(|at| self.calls[at].load(Relaxed));
        let before = read();
        thread::sleep(window);
        let after = read();
        [0, 1].map(|at| (after[at] - before[at]) as f64)
    }

    // `window` 동안 1번 리슨 소켓의 연결들이 불린 횟수가 전체에서 차지한 비율.
    fn fraction_of_second(&self, window: Duration) -> f64 {
        let [first, second] = self.calls_during(window);
        second / (first + second)
    }

    // 스레드의 핸들러 안에서 `job`을 돌리고 그 결과를 받는다.
    fn run<T, F>(&self, job: F) -> T
    where
        T: Send + 'static,
        F: FnOnce(&mut Busy, &mut Context<'_, Job>) -> T + Send + 'static,
    {
        let (result, results) = mpsc::channel();
        let job = Job(Box::new(move |busy, cx| {
            result.send(job(busy, cx)).unwrap();
        }));
        self.runtime.handle().send(0, job).unwrap();
        results.recv_timeout(TIMEOUT).unwrap()
    }

    fn stop(self) {
        self.runtime.stop();
        self.runtime.join().unwrap();
    }
}

// 연결 스무 개와 연결 한 개. 연결들은 모두 일이 끊이지 않고, 호출 하나가 붙드는 시간도 같다.
const MANY: usize = 20;
const WORK: Duration = Duration::from_micros(200);
const WINDOW: Duration = Duration::from_millis(600);

fn crowded(shares: Option<[u32; 2]>) -> Fixture {
    let mut fixture = start(shares, WORK);
    fixture.load(0, MANY);
    fixture.load(1, 1);
    fixture.wait_until_busy();
    fixture
}

#[test]
fn without_groups_the_thread_is_divided_by_connection() {
    let fixture = crowded(None);
    // 그룹이 없으면 연결들이 돌아가며 한 번씩 불린다. 혼자인 연결의 몫은 스물한 개 가운데 하나다.
    let single = fixture.fraction_of_second(WINDOW);
    assert!((0.02..0.12).contains(&single), "got {single}");
    fixture.stop();
}

#[test]
fn equal_shares_divide_the_thread_by_group_not_by_connection() {
    let fixture = crowded(Some([100, 100]));
    // 몫이 같으면 연결이 하나뿐인 그룹도 스레드의 절반을 쓴다.
    let single = fixture.fraction_of_second(WINDOW);
    assert!((0.3..0.7).contains(&single), "got {single}");
    fixture.stop();
}

#[test]
fn shares_one_to_three_divide_the_thread_one_to_three() {
    let fixture = crowded(Some([100, 300]));
    let single = fixture.fraction_of_second(WINDOW);
    assert!((0.6..0.9).contains(&single), "got {single}");
    fixture.stop();
}

#[test]
fn changed_share_changes_the_division() {
    let fixture = crowded(Some([100, 100]));
    let single = fixture.fraction_of_second(WINDOW);
    assert!((0.3..0.7).contains(&single), "got {single}");

    // 연결이 많은 그룹의 몫을 아홉 배로 올린다. 혼자인 연결의 그룹은 열에 하나를 쓴다.
    fixture.run(|busy, cx| cx.set_share(busy.groups[0], 900).unwrap());
    let single = fixture.fraction_of_second(WINDOW);
    assert!((0.03..0.25).contains(&single), "got {single}");
    fixture.stop();
}

#[test]
fn group_alone_uses_the_whole_thread() {
    // 몫이 100배인 그룹에는 일이 없다. 몫이 작은 그룹의 연결 하나가 스레드를 다 쓴다.
    let mut fixture = start(Some([MAX_SHARE, DEFAULT_SHARE]), WORK);
    fixture.load(1, 1);
    let deadline = Instant::now() + TIMEOUT;
    while fixture.calls[1].load(Relaxed) == 0 {
        assert!(Instant::now() < deadline, "the connection never got busy");
        thread::sleep(Duration::from_millis(5));
    }
    let before = fixture.calls[1].load(Relaxed);
    thread::sleep(WINDOW);
    let calls = fixture.calls[1].load(Relaxed) - before;
    // 쉬지 않고 불렸다면 600밀리초에 3000번이다. 몫대로만 불렸다면(101분의 1) 30번이다. 다른 테스트와
    // CPU를 나눠 쓰는 느린 CI를 감안해 300번을 본다.
    assert!(calls >= 300, "called {calls} times");
    fixture.stop();
}

#[test]
fn time_is_divided_not_the_number_of_calls() {
    // 몫이 같은 두 그룹. 한쪽은 호출 하나가 네 배 오래 걸린다. 걸린 시간으로 셈하므로 두 그룹이 스레드를
    // 붙든 시간은 반반이고, 불린 횟수는 4:1이다. 횟수로 셈했다면 횟수가 반반이고 시간이 1:4였을 것이다.
    const LIGHT: Duration = Duration::from_micros(100);
    const HEAVY: Duration = Duration::from_micros(400);
    let mut fixture = start_with(Some([100, 100]), [LIGHT, HEAVY]);
    fixture.load(0, 4);
    fixture.load(1, 4);
    fixture.wait_until_busy();

    let [light, heavy] = fixture.calls_during(WINDOW);
    let (light_time, heavy_time) = (light * 100.0, heavy * 400.0);
    let heavy_part = heavy_time / (light_time + heavy_time);
    assert!(
        (0.35..0.65).contains(&heavy_part),
        "got {heavy_part} ({light} and {heavy} calls)"
    );
    let ratio = light / heavy;
    assert!(
        (2.5..6.0).contains(&ratio),
        "got {ratio} ({light} and {heavy} calls)"
    );
    fixture.stop();
}

// 가운데 값. 가끔 끼는 긴 지연(스레드가 CPU를 빼앗긴 경우)에 흔들리지 않는다.
fn median(mut delays: Vec<Duration>) -> Duration {
    delays.sort();
    delays[delays.len() / 2]
}

#[test]
fn timer_and_message_are_not_held_up_by_saturated_groups() {
    // 두 그룹에 연결 서른 개씩, 호출 하나가 2밀리초를 붙든다. 큐에 들어간 일을 다 돌리고 나서야 타이머와
    // 메시지를 살핀다면 한 주기가 120밀리초다. 조각이 0.5밀리초이므로 돌고 있던 호출 하나(2밀리초)만
    // 기다리면 된다. 다른 테스트와 CPU를 나눠 쓰는 느린 CI를 감안해 한 주기의 절반을 본다.
    const EACH: usize = 30;
    const HEAVY: Duration = Duration::from_millis(2);
    const LATE: Duration = Duration::from_millis(60);
    let mut fixture = start(Some([100, 100]), HEAVY);
    fixture.load(0, EACH);
    fixture.load(1, EACH);
    fixture.wait_until_busy();

    let mut message_delays = Vec::new();
    let mut timer_delays = Vec::new();
    for _ in 0..9 {
        let sent = Instant::now();
        let handled = fixture.run(|_busy, _cx| Instant::now());
        message_delays.push(handled - sent);

        let deadline = fixture.run(|_busy, cx| {
            let deadline = Instant::now() + Duration::from_millis(10);
            cx.set_timer(deadline, 0);
            deadline
        });
        let fired = fixture.fired.recv_timeout(TIMEOUT).unwrap();
        assert!(fired >= deadline, "fired {:?} early", deadline - fired);
        timer_delays.push(fired - deadline);
    }
    let (message, timer) = (median(message_delays), median(timer_delays));
    assert!(message < LATE, "messages took {message:?}");
    assert!(timer < LATE, "timers fired {timer:?} late");

    // 그동안 두 그룹은 계속 일했다.
    let single = fixture.fraction_of_second(Duration::from_millis(300));
    assert!((0.3..0.7).contains(&single), "got {single}");
    fixture.stop();
}

#[test]
fn stop_is_not_held_up_by_saturated_groups() {
    // 두 그룹에 연결 서른 개씩, 호출 하나가 10밀리초를 붙든다. 큐에 들어간 일을 다 돌리고 나서야 멈춤 표시를
    // 본다면 한 주기가 600밀리초여서, 멈추라고 한 때부터 평균 300밀리초가 걸린다. 조각이 0.5밀리초이므로
    // 돌고 있던 호출 하나(10밀리초)만 기다리면 된다. 세 번 모두 150밀리초 안이어야 한다.
    const EACH: usize = 30;
    const HEAVY: Duration = Duration::from_millis(10);
    const LATE: Duration = Duration::from_millis(150);
    for _ in 0..3 {
        let mut fixture = start(Some([100, 100]), HEAVY);
        fixture.load(0, EACH);
        fixture.load(1, EACH);
        fixture.wait_until_busy();

        let asked = Instant::now();
        fixture.runtime.stop();
        fixture.runtime.join().unwrap();
        let took = asked.elapsed();
        assert!(took < LATE, "stopping took {took:?}");
    }
}

#[test]
fn new_connections_are_accepted_while_groups_are_saturated() {
    // 두 그룹에 연결 서른 개씩, 호출 하나가 4밀리초를 붙든다. 리슨 소켓은 기본 그룹에 있고, 기본 그룹에는
    // 다른 일이 없다. 큐에 들어간 일을 다 돌리고 나서야 새 연결을 본다면 한 주기가 240밀리초다.
    const EACH: usize = 30;
    const HEAVY: Duration = Duration::from_millis(4);
    const LATE: Duration = Duration::from_millis(60);
    let mut fixture = start(Some([100, 100]), HEAVY);
    fixture.load(0, EACH);
    fixture.load(1, EACH);
    fixture.wait_until_busy();

    let addr = fixture.runtime.local_addrs()[0];
    let mut delays = Vec::new();
    for _ in 0..9 {
        let before = fixture.accepted.load(Relaxed);
        let asked = Instant::now();
        // 보내는 것이 없으므로 이 연결은 수락된 뒤에 일하지 않는다.
        let client = common::connect(addr);
        while fixture.accepted.load(Relaxed) == before {
            assert!(
                asked.elapsed() < TIMEOUT,
                "the connection was never accepted"
            );
            thread::yield_now();
        }
        delays.push(asked.elapsed());
        fixture.clients.push(client);
    }
    let delay = median(delays);
    assert!(delay < LATE, "accepting took {delay:?}");

    // 그동안 두 그룹은 계속 일했다.
    let single = fixture.fraction_of_second(Duration::from_millis(300));
    assert!((0.3..0.7).contains(&single), "got {single}");
    fixture.stop();
}

#[test]
fn groups_are_created_changed_and_removed() {
    let fixture = start(None, WORK);
    let problems = fixture.run(|busy, cx| {
        let mut problems = Vec::new();
        let mut check = |ok: bool, problem: &'static str| {
            if !ok {
                problems.push(problem);
            }
        };
        let kind = |result: std::io::Result<()>| result.map_err(|e| e.kind());

        // 몫은 1부터 10000까지다.
        for share in [0, MAX_SHARE + 1] {
            let refused = cx.create_group(share).map(drop);
            check(
                kind(refused) == Err(ErrorKind::InvalidInput),
                "created a group with a share out of range",
            );
        }
        let group = cx.create_group(1).unwrap();
        check(cx.set_share(group, MAX_SHARE).is_ok(), "set_share refused");
        check(
            kind(cx.set_share(group, 0)) == Err(ErrorKind::InvalidInput),
            "set a share out of range",
        );
        check(group != Group::default(), "a new group is the default");
        check(
            cx.set_share(Group::default(), 50).is_ok(),
            "default share is fixed",
        );
        check(
            kind(cx.remove_group(Group::default())) == Err(ErrorKind::InvalidInput),
            "removed the default group",
        );

        // 소스가 등록돼 있는 그룹은 없앨 수 없다. 등록을 해제하면 없앨 수 있다.
        let mut socket = UdpSocket::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let id = cx
            .register_in(group, &mut socket, Interest::READABLE)
            .unwrap();
        check(
            kind(cx.remove_group(group)) == Err(ErrorKind::ResourceBusy),
            "removed a group that has a source",
        );
        // 큐에 들어간 차례가 있는 채로 등록을 해제하고 그룹을 없앤다. 그 차례는 오지 않는다(오면 연결 표에 없는
        // 번호라서 패닉한다).
        cx.request_turn(id);
        cx.deregister(id, &mut socket).unwrap();
        check(cx.remove_group(group).is_ok(), "remove_group refused");

        // 죽은 번호로는 아무것도 하지 못하고, 같은 자리를 다시 쓴 새 그룹을 건드리지도 못한다.
        let reused = cx.create_group(100).unwrap();
        check(reused != group, "a new group got the dead id");
        check(
            kind(cx.set_share(group, 100)) == Err(ErrorKind::NotFound),
            "set the share of a dead group",
        );
        check(
            kind(cx.remove_group(group)) == Err(ErrorKind::NotFound),
            "removed a dead group",
        );
        let refused = cx.register_in(group, &mut socket, Interest::READABLE);
        check(
            kind(refused.map(drop)) == Err(ErrorKind::NotFound),
            "registered a source in a dead group",
        );
        // 거절된 등록은 소스를 등록된 채로 두지 않는다.
        let id = cx
            .register_in(reused, &mut socket, Interest::READABLE)
            .unwrap();
        cx.deregister(id, &mut socket).unwrap();
        check(cx.remove_group(reused).is_ok(), "remove_group refused");
        busy.socket = Some(socket);
        problems
    });
    assert_eq!(problems, Vec::<&str>::new());
    // 스레드는 그 뒤에도 일한다.
    fixture.run(|_busy, _cx| ());
    fixture.stop();
}
