//! 소스 없이 차례만 받는 자리(`Context::create_token`): 요청한 차례가 그 번호로 전해지고, 그 시간이
//! 그룹의 몫으로 셈해지고, 없앤 번호는 죽는다. 소켓을 하나도 쓰지 않으므로 세 OS에서 똑같이 돈다.

use corgio::mio::net::UdpSocket;
use corgio::mio::Interest;
use corgio::{Builder, Context, Group, Handler, Id, Ready, Runtime};
use std::io::ErrorKind;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

// 기다림의 제한 시간. 넘기면 테스트가 멈춰 서지 않고 실패한다.
const TIMEOUT: Duration = Duration::from_secs(10);

// 스레드에서 돌릴 일. 테스트가 메시지로 보낸다.
struct Job(Box<Work>);

type Work = dyn FnOnce(&mut Tokens, &mut Context<'_, Job>) + Send;

// 차례가 온 번호를 적어 두는 핸들러. `busy`에 든 번호는 차례마다 정해진 시간만큼 스레드를 붙들고
// 다음 차례를 다시 요청한다.
#[derive(Default)]
struct Tokens {
    // 차례가 온 번호들. 온 순서대로다.
    turns: Vec<Id>,
    // 일이 끊이지 않는 번호와, 그 번호의 차례가 온 횟수.
    busy: Vec<(Id, Arc<AtomicUsize>)>,
    // 준비 이벤트가 온 횟수. 소스 없는 자리에는 오면 안 된다.
    events: usize,
}

// 일이 끊이지 않는 번호의 차례 하나가 스레드를 붙드는 시간.
const WORK: Duration = Duration::from_micros(200);

impl Handler for Tokens {
    type Message = Job;

    fn ready(&mut self, _cx: &mut Context<'_, Job>, _id: Id, _ready: Ready) {
        self.events += 1;
    }

    fn turn(&mut self, cx: &mut Context<'_, Job>, id: Id) {
        self.turns.push(id);
        if let Some((_, calls)) = self.busy.iter().find(|(busy, _)| *busy == id) {
            calls.fetch_add(1, Relaxed);
            let started = Instant::now();
            while started.elapsed() < WORK {
                std::hint::spin_loop();
            }
            cx.request_turn(id);
        }
    }

    fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
        (job.0)(self, cx);
    }
}

fn start() -> Runtime<Job> {
    Builder::new()
        .threads(1)
        .start(|_cx| Tokens::default())
        .unwrap()
}

// 스레드의 핸들러 안에서 `job`을 돌리고 그 결과를 받는다.
fn run<T, F>(runtime: &Runtime<Job>, job: F) -> T
where
    T: Send + 'static,
    F: FnOnce(&mut Tokens, &mut Context<'_, Job>) -> T + Send + 'static,
{
    let (result, results) = mpsc::channel();
    let job = Job(Box::new(move |tokens, cx| {
        result.send(job(tokens, cx)).unwrap();
    }));
    runtime.handle().send(0, job).unwrap();
    results.recv_timeout(TIMEOUT).unwrap()
}

// 요청한 차례가 다 전해질 시간을 준 뒤, 그동안 차례가 온 번호들을 꺼낸다.
fn turns(runtime: &Runtime<Job>) -> Vec<Id> {
    thread::sleep(Duration::from_millis(50));
    run(runtime, |tokens, _cx| std::mem::take(&mut tokens.turns))
}

fn stop(runtime: Runtime<Job>) {
    runtime.stop();
    runtime.join().unwrap();
}

#[test]
fn requested_turn_is_delivered_once_to_the_token() {
    let runtime = start();
    let (a, b) = run(&runtime, |_tokens, cx| {
        let a = cx.create_token(Group::default()).unwrap();
        let b = cx.create_token(Group::default()).unwrap();
        // 살아 있는 번호끼리는 자리 번호가 겹치지 않는다.
        assert_ne!(a.slot(), b.slot());
        // 차례가 오기 전에 또 요청해도 한 번만 온다. 요청하지 않은 번호에는 오지 않는다.
        cx.request_turn(a);
        cx.request_turn(a);
        (a, b)
    });
    assert_eq!(turns(&runtime), [a]);

    // 받은 뒤에는 다시 요청할 수 있고, 같은 그룹에서는 요청한 순서대로 온다.
    run(&runtime, move |_tokens, cx| {
        cx.request_turn(b);
        cx.request_turn(a);
    });
    assert_eq!(turns(&runtime), [b, a]);

    // 요청하지 않으면 아무것도 오지 않는다. 준비 이벤트는 한 번도 오지 않았다.
    assert_eq!(turns(&runtime), []);
    assert_eq!(run(&runtime, |tokens, _cx| tokens.events), 0);
    stop(runtime);
}

#[test]
fn removed_token_gets_no_turn_and_its_id_is_dead() {
    let runtime = start();
    let (old, new) = run(&runtime, |_tokens, cx| {
        // 차례를 요청해 놓고, 그 차례가 오기 전에 없앤다.
        let old = cx.create_token(Group::default()).unwrap();
        cx.request_turn(old);
        cx.remove_token(old).unwrap();

        // 죽은 번호로 하는 일은 아무 효과가 없다.
        cx.request_turn(old);
        let again = cx.remove_token(old).map_err(|e| e.kind());
        assert_eq!(again, Err(ErrorKind::NotFound));

        // 새로 만든 번호는 옛 번호와 같지 않고, 옛 번호가 요청해 둔 차례를 물려받지 않는다.
        let new = cx.create_token(Group::default()).unwrap();
        assert_ne!(new, old);
        (old, new)
    });
    assert_eq!(turns(&runtime), []);

    run(&runtime, move |_tokens, cx| {
        cx.request_turn(old);
        cx.request_turn(new);
    });
    assert_eq!(turns(&runtime), [new]);
    stop(runtime);
}

#[test]
fn token_is_not_a_source_and_a_source_is_not_a_token() {
    let runtime = start();
    run(&runtime, |_tokens, cx| {
        let token = cx.create_token(Group::default()).unwrap();
        let mut socket = UdpSocket::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let source = cx.register(&mut socket, Interest::READABLE).unwrap();
        assert_ne!(token.slot(), source.slot());

        // 소스의 연산은 자리의 번호를 받지 않는다.
        let mixed = cx
            .reregister(token, &mut socket, Interest::WRITABLE)
            .map_err(|e| e.kind());
        assert_eq!(mixed, Err(ErrorKind::NotFound));
        let mixed = cx.deregister(token, &mut socket).map_err(|e| e.kind());
        assert_eq!(mixed, Err(ErrorKind::NotFound));

        // 자리를 없애는 연산은 소스의 번호를 받지 않는다. 소스의 등록은 그대로다.
        let mixed = cx.remove_token(source).map_err(|e| e.kind());
        assert_eq!(mixed, Err(ErrorKind::NotFound));
        cx.deregister(source, &mut socket).unwrap();
        cx.remove_token(token).unwrap();
    });
    stop(runtime);
}

#[test]
fn token_keeps_its_group_alive_until_it_is_removed() {
    let runtime = start();
    run(&runtime, |_tokens, cx| {
        let group = cx.create_group(100).unwrap();
        let token = cx.create_token(group).unwrap();
        let busy = cx.remove_group(group).map_err(|e| e.kind());
        assert_eq!(busy, Err(ErrorKind::ResourceBusy));

        cx.remove_token(token).unwrap();
        cx.remove_group(group).unwrap();
        // 죽은 그룹에는 만들어지지 않는다.
        let dead = cx.create_token(group).map_err(|e| e.kind());
        assert_eq!(dead, Err(ErrorKind::NotFound));
    });
    stop(runtime);
}

#[test]
fn token_turns_are_charged_to_the_group_of_the_token() {
    let runtime = start();
    let calls = [0, 1].map(|_| Arc::new(AtomicUsize::new(0)));
    let counters = calls.clone();
    // 몫이 1:3인 두 그룹에 자리를 하나씩 두고, 둘 다 차례마다 같은 시간을 쓰고 다시 요청하게 한다.
    run(&runtime, move |tokens, cx| {
        for (share, calls) in [100, 300].into_iter().zip(counters) {
            let group = cx.create_group(share).unwrap();
            let token = cx.create_token(group).unwrap();
            tokens.busy.push((token, calls));
            cx.request_turn(token);
        }
    });
    let deadline = Instant::now() + TIMEOUT;
    while calls.iter().any(|calls| calls.load(Relaxed) == 0) {
        assert!(Instant::now() < deadline, "the tokens never got a turn");
        thread::sleep(Duration::from_millis(5));
    }

    let read = || [0, 1].map(|at| calls[at].load(Relaxed));
    let before = read();
    thread::sleep(Duration::from_millis(600));
    let after = read();
    let [small, large] = [0, 1].map(|at| (after[at] - before[at]) as f64);
    // 차례 하나에 걸리는 시간이 같으므로 횟수가 곧 쓴 시간이다. 몫대로면 큰 쪽이 넷 가운데 셋이다.
    let fraction = large / (small + large);
    assert!(
        (0.6..0.9).contains(&fraction),
        "got {fraction} ({small} and {large} turns)"
    );
    stop(runtime);
}
