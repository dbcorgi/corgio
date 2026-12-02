//! 태스크의 그룹과 몫: 일이 끊이지 않는 태스크들이 스레드의 시간을 그룹의 몫대로 나눠 쓴다.
//!
//! 몫을 나누는 규칙 자체는 `corgio`의 것이고 거기서 테스트한다. 여기서는 태스크가 도는 시간이 그
//! 태스크의 그룹에 매겨지는지를 넉넉한 범위로 본다.

mod common;

use common::{connect, run, TIMEOUT};
use corgio::{Builder, Runtime, MAX_SHARE};
use corgio_async::{accept, create_group, spawn, spawn_in, Group, TcpStream, Wakeup};
use std::io::{ErrorKind, Write};
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

// 클라이언트가 연결마다 미리 보내 두는 바이트 수. 서버는 poll 하나에 한 바이트만 읽으므로 테스트가
// 끝날 때까지 읽을 것이 남아 있고, 양쪽 소켓 버퍼에 다 들어가므로 보내는 쪽이 막히지 않는다.
const BACKLOG: usize = 32 * 1024;
// 연결 스무 개와 연결 한 개. 태스크 하나가 poll마다 붙드는 시간은 같다.
const MANY: usize = 20;
const WORK: Duration = Duration::from_micros(200);
const WINDOW: Duration = Duration::from_millis(600);

// 리슨 소켓(0번, 1번)별로 센 것.
#[derive(Default)]
struct Counters {
    // 그 리슨 소켓으로 들어온 연결의 태스크가 한 바이트를 읽고 일한 횟수. 한 번에 붙드는 시간이
    // 같으므로 횟수가 곧 쓴 시간이다.
    calls: [AtomicUsize; 2],
    accepted: AtomicUsize,
}

// 연결 하나의 태스크. 한 바이트를 읽고, 정해진 시간만큼 스레드를 붙들기를 되풀이한다. 차례 예산이 한
// 바이트라서 한 번 읽을 때마다 다른 태스크에 차례를 넘긴다. 읽을 것이 남아 있는 동안 일이 끊이지 않는다.
async fn busy(stream: TcpStream, listener: usize, counters: Arc<Counters>) {
    while let Ok(1) = stream.read(&mut [0]).await {
        counters.calls[listener].fetch_add(1, Relaxed);
        let started = Instant::now();
        while started.elapsed() < WORK {
            std::hint::spin_loop();
        }
    }
}

// `listener`번 리슨 소켓의 연결을 수락해 연결마다 태스크를 만든다. 만든 태스크는 이 태스크의 그룹에 든다.
async fn serve(listener: usize, counters: Arc<Counters>) {
    loop {
        let (stream, _peer) = accept(listener).await.unwrap();
        counters.accepted.fetch_add(1, Relaxed);
        spawn(busy(stream, listener, Arc::clone(&counters)));
    }
}

struct Fixture {
    runtime: Runtime<Wakeup>,
    counters: Arc<Counters>,
    // 열어 둔 클라이언트 연결. 테스트가 끝날 때까지 닫지 않는다.
    clients: Vec<std::net::TcpStream>,
}

// 스레드 하나, 리슨 소켓 둘로 런타임을 띄운다. `shares`가 있으면 리슨 소켓마다 그 몫으로 그룹을 만들어
// 받는 태스크를 거기에 넣고, 없으면 그룹을 만들지 않아 모든 태스크가 기본 그룹에 든다.
fn start(shares: Option<[u32; 2]>) -> Fixture {
    let counters = Arc::new(Counters::default());
    let shared = Arc::clone(&counters);
    let any = "127.0.0.1:0".parse().unwrap();
    let builder = Builder::new()
        .threads(1)
        .turn_budget(1)
        .listen(any)
        .listen(any);
    let runtime = corgio_async::start(builder, move |_| {
        for listener in 0..2 {
            let serving = serve(listener, Arc::clone(&shared));
            match shares {
                Some(shares) => spawn_in(create_group(shares[listener]).unwrap(), serving),
                None => spawn(serving),
            };
        }
        async {}
    })
    .unwrap();
    Fixture {
        runtime,
        counters,
        clients: Vec::new(),
    }
}

impl Fixture {
    // `listener`번 리슨 소켓에 연결을 `count`개 맺고, 연결마다 읽을 것을 미리 보내 둔다.
    fn load(&mut self, listener: usize, count: usize) {
        let addr = self.runtime.local_addrs()[listener];
        for _ in 0..count {
            let mut client = connect(addr);
            client.write_all(&[0; BACKLOG]).unwrap();
            self.clients.push(client);
        }
    }

    // 맺은 연결을 서버가 모두 받고, 두 리슨 소켓의 연결이 모두 돌기 시작할 때까지 기다린다.
    fn wait_until_busy(&self) {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let accepted = self.counters.accepted.load(Relaxed) == self.clients.len();
            if accepted
                && self
                    .counters
                    .calls
                    .iter()
                    .all(|calls| calls.load(Relaxed) > 0)
            {
                return;
            }
            assert!(Instant::now() < deadline, "the connections never got busy");
            thread::sleep(Duration::from_millis(5));
        }
    }

    // `WINDOW` 동안 1번 리슨 소켓의 연결(하나)이 돈 횟수가 전체에서 차지한 비율.
    fn fraction_of_second(&self) -> f64 {
        let read = || [0, 1].map(|at| self.counters.calls[at].load(Relaxed));
        let before = read();
        thread::sleep(WINDOW);
        let after = read();
        let [first, second] = [0, 1].map(|at| (after[at] - before[at]) as f64);
        second / (first + second)
    }
}

// 0번 리슨 소켓에 연결 스무 개, 1번에 한 개를 맺고 모두 돌 때까지 기다린 뒤, 혼자인 연결이 스레드를
// 쓴 비율을 잰다.
fn crowded(shares: Option<[u32; 2]>) -> f64 {
    let mut fixture = start(shares);
    fixture.load(0, MANY);
    fixture.load(1, 1);
    fixture.wait_until_busy();
    let single = fixture.fraction_of_second();
    common::stop(fixture.runtime);
    single
}

#[test]
fn without_groups_the_thread_is_divided_by_task() {
    // 그룹이 없으면 태스크들이 돌아가며 한 번씩 돈다. 혼자인 연결의 몫은 스물한 개 가운데 하나다.
    let single = crowded(None);
    assert!((0.02..0.12).contains(&single), "got {single}");
}

#[test]
fn equal_shares_divide_the_thread_by_group_not_by_task() {
    // 몫이 같으면 태스크가 하나뿐인 그룹도 스레드의 절반을 쓴다. 연결 태스크는 받는 태스크가 `spawn`으로
    // 만들었으므로, 만든 태스크의 그룹을 이어받지 못했다면 모두 기본 그룹에 들어 스물한 개 가운데
    // 하나가 됐을 것이다.
    let single = crowded(Some([100, 100]));
    assert!((0.3..0.7).contains(&single), "got {single}");
}

#[test]
fn shares_one_to_three_divide_the_thread_one_to_three() {
    let single = crowded(Some([100, 300]));
    assert!((0.6..0.9).contains(&single), "got {single}");
}

#[test]
fn share_outside_the_range_is_refused() {
    run(1, Builder::new(), |_| async {
        for share in [0, MAX_SHARE + 1, u32::MAX] {
            let refused = create_group(share).unwrap_err();
            assert_eq!(refused.kind(), ErrorKind::InvalidInput);
        }
        // 범위의 양 끝은 받는다. 만든 그룹은 서로 다르고 기본 그룹과도 다르다.
        let (low, high) = (create_group(1).unwrap(), create_group(MAX_SHARE).unwrap());
        assert!(low != high && low != Group::default() && high != Group::default());
        assert_eq!(spawn_in(low, async { 1 }).await.unwrap(), 1);
        assert_eq!(spawn_in(high, async { 2 }).await.unwrap(), 2);
        assert_eq!(spawn_in(Group::default(), async { 3 }).await.unwrap(), 3);
    });
}

#[test]
fn group_of_another_thread_is_refused() {
    // 0번 스레드가 만든 그룹을 1번 스레드가 쓰려고 한다.
    let made: Arc<Mutex<Option<Group>>> = Arc::default();
    run(2, Builder::new(), move |info| {
        let made = Arc::clone(&made);
        async move {
            if info.thread() == 0 {
                *made.lock().unwrap() = Some(create_group(100).unwrap());
                return;
            }
            let foreign = loop {
                let made = *made.lock().unwrap();
                match made {
                    Some(group) => break group,
                    None => corgio_async::sleep(Duration::from_millis(5)).await,
                }
            };
            // 이 스레드에도 같은 번호의 그룹이 있다. 그래도 남의 그룹은 조용히 이 스레드의 그룹으로
            // 쓰이지 않고 패닉으로 드러난다.
            let own = create_group(100).unwrap();
            assert_ne!(own, foreign);
            let refused = panic::catch_unwind(AssertUnwindSafe(|| {
                drop(spawn_in(foreign, async {}));
            }));
            assert!(refused.is_err());
            // 제 그룹과 기본 그룹은 그대로 쓸 수 있다.
            assert_eq!(spawn_in(own, async { 1 }).await.unwrap(), 1);
            assert_eq!(spawn_in(Group::default(), async { 2 }).await.unwrap(), 2);
        }
    });
}
