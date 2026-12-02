//! 바이트 전달 프록시. `redis_relay`와 같은 일을 `corgio-async`의 태스크로 한다. 프로토콜은 해석하지
//! 않고, 클라이언트와 대상 서버 사이에서 바이트만 양쪽으로 옮긴다. 평문 TCP만 다룬다.
//!
//! ```sh
//! async_relay -pair LISTEN=TARGET[@SHARE] [-pair ...] -threads N [-connect-timeout-ms MS] [-idle-timeout-s S] [-stats]
//!             [-turn-budget BYTES]
//! ```
//!
//! 앞의 인자들은 `redis_relay`의 것과 뜻이 같아서(TLS 인자는 없다), 같은 스크립트로 두 프록시를 나란히
//! 잴 수 있다. `-stats`가 찍는 줄의 꼴도 같다.
//!
//! `-pair` 하나(대상 하나)가 스레드마다 그룹 하나다. 스레드마다 `-pair`별로 받는 태스크를 그 그룹에
//! 두고, 받는 태스크가 연결마다 태스크를 하나 만든다. 만든 태스크는 받는 태스크의 그룹에 들고, 그
//! 태스크가 기다리는 두 소켓도 그 그룹에 등록된다. 그래서 한 스레드가 여러 대상의 연결을 맡아도
//! 스레드의 시간이 `@SHARE`로 준 몫(1~`MAX_SHARE`, 주지 않으면 `DEFAULT_SHARE`)에 비례해 나뉜다.
//!
//! 연결 태스크 하나가 두 방향을 함께 돌린다. 한 방향은 한쪽 소켓에서 읽어 반대쪽 소켓에 모두 쓰기를
//! 되풀이하고, 읽는 쪽이 보내기를 끝내면 그 사실을 반대쪽에 전하고 끝난다. 두 방향이 다 끝났거나 한
//! 방향이 오류로 끝나면 연결을 닫는다.
//!
//! 유휴 제한 시간(`-idle-timeout-s`, 기본 0 = 끔)은 `redis_relay`와 같은 방식이다. 바이트를 옮길
//! 때마다 타이머를 건드리지 않고 마지막 활동 시각만 적어 두며, 타이머가 울렸을 때 그 시각에서 제한
//! 시간이 아직 지나지 않았으면 남은 만큼 다시 잔다.
//!
//! # 차례 예산
//!
//! 태스크가 한 번의 poll에서 옮기는 양은 런타임의 차례 예산(`-turn-budget`, 기본은 런타임의 기본값
//! 64 KiB)이 묶는다. 셈법이 `redis_relay`와 다르다. `corgio-async`는 읽은 바이트와 쓴 바이트를 모두
//! 예산에서 깎고, `redis_relay`의 핸들러는 읽은 바이트만 센다. 그래서 같은 예산이면 이 프록시는 큰
//! 전송에서 한 번에 절반만 옮긴다. 한 번에 옮기는 양을 `redis_relay`와 맞춰 재려면 예산을 두 배로
//! 준다(`-turn-budget 131072`). `redis_relay`에는 이 인자가 없고 런타임의 기본값을 쓴다.

use corgio::{Builder, Numa, Placement, DEFAULT_SHARE, MAX_SHARE};
use corgio_async::{accept, create_group, sleep_until, spawn, spawn_in, timeout, TcpStream};
use std::cell::Cell;
use std::future::{poll_fn, Future};
use std::io;
use std::net::{Shutdown, SocketAddr, ToSocketAddrs};
use std::pin::{pin, Pin};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

// 방향마다 하나인 버퍼의 크기. 라이브러리의 기본 차례 예산과 같다.
const BUF: usize = 64 * 1024;

// 스레드별 집계. 다른 스레드의 것과 캐시 줄을 나눠 쓰지 않도록 128바이트 경계에 맞춘다.
#[repr(align(128))]
struct Counters {
    // 지금 열려 있는 연결 수.
    conns: AtomicUsize,
    // 읽어서 반대쪽으로 넘긴 횟수. 통계 스레드가 읽고 0으로 되돌린다.
    forwards: AtomicU64,
    // `-pair`별로, 이 스레드가 그 그룹의 연결 태스크를 돌리는 데 쓴 시간(나노초). `-stats`를 켰을 때만
    // 잰다. 통계 스레드가 읽고 0으로 되돌린다.
    group_nanos: Box<[AtomicU64]>,
}

impl Counters {
    fn new(pairs: usize) -> Counters {
        Counters {
            conns: AtomicUsize::new(0),
            forwards: AtomicU64::new(0),
            group_nanos: (0..pairs).map(|_| AtomicU64::new(0)).collect(),
        }
    }
}

// 리슨 소켓 하나의 대상.
struct Target {
    addr: SocketAddr,
    // 이 대상의 그룹이 스레드마다 갖는 몫.
    share: u32,
}

// 스레드 하나의 태스크들이 함께 쓰는 것.
struct Relay {
    // 리슨 소켓 번호별 대상.
    targets: Arc<[Target]>,
    // 스레드별 집계. 이 스레드는 자기 번호의 것만 쓴다.
    counters: Arc<[Counters]>,
    thread: usize,
    // 대상과 연결이 맺어지기를 기다리는 시간의 상한.
    connect_timeout: Duration,
    // 어느 방향으로도 바이트가 오가지 않으면 연결을 닫기까지의 시간. 없으면 닫지 않는다.
    idle_timeout: Option<Duration>,
    // 그룹별로 쓴 시간을 재는가(`-stats`).
    stats: bool,
}

impl Relay {
    fn counters(&self) -> &Counters {
        &self.counters[self.thread]
    }
}

// 열려 있는 연결 하나. 태스크가 어떻게 끝나든(끝까지 돌았든, 런타임이 멈춰 버려졌든) 연결 수를 되돌린다.
struct Open(Rc<Relay>);

impl Open {
    fn new(relay: &Rc<Relay>) -> Open {
        relay.counters().conns.fetch_add(1, Relaxed);
        Open(Rc::clone(relay))
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.0.counters().conns.fetch_sub(1, Relaxed);
    }
}

// 한 방향. `src`에서 읽어 `dst`에 모두 쓰기를 되풀이한다. `src`가 보내기를 끝내면(0바이트) 그 사실을
// `dst`에 전하고 끝난다. 반대 방향은 그대로 둔다. 쓰기가 막힌 동안에는 읽지 않으므로 밀린 바이트는
// 버퍼 하나를 넘지 않는다. 바이트를 읽었으면 `moved`를 올린다.
async fn forward(
    src: &TcpStream,
    dst: &TcpStream,
    counters: &Counters,
    moved: &Cell<bool>,
) -> io::Result<()> {
    let mut buf = vec![0; BUF].into_boxed_slice();
    loop {
        let n = src.read(&mut buf).await?;
        if n == 0 {
            return dst.shutdown(Shutdown::Write);
        }
        moved.set(true);
        counters.forwards.fetch_add(1, Relaxed);
        dst.write_all(&buf[..n]).await?;
    }
}

// `listener`번 `-pair`로 들어온 연결 하나. 대상에 연결하고, 두 방향을 끝날 때까지 돌린다. 이 함수가
// 돌아가면 두 소켓이 버려져 닫힌다.
async fn connection(relay: Rc<Relay>, listener: usize, client: TcpStream) {
    let _open = Open::new(&relay);
    let target = relay.targets[listener].addr;
    let backend = match timeout(relay.connect_timeout, TcpStream::connect(target)).await {
        Ok(Ok(backend)) => backend,
        Ok(Err(e)) => return eprintln!("connect {target}: {e}"),
        Err(_) => {
            return eprintln!(
                "connect {target}: timed out after {:?}",
                relay.connect_timeout
            )
        }
    };

    // 어느 방향으로든 바이트를 옮긴 poll이 있었는지.
    let moved = Cell::new(false);
    let mut up = pin!(forward(&client, &backend, relay.counters(), &moved));
    let mut down = pin!(forward(&backend, &client, relay.counters(), &moved));
    let mut done = [false; 2];
    // 유휴 제한 시간과 마지막 활동 시각, 그리고 그 기한까지 자는 타이머.
    let mut idle = relay.idle_timeout.map(|limit| {
        let now = Instant::now();
        (limit, now, sleep_until(now + limit))
    });

    // 두 방향을 한 태스크에서 함께 돌린다. 기다리는 방향을 poll하는 일은 시스템 콜 없이 표시 하나를
    // 보는 것이라 싸다.
    poll_fn(|cx| {
        for (at, direction) in [up.as_mut(), down.as_mut()].into_iter().enumerate() {
            if done[at] {
                continue;
            }
            match direction.poll(cx) {
                Poll::Ready(Ok(())) => done[at] = true,
                // 한쪽이 끊겼다. 어느 방향도 더 돌리지 않는다.
                Poll::Ready(Err(_)) => return Poll::Ready(()),
                Poll::Pending => {}
            }
        }
        if done == [true; 2] {
            return Poll::Ready(());
        }
        if let Some((limit, last_activity, timer)) = &mut idle {
            // 시각은 바이트를 옮긴 poll마다 한 번만 재고, 타이머는 건드리지 않는다.
            if moved.take() {
                *last_activity = Instant::now();
            }
            // 타이머가 울렸으면, 건 뒤에 바이트가 오갔는지에 따라 마지막 활동에서 다시 잰 기한까지
            // 다시 자거나 닫는다.
            while Pin::new(&mut *timer).poll(cx).is_ready() {
                let deadline = *last_activity + *limit;
                if deadline <= Instant::now() {
                    return Poll::Ready(());
                }
                *timer = sleep_until(deadline);
            }
        }
        Poll::Pending
    })
    .await
}

// `future`를 돌리면서 poll마다 걸린 시간을 `nanos`에 더한다.
async fn timed<F: Future>(future: F, nanos: &AtomicU64) -> F::Output {
    let mut future = pin!(future);
    poll_fn(|cx| {
        let started = Instant::now();
        let polled = future.as_mut().poll(cx);
        nanos.fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
        polled
    })
    .await
}

// `listener`번 `-pair`의 연결을 수락해 연결마다 태스크를 만든다. 이 태스크가 그 `-pair`의 그룹에 있으므로
// 만든 태스크도 그 그룹에 든다.
async fn serve(relay: Rc<Relay>, listener: usize) {
    loop {
        let client = match accept(listener).await {
            Ok((client, _peer)) => client,
            Err(e) => {
                eprintln!("accept on listener {listener}: {e}");
                continue;
            }
        };
        let relay = Rc::clone(&relay);
        // 손잡이를 버려도 태스크는 끝까지 돈다.
        if relay.stats {
            drop(spawn(async move {
                let nanos = &relay.counters().group_nanos[listener];
                timed(connection(Rc::clone(&relay), listener, client), nanos).await
            }));
        } else {
            drop(spawn(connection(relay, listener, client)));
        }
    }
}

// 1초마다 스레드 수, 스레드별 연결 수, 그 1초 동안의 전달 횟수와 `-pair`별로 쓴 시간을 찍는다.
// `handler_ms`는 그 1초 동안 모든 스레드가 그 `-pair`의 연결 태스크를 돌리는 데 쓴 시간(밀리초)의
// 합이고, `handler_pct`는 그 합에서 각 `-pair`가 차지한 비율이다. 둘 다 `-pair`를 준 순서다. 줄의 꼴은
// `redis_relay`와 같다.
//
// 태스크의 poll을 직접 잰 값이고, 런타임이 몫을 나눌 때 셈한 값이 아니다.
fn stats(counters: &[Counters]) -> ! {
    let pairs = counters[0].group_nanos.len();
    loop {
        std::thread::sleep(Duration::from_secs(1));
        let conns: Vec<String> = counters
            .iter()
            .map(|c| c.conns.load(Relaxed).to_string())
            .collect();
        let forwards: u64 = counters.iter().map(|c| c.forwards.swap(0, Relaxed)).sum();
        let spent: Vec<u64> = (0..pairs)
            .map(|pair| {
                let nanos = counters
                    .iter()
                    .map(|c| c.group_nanos[pair].swap(0, Relaxed));
                nanos.sum()
            })
            .collect();
        let total = spent.iter().sum::<u64>().max(1) as f64;
        let millis: Vec<String> = spent
            .iter()
            .map(|&nanos| format!("{:.1}", nanos as f64 / 1e6))
            .collect();
        let percent: Vec<String> = spent
            .iter()
            .map(|&nanos| format!("{:.1}", nanos as f64 * 100.0 / total))
            .collect();
        eprintln!(
            "stats threads={} conns={} forwards={} handler_ms={} handler_pct={}",
            counters.len(),
            conns.join(","),
            forwards,
            millis.join(","),
            percent.join(",")
        );
    }
}

struct Args {
    // (듣는 주소, 대상 주소, 몫)
    pairs: Vec<(String, String, u32)>,
    threads: usize,
    connect_timeout: Duration,
    idle_timeout: Option<Duration>,
    stats: bool,
    // 런타임의 차례 예산. 주지 않으면 런타임의 기본값이다.
    turn_budget: Option<usize>,
    // 스레드를 CPU에 놓는 법: -cpus면 그 목록, -auto면 자동 배치, 둘 다 없으면 고정하지 않는다.
    placement: Placement,
}

fn usage() -> ! {
    eprintln!(
        "usage: async_relay -pair LISTEN=TARGET[@SHARE] [-pair ...] -threads N \
         [-connect-timeout-ms MS] [-idle-timeout-s S] [-stats] [-turn-budget BYTES] \
         [-cpus LIST | -auto fill|interleave]\n\
         SHARE: share of the pair's group on every thread, 1..={MAX_SHARE} (default {DEFAULT_SHARE})\n\
         -stats: every second, per -pair in the order given, handler_ms = time the tasks of that \
         pair's connections ran summed over all threads, handler_pct = its part of the total; \
         measured by the example itself, not the runtime's share accounting\n\
         -turn-budget: bytes one task may read and write in one poll (default: the runtime's, 65536)\n\
         -cpus: comma-separated CPU numbers (e.g. 0,1,2,3); thread i is pinned to the i-th CPU\n\
         -auto: pin threads on CPUs chosen from the machine topology, NUMA nodes filled one by one \
         (fill) or taken in turn (interleave)"
    );
    std::process::exit(2)
}

fn parse() -> Args {
    // 정수 값을 하나 읽는다.
    fn number(value: Option<String>) -> u64 {
        value
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(|| usage())
    }
    // 쉼표로 나눈 CPU 번호 목록을 읽는다.
    fn cpu_list(value: Option<String>) -> Vec<usize> {
        value
            .and_then(|s| s.split(',').map(|n| n.parse().ok()).collect())
            .unwrap_or_else(|| usage())
    }
    // 자동 배치에서 NUMA 노드를 쓰는 순서를 읽는다.
    fn numa(value: Option<String>) -> Numa {
        match value.as_deref() {
            Some("fill") => Numa::Fill,
            Some("interleave") => Numa::Interleave,
            _ => usage(),
        }
    }
    let mut pairs = Vec::new();
    let mut threads = None;
    let mut connect_timeout_ms = 5000;
    let mut idle_timeout_s = 0;
    let mut stats = false;
    let mut turn_budget = None;
    let mut placement = Placement::Unpinned;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-pair" => {
                let value = args.next().unwrap_or_else(|| usage());
                // 몫은 라이브러리가 받는 범위여야 한다. 주지 않으면 기본 그룹의 처음 몫과 같다.
                let (pair, share) = match value.rsplit_once('@') {
                    Some((pair, share)) => (pair, share.parse().ok()),
                    None => (value.as_str(), Some(DEFAULT_SHARE)),
                };
                match (pair.split_once('='), share) {
                    (Some((listen, target)), Some(share))
                        if !listen.is_empty()
                            && !target.is_empty()
                            && (1..=MAX_SHARE).contains(&share) =>
                    {
                        pairs.push((listen.to_string(), target.to_string(), share));
                    }
                    _ => usage(),
                }
            }
            "-threads" => threads = args.next().and_then(|s| s.parse().ok()).filter(|&n| n >= 1),
            "-connect-timeout-ms" => connect_timeout_ms = number(args.next()),
            "-idle-timeout-s" => idle_timeout_s = number(args.next()),
            "-stats" => stats = true,
            "-turn-budget" => match usize::try_from(number(args.next())) {
                Ok(bytes) if bytes >= 1 => turn_budget = Some(bytes),
                _ => usage(),
            },
            "-cpus" | "-auto" if placement != Placement::Unpinned => usage(),
            "-cpus" => placement = Placement::Cpus(cpu_list(args.next())),
            "-auto" => placement = Placement::Auto(numa(args.next())),
            _ => usage(),
        }
    }
    match threads {
        Some(threads) if !pairs.is_empty() && connect_timeout_ms >= 1 => Args {
            pairs,
            threads,
            connect_timeout: Duration::from_millis(connect_timeout_ms),
            // 0이면 유휴 제한 시간을 쓰지 않는다.
            idle_timeout: (idle_timeout_s > 0).then(|| Duration::from_secs(idle_timeout_s)),
            stats,
            turn_budget,
            placement,
        },
        _ => usage(),
    }
}

// 시작 줄에 찍을 배치 이름.
fn placement_name(placement: &Placement) -> &'static str {
    match placement {
        Placement::Unpinned => "unpinned",
        Placement::Cpus(_) => "cpus",
        Placement::Auto(Numa::Fill) => "auto-fill",
        Placement::Auto(Numa::Interleave) => "auto-interleave",
        _ => "other",
    }
}

// 스레드마다 실제로 고정된 CPU를 쉼표로 잇는다. 고정되지 않은 스레드는 `-`, 하나도 없으면 `none`.
fn pinned(cpus: &[Option<usize>]) -> String {
    if cpus.iter().all(Option::is_none) {
        return "none".to_string();
    }
    cpus.iter()
        .map(|cpu| cpu.map_or("-".to_string(), |cpu| cpu.to_string()))
        .collect::<Vec<_>>()
        .join(",")
}

// 주소를 한 번 해석해 첫 주소를 쓴다.
fn resolve(addr: &str) -> io::Result<SocketAddr> {
    addr.to_socket_addrs()?.next().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("no address found for {addr}"),
        )
    })
}

fn main() -> io::Result<()> {
    let args = parse();
    let mut builder = Builder::new()
        .threads(args.threads)
        .placement(args.placement.clone());
    if let Some(bytes) = args.turn_budget {
        builder = builder.turn_budget(bytes);
    }
    let mut targets = Vec::with_capacity(args.pairs.len());
    for (listen, target, share) in &args.pairs {
        builder = builder.listen(resolve(listen)?);
        let addr = resolve(target)?;
        let share = *share;
        targets.push(Target { addr, share });
    }
    let targets: Arc<[Target]> = targets.into();
    let counters: Arc<[Counters]> = (0..args.threads)
        .map(|_| Counters::new(targets.len()))
        .collect();

    let runtime = {
        let (targets, counters) = (Arc::clone(&targets), Arc::clone(&counters));
        let (connect_timeout, idle_timeout) = (args.connect_timeout, args.idle_timeout);
        let stats = args.stats;
        // 시작 함수는 스레드마다 불린다. 그룹은 스레드마다 따로 만든다.
        corgio_async::start(builder, move |info| {
            let relay = Rc::new(Relay {
                targets: Arc::clone(&targets),
                counters: Arc::clone(&counters),
                thread: info.thread(),
                connect_timeout,
                idle_timeout,
                stats,
            });
            for (listener, target) in relay.targets.iter().enumerate() {
                // 대상마다 이 스레드의 그룹을 하나씩 만든다. 몫은 인자를 읽을 때 범위를 확인했다.
                let group = create_group(target.share).expect("share in range");
                spawn_in(group, serve(Rc::clone(&relay), listener));
            }
            // 스레드의 첫 태스크가 할 일은 없다. 받는 태스크들은 위에서 이미 만들었다.
            async {}
        })?
    };
    for (addr, target) in runtime.local_addrs().iter().zip(targets.iter()) {
        eprintln!(
            "async_relay threads={} listen={addr} target={} share={} connect_timeout={:?} \
             idle_timeout={:?} turn_budget={} placement={} cpus={}",
            args.threads,
            target.addr,
            target.share,
            args.connect_timeout,
            args.idle_timeout,
            args.turn_budget
                .map_or("default".to_string(), |bytes| bytes.to_string()),
            placement_name(&args.placement),
            pinned(runtime.cpus()),
        );
    }
    if args.stats {
        std::thread::spawn(move || stats(&counters));
    }
    runtime.join()
}
