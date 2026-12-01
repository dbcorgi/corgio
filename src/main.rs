// 스레드를 시작할 때 모두 만들어 두고 일이 없으면 재우는 스레드 풀로 도는 실험용 Redis 전달 프록시.
// 프로토콜은 해석하지 않고 바이트만 양쪽으로 복사한다. 그룹마다 mio Poll 하나를 그 그룹의 스레드들이
// 함께 쓰고, 잠든 스레드를 언제 깨울지는 pool::wake_check 한 곳에서만 정한다.
// OS를 직접 부르지 않고 소켓 감시는 모두 mio에 맡기므로 같은 소스가 리눅스·맥·윈도우에서 컴파일된다.
mod conn;
mod pool;
mod slab;

use pool::{Group, Rule};
use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

// 시작 줄에 찍는 I/O 계층 이름. Cargo.toml에 고정한 mio 버전과 같아야 한다.
const IO: &str = "mio-1.2.5";

struct Cfg {
    pairs: Vec<(String, String)>,
    groups: usize,
    threads: usize,
    wake: String,
    wake_limit_us: u64,
    wake_target_us: u64,
    wake_interval_ms: u64,
    rule: Rule,
    stats: bool,
}

// 연결을 그룹에 돌아가며 나눠 주는 프로세스 전체 순번.
static SEQ: AtomicUsize = AtomicUsize::new(0);

// 표준 라이브러리로 맺은 소켓을 mio 소켓으로 바꾼다. mio는 넘겨받은 소켓의 모드를 건드리지 않으므로
// 논블로킹으로 바꾸는 일은 여기서 한다.
fn into_mio(s: TcpStream) -> io::Result<mio::net::TcpStream> {
    s.set_nodelay(true)?;
    s.set_nonblocking(true)?;
    Ok(mio::net::TcpStream::from_std(s))
}

// 클라이언트를 받아 대상에 연결하고, 두 소켓을 그룹 하나에 맡긴다.
fn acceptor(ln: TcpListener, target: Vec<SocketAddr>, groups: &'static [Group]) {
    for client in ln.incoming() {
        let client = match client {
            Ok(s) => s,
            Err(e) => {
                eprintln!("accept: {e}");
                continue;
            }
        };
        let backend = match TcpStream::connect(&target[..]) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("connect {:?}: {e}", target);
                continue;
            }
        };
        let (Ok(client), Ok(backend)) = (into_mio(client), into_mio(backend)) else { continue };
        groups[SEQ.fetch_add(1, Relaxed) % groups.len()].add([client, backend]);
    }
}

fn stats(groups: &[Group], threads: usize) {
    loop {
        std::thread::sleep(Duration::from_secs(1));
        let mut gs = Vec::with_capacity(groups.len());
        let mut min_waits = Vec::with_capacity(groups.len());
        let mut idle0s = Vec::with_capacity(groups.len());
        let (mut conns, mut wakes, mut parks, mut polls, mut probes, mut events) = (0, 0, 0, 0, 0, 0);
        for (gi, g) in groups.iter().enumerate() {
            wakes += g.counters.wakes.swap(0, Relaxed);
            parks += g.counters.parks.swap(0, Relaxed);
            polls += g.counters.polls.swap(0, Relaxed);
            probes += g.counters.probes.swap(0, Relaxed);
            events += g.counters.events.swap(0, Relaxed);
            let mut st = g.st.lock().unwrap();
            conns += st.slab.len();
            gs.push(format!("{gi}:{}/{}/{}", st.active, st.parked.len(), st.queue.len()));
            min_waits.push(match st.min_wait {
                Some(w) => format!("{gi}:{w}"),
                None => format!("{gi}:-"),
            });
            idle0s.push(format!("{gi}:{}", std::mem::take(&mut st.idle0)));
        }
        // Delay 규칙일 때만 그룹별 현재 min_wait를 덧붙인다.
        let delay = match groups[0].rule {
            Rule::Delay { .. } => format!(" min_wait_us={}", min_waits.join(",")),
            _ => String::new(),
        };
        eprintln!(
            "stats groups={} threads={} conns={} g={} wakes={} parks={} polls={} probes={} events={} idle0={}{}",
            groups.len(),
            threads,
            conns,
            gs.join(","),
            wakes,
            parks,
            polls,
            probes,
            events,
            idle0s.join(","),
            delay
        );
    }
}

fn usage() -> ! {
    eprintln!(
        "usage: ownpool -pair LISTEN=TARGET [-pair ...] -groups G -threads T \
         -wake never|eager|acc|delay [-wake-limit-us L] [-wake-target-us U] \
         [-wake-interval-ms M] [-stats]"
    );
    std::process::exit(2)
}

fn parse() -> Cfg {
    // 1 이상의 정수 값을 하나 읽는다.
    fn num(v: Option<String>) -> u64 {
        v.and_then(|s| s.parse().ok()).filter(|&n| n >= 1).unwrap_or_else(|| usage())
    }
    let mut pairs = Vec::new();
    let (mut groups, mut threads, mut wake) = (None, None, None);
    let mut wake_limit_us = 10000;
    let mut wake_target_us = 5000;
    let mut wake_interval_ms = 100;
    let mut stats = false;
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "-pair" => match args.next().as_deref().and_then(|s| s.split_once('=')) {
                Some((l, t)) if !l.is_empty() && !t.is_empty() => pairs.push((l.into(), t.into())),
                _ => usage(),
            },
            "-groups" => groups = Some(num(args.next()) as usize),
            "-threads" => threads = Some(num(args.next()) as usize),
            "-wake" => wake = args.next(),
            "-wake-limit-us" => wake_limit_us = num(args.next()),
            "-wake-target-us" => wake_target_us = num(args.next()),
            "-wake-interval-ms" => wake_interval_ms = num(args.next()),
            "-stats" => stats = true,
            _ => usage(),
        }
    }
    let (Some(groups), Some(threads), Some(wake)) = (groups, threads, wake) else { usage() };
    let rule = match wake.as_str() {
        "never" => Rule::Never,
        "eager" => Rule::Eager,
        "acc" => Rule::Acc { limit: wake_limit_us, fixed: wake_limit_us / 100 },
        "delay" => Rule::Delay { target: wake_target_us, interval: wake_interval_ms * 1000 },
        _ => usage(),
    };
    if pairs.is_empty() {
        usage();
    }
    Cfg { pairs, groups, threads, wake, wake_limit_us, wake_target_us, wake_interval_ms, rule, stats }
}

fn main() {
    let cfg = parse();
    eprintln!(
        "ownpool groups={} threads={} wake={} wake_limit_us={} wake_target_us={} wake_interval_ms={} io={IO}",
        cfg.groups,
        cfg.threads,
        cfg.wake,
        cfg.wake_limit_us,
        cfg.wake_target_us,
        cfg.wake_interval_ms
    );
    // 대상 주소는 시작할 때 한 번 해석하고, 듣기 소켓도 미리 연다.
    let mut listeners = Vec::new();
    for (l, t) in &cfg.pairs {
        let target: Vec<SocketAddr> = match t.to_socket_addrs() {
            Ok(a) => a.collect(),
            Err(e) => {
                eprintln!("resolve {t}: {e}");
                std::process::exit(1)
            }
        };
        let ln = TcpListener::bind(l.as_str()).unwrap_or_else(|e| {
            eprintln!("listen {l}: {e}");
            std::process::exit(1)
        });
        listeners.push((ln, target));
    }
    // 그룹과 스레드는 프로세스가 끝날 때까지 살아 있으므로 그룹을 해제하지 않는다.
    let groups: &'static [Group] =
        Vec::leak((0..cfg.groups).map(|_| Group::new(cfg.threads, cfg.rule)).collect());
    for g in groups {
        for ti in 0..cfg.threads {
            std::thread::spawn(move || pool::worker(g, ti));
        }
    }
    if cfg.stats {
        std::thread::spawn(move || stats(groups, cfg.threads));
    }
    let handles: Vec<_> = listeners
        .into_iter()
        .map(|(ln, target)| std::thread::spawn(move || acceptor(ln, target, groups)))
        .collect();
    for h in handles {
        let _ = h.join();
    }
}
