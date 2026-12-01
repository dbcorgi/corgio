// 스레드 풀. 그룹마다 mio Poll 하나와 뮤텍스 하나, 시작할 때 만든 스레드들이 있다.
// 스레드는 처리 중이거나, 그룹에 하나뿐인 리스너로 Poll에 들어가 있거나, 잠들어 있다.
use crate::conn::{After, Conn};
use crate::slab::Slab;
use mio::net::TcpStream;
use mio::{Events, Poll, Registry};
use std::collections::VecDeque;
use std::io::ErrorKind;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

const MAX_EVENTS: usize = 1024;

// 그룹별 집계(stats가 읽고 0으로 되돌린다). 다른 그룹의 것과 캐시 줄을 나눠 쓰지 않도록
// 128바이트 경계에 맞춘다.
#[derive(Default)]
#[repr(align(128))]
pub struct Counters {
    // wake_one이 실제로 스레드를 깨운 횟수.
    pub wakes: AtomicUsize,
    // 스레드가 잠든 횟수.
    pub parks: AtomicUsize,
    // 기다리는 poll에서 돌아온 횟수.
    pub polls: AtomicUsize,
    // 기다리지 않는 poll이 이벤트를 받아 온 횟수.
    pub probes: AtomicUsize,
    // 처리한 이벤트 수.
    pub events: AtomicUsize,
}

// 잠든 스레드를 깨우는 규칙. 시간 값은 모두 마이크로초이고, Acc의 fixed는 limit/100이다.
#[derive(Clone, Copy)]
pub enum Rule {
    Never,
    Eager,
    Acc { limit: u64, fixed: u64 },
    Delay { target: u64, interval: u64 },
}

// 큐에 들어가는 일 하나: 어느 연결의 어느 쪽을 처리할지.
pub struct Task {
    conn: Arc<Conn>,
    side: usize,
}

// 그룹 뮤텍스가 지키는 상태.
pub struct GState {
    // 처리할 일이 됐지만 아직 아무도 가져가지 않은 것과, 그것이 큐에 들어온 시각.
    pub queue: VecDeque<(Task, Instant)>,
    // 이 그룹의 연결 표.
    pub slab: Slab,
    // Poll에 들어가 있는 스레드가 있는가.
    listener: bool,
    // 이벤트를 처리하는 중인 스레드 수.
    pub active: usize,
    // 잠든 스레드 번호. 맨 뒤가 가장 최근에 잠든 스레드다.
    pub parked: Vec<usize>,
    // 스레드별 깨움 표시. 조건 변수가 까닭 없이 깨어나는 경우를 걸러 낸다.
    woken: Vec<bool>,
    // Acc 규칙의 누적값.
    acc: u64,
    // Delay 규칙의 구간 시작 시각과, 이 구간에서 큐를 비운 이벤트들이 기다린 시간 가운데 가장 짧은 값.
    // 구간 시계는 처리 중인 스레드가 있을 때만 흐른다. paused_at은 처리 중인 스레드가 0이 된 시각이다.
    interval_start: Instant,
    pub min_wait: Option<u64>,
    paused_at: Instant,
    // 처리 중인 스레드가 0이 된 횟수(stats가 읽고 0으로 되돌린다).
    pub idle0: usize,
}

pub struct Group {
    // 그룹의 Poll. Poll::poll이 &mut를 요구하므로 뮤텍스에 넣어 두고 리스너가 된 스레드만 잠근다.
    poll: Mutex<Poll>,
    // 같은 Poll에 이어진 등록 창구. 리스너가 Poll에 들어가 있는 동안에도 다른 스레드가 쓴다.
    registry: Registry,
    pub rule: Rule,
    pub st: Mutex<GState>,
    // 스레드마다 하나. 늘 st 뮤텍스와 함께 쓴다.
    cvs: Vec<Condvar>,
    pub counters: Counters,
}

impl Group {
    // 스레드는 모두 처리 중 상태에서 출발해 곧바로 next_event로 들어간다.
    pub fn new(threads: usize, rule: Rule) -> Group {
        let poll = Poll::new().expect("Poll::new");
        let registry = poll.registry().try_clone().expect("Registry::try_clone");
        let now = Instant::now();
        Group {
            poll: Mutex::new(poll),
            registry,
            rule,
            st: Mutex::new(GState {
                queue: VecDeque::new(),
                slab: Slab::default(),
                listener: false,
                active: threads,
                parked: Vec::with_capacity(threads),
                woken: vec![false; threads],
                acc: 0,
                interval_start: now,
                min_wait: None,
                paused_at: now,
                idle0: 0,
            }),
            cvs: (0..threads).map(|_| Condvar::new()).collect(),
            counters: Counters::default(),
        }
    }

    // 맺어진 두 소켓(클라이언트, 백엔드)을 이 그룹에 맡긴다. 연결은 그룹을 떠나지 않는다.
    // 등록하자마자 이벤트가 올 수 있고 이벤트는 그룹 뮤텍스를 쥐고 표에서 찾으므로,
    // 표에 넣을 때까지 뮤텍스를 쥐고 있어야 그 이벤트가 버려지지 않는다.
    pub fn add(&'static self, socks: [TcpStream; 2]) {
        let mut st = self.st.lock().unwrap();
        let key = st.slab.vacant();
        match Conn::new(&self.registry, key, socks) {
            Ok(conn) => st.slab.insert(key, Arc::new(conn)),
            Err(e) => {
                st.slab.remove(key);
                eprintln!("register: {e}");
            }
        }
    }

    // 연결을 표에서 뺀다. 표의 참조는 뮤텍스를 놓은 뒤에 버린다. 그것이 마지막 참조면
    // 거기서 등록이 풀리고 소켓이 닫힌다.
    fn remove(&self, key: usize) {
        let conn = self.st.lock().unwrap().slab.remove(key);
        drop(conn);
    }
}

// later - earlier를 마이크로초로. 뮤텍스를 잡기 전에 잰 시각은 비교 대상보다 이를 수 있어 0에서 멈춘다.
fn micros(later: Instant, earlier: Instant) -> u64 {
    later.saturating_duration_since(earlier).as_micros() as u64
}

// 가장 최근에 잠든 스레드를 깨운다. 잠든 스레드가 없으면 아무 일도 하지 않는다.
fn wake_one(g: &Group, st: &mut GState) {
    if let Some(ti) = st.parked.pop() {
        st.woken[ti] = true;
        g.cvs[ti].notify_one();
        g.counters.wakes.fetch_add(1, Relaxed);
    }
}

// 깨우기 규칙. 이벤트를 하나 가져갈 때마다 그룹 뮤텍스를 쥔 채 부른다.
// len은 방금 가져간 이벤트를 뺀 큐 길이, d는 이 스레드가 직전 점검 뒤로 일한 시간,
// wait는 가져간 이벤트가 큐에서 기다린 시간이다(리스너가 직접 가져간 첫 이벤트는 0).
// Acc는 Erlang ERTS의 wakeup_other_check를 옮긴 것이고, Delay는 CoDel처럼 한 구간에서 가장 잘 풀린
// 경우조차 target보다 오래 기다렸으면 깨운다.
fn wake_check(g: &Group, st: &mut GState, len: u64, d: u64, now: Instant, wait: u64) {
    match g.rule {
        Rule::Never => {}
        Rule::Eager => {
            if len >= 1 {
                wake_one(g, st);
            }
        }
        Rule::Acc { limit, fixed } => {
            if len < 1 {
                st.acc = st.acc.saturating_sub(d);
            } else {
                st.acc += len * d + fixed;
                if st.acc > limit {
                    wake_one(g, st);
                    st.acc = 0;
                }
            }
        }
        Rule::Delay { target, interval } => {
            if len == 0 {
                st.min_wait = Some(st.min_wait.map_or(wait, |m| m.min(wait)));
            }
            if micros(now, st.interval_start) >= interval {
                // 구간 내내 큐가 한 번도 비지 않았거나, 비었더라도 가장 짧은 대기가 target을 넘었다.
                if st.min_wait.map_or(true, |m| m > target) {
                    wake_one(g, st);
                }
                st.interval_start = now;
                st.min_wait = None;
            }
        }
    }
}

// 처리 중 상태에서 빠진다. 리스너가 Poll에서 정말로 기다리게 될 때와 스레드가 잠들 때만 부른다.
// 처리 중인 스레드가 하나도 없게 되면 쉬는 동안이 판정에 들어가지 않도록
// Acc는 누적값을 비우고 Delay는 구간 시계를 멈춘다.
fn leave_active(g: &Group, st: &mut GState) {
    st.active -= 1;
    if st.active > 0 {
        return;
    }
    st.idle0 += 1;
    match g.rule {
        Rule::Never | Rule::Eager => {}
        Rule::Acc { .. } => st.acc = 0,
        Rule::Delay { .. } => st.paused_at = Instant::now(),
    }
}

// 처리 중 상태로 들어간다. 처리 중인 스레드가 0에서 1이 되면 Delay의 구간 시계를 다시 돌린다.
// 멈춰 있던 시간만큼 구간 시작을 뒤로 민다.
fn enter_active(g: &Group, st: &mut GState, now: Instant) {
    st.active += 1;
    if st.active == 1 {
        if let Rule::Delay { .. } = g.rule {
            st.interval_start += now.saturating_duration_since(st.paused_at);
        }
    }
}

// Poll에서 이벤트를 받는다. timeout이 0이면 기다리지 않고(하나도 없을 수 있다),
// None이면 하나라도 올 때까지 기다린다. mio는 신호로 끊긴 poll을 다시 부르지 않으므로 여기서 다시 부른다.
fn poll_events(poll: &mut Poll, events: &mut Events, timeout: Option<Duration>) {
    loop {
        match poll.poll(events, timeout) {
            Ok(()) => return,
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => panic!("poll: {e}"),
        }
    }
}

// Poll이 돌려준 묶음을 연결의 쪽 상태에 전한다. 그 결과 처리할 일이 된 쪽 가운데 첫째는 돌려주고
// 나머지는 묶음 시각과 함께 큐에 넣는다. 표에 없는 토큰은 닫힌 연결의 늦은 이벤트이므로 버린다.
fn dispatch(st: &mut GState, events: &Events, now: Instant) -> Option<Task> {
    let GState { slab, queue, .. } = st;
    let mut first = None;
    for ev in events {
        let Some((conn, sock)) = slab.get(ev.token().0) else { continue };
        let queued = conn.notify(sock, ev);
        for side in (0..2).filter(|&side| queued[side]) {
            let task = Task { conn: conn.clone(), side };
            if first.is_none() {
                first = Some(task);
            } else {
                queue.push_back((task, now));
            }
        }
    }
    first
}

// 리스너가 되어 Poll에서 이벤트를 받고, 첫 일을 돌려주며 나머지는 큐에 넣는다.
// 큐가 비었고 리스너가 없을 때 그룹 뮤텍스를 쥔 채 부른다. listener 표시는 들어와서 나갈 때까지
// 켜져 있으므로 Poll을 쥐는 스레드는 늘 하나다.
// 먼저 기다리지 않고 살펴본다. 받은 것이 있으면 이 스레드는 쉰 적이 없으므로 처리 중 상태 그대로이고,
// 직전 점검 뒤의 시간이 모두 일한 시간이다. 받은 것이 없을 때만 처리 중 상태에서 빠져 기다리고,
// 돌아오면 직전 점검 시각을 지금으로 옮겨 기다린 시간이 일한 시간으로 세어지지 않게 한다.
// 받은 이벤트가 모두 처리할 일이 되지 못했으면(닫힌 연결, 이미 처리 중인 쪽 등) None을 돌려준다.
fn listen<'a>(
    g: &'a Group,
    mut st: MutexGuard<'a, GState>,
    last: &mut Instant,
    events: &mut Events,
) -> (MutexGuard<'a, GState>, Option<Task>) {
    st.listener = true;
    drop(st);
    let mut poll = g.poll.lock().unwrap();
    poll_events(&mut poll, events, Some(Duration::ZERO));
    let slept = events.is_empty();
    if slept {
        leave_active(g, &mut g.st.lock().unwrap());
        poll_events(&mut poll, events, None);
    }
    drop(poll);
    let now = Instant::now();
    let mut st = g.st.lock().unwrap();
    if slept {
        enter_active(g, &mut st, now);
        g.counters.polls.fetch_add(1, Relaxed);
        *last = now;
    } else {
        g.counters.probes.fetch_add(1, Relaxed);
    }
    st.listener = false;
    let first = dispatch(&mut st, events, now);
    if first.is_some() {
        let len = st.queue.len() as u64;
        wake_check(g, &mut st, len, micros(now, *last), now, 0);
        *last = now;
    }
    (st, first)
}

// 큐가 비었고 리스너가 있을 때 대기 스택에 올라가 누가 깨울 때까지 잠든다.
// 깨어나면 직전 점검 시각을 지금으로 옮겨 잠든 시간이 일한 시간으로 세어지지 않게 한다.
fn park<'a>(
    g: &'a Group,
    mut st: MutexGuard<'a, GState>,
    ti: usize,
    last: &mut Instant,
) -> MutexGuard<'a, GState> {
    st.woken[ti] = false;
    st.parked.push(ti);
    leave_active(g, &mut st);
    g.counters.parks.fetch_add(1, Relaxed);
    while !st.woken[ti] {
        st = g.cvs[ti].wait(st).unwrap();
    }
    *last = Instant::now();
    enter_active(g, &mut st, *last);
    st
}

// 다음에 처리할 일을 고른다. 큐에 있으면 그것을, 없으면 리스너가 되어 Poll에서 받고,
// 리스너가 이미 있으면 잠든다. last는 이 스레드가 직전에 깨우기 규칙을 점검한 시각이다.
// again은 방금 처리한 쪽이 한 차례의 상한을 채워 다시 줄을 서야 할 때의 그 일이다. 큐 맨 뒤에 넣는다.
fn next_event(
    g: &Group,
    ti: usize,
    last: &mut Instant,
    events: &mut Events,
    again: Option<Task>,
) -> Task {
    let mut st = g.st.lock().unwrap();
    if let Some(task) = again {
        st.queue.push_back((task, Instant::now()));
    }
    loop {
        if let Some((task, queued_at)) = st.queue.pop_front() {
            let now = Instant::now();
            let len = st.queue.len() as u64;
            wake_check(g, &mut st, len, micros(now, *last), now, micros(now, queued_at));
            *last = now;
            return task;
        }
        if st.listener {
            st = park(g, st, ti, last);
            continue;
        }
        let (guard, first) = listen(g, st, last, events);
        if let Some(task) = first {
            return task;
        }
        st = guard;
    }
}

// 일 하나를 처리한다. 다시 줄을 서야 하면 그 일을 돌려준다.
fn handle(g: &Group, task: Task) -> Option<Task> {
    match task.conn.run(task.side) {
        After::Idle => None,
        After::Requeue => Some(task),
        After::Close => {
            g.remove(task.conn.key());
            None
        }
    }
}

// 그룹 g의 ti번 스레드. 끝나지 않는다.
pub fn worker(g: &Group, ti: usize) {
    let mut last = Instant::now();
    let mut events = Events::with_capacity(MAX_EVENTS);
    let mut again = None;
    loop {
        let task = next_event(g, ti, &mut last, &mut events, again.take());
        g.counters.events.fetch_add(1, Relaxed);
        again = handle(g, task);
    }
}
