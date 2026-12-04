//! poll 길의 루프. 스레드는 자기 Poll 하나를 혼자 쓴다.
//!
//! 한 바퀴는 이렇다: Poll에서 이벤트 묶음을 받고(전할 완료, 읽을 소켓, 요청한 차례, 메시지, 수락할 연결이
//! 남았으면 기다리지 않는다), 멈춤을 보고, 기한이 된 타이머를 울리고, 이벤트로 소켓의 표시를 올려 걸린 요청을
//! 나아가게 하고, 리슨 소켓에서 수락하고, 메시지를 상한까지 꺼내고, 받기가 걸린 소켓을 읽고(소켓마다 버퍼
//! 하나까지, 받기가 걸린 그룹이 둘 이상이면 몫대로), 완료를 상한까지 전한 뒤, 그 바퀴에 핸들러에 무엇이든
//! 전했으면 `after_completions`를 부른다.
//!
//! 기다리기와 메시지 상한은 `wait`의 것(`wait::wait`, `wait::poll_timeout`, `INBOX_BATCH`)을 쓴다. 멈춤 표시는
//! Poll에서 돌아온 직후에만 본다.
//!
//! 버퍼 풀이 쓰지 않는 메모리를 돌려주려고 시계를 원하면(`Pool::release_deadline`), 타이머가 있을 때와 같은
//! 자리에서 시계를 읽고 기다리기를 그 시각까지로 줄인다. 원하지 않으면 시계를 읽지 않는다.

use crate::buf::{Buffers, Sizes, Store};
use crate::handle::{Handle, Mail};
use crate::handler::{Backend, Context, Handler};
use crate::listen::{self, Accept, Listener, ACCEPT_BATCH, ACCEPT_RETRY_DELAY};
use crate::poll::pool::Pool;
use crate::poll::socks::Socks;
use crate::poll::wait::{self, Seat, INBOX_BATCH, WAKER};
use crate::release;
use crate::timers::{self, Owner, Timers};
use mio::net::TcpStream;
use mio::{Events, Token};
use std::io;
use std::rc::Rc;
use std::sync::mpsc::Receiver;

// 한 바퀴에 전하는 완료 수의 상한. 넘으면 남은 것은 기다리지 않고 다음 바퀴에 전한다. io_uring 길도 같은 값을
// 쓴다.
pub(crate) const COMPLETION_BATCH: usize = 256;

#[cfg(test)]
thread_local! {
    /// 이 스레드의 완료 poll 루프가 Poll에서 돌아온 횟수. 헛돌지 않는지 테스트가 본다.
    pub(crate) static POLL_WAKEUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// 몫을 나누는 바퀴에서 그룹 큐가 소켓을 꺼낸 횟수. 나누지 않아야 할 때 나누지 않는지 테스트가 본다.
    pub(crate) static SHARE_POPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// 몫을 나누는 바퀴 하나에 받은 바이트의 최댓값. 바퀴의 상한이 걸리는지 테스트가 본다.
    pub(crate) static ROUND_BYTES_MAX: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// 몫을 나누는 바퀴 가운데 받은 바이트가 한 바퀴의 상한(`flows::R`)에 이른 바퀴의 수와, 그 바퀴들에서
    /// 그룹마다 받은 바이트. 몫대로 나뉘는지를 쓰는 쪽의 속도와 상관없이 포화된 바퀴만으로 테스트가 본다.
    pub(crate) static FULL_ROUNDS: std::cell::RefCell<(usize, Vec<(crate::Group, usize)>)> =
        const { std::cell::RefCell::new((0, Vec::new())) };
    /// 이 스레드의 읽기마다 (채우려고 꺼낸 버퍼 수, 읽은 바이트, 막혔거나 오류면 0). 꽉 찬 읽기 다음에 버퍼를 여러
    /// 개 채우는지 테스트가 본다.
    pub(crate) static READS: std::cell::RefCell<Vec<(usize, usize)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

// 리슨 소켓의 토큰. 자리 번호 부분이 u32::MAX라 소켓 번호(`Sock`)와 겹치지 않고, 세대 부분이 이 스레드의 리슨
// 소켓 목록에서의 위치라 waker(`usize::MAX`)와도 겹치지 않는다.
fn listener_token(at: usize) -> Token {
    Token(at << 32 | u32::MAX as usize)
}

fn listener_at(token: Token) -> Option<usize> {
    (token.0 as u32 == u32::MAX).then_some(token.0 >> 32)
}

struct Listening {
    listener: Listener,
    // 수락에 실패해 재시도 타이머를 기다린다.
    paused: bool,
    // 수락할 연결이 남았을 수 있다.
    again: bool,
}

/// 스레드 하나의 루프를 돌리는 데 필요한 것. 스레드를 띄우기 전에 만든다.
pub(crate) struct Thread<M> {
    seat: Seat<M>,
    handle: Handle<M>,
    thread: usize,
    event_capacity: usize,
    count_sources: bool,
    sizes: Sizes,
    listeners: Vec<Listener>,
}

/// 스레드 안에서 버퍼 묶음까지 만든 것.
pub(crate) struct Prepared<M> {
    thread: Thread<M>,
    pool: Rc<Pool>,
}

impl<M> Thread<M> {
    pub(crate) fn new(
        seat: Seat<M>,
        handle: Handle<M>,
        thread: usize,
        event_capacity: usize,
        count_sources: bool,
        sizes: Sizes,
    ) -> Thread<M> {
        Thread {
            seat,
            handle,
            thread,
            event_capacity,
            count_sources,
            sizes,
            listeners: Vec::new(),
        }
    }

    /// 리슨 소켓을 이 스레드의 Poll에 등록한다.
    pub(crate) fn listen(&mut self, mut listener: Listener) -> io::Result<()> {
        let token = listener_token(self.listeners.len());
        listener.register_token(self.seat.poll.registry(), token)?;
        self.listeners.push(listener);
        Ok(())
    }

    /// 스레드 안의 준비: 버퍼 묶음을 만든다. Linux·macOS에서 버퍼 메모리의 주소 공간을 잡지 못하면 그 오류다.
    pub(crate) fn prepare(self) -> io::Result<Prepared<M>> {
        let pool = Rc::new(Pool::new(self.sizes)?);
        Ok(Prepared { thread: self, pool })
    }
}

impl<M> Prepared<M> {
    /// 이 스레드의 핸들러를 만들고 런타임이 멈출 때까지 루프를 돈다. 돌아갈 때 핸들러가 먼저 버려지고, 그
    /// 뒤에 소켓 표(열린 소켓을 닫는다), 버퍼 묶음, Poll 순서로 버려진다.
    pub(crate) fn run<H, F>(self, cpu: Option<usize>, factory: F) -> io::Result<()>
    where
        H: Handler<Message = M>,
        F: FnOnce(&mut Context<'_, M>) -> H,
    {
        let Prepared { thread, pool } = self;
        let Thread {
            seat,
            handle,
            thread,
            event_capacity,
            count_sources,
            sizes: _,
            listeners,
        } = thread;
        // 나중에 선언한 것이 먼저 버려진다.
        let Seat { mut poll, inbox } = seat;
        let mut events = Events::with_capacity(event_capacity);
        let mut timers = Timers::default();
        let mut socks = Socks::new(poll.registry().try_clone()?, Rc::clone(&pool));
        let buffers = Buffers {
            store: Store::Poll(Rc::clone(&pool)),
        };
        let mut listening: Vec<Listening> = listeners
            .into_iter()
            .map(|listener| Listening {
                listener,
                paused: false,
                again: false,
            })
            .collect();
        let mut handler = factory(&mut Context {
            backend: Backend::Poll(&mut socks),
            buffers: &buffers,
            timers: &mut timers,
            handle: &handle,
            thread,
            cpu,
            count_sources,
        });
        // 메시지 큐에 아직 꺼내지 않은 메시지가 있을 수 있는가.
        let mut mail_pending = false;
        loop {
            let busy =
                socks.busy() || mail_pending || listening.iter().any(|at| at.again && !at.paused);
            let release_at = pool.release_deadline();
            let timeout =
                wait::poll_timeout(busy, release::earliest(timers.next_deadline(), release_at));
            wait::wait(&mut poll, &mut events, timeout)?;
            #[cfg(test)]
            POLL_WAKEUPS.with(|wakeups| wakeups.set(wakeups.get() + 1));
            if handle.is_stopped() {
                return Ok(());
            }
            // 지난 바퀴에 요청한 차례는 이번 바퀴의 after_completions로 온다.
            let mut delivered = socks.take_turn();
            let mut cx = Context {
                backend: Backend::Poll(&mut socks),
                buffers: &buffers,
                timers: &mut timers,
                handle: &handle,
                thread,
                cpu,
                count_sources,
            };

            // 기한이 된 타이머를 기한 순으로 울린다. 울리는 동안 건 타이머는 다음 바퀴에 울린다. 타이머가 없고
            // 풀도 시계를 원하지 않으면 시계를 읽지 않는다.
            if cx.timers.next_deadline().is_some() || release_at.is_some() {
                let now = timers::now();
                if release_at.is_some() {
                    release::report(thread, pool.release_due(now));
                }
                cx.timers.collect_due(now);
                while let Some((timer, owner)) = cx.timers.next_due() {
                    match owner {
                        Owner::Handler(data) => {
                            handler.timer(&mut cx, timer, data);
                            delivered = true;
                        }
                        Owner::ListenRetry(at) => {
                            listening[at].paused = false;
                            listening[at].again = true;
                        }
                    }
                }
            }

            for event in events.iter() {
                let token = event.token();
                if token == WAKER {
                    mail_pending = true;
                } else if let Some(at) = listener_at(token) {
                    listening[at].again = true;
                } else {
                    cx.socks().event(event);
                }
            }

            for (at, listening) in listening.iter_mut().enumerate() {
                if listening.again && !listening.paused {
                    delivered |= accept(&mut handler, &mut cx, at, listening);
                }
            }

            if mail_pending {
                let (pending, opened) = open_mail(&inbox, &mut handler, &mut cx);
                mail_pending = pending;
                delivered |= opened;
            }

            cx.socks().read_round();

            for _ in 0..COMPLETION_BATCH {
                let Some(finished) = cx.socks().pop() else {
                    break;
                };
                handler.completed(&mut cx, finished.token, finished.completion);
                delivered = true;
            }

            if delivered {
                handler.after_completions(&mut cx);
            }
        }
    }
}

/// 리슨 소켓의 한 차례. 수락할 연결이 없을 때까지 수락하되, 상한만큼 수락했으면 다음 바퀴에 마저 한다. 이
/// 스레드가 맡을 연결은 소켓 표에 넣어 핸들러에 주고, 아니면 그 스레드의 메시지 큐에 넣는다. 연결 하나에
/// 그치지 않는 오류가 나면 재시도 타이머를 걸어 그때까지 쉬고 핸들러에 알린다. 핸들러를 불렀으면 `true`다.
fn accept<H: Handler>(
    handler: &mut H,
    cx: &mut Context<'_, H::Message>,
    at: usize,
    listening: &mut Listening,
) -> bool {
    let index = listening.listener.index();
    let mut delivered = false;
    listening.again = false;
    for _ in 0..ACCEPT_BATCH {
        match listening
            .listener
            .accept_one(cx.handle, cx.thread, cx.count_sources)
        {
            Accept::Local(stream) => {
                deliver(handler, cx, index, stream);
                delivered = true;
            }
            Accept::Remote { thread, stream } => {
                listen::hand_over(cx.handle, cx.count_sources, thread, index, stream)
            }
            Accept::Drained => return delivered,
            Accept::Skipped => {}
            Accept::Failed(error) => {
                let retry_at = timers::now() + ACCEPT_RETRY_DELAY;
                cx.timers.set(Some(retry_at), Owner::ListenRetry(at));
                listening.paused = true;
                handler.accept_error(cx, index, error);
                return true;
            }
        }
    }
    listening.again = true;
    delivered
}

/// 이 스레드가 맡은 연결을 소켓 표에 넣고 핸들러에 준다.
fn deliver<H: Handler>(
    handler: &mut H,
    cx: &mut Context<'_, H::Message>,
    listener: usize,
    stream: TcpStream,
) {
    match cx.adopt(stream) {
        Ok(sock) => handler.accepted(cx, listener, sock),
        Err(error) => handler.accept_error(cx, listener, error),
    }
}

/// 메시지 큐에서 상한까지 꺼내 핸들러에 준다. 상한을 채워 메시지가 남았을 수 있으면 첫째 값이 `true`이고,
/// 핸들러를 불렀으면 둘째 값이 `true`다. io_uring 길의 루프도 이것을 쓴다(그 길에는 `Mail::Accepted`가 오지
/// 않는다).
pub(crate) fn open_mail<H: Handler>(
    inbox: &Receiver<Mail<H::Message>>,
    handler: &mut H,
    cx: &mut Context<'_, H::Message>,
) -> (bool, bool) {
    let mut opened = false;
    for _ in 0..INBOX_BATCH {
        match inbox.try_recv() {
            Ok(Mail::Accepted { listener, stream }) => {
                // 보낸 스레드가 이 스레드의 셈에 미리 더해 둔 연결이다. 소켓 표에 넣으면 다시 더해진다.
                if cx.count_sources {
                    cx.handle.remove_source(cx.thread);
                }
                deliver(handler, cx, listener, stream);
            }
            Ok(Mail::Message(message)) => handler.message(cx, message),
            // 비었다. 보내는 쪽 끝은 이 스레드의 손잡이도 갖고 있으므로 끊기는 일은 없다.
            Err(_) => return (false, opened),
        }
        opened = true;
    }
    (true, opened)
}

#[cfg(test)]
mod tests {
    use super::POLL_WAKEUPS;
    // 모두 poll 루프의 셈(`POLL_WAKEUPS`)과 poll 길의 약속(`Balance`)을 보므로 `Io::Poll`로 띄운다. `uring`
    // 기능이 켜진 Linux에서는 `Io::Auto`가 io_uring 길을 고르기 때문이다.
    use crate::{Balance, Builder, Io, Runtime, TimerId};
    use crate::{Buf, Completion, Context, Handler, Sock};
    use std::io::Write;
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::Ordering::Relaxed;
    use std::sync::mpsc::{self, Receiver, Sender};
    use std::thread;
    use std::time::Duration;

    const TIMEOUT: Duration = Duration::from_secs(10);
    // 한가한 동안 깨도 되는 횟수의 상한. 이유 없는 이벤트 한두 번과 물음 때문에 깬 한 번은 약속에 어긋나지
    // 않는다. 헛도는 루프는 이 시간에 수천 번 깬다.
    const IDLE_WAKEUPS: usize = 4;

    type Work = dyn for<'a> FnOnce(&mut Probe, &mut Context<'a, Job>) + Send;

    struct Job(Box<Work>);

    // 받은 연결에 연속 받기를 걸고, 받은 것을 알리는 핸들러. 스레드에서 할 일은 메시지로 보낸다.
    struct Probe {
        seen: Sender<Vec<u8>>,
        held: Vec<Buf>,
        // 받은 연결.
        socks: Vec<Sock>,
    }

    impl Handler for Probe {
        type Message = Job;

        fn accepted(&mut self, cx: &mut Context<'_, Job>, _listener: usize, sock: Sock) {
            self.socks.push(sock);
            cx.recv(sock, 0);
        }

        fn completed(&mut self, cx: &mut Context<'_, Job>, _token: u64, completion: Completion) {
            if let Completion::Recv(Ok(Some(buf)), _) = completion {
                self.seen.send(cx.bytes(&buf).to_vec()).unwrap();
                cx.release(buf);
            }
        }

        fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
            (job.0)(self, cx);
        }
    }

    fn start(builder: Builder) -> (Runtime<Job>, Receiver<Vec<u8>>) {
        let (seen, seen_rx) = mpsc::channel();
        let runtime = builder
            .start(move |_cx| Probe {
                seen: seen.clone(),
                held: Vec::new(),
                socks: Vec::new(),
            })
            .unwrap();
        (runtime, seen_rx)
    }

    fn call<R: Send + 'static>(
        runtime: &Runtime<Job>,
        thread: usize,
        f: impl FnOnce(&mut Probe, &mut Context<'_, Job>) -> R + Send + 'static,
    ) -> R {
        let (reply, answer) = mpsc::channel();
        let job = Job(Box::new(move |probe, cx| reply.send(f(probe, cx)).unwrap()));
        assert!(runtime.handle().send(thread, job).is_ok());
        answer.recv_timeout(TIMEOUT).unwrap()
    }

    /// B-9. 잡는 결함: 꽉 찬 읽기 다음에도 버퍼 하나씩 읽거나, 덜 찬 읽기 다음에도 여러 개를 채우거나, 여러 버퍼의
    /// 완료 차례가 바뀐다. 큰 전송을 받으며 읽기마다 (채우려고 꺼낸 버퍼 수, 읽은 바이트)를 본다.
    #[test]
    fn a_full_read_is_followed_by_a_multi_buffer_read() {
        const LEN: usize = 8 << 20;
        let (runtime, seen) = start(
            Builder::new()
                .io(Io::Poll)
                .threads(1)
                .listen("127.0.0.1:0".parse().unwrap()),
        );
        let (size, many) = call(&runtime, 0, |_probe, cx| {
            let sizes = match &cx.buffers.store {
                crate::buf::Store::Poll(pool) => pool.sizes(),
                #[cfg(all(target_os = "linux", feature = "uring"))]
                crate::buf::Store::Uring(_) => unreachable!("the poll path"),
            };
            super::READS.with(|reads| reads.borrow_mut().clear());
            (sizes.buffer, sizes.read / sizes.buffer)
        });
        let mut client = TcpStream::connect(runtime.local_addrs()[0]).unwrap();
        let data: Vec<u8> = (0..LEN).map(|at| (at % 251) as u8).collect();
        let sent = data.clone();
        let writer = thread::spawn(move || client.write_all(&sent).unwrap());
        let mut got = Vec::with_capacity(LEN);
        while got.len() < LEN {
            got.extend(seen.recv_timeout(TIMEOUT).unwrap());
        }
        writer.join().unwrap();
        assert!(got == data, "the bytes differ");
        let reads = call(&runtime, 0, |_probe, _cx| super::READS.take());
        let mut multi = 0;
        for pair in reads.windows(2) {
            let ((want, read), (next, _)) = (pair[0], pair[1]);
            let expected = if read == want * size { many } else { 1 };
            assert_eq!(
                next, expected,
                "after a read of {read} bytes into {want} buffers"
            );
            if next == many && pair[1].1 == many * size {
                multi += 1;
            }
        }
        assert!(
            multi > 0,
            "no full multi-buffer read in {} reads",
            reads.len()
        );
        runtime.stop();
        runtime.join().unwrap();
    }

    // 잠든 스레드가 Poll에서 돌아온 횟수. 먼저 잠들 시간을 준다. 물음 때문에 스레드는 한 번 깬다.
    fn wakeups(runtime: &Runtime<Job>) -> usize {
        thread::sleep(Duration::from_millis(50));
        call(runtime, 0, |_probe, _cx| POLL_WAKEUPS.get())
    }

    // 받기가 걸린 한가한 연결이 스레드를 깨우지 않는다. Windows에서는 `mio`가 `WouldBlock`마다 등록된 방향을
    // 모두 다시 켜므로, 런타임이 막힌 쪽을 다시 해 보면 쓰기 이벤트가 끝없이 온다(`socks`의 모듈 문서).
    #[test]
    fn an_idle_connection_with_a_receive_does_not_spin() {
        let (runtime, seen) = start(
            Builder::new()
                .io(Io::Poll)
                .threads(1)
                .listen("127.0.0.1:0".parse().unwrap()),
        );
        let mut client = TcpStream::connect(runtime.local_addrs()[0]).unwrap();
        client.write_all(b"x").unwrap();
        assert_eq!(seen.recv_timeout(TIMEOUT).unwrap(), b"x");

        let before = wakeups(&runtime);
        thread::sleep(Duration::from_millis(300));
        let woke = wakeups(&runtime) - before;
        assert!(woke <= IDLE_WAKEUPS, "woke {woke} times");

        runtime.stop();
        runtime.join().unwrap();
    }

    // 풀을 비운 채 받기가 걸린 연결이 있어도 루프는 헛돌지 않는다. 데이터가 오면 그 받기는 버퍼 부족으로
    // 끝나고(핸들러가 다시 걸지 않는다), 그 뒤에도 헛돌지 않는다. 버퍼를 돌려준 뒤 다시 걸면 그 데이터를 받는다.
    #[test]
    fn running_out_of_buffers_with_a_receive_pending_does_not_spin() {
        let (runtime, seen) = start(
            Builder::new()
                .io(Io::Poll)
                .threads(1)
                .listen("127.0.0.1:0".parse().unwrap()),
        );
        call(&runtime, 0, |probe, cx| {
            while let Some(buf) = cx.alloc() {
                probe.held.push(buf);
            }
        });
        // 받은 연결에는 곧바로 받기가 걸린다(`Probe::accepted`).
        let mut client = TcpStream::connect(runtime.local_addrs()[0]).unwrap();
        let deadline = std::time::Instant::now() + TIMEOUT;
        while call(&runtime, 0, |probe, _cx| probe.socks.is_empty()) {
            assert!(std::time::Instant::now() < deadline);
            thread::sleep(Duration::from_millis(10));
        }
        let before = wakeups(&runtime);
        thread::sleep(Duration::from_millis(300));
        let woke = wakeups(&runtime) - before;
        assert!(woke <= IDLE_WAKEUPS, "woke {woke} times");

        client.write_all(b"x").unwrap();
        thread::sleep(Duration::from_millis(50));
        let before = wakeups(&runtime);
        thread::sleep(Duration::from_millis(300));
        let woke = wakeups(&runtime) - before;
        assert!(woke <= IDLE_WAKEUPS, "woke {woke} times");
        assert!(
            seen.try_recv().is_err(),
            "nothing is received without a buffer"
        );

        call(&runtime, 0, |probe, cx| {
            for buf in probe.held.drain(..) {
                cx.release(buf);
            }
            cx.recv(probe.socks[0], 0);
        });
        assert_eq!(seen.recv_timeout(TIMEOUT).unwrap(), b"x");

        runtime.stop();
        runtime.join().unwrap();
    }

    enum Ask {
        // 이 스레드가 Poll에서 돌아온 횟수를 알려 달라.
        Wakeups,
        // 이만큼 뒤에 울릴 타이머를 걸어라.
        SetTimer(Duration),
    }

    // 물으면 깬 횟수를 알려 주고, 건 타이머가 울리면 알리는 핸들러. 소켓은 다루지 않는다.
    struct Sleeper {
        wakeups: Sender<usize>,
        fired: Sender<()>,
    }

    impl Handler for Sleeper {
        type Message = Ask;

        fn accepted(&mut self, _cx: &mut Context<'_, Ask>, _listener: usize, _sock: Sock) {}

        fn completed(&mut self, _cx: &mut Context<'_, Ask>, _token: u64, _completion: Completion) {}

        fn message(&mut self, cx: &mut Context<'_, Ask>, ask: Ask) {
            match ask {
                Ask::Wakeups => self.wakeups.send(POLL_WAKEUPS.get()).unwrap(),
                Ask::SetTimer(delay) => {
                    cx.set_timer_after(delay, 0);
                }
            }
        }

        fn timer(&mut self, _cx: &mut Context<'_, Ask>, _timer: TimerId, _data: usize) {
            self.fired.send(()).unwrap();
        }
    }

    #[test]
    fn idle_thread_sleeps_until_the_nearest_deadline_without_waking() {
        let (wakeups, wakeup_counts) = mpsc::channel();
        let (fired, fires) = mpsc::channel();
        let runtime = Builder::new()
            .io(Io::Poll)
            .threads(1)
            .start(move |_cx| Sleeper {
                wakeups: wakeups.clone(),
                fired: fired.clone(),
            })
            .unwrap();
        // 잠든 스레드에 물으면 스레드는 꼭 한 번 깬다. 먼저 잠들 시간을 준다. 스레드가 아직 돌고 있을 때
        // 보내면, 메시지는 돌던 주기가 가져가고 깨우기는 다음 주기를 한 번 헛돌게 해서 수가 어긋난다.
        let ask = || {
            thread::sleep(Duration::from_millis(50));
            runtime.handle().send(0, Ask::Wakeups).unwrap();
            wakeup_counts.recv_timeout(TIMEOUT).unwrap()
        };

        // 타이머가 없으면 기한 없이 잔다. 쉬는 동안 늘어난 것은 두 번째 물음 때문에 깬 한 번뿐이다.
        let before = ask();
        thread::sleep(Duration::from_millis(300));
        assert_eq!(ask(), before + 1);

        // 먼 기한의 타이머가 걸려 있어도 그때까지 깨지 않는다(주기적으로 깨지 않는다).
        runtime
            .handle()
            .send(0, Ask::SetTimer(Duration::from_secs(3600)))
            .unwrap();
        let before = ask();
        thread::sleep(Duration::from_millis(300));
        assert_eq!(ask(), before + 1);

        // 가까운 기한까지는 헛돌지 않고 잔다. 기한에는 1밀리초가 안 되는 나머지를 둔다. 헛돌았다면
        // 수천 번을 깼을 것이다. 깨는 것은 타이머 때문에 한 번(OS가 조금 일찍 깨우면 한두 번 더)과
        // 마지막 물음 한 번이다.
        runtime
            .handle()
            .send(0, Ask::SetTimer(Duration::from_micros(400_300)))
            .unwrap();
        let before = ask();
        fires.recv_timeout(TIMEOUT).unwrap();
        let woke = ask() - before;
        assert!(woke <= 4, "woke {woke} times");

        runtime.stop();
        runtime.join().unwrap();
    }

    // 스레드마다 센 소켓 수.
    fn counts(runtime: &Runtime<Job>) -> Vec<usize> {
        call(runtime, 0, |_probe, cx| {
            cx.handle
                .sources()
                .iter()
                .map(|count| count.load(Relaxed))
                .collect()
        })
    }

    #[test]
    fn fewest_sources_counts_sockets_as_they_take_and_leave_a_slot() {
        let (runtime, _seen) = start(
            Builder::new()
                .io(Io::Poll)
                .threads(2)
                .balance(Balance::FewestSources)
                .listen("127.0.0.1:0".parse().unwrap()),
        );
        let target = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = target.local_addr().unwrap();

        // 연결을 시작하면 더하고, 닫으면 뺀다. 죽은 번호로 다시 닫아도 다시 빼지 않는다.
        let sock = call(&runtime, 0, move |_probe, cx| cx.connect(addr, 1));
        assert_eq!(counts(&runtime), [1, 0]);
        call(&runtime, 0, move |_probe, cx| {
            cx.close(sock, 2);
            cx.close(sock, 3);
        });
        assert_eq!(counts(&runtime), [0, 0]);

        // 그 자리에서 실패해 처음부터 죽은 번호인 연결은 더하지도 빼지도 않는다.
        #[cfg(unix)]
        {
            let broadcast = "255.255.255.255:80".parse().unwrap();
            let before_close = call(&runtime, 0, move |_probe, cx| {
                let dead = cx.connect(broadcast, 4);
                let counted = cx.handle.sources()[0].load(Relaxed);
                cx.close(dead, 5);
                counted
            });
            assert_eq!(before_close, 0);
            assert_eq!(counts(&runtime), [0, 0]);
        }

        // 붙이면 더하고 떼어 내면 뺀다.
        let client = TcpStream::connect(addr).unwrap();
        call(&runtime, 1, move |_probe, cx| {
            let sock = cx.attach(client).unwrap();
            assert_eq!(cx.handle.sources()[1].load(Relaxed), 1);
            drop(cx.detach(sock).unwrap());
        });
        assert_eq!(counts(&runtime), [0, 0]);

        // 받은 연결은 맡은 스레드에서 센다. 0번 스레드가 1번에 넘긴 연결도 1번의 셈에 한 번만 든다.
        let mut clients = Vec::new();
        for _ in 0..4 {
            let mut client = TcpStream::connect(runtime.local_addrs()[0]).unwrap();
            client.write_all(b"x").unwrap();
            clients.push(client);
        }
        let deadline = std::time::Instant::now() + TIMEOUT;
        while counts(&runtime) != [2, 2] {
            assert!(
                std::time::Instant::now() < deadline,
                "{:?}",
                counts(&runtime)
            );
            thread::sleep(Duration::from_millis(10));
        }

        runtime.stop();
        runtime.join().unwrap();
    }
}

// 그룹과 받기 흐름: 흐름 있는 그룹이 하나 이하인 동안은 그룹 큐를 건드리지 않고, 받기가 끝나는 모든 길에서
// 흐름이 꼭 한 번 빠지며, 몫을 나누는 바퀴는 상한을 넘게 받지 않는다.
#[cfg(test)]
mod group_tests {
    use super::{FULL_ROUNDS, ROUND_BYTES_MAX, SHARE_POPS};
    use crate::flows::R;
    use crate::{Buf, Completion, Context, Handler, Sock};
    // poll 루프의 셈(`SHARE_POPS`, `ROUND_BYTES_MAX`, `FULL_ROUNDS`)을 보므로 `Io::Poll`로 띄운다. io_uring 길의
    // 같은 약속은 `uring::run`의 테스트가 본다.
    use crate::{Builder, Group, Io, Runtime, DEFAULT_SHARE};
    use std::io::{self, Write};
    use std::net::{Shutdown, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
    use std::sync::mpsc::{self, Receiver, Sender};
    use std::sync::Arc;
    use std::thread;
    use std::time::{Duration, Instant};

    // 버퍼 하나의 바이트(기본값). 몫을 나누는 바퀴는 이보다 적게 넘는다.
    const G: usize = crate::buf::DEFAULT_BUFFER_SIZE;
    // 쓰는 스레드가 한 번에 쓰는 바이트.
    const CHUNK: usize = 64 * 1024;

    const TIMEOUT: Duration = Duration::from_secs(10);
    // A와 B의 받기 토큰.
    const A: u64 = 1;
    const B: u64 = 2;

    type Work = dyn for<'a> FnOnce(&mut Grouped, &mut Context<'a, Job>) + Send;

    struct Job(Box<Work>);

    #[derive(Debug)]
    enum Seen {
        Accepted(Sock),
        // (토큰, 받은 바이트 수나 EOF(`None`)나 오류, `more`)
        Recv(u64, io::Result<Option<usize>>, bool),
        Done(u64, io::Result<()>),
    }

    // 받은 연결을 알리기만 하는 핸들러. 받기와 그룹은 테스트가 메시지로 건다. 받은 버퍼는 곧바로 돌려준다.
    struct Grouped {
        seen: Sender<Seen>,
        held: Vec<Buf>,
    }

    impl Handler for Grouped {
        type Message = Job;

        fn accepted(&mut self, _cx: &mut Context<'_, Job>, _listener: usize, sock: Sock) {
            self.seen.send(Seen::Accepted(sock)).unwrap();
        }

        fn completed(&mut self, cx: &mut Context<'_, Job>, token: u64, completion: Completion) {
            let seen = match completion {
                Completion::Recv(result, more) => {
                    let result = result.map(|buf| {
                        buf.map(|buf| {
                            let len = buf.len();
                            cx.release(buf);
                            len
                        })
                    });
                    Seen::Recv(token, result, more)
                }
                Completion::Sent(_) => unreachable!("nothing is sent"),
                Completion::Done(result) => Seen::Done(token, result),
            };
            // 테스트가 받는 쪽을 먼저 놓았으면(바퀴 상한 테스트의 끝) 버린다.
            let _ = self.seen.send(seen);
        }

        fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
            (job.0)(self, cx);
        }
    }

    struct Server {
        runtime: Runtime<Job>,
        seen: Receiver<Seen>,
    }

    impl Server {
        fn start() -> Server {
            let (seen, seen_rx) = mpsc::channel();
            let runtime = Builder::new()
                .io(Io::Poll)
                .threads(1)
                .listen("127.0.0.1:0".parse().unwrap())
                .start(move |_cx| Grouped {
                    seen: seen.clone(),
                    held: Vec::new(),
                })
                .unwrap();
            Server {
                runtime,
                seen: seen_rx,
            }
        }

        fn call<T: Send + 'static>(
            &self,
            f: impl FnOnce(&mut Grouped, &mut Context<'_, Job>) -> T + Send + 'static,
        ) -> T {
            let (reply, answer) = mpsc::channel();
            let job = Job(Box::new(move |g, cx| reply.send(f(g, cx)).unwrap()));
            assert!(self.runtime.handle().send(0, job).is_ok());
            answer.recv_timeout(TIMEOUT).unwrap()
        }

        fn next(&self) -> Seen {
            self.seen.recv_timeout(TIMEOUT).unwrap()
        }

        // 연결하고, 런타임이 받은 그 소켓을 `group`에 넣는다.
        fn accept(&self, group: Group) -> (TcpStream, Sock) {
            let client = TcpStream::connect(self.runtime.local_addrs()[0]).unwrap();
            client.set_write_timeout(Some(TIMEOUT)).unwrap();
            let sock = match self.next() {
                Seen::Accepted(sock) => sock,
                other => panic!("expected an accepted connection, got {other:?}"),
            };
            self.call(move |_g, cx| cx.set_group(sock, group)).unwrap();
            (client, sock)
        }

        // `token`의 받기로 `len`바이트를 다 받을 때까지 기다린다. 다른 것이 오면 실패한다.
        fn receive(&self, token: u64, len: usize) {
            let mut got = 0;
            while got < len {
                match self.next() {
                    Seen::Recv(t, Ok(Some(n)), true) if t == token => got += n,
                    other => panic!("expected bytes for {token}, got {other:?}"),
                }
            }
            assert_eq!(got, len);
        }

        fn share_pops(&self) -> usize {
            self.call(|_g, _cx| SHARE_POPS.get())
        }

        fn stop(self) {
            self.runtime.stop();
            self.runtime.join().unwrap();
        }
    }

    // 이 테스트가 잡는 결함: 만든 그룹 수나 기본 그룹을 흐름 있는 그룹 수에 넣어, 대상 하나인 relay가 몫을
    // 나누는 길로 감.
    #[test]
    fn one_group_with_receives_never_touches_the_group_queues() {
        const LEN: usize = 4 * 1024 * 1024;
        let server = Server::start();
        let groups =
            server.call(|_g, cx| [100, 200, 300].map(|share| cx.create_group(share).unwrap()));
        let mut writers = Vec::new();
        let accepted = [server.accept(groups[0]), server.accept(groups[0])];
        for (token, (mut client, sock)) in accepted.into_iter().enumerate() {
            server.call(move |_g, cx| cx.recv(sock, token as u64));
            writers.push(thread::spawn(move || {
                client.write_all(&vec![1; LEN]).unwrap();
                client
            }));
        }
        let mut got = [0; 2];
        while got != [LEN; 2] {
            match server.next() {
                Seen::Recv(t, Ok(Some(n)), true) => got[t as usize] += n,
                other => panic!("{other:?}"),
            }
        }
        for writer in writers {
            drop(writer.join().unwrap());
        }
        assert_eq!(server.share_pops(), 0);
        server.stop();
    }

    // A만 받을 때 그룹 큐를 거치지 않는지(흐름 있는 그룹이 A 하나뿐인지) 본다.
    fn alone(server: &Server, client: &mut TcpStream) {
        let before = server.share_pops();
        client.write_all(&[2; 256 * 1024]).unwrap();
        server.receive(A, 256 * 1024);
        assert_eq!(
            server.share_pops(),
            before,
            "still dividing after B's receive ended"
        );
    }

    // B에 받기가 걸린 동안 A가 받으면 그룹 큐를 거치는지(흐름 있는 그룹이 둘인지) 본다.
    fn divided(server: &Server, client: &mut TcpStream) {
        let before = server.share_pops();
        client.write_all(&[3; 256 * 1024]).unwrap();
        server.receive(A, 256 * 1024);
        assert!(
            server.share_pops() > before,
            "not dividing with two groups receiving"
        );
    }

    // B의 소켓을 닫고 같은 번호로 다시 닫는다. 둘째는 `NotFound`다. 받기가 끝난 소켓을 닫아도, 다시 닫아도
    // 흐름은 다시 빠지지 않는다(두 번 빼면 런타임 스레드가 디버그 단언으로 멈춘다).
    fn close_twice(server: &Server, sock: Sock) {
        server.call(move |_g, cx| {
            cx.close(sock, 10);
            cx.close(sock, 11);
        });
        match server.next() {
            Seen::Done(10, Ok(())) => {}
            other => panic!("{other:?}"),
        }
        match server.next() {
            Seen::Done(11, Err(error)) => assert_eq!(error.kind(), io::ErrorKind::NotFound),
            other => panic!("{other:?}"),
        }
    }

    fn ended(seen: Seen) -> io::Result<Option<usize>> {
        match seen {
            Seen::Recv(B, result, false) => result,
            other => panic!("expected B's receive to end, got {other:?}"),
        }
    }

    // 이 테스트가 잡는 결함: 받기가 끝나는 어느 한 길에서 흐름을 빼지 않아 몫을 나누는 길에 영원히 남음, 같은
    // 받기를 두 번 빼서 셈이 어긋남.
    #[test]
    fn every_way_a_receive_ends_takes_its_flow_away_once() {
        let server = Server::start();
        let [group_a, group_b] =
            server.call(|_g, cx| [DEFAULT_SHARE; 2].map(|share| cx.create_group(share).unwrap()));
        let (mut client_a, sock_a) = server.accept(group_a);
        server.call(move |_g, cx| cx.recv(sock_a, A));
        alone(&server, &mut client_a);

        // EOF.
        let (client, sock) = server.accept(group_b);
        server.call(move |_g, cx| cx.recv(sock, B));
        divided(&server, &mut client_a);
        client.shutdown(Shutdown::Write).unwrap();
        assert!(matches!(ended(server.next()), Ok(None)));
        alone(&server, &mut client_a);
        close_twice(&server, sock);

        // 오류(리셋).
        let (client, sock) = server.accept(group_b);
        server.call(move |_g, cx| cx.recv(sock, B));
        divided(&server, &mut client_a);
        socket2::SockRef::from(&client)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(client);
        assert!(ended(server.next()).is_err());
        alone(&server, &mut client_a);
        close_twice(&server, sock);

        // 버퍼 부족.
        let (mut client, sock) = server.accept(group_b);
        server.call(move |_g, cx| cx.recv(sock, B));
        divided(&server, &mut client_a);
        server.call(|g, cx| {
            while let Some(buf) = cx.alloc() {
                g.held.push(buf);
            }
        });
        client.write_all(b"x").unwrap();
        let error = ended(server.next()).unwrap_err();
        let no_buffers = crate::sock::no_buffers();
        assert_eq!(error.raw_os_error(), no_buffers.raw_os_error(), "{error}");
        server.call(|g, cx| {
            for buf in g.held.drain(..) {
                cx.release(buf);
            }
        });
        alone(&server, &mut client_a);
        close_twice(&server, sock);

        // 한 번 받기의 끝.
        let (mut client, sock) = server.accept(group_b);
        server.call(move |_g, cx| cx.recv_once(sock, B));
        divided(&server, &mut client_a);
        client.write_all(b"y").unwrap();
        assert!(matches!(ended(server.next()), Ok(Some(1))));
        alone(&server, &mut client_a);
        close_twice(&server, sock);

        // 취소.
        let (_client, sock) = server.accept(group_b);
        server.call(move |_g, cx| cx.recv(sock, B));
        divided(&server, &mut client_a);
        server.call(move |_g, cx| cx.cancel_recv(sock, 20));
        assert!(ended(server.next()).is_err());
        assert!(matches!(server.next(), Seen::Done(20, Ok(()))));
        alone(&server, &mut client_a);
        close_twice(&server, sock);

        // 받기가 걸린 채 닫기. 다시 닫으면 `NotFound`다.
        let (_client, sock) = server.accept(group_b);
        server.call(move |_g, cx| cx.recv(sock, B));
        divided(&server, &mut client_a);
        server.call(move |_g, cx| cx.close(sock, 30));
        assert!(ended(server.next()).is_err());
        assert!(matches!(server.next(), Seen::Done(30, Ok(()))));
        alone(&server, &mut client_a);
        server.call(move |_g, cx| cx.close(sock, 31));
        assert!(matches!(server.next(), Seen::Done(31, Err(_))));

        server.stop();
    }

    // 같은 몫의 그룹 둘을 두고, 그룹마다 `busy[i]`개의 쉬지 않고 쓰는 연결과 `idle[i]`개의 아무것도 보내지
    // 않는 연결에 받기를 걸어 잠시 돌린다. 그동안 그룹 큐가 소켓을 꺼낸 수와 한 바퀴에 받은 바이트의 최댓값을
    // 돌려준다.
    fn busy_rounds(busy: [usize; 2], idle: [usize; 2]) -> (usize, usize) {
        let server = Server::start();
        let groups =
            server.call(|_g, cx| [DEFAULT_SHARE; 2].map(|share| cx.create_group(share).unwrap()));
        let stop = Arc::new(AtomicBool::new(false));
        let mut writers = Vec::new();
        let mut silent = Vec::new();
        let pouring = (0..2).flat_map(|at| vec![groups[at]; busy[at]]);
        let pouring: Vec<_> = pouring.map(|group| server.accept(group)).collect();
        for at in 0..2 {
            for _ in 0..idle[at] {
                let (client, sock) = server.accept(groups[at]);
                server.call(move |_g, cx| cx.recv(sock, u64::MAX >> 16));
                silent.push(client);
            }
        }
        for (token, (mut client, sock)) in pouring.into_iter().enumerate() {
            server.call(move |_g, cx| cx.recv(sock, token as u64));
            let stop = Arc::clone(&stop);
            writers.push(thread::spawn(move || {
                let chunk = vec![4; CHUNK];
                while !stop.load(Relaxed) && client.write_all(&chunk).is_ok() {}
            }));
        }
        // 받은 완료를 비우며 잠시 돌린다.
        let deadline = Instant::now() + Duration::from_millis(500);
        while Instant::now() < deadline {
            match server.seen.recv_timeout(Duration::from_millis(10)) {
                Ok(Seen::Recv(_, Ok(Some(_)), true)) | Err(_) => {}
                Ok(other) => panic!("{other:?}"),
            }
        }
        let (pops, max) = server.call(|_g, _cx| (SHARE_POPS.get(), ROUND_BYTES_MAX.get()));
        stop.store(true, Relaxed);
        let Server { runtime, seen } = server;
        drop(seen);
        runtime.stop();
        runtime.join().unwrap();
        for writer in writers {
            writer.join().unwrap();
        }
        (pops, max)
    }

    // 이 테스트가 잡는 결함: 몫을 나누는 바퀴에 상한이 실제 루프에서 걸리지 않음.
    #[test]
    fn a_dividing_round_receives_at_most_r_and_one_read() {
        // 그룹마다 연결 8개. 모두 한 번 읽기(기본 `read_size` 64 KiB)씩 읽으면 한 바퀴가 R의 두 배다.
        let (pops, max) = busy_rounds([8, 8], [0, 0]);
        assert!(pops > 0, "never divided");
        assert!(max <= R + G, "a round received {max} bytes");
    }

    // 이 테스트가 잡는 결함: 받기만 걸리고 받을 것이 없는 그룹의 몫만큼 한 바퀴의 바이트를 비워 둠.
    #[test]
    fn a_group_alone_with_data_gets_the_whole_round() {
        // A의 연결 8개가 한 바퀴(R = 한 번 읽기 8개)를 채운다. B에는 받기만 걸려 있다.
        // 쓰는 스레드가 늦으면 어느 바퀴에서도 8개가 모두 꽉 차지 않을 수 있다. 그래서 R이 아니라
        // B의 몫(R의 절반)을 비워 두는 결함이 넘지 못하는 값(R/2 + G)을 넘는지 본다.
        let (pops, max) = busy_rounds([8, 0], [0, 1]);
        assert!(pops > 0, "never divided");
        assert!(max > R / 2 + G, "a round received only {max} bytes");
    }

    // 이 테스트가 잡는 결함: 몫을 바꿔도 나눔이 바뀌지 않음. `tests/runtime/groups.rs`에서 옮겼다(⑤ 검수 P2).
    //
    // 같은 몫의 그룹 둘에 쉬지 않고 쓰는 연결을 16개씩 두고, A 그룹의 몫을 아홉 배로 올리기 전과 뒤에 창 하나씩
    // 잰다. 쓰는 쪽이 늦어 한 바퀴의 상한(`R`)을 채우지 못한 바퀴는 몫과 상관없이 읽을 것을 다 읽으므로, 상한에
    // 이른 바퀴(`FULL_ROUNDS`)에서 그룹마다 받은 바이트만 견준다. 그런 바퀴가 모자라면 「포화되지 않음」으로
    // 실패한다.
    #[test]
    fn changed_share_changes_the_division() {
        const EACH: usize = 16;
        const MIN_FULL_ROUNDS: usize = 20;
        const WINDOW: Duration = Duration::from_millis(600);
        let server = Server::start();
        let groups =
            server.call(|_g, cx| [DEFAULT_SHARE; 2].map(|share| cx.create_group(share).unwrap()));
        let stop = Arc::new(AtomicBool::new(false));
        let mut writers = Vec::new();
        let pouring = (0..2).flat_map(|at| vec![groups[at]; EACH]);
        let pouring: Vec<_> = pouring.map(|group| server.accept(group)).collect();
        for (token, (mut client, sock)) in pouring.into_iter().enumerate() {
            server.call(move |_g, cx| cx.recv(sock, token as u64));
            let stop = Arc::clone(&stop);
            writers.push(thread::spawn(move || {
                let chunk = vec![4; CHUNK];
                while !stop.load(Relaxed) && client.write_all(&chunk).is_ok() {}
            }));
        }

        // 지난 셈을 비우고, 받은 완료를 비우며 창 하나 동안 돌린 뒤, 상한에 이른 바퀴에서 B 그룹이 받은 비율.
        let fraction_of_b = |server: &Server| -> f64 {
            server.call(|_g, _cx| FULL_ROUNDS.with(|full| *full.borrow_mut() = (0, Vec::new())));
            let deadline = Instant::now() + WINDOW;
            while Instant::now() < deadline {
                match server.seen.recv_timeout(Duration::from_millis(10)) {
                    Ok(Seen::Recv(_, Ok(Some(_)), true)) | Err(_) => {}
                    Ok(other) => panic!("{other:?}"),
                }
            }
            let (rounds, totals) =
                server.call(|_g, _cx| FULL_ROUNDS.with(|full| full.borrow().clone()));
            assert!(
                rounds >= MIN_FULL_ROUNDS,
                "not saturated: only {rounds} rounds reached R"
            );
            let bytes = |group: Group| {
                totals
                    .iter()
                    .find(|(g, _)| *g == group)
                    .map_or(0, |(_, bytes)| *bytes)
            };
            let (a, b) = (bytes(groups[0]), bytes(groups[1]));
            b as f64 / (a + b) as f64
        };

        let before = fraction_of_b(&server);
        // A 그룹의 몫을 아홉 배로 올린다. B 그룹은 열에 하나를 받는다.
        server.call(move |_g, cx| cx.set_share(groups[0], 9 * DEFAULT_SHARE).unwrap());
        let after = fraction_of_b(&server);

        stop.store(true, Relaxed);
        let Server { runtime, seen } = server;
        drop(seen);
        runtime.stop();
        runtime.join().unwrap();
        for writer in writers {
            writer.join().unwrap();
        }
        assert!(
            (0.3..0.7).contains(&before),
            "before the change B got {before}"
        );
        assert!(
            (0.03..0.25).contains(&after),
            "after the change B got {after}"
        );
    }
}
