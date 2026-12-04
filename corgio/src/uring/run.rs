//! io_uring 길의 루프. 스레드는 자기 링 하나를 혼자 쓴다.
//!
//! 한 바퀴는 poll 길(`poll::run`)과 같은 일을 io_uring으로 한다: 기다릴 시간을 정하고(그룹 큐에 걸지 못한 받기나
//! 꺼내지 않은 메시지가 남았으면 기다리지 않는다), `io_uring_enter` 한 번으로 쌓인 요청을 제출하고 기다리고,
//! 멈춤을 보고, 타이머가 있을 때만 시계를 읽어 기한이 된 타이머를 울리고, 완료 큐를 상한까지 거둬 핸들러에
//! 전하고, 메시지를 상한까지 꺼내고, 몫을 나누면 이번 바퀴의 받기를 건 뒤, 그 바퀴에 핸들러에 무엇이든 전했으면
//! `after_completions`를 부른다.
//!
//! 그래서 타이머, 흐름 있는 그룹 둘 이상, 메시지가 모두 없는 바퀴는 `io_uring_enter` 1회, 시계 읽기 0회다.
//! 버퍼 풀이 쓰지 않는 메모리를 돌려주려고 시계를 원하면(`Pool::release_deadline`), 타이머가 있을 때와 같은
//! 자리에서 시계를 읽고 기다리기를 그 시각까지로 줄인다.

use super::listen;
use super::pool::Pool;
use super::probe;
use super::ring::Ring;
use super::socks::{Reaped, Socks};
use super::unavailable;
use crate::buf::{Buffers, Sizes, Store};
use crate::handle::{Handle, Mail, Remote, Wake};
use crate::handler::{Backend, Context, Handler};
use crate::poll::run::{open_mail, COMPLETION_BATCH};
use crate::poll::wait;
use crate::release;
use crate::timers::{self, Owner, Timers};
use std::io;
use std::net::TcpListener;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::rc::Rc;
use std::sync::mpsc::{self, Receiver};

#[cfg(test)]
thread_local! {
    /// 이 스레드의 io_uring 루프가 돈 바퀴 수.
    pub(crate) static URING_ROUNDS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// 묶음에 넣은 버퍼의 수(모든 바퀴의 합).
    pub(crate) static REFILLED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// `ENOBUFS`로 끝난 받기를 채운 뒤 다시 건 수.
    pub(crate) static REARMS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// 한 바퀴에 묶음들에 넣은 버퍼 수의 최댓값.
    pub(crate) static RING_TOUCHED_MAX: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// 몫 모드로 채운 바퀴 수와 그 바퀴들에 묶음에 넣은 버퍼 수의 합.
    pub(crate) static SHARED_FILLS: std::cell::Cell<(usize, usize)> =
        const { std::cell::Cell::new((0, 0)) };
    /// 몫 모드 바퀴 가운데 예산이 다했는데 채우고 싶던 묶음이 남은 바퀴의 수와, 그 바퀴들에서 그룹마다 예산으로
    /// 채운 버퍼 수. 쓰는 쪽의 속도와 상관없이 몫대로 채우는지 본다.
    pub(crate) static FULL_FILLS: std::cell::RefCell<(usize, Vec<(crate::Group, usize)>)> =
        const { std::cell::RefCell::new((0, Vec::new())) };
    /// 이번 바퀴에 받기 완료로 돌아온 버퍼 수.
    pub(crate) static ROUND_BUFS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// 한 바퀴에 받기 완료로 돌아온 버퍼 수의 최댓값.
    pub(crate) static PER_ROUND_BUFS_MAX: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// 해제한 받기 묶음의 수.
    pub(crate) static UNREGISTERS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// `close`의 취소와 닫기가 서로 다른 제출로 갈라진 수.
    pub(crate) static LINK_SPLITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// 리슨 소켓에 accept를 다시 건 수.
    pub(crate) static ACCEPT_REARMS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// 이 스레드가 받기 묶음을 INC(`IOU_PBUF_RING_INC`)로 등록하는가.
    pub(crate) static INC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// 스레드 하나의 문: 깨울 때 쓰는 eventfd와 메시지 큐의 받는 쪽 끝.
pub(crate) struct Door<M> {
    eventfd: OwnedFd,
    inbox: Receiver<Mail<M>>,
}

/// 스레드 하나의 문과, 다른 스레드가 그 스레드에 메시지를 넣고 깨우는 데 쓰는 창구를 만든다.
///
/// eventfd는 블로킹으로 둔다. 논블로킹 eventfd에 건 `Read`는 `FMODE_NOWAIT`를 모르는 커널에서 기다리지 않고
/// `EAGAIN`으로 끝나 루프가 헛돌 수 있다. 쓰는 쪽(`uring::wake`)은 셈이 넘칠 때만 막히므로 블로킹이어도 된다.
pub(crate) fn door<M>() -> io::Result<(Door<M>, Remote<M>)> {
    // SAFETY: 인자만 받는 시스템 콜이다. 실패는 음수로 본다.
    let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: 방금 만든 fd이고 다른 곳에서 쥐지 않는다.
    let eventfd = unsafe { OwnedFd::from_raw_fd(fd) };
    let waker = Wake::EventFd(eventfd.try_clone()?);
    let (sender, inbox) = mpsc::channel();
    Ok((Door { eventfd, inbox }, Remote { sender, waker }))
}

/// 스레드 하나의 루프를 돌리는 데 필요한 것. 스레드를 띄우기 전에 만든다.
pub(crate) struct Thread<M> {
    door: Door<M>,
    handle: Handle<M>,
    thread: usize,
    // 이 스레드의 리슨 소켓(`Builder::listen` 순서).
    listeners: Vec<TcpListener>,
    sizes: Sizes,
}

/// 스레드 안에서 링과 버퍼 묶음까지 만든 것.
pub(crate) struct Prepared<M> {
    thread: Thread<M>,
    socks: Socks,
    pool: Rc<Pool>,
}

impl<M> Thread<M> {
    pub(crate) fn new(
        door: Door<M>,
        handle: Handle<M>,
        thread: usize,
        listeners: Vec<TcpListener>,
        sizes: Sizes,
    ) -> Thread<M> {
        Thread {
            door,
            handle,
            thread,
            listeners,
            sizes,
        }
    }

    /// 스레드 안의 준비: 링, 공용 버퍼 풀, 기본 그룹의 받기 묶음(bgid 0)을 만든다. 링은 그 링에 제출할 이
    /// 스레드에서, 고정한 뒤에 만든다. 묶음을 INC로 등록할 수 있는지 처음 한 번 보고(`probe::incremental`), 안
    /// 되면 INC 없이 돈다(`logging` 기능이 켜져 있으면 표준 오류에 한 줄).
    pub(crate) fn prepare(self) -> io::Result<Prepared<M>> {
        let ring = probe::new_ring()?;
        let inc = probe::incremental(&ring).map_err(|e| unavailable("register_buf_ring", e))?;
        #[cfg(feature = "logging")]
        if !inc {
            eprintln!(
                "corgio: thread {}: receive buffer rings without IOU_PBUF_RING_INC (Linux 6.12+): one buffer per receive",
                self.thread
            );
        }
        #[cfg(test)]
        INC.with(|registered| registered.set(inc));
        let pool = Rc::new(Pool::new(self.sizes)?);
        let mut ring = Ring::new(ring, Rc::clone(&pool), inc);
        let bgid = ring
            .add_group(crate::Group::default())
            .map_err(|e| unavailable("register_buf_ring", e))?;
        debug_assert_eq!(bgid, 0);
        let socks = Socks::new(ring, Rc::clone(&pool));
        Ok(Prepared {
            thread: self,
            socks,
            pool,
        })
    }
}

impl<M> Prepared<M> {
    /// 이 스레드의 핸들러를 만들고 런타임이 멈출 때까지 루프를 돈다. 돌아갈 때 핸들러가 먼저 버려지고, 그
    /// 뒤에 링(걸린 요청을 모두 취소하고 기다린 뒤 묶음 등록을 푼다), 소켓 표(열린 fd를 닫는다), 버퍼 묶음 순서로
    /// 버려진다. `io_uring_enter`가 실패하거나, 받기가 모두 끝난 그룹 묶음을 거둔 뒤 다시 등록하지 못하면 그 오류를
    /// 돌려준다.
    pub(crate) fn run<H, F>(self, cpu: Option<usize>, factory: F) -> io::Result<()>
    where
        H: Handler<Message = M>,
        F: FnOnce(&mut Context<'_, M>) -> H,
    {
        let Prepared {
            thread,
            socks,
            pool,
        } = self;
        let Thread {
            door,
            handle,
            thread,
            listeners,
            sizes: _,
        } = thread;
        let Door { eventfd, inbox } = door;
        // 나중에 선언한 것이 먼저 버려진다.
        let buffers = Buffers {
            store: Store::Uring(Rc::clone(&pool)),
        };
        let mut timers = Timers::default();
        let mut socks = socks;
        socks.arm_eventfd(eventfd.as_raw_fd());
        for (at, listener) in listeners.iter().enumerate() {
            socks.accept(at, listener.as_raw_fd());
        }
        let mut handler = factory(&mut Context {
            backend: Backend::Uring(&mut socks),
            buffers: &buffers,
            timers: &mut timers,
            handle: &handle,
            thread,
            cpu,
            count_sources: false,
        });
        // 메시지 큐에 아직 꺼내지 않은 메시지가 있을 수 있는가.
        let mut mail_pending = false;
        loop {
            let busy = socks.waiting() || mail_pending;
            let release_at = pool.release_deadline();
            let timeout =
                wait::poll_timeout(busy, release::earliest(timers.next_deadline(), release_at));
            socks.enter(timeout)?;
            #[cfg(test)]
            URING_ROUNDS.with(|rounds| rounds.set(rounds.get() + 1));
            if handle.is_stopped() {
                return Ok(());
            }
            let mut delivered = false;
            let mut cx = Context {
                backend: Backend::Uring(&mut socks),
                buffers: &buffers,
                timers: &mut timers,
                handle: &handle,
                thread,
                cpu,
                count_sources: false,
            };

            // 기한이 된 타이머를 기한 순으로 울린다. 타이머가 없고 풀도 시계를 원하지 않으면 시계를 읽지 않는다.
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
                        Owner::ListenRetry(at) => listen::rearm(&mut cx, &listeners, at),
                    }
                }
            }

            // 완료 큐를 거둬 전한다. 전한 완료가 상한에 이르면 멈추고, 남은 완료는 큐에 둔다(다음 바퀴의
            // 기다리기는 큐에 완료가 있으면 곧바로 돌아온다).
            let mut count = 0;
            loop {
                while let Some(finished) = socks_of(&mut cx).pop_ready() {
                    handler.completed(&mut cx, finished.token, finished.completion);
                    count += 1;
                    delivered = true;
                }
                if count >= COMPLETION_BATCH {
                    break;
                }
                match socks_of(&mut cx).reap(COMPLETION_BATCH - count) {
                    None => break,
                    Some(Reaped::Nothing) => {}
                    Some(Reaped::Mail) => mail_pending = true,
                    Some(Reaped::Turn) => delivered = true,
                    Some(Reaped::Accept { at, result, more }) => {
                        if listen::on_accept(&mut handler, &mut cx, &listeners, at, result, more) {
                            count += 1;
                            delivered = true;
                        }
                    }
                }
            }

            if mail_pending {
                let (pending, opened) = open_mail(&inbox, &mut handler, &mut cx);
                mail_pending = pending;
                delivered |= opened;
            }

            socks_of(&mut cx).fill_round()?;

            if delivered {
                handler.after_completions(&mut cx);
            }
        }
    }
}

fn socks_of<'c, M>(cx: &'c mut Context<'_, M>) -> &'c mut Socks {
    match &mut cx.backend {
        Backend::Uring(socks) => socks,
        Backend::Poll(_) => unreachable!("the io_uring socket table on the poll path"),
    }
}

// io_uring 길의 테스트. 모두 `Io::Uring`으로 띄운다. io_uring을 쓸 수 없는 환경에서는 건너뛴다
// (`CORGIO_TEST_REQUIRE_URING=1`이면 실패한다). 런타임 스레드의 셈은 메시지로 읽어 온다.
#[cfg(test)]
pub(crate) mod tests {
    use super::URING_ROUNDS;
    use crate::buf::Sizes;
    use crate::timers::CLOCK_READS;
    use crate::uring::probe;
    use crate::{Buf, Builder, Completion, Context, Handler, Io, Runtime, Sock, TimerId};
    use std::io::{self, ErrorKind, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
    use std::sync::mpsc::{self, Receiver, Sender};
    use std::sync::Arc;
    use std::thread;
    use std::time::{Duration, Instant};

    const TIMEOUT: Duration = Duration::from_secs(10);
    // 한가한 동안 깨도 되는 횟수의 상한(poll 길의 같은 테스트와 같다). 물음 때문에 깬 한 번과 이유 없는 한두
    // 번은 약속에 어긋나지 않는다. 헛도는 루프는 이 시간에 수천 번 깬다.
    const IDLE_WAKEUPS: u64 = 4;

    // io_uring을 쓸 수 있는가. 없으면 건너뛰고(`CORGIO_TEST_REQUIRE_URING=1`이면 실패한다).
    pub(crate) fn available(name: &str) -> bool {
        match probe::check() {
            Ok(()) => true,
            Err(error) if std::env::var("CORGIO_TEST_REQUIRE_URING").as_deref() == Ok("1") => {
                panic!("CORGIO_TEST_REQUIRE_URING=1 but {error}")
            }
            Err(error) => {
                eprintln!("skipped {name}: {error}");
                false
            }
        }
    }

    type Work = dyn for<'a> FnOnce(&mut Probe, &mut Context<'a, Job>) + Send;

    struct Job(Box<Work>);

    #[derive(Debug)]
    enum Seen {
        Accepted(usize, Sock),
        Recv(u64, io::Result<Option<Vec<u8>>>, bool),
        Sent(u64, io::Result<usize>),
        Done(u64, io::Result<()>),
        // 타이머가 울린 때의 `enters()`와 시각.
        Timer(u64, Instant),
        // 버퍼 부족으로 끝난 받기를 받은 때의 `free_buffers()`, `alloc()`이 됐는가, 쥔 버퍼 수(INC 조각은 버퍼마다
        // 하나로 센다).
        Starved(usize, bool, usize),
        // `accept_error`가 불렸다.
        AcceptError(io::Error),
    }

    // 본 것을 알리는 핸들러. `echo`면 받은 버퍼를 그대로 돌려보내고, `keep`이면 받은 버퍼를 쥔다.
    struct Probe {
        seen: Sender<Seen>,
        echo: bool,
        keep: bool,
        held: Vec<Buf>,
        sending: Vec<(u64, Buf)>,
        // 핸들러의 메시지 처리 안에 있다(요청 메서드 안에서 핸들러가 다시 불리는지 본다).
        inside: bool,
        // 있으면 받은 데이터를 알리지 않고 토큰마다 바이트를 세고 무늬(`pattern`)를 확인한 뒤 돌려준다. 토큰이
        // 셈 자리 번호다.
        sink: Option<Arc<Vec<std::sync::atomic::AtomicU64>>>,
        // `sink`의 토큰마다 다음에 받을 바이트의 위치.
        offsets: std::collections::HashMap<u64, u64>,
        // 이 토큰의 받은 버퍼는 세고 확인한 뒤 돌려주지 않고 쥔다(`held`).
        hold: Option<u64>,
        // 테스트가 꺼내 쥐고 있는 보낼 버퍼.
        kept: Vec<Buf>,
    }

    // 흐름의 `offset`번째 바이트.
    fn pattern(offset: u64) -> u8 {
        (offset % 251) as u8
    }

    impl Handler for Probe {
        type Message = Job;

        fn accepted(&mut self, cx: &mut Context<'_, Job>, _listener: usize, sock: Sock) {
            if self.echo {
                cx.recv(sock, sock_token(sock));
            }
            let _ = self.seen.send(Seen::Accepted(cx.thread(), sock));
        }

        fn completed(&mut self, cx: &mut Context<'_, Job>, token: u64, completion: Completion) {
            assert!(!self.inside, "a completion inside a request method");
            let seen = match completion {
                Completion::Recv(Ok(Some(buf)), more) if self.sink.is_some() && more => {
                    let offset = self.offsets.entry(token).or_insert(0);
                    for &byte in cx.bytes(&buf).iter() {
                        assert_eq!(byte, pattern(*offset), "token {token} at {offset}");
                        *offset += 1;
                    }
                    let counts = self.sink.as_ref().expect("sink");
                    counts[token as usize].fetch_add(buf.len() as u64, Relaxed);
                    if self.hold == Some(token) {
                        self.held.push(buf);
                    } else {
                        cx.release(buf);
                    }
                    return;
                }
                Completion::Recv(Ok(Some(buf)), more) if self.echo => {
                    let sock = token_sock(token);
                    cx.send(sock, &buf, token);
                    self.sending.push((token, buf));
                    if !more {
                        cx.recv(sock, token);
                    }
                    return;
                }
                Completion::Recv(Ok(Some(buf)), more) if self.keep => {
                    self.held.push(buf);
                    Seen::Recv(token, Ok(Some(Vec::new())), more)
                }
                Completion::Recv(Err(error), false)
                    if error.raw_os_error() == Some(libc::ENOBUFS) =>
                {
                    let alloc = cx.alloc();
                    let allocated = alloc.is_some();
                    if let Some(buf) = alloc {
                        cx.release(buf);
                    }
                    let _ = self.seen.send(Seen::Starved(
                        cx.free_buffers(),
                        allocated,
                        self.held
                            .iter()
                            .map(|buf| buf.bid)
                            .collect::<std::collections::HashSet<_>>()
                            .len(),
                    ));
                    Seen::Recv(token, Err(error), false)
                }
                Completion::Recv(result, more) => {
                    let result = result.map(|buf| {
                        buf.map(|buf| {
                            let bytes = cx.bytes(&buf).to_vec();
                            cx.release(buf);
                            bytes
                        })
                    });
                    Seen::Recv(token, result, more)
                }
                Completion::Sent(result) => {
                    if let Some(at) = self.sending.iter().position(|(t, _)| *t == token) {
                        let (_, buf) = self.sending.swap_remove(at);
                        cx.release(buf);
                    }
                    if self.echo {
                        return;
                    }
                    Seen::Sent(token, result)
                }
                Completion::Done(result) => Seen::Done(token, result),
            };
            let _ = self.seen.send(seen);
        }

        fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
            self.inside = true;
            (job.0)(self, cx);
            self.inside = false;
        }

        fn timer(&mut self, cx: &mut Context<'_, Job>, _timer: TimerId, _data: usize) {
            let _ = self.seen.send(Seen::Timer(cx.enters(), Instant::now()));
        }

        fn accept_error(&mut self, _cx: &mut Context<'_, Job>, _listener: usize, error: io::Error) {
            let _ = self.seen.send(Seen::AcceptError(error));
        }
    }

    // 받기 토큰에 소켓 번호를 싣는다(echo가 어느 소켓으로 돌려보낼지 안다).
    fn sock_token(sock: Sock) -> u64 {
        sock.key().as_usize() as u64 & crate::MAX_TOKEN
    }

    fn token_sock(token: u64) -> Sock {
        Sock::from_key(crate::slab::Key::from_usize(token as usize))
    }

    struct Server {
        runtime: Runtime<Job>,
        seen: Receiver<Seen>,
    }

    impl Server {
        fn start(threads: usize, echo: bool) -> Server {
            Server::start_sized(threads, echo, crate::buf::DEFAULT_BUFFER_SIZE)
        }

        // 버퍼 하나가 `buffer`바이트인 런타임.
        fn start_sized(threads: usize, echo: bool, buffer: usize) -> Server {
            let (seen, seen_rx) = mpsc::channel();
            let runtime = Builder::new()
                .io(Io::Uring)
                .threads(threads)
                .buffer_size(buffer)
                .read_size(buffer)
                .listen("127.0.0.1:0".parse().unwrap())
                .start(move |_cx| Probe {
                    seen: seen.clone(),
                    echo,
                    keep: false,
                    held: Vec::new(),
                    sending: Vec::new(),
                    inside: false,
                    sink: None,
                    offsets: std::collections::HashMap::new(),
                    hold: None,
                    kept: Vec::new(),
                })
                .unwrap();
            assert_eq!(runtime.io(), Io::Uring);
            Server {
                runtime,
                seen: seen_rx,
            }
        }

        fn call<R: Send + 'static>(
            &self,
            thread: usize,
            f: impl FnOnce(&mut Probe, &mut Context<'_, Job>) -> R + Send + 'static,
        ) -> R {
            let (reply, answer) = mpsc::channel();
            let job = Job(Box::new(move |probe, cx| reply.send(f(probe, cx)).unwrap()));
            assert!(self.runtime.handle().send(thread, job).is_ok());
            answer.recv_timeout(TIMEOUT).unwrap()
        }

        fn next(&self) -> Seen {
            self.seen.recv_timeout(TIMEOUT).unwrap()
        }

        fn accept(&self) -> (TcpStream, Sock) {
            let client = TcpStream::connect(self.runtime.local_addrs()[0]).unwrap();
            client.set_read_timeout(Some(TIMEOUT)).unwrap();
            client.set_write_timeout(Some(TIMEOUT)).unwrap();
            match self.next() {
                Seen::Accepted(_, sock) => (client, sock),
                other => panic!("expected an accepted connection, got {other:?}"),
            }
        }

        // 잠든 스레드의 `enters()`. 먼저 잠들 시간을 준다. 물음 때문에 스레드는 한 번 깬다.
        fn enters(&self) -> u64 {
            thread::sleep(Duration::from_millis(50));
            self.call(0, |_probe, cx| cx.enters())
        }

        fn stop(self) {
            self.runtime.stop();
            self.runtime.join().unwrap();
        }
    }

    fn is_canceled(error: &io::Error) -> bool {
        error.raw_os_error() == Some(libc::ECANCELED)
    }

    mod stress;

    /// U-1. 잡는 결함: 할 일 없는 바퀴가 기다리지 않고 돈다.
    #[test]
    fn an_idle_connection_with_a_receive_does_not_spin() {
        if !available("an_idle_connection_with_a_receive_does_not_spin") {
            return;
        }
        let server = Server::start(1, false);
        let (mut client, sock) = server.accept();
        server.call(0, move |_probe, cx| cx.recv(sock, 1));
        client.write_all(b"x").unwrap();
        match server.next() {
            Seen::Recv(1, Ok(Some(bytes)), true) => assert_eq!(bytes, b"x"),
            other => panic!("{other:?}"),
        }
        let before = server.enters();
        thread::sleep(Duration::from_millis(300));
        let woke = server.enters() - before;
        assert!(woke <= IDLE_WAKEUPS, "entered {woke} times");
        server.stop();
    }

    /// U-2. 잡는 결함: 바퀴마다 enter를 더 하거나 시계를 읽는다.
    #[test]
    fn a_plain_round_is_one_enter_and_reads_no_clock() {
        if !available("a_plain_round_is_one_enter_and_reads_no_clock") {
            return;
        }
        let server = Server::start(1, true);
        let (mut client, _sock) = server.accept();
        let counters = |server: &Server| {
            server.call(0, |_probe, cx| {
                (cx.enters(), URING_ROUNDS.get(), CLOCK_READS.get())
            })
        };
        let (enters, rounds, clock) = counters(&server);
        let mut byte = [0; 1];
        for at in 0..1000u32 {
            client.write_all(&[at as u8]).unwrap();
            client.read_exact(&mut byte).unwrap();
            assert_eq!(byte[0], at as u8);
        }
        // 읽기용 메시지가 든 바퀴도 enter 한 번에 시계 0번이므로 따로 빼지 않아도 같다.
        let (enters_after, rounds_after, clock_after) = counters(&server);
        let (enters, rounds) = (enters_after - enters, rounds_after - rounds);
        assert!(rounds >= 1000, "{rounds} rounds for 1000 round trips");
        assert_eq!(enters, rounds, "enters per round");
        assert_eq!(clock_after - clock, 0, "clock reads");
        server.stop();
    }

    /// U-3. 잡는 결함: EXT_ARG 기한 없이 헛돌기, `ETIME`을 오류로 보고 스레드가 끝남.
    #[test]
    fn a_timer_alone_sleeps_until_its_deadline() {
        if !available("a_timer_alone_sleeps_until_its_deadline") {
            return;
        }
        let server = Server::start(1, false);
        // 둘째 타이머를 기다리는 enter는 제출할 요청이 없어, 기한이 지나면 `ETIME`으로 돌아온다(제출한 요청이
        // 있으면 enter는 그 수를 돌려준다).
        let (set_at, deadlines) = server.call(0, |_probe, cx| {
            let now = Instant::now();
            let deadlines = [150, 300].map(|ms| now + Duration::from_millis(ms));
            for deadline in deadlines {
                cx.set_timer(deadline, 0);
            }
            (cx.enters(), deadlines)
        });
        for (at, deadline) in deadlines.into_iter().enumerate() {
            match server.next() {
                Seen::Timer(fired_at, now) => {
                    assert!(now >= deadline, "fired {:?} early", deadline - now);
                    // 타이머마다 기한까지 한 번 자고 깨어 울린다. 이유 없는 깸 하나까지 둔다.
                    let allowed = 3 * (at as u64 + 1);
                    let entered = fired_at - set_at;
                    assert!(entered <= allowed, "entered {entered} times");
                }
                other => panic!("{other:?}"),
            }
        }
        // 타이머가 울린 뒤에도 스레드는 돈다(`ETIME`은 오류가 아니다).
        assert_eq!(server.call(0, |_probe, cx| cx.thread()), 0);
        server.stop();
    }

    /// U-4. 잡는 결함: `Close` 완료가 오자마자 `Done`을 전한다.
    #[test]
    fn close_delivers_every_cancellation_before_its_done() {
        if !available("close_delivers_every_cancellation_before_its_done") {
            return;
        }
        let server = Server::start(1, false);
        let (_client, sock) = server.accept();
        server.call(0, move |_probe, cx| cx.recv(sock, 10));
        // 상대는 읽지 않는다. 보내기가 막힐 때까지 보낸다.
        loop {
            server.call(0, move |probe, cx| {
                let mut buf = cx.alloc().unwrap();
                let len = cx.spare(&mut buf).len();
                buf.fill(len);
                cx.send(sock, &buf, 20);
                probe.sending.push((20, buf));
            });
            match server.seen.recv_timeout(Duration::from_millis(300)) {
                Ok(Seen::Sent(20, Ok(_))) => {}
                Err(_) => break,
                Ok(other) => panic!("{other:?}"),
            }
        }
        server.call(0, move |_probe, cx| cx.close(sock, 30));
        // 받기의 끝, 보내기의 끝, `Done`이 poll 길과 같은 차례로 한 번씩 온다. 커널이 취소를 끝내는 차례는
        // 정해져 있지 않으므로 닫기 기록이 차례를 맞춘다.
        match server.next() {
            Seen::Recv(10, Err(error), false) => assert!(is_canceled(&error), "{error}"),
            other => panic!("expected the receive's end first, got {other:?}"),
        }
        match server.next() {
            Seen::Sent(20, _) => {}
            other => panic!("expected the send's end second, got {other:?}"),
        }
        match server.next() {
            Seen::Done(30, result) => result.unwrap(),
            other => panic!("expected Done last, got {other:?}"),
        }
        assert!(server
            .seen
            .recv_timeout(Duration::from_millis(200))
            .is_err());
        server.stop();
    }

    /// U-5. 잡는 결함: 세대 없는 `user_data`로 늦은 완료가 새 소켓에 붙는다.
    #[test]
    fn late_completions_of_a_closed_socket_never_reach_its_slot_successor() {
        if !available("late_completions_of_a_closed_socket_never_reach_its_slot_successor") {
            return;
        }
        let server = Server::start(1, false);
        let peers = TcpListener::bind("127.0.0.1:0").unwrap();
        for round in 0..20u64 {
            let (mut client_a, a) = server.accept();
            client_a.write_all(b"a").unwrap();
            let mut client_b = TcpStream::connect(peers.local_addr().unwrap()).unwrap();
            let (stream_b, _) = peers.accept().unwrap();
            let (token_a, close_a, token_b) = (round * 10 + 1, round * 10 + 2, round * 10 + 3);
            let b = server.call(0, move |_probe, cx| {
                cx.recv(a, token_a);
                // A를 닫고 곧바로 B를 붙여 같은 자리를 다시 쓰게 한다.
                cx.close(a, close_a);
                let b = cx.attach(stream_b).unwrap();
                cx.recv(b, token_b);
                b
            });
            assert_eq!(
                b.key().as_usize() as u32,
                a.key().as_usize() as u32,
                "same slot"
            );
            assert_ne!(b, a);
            client_b.write_all(b"b").unwrap();
            let (mut closed, mut got_b) = (false, false);
            while !(closed && got_b) {
                match server.next() {
                    Seen::Recv(t, Err(error), false) if t == token_a => {
                        assert!(is_canceled(&error), "{error}")
                    }
                    Seen::Done(t, result) if t == close_a => {
                        result.unwrap();
                        closed = true;
                    }
                    Seen::Recv(t, Ok(Some(bytes)), true) if t == token_b => {
                        assert_eq!(bytes, b"b");
                        got_b = true;
                    }
                    other => panic!("round {round}: {other:?}"),
                }
            }
            server.call(0, move |_probe, cx| cx.close(b, 0));
            assert!(matches!(server.next(), Seen::Recv(t, Err(_), false) if t == token_b));
            assert!(matches!(server.next(), Seen::Done(0, Ok(()))));
        }
        server.stop();
    }

    /// A-9. 잡는 결함: 공용 풀 바닥을 조용히 미뤄 핸들러가 영원히 기다린다 / 다시 건 받기가 남은 데이터를 못
    /// 받는다.
    #[test]
    fn pool_exhaustion_still_ends_receives_with_enobufs() {
        if !available("pool_exhaustion_still_ends_receives_with_enobufs") {
            return;
        }
        let server = Server::start(1, false);
        let (client, sock) = server.accept();
        server.call(0, move |probe, cx| {
            probe.keep = true;
            cx.recv(sock, 1);
        });
        let stop = Arc::new(AtomicBool::new(false));
        let writer = {
            let stop = Arc::clone(&stop);
            let mut client = client.try_clone().unwrap();
            client
                .set_write_timeout(Some(Duration::from_millis(100)))
                .unwrap();
            thread::spawn(move || {
                let chunk = vec![5; 64 * 1024];
                while !stop.load(Relaxed) {
                    match client.write(&chunk) {
                        Ok(_) => {}
                        Err(e)
                            if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                        Err(e) => panic!("{e}"),
                    }
                }
            })
        };
        loop {
            match server.next() {
                Seen::Recv(1, Ok(Some(_)), true) => {}
                Seen::Starved(free, allocated, held) => {
                    assert_eq!(free, 0, "the pool is empty");
                    assert!(!allocated, "nothing is left to alloc");
                    assert_eq!(held, Sizes::default().count, "every buffer is held");
                    break;
                }
                other => panic!("{other:?}"),
            }
        }
        assert!(matches!(server.next(), Seen::Recv(1, Err(_), false)));
        stop.store(true, Relaxed);
        writer.join().unwrap();
        // 쥔 버퍼를 돌려주고 다시 건다. 새 데이터 없이 소켓에 남은 것을 받는다.
        let free = server.call(0, move |probe, cx| {
            probe.keep = false;
            for buf in probe.held.drain(..) {
                cx.release(buf);
            }
            let free = cx.free_buffers();
            cx.recv(sock, 2);
            free
        });
        assert_eq!(
            free,
            Sizes::default().count,
            "released buffers went back to the pool"
        );
        match server.next() {
            Seen::Recv(2, Ok(Some(bytes)), true) => assert!(!bytes.is_empty()),
            other => panic!("{other:?}"),
        }
        drop(client);
        server.stop();
    }

    /// U-9. 잡는 결함: 그 자리에서 핸들러를 부르거나 `NOP` 없이 줄에 남겨 잠든다.
    #[test]
    fn a_dead_sock_request_finishes_after_the_call_returns() {
        if !available("a_dead_sock_request_finishes_after_the_call_returns") {
            return;
        }
        let server = Server::start(1, false);
        let (_client, sock) = server.accept();
        server.call(0, move |_probe, cx| cx.close(sock, 1));
        assert!(matches!(server.next(), Seen::Done(1, Ok(()))));
        // `Probe::message`가 `inside`를 켠 채 부른다. 요청 메서드 안에서 완료가 오면 `completed`가 패닉한다.
        server.call(0, move |probe, cx| {
            cx.recv(sock, 2);
            let buf = cx.alloc().unwrap();
            cx.send(sock, &buf, 3);
            cx.release(buf);
            cx.close(sock, 4);
            assert!(probe.inside);
        });
        let mut tokens = Vec::new();
        for _ in 0..3 {
            match server.next() {
                Seen::Recv(t, Err(e), false) | Seen::Sent(t, Err(e)) | Seen::Done(t, Err(e)) => {
                    assert_eq!(e.kind(), ErrorKind::NotFound);
                    tokens.push(t);
                }
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(tokens, [2, 3, 4]);
        server.stop();
    }

    /// U-10. 잡는 결함: `Ring`의 `Drop`이 취소를 넣지 않고 영원히 기다린다.
    #[test]
    fn a_handler_panic_with_requests_in_flight_joins_without_hanging() {
        if !available("a_handler_panic_with_requests_in_flight_joins_without_hanging") {
            return;
        }
        let server = Server::start(1, false);
        let (_client, sock) = server.accept();
        server.call(0, move |probe, cx| {
            cx.recv(sock, 1);
            let mut buf = cx.alloc().unwrap();
            buf.fill(1);
            cx.send(sock, &buf, 2);
            probe.sending.push((2, buf));
        });
        let Server { runtime, seen } = server;
        let job = Job(Box::new(move |_probe, _cx| {
            panic!("boom with requests in flight on {sock:?}");
        }));
        let _ = runtime.handle().send(0, job);
        let (joined, join) = mpsc::channel();
        thread::spawn(move || {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| runtime.join()));
            joined.send(result.is_err()).unwrap();
        });
        assert!(join.recv_timeout(TIMEOUT).unwrap(), "join did not panic");
        drop(seen);
    }

    /// U-11. 잡는 결함: 로그 문구, 대체 방향.
    #[test]
    fn auto_logs_and_falls_back_when_the_check_fails() {
        let failed = || {
            Err(crate::uring::unavailable(
                "probe",
                io::Error::new(ErrorKind::Unsupported, "X"),
            ))
        };
        let (io, line) = probe::resolve(Io::Auto, failed).unwrap();
        assert_eq!(io, Io::Poll);
        assert_eq!(
            line.unwrap(),
            "corgio: io: poll (io_uring unavailable: probe: X)"
        );
        let (io, line) = probe::resolve(Io::Auto, || Ok(())).unwrap();
        assert_eq!(
            (io, line.unwrap().as_str()),
            (Io::Uring, "corgio: io: io_uring")
        );
        let (io, line) = probe::resolve(Io::Uring, || Ok(())).unwrap();
        assert_eq!(
            (io, line.unwrap().as_str()),
            (Io::Uring, "corgio: io: io_uring")
        );
        let error = probe::resolve(Io::Uring, failed).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
        assert_eq!(error.to_string(), "io_uring unavailable: probe: X");
        let (io, line) = probe::resolve(Io::Poll, || panic!("no check for poll")).unwrap();
        assert_eq!((io, line), (Io::Poll, None));
    }

    /// U-12. 잡는 결함: 스레드 0만 리슨하거나, 포트 0을 스레드마다 따로 고른다.
    #[test]
    fn every_thread_accepts_on_its_own_reuseport_socket() {
        if !available("every_thread_accepts_on_its_own_reuseport_socket") {
            return;
        }
        const THREADS: usize = 4;
        const CONNS: usize = 64;
        let server = Server::start(THREADS, false);
        let addr = server.runtime.local_addrs()[0];
        assert_ne!(addr.port(), 0);
        let clients: Vec<TcpStream> = (0..CONNS)
            .map(|_| TcpStream::connect(addr).unwrap())
            .collect();
        let mut by_thread = [0usize; THREADS];
        for _ in 0..CONNS {
            match server.next() {
                Seen::Accepted(thread, _) => by_thread[thread] += 1,
                other => panic!("{other:?}"),
            }
        }
        let accepting = by_thread.iter().filter(|&&n| n > 0).count();
        eprintln!("accepted by thread: {by_thread:?}");
        assert!(accepting >= 2, "{by_thread:?}");
        drop(clients);
        server.stop();
    }

    fn uring_socks<'c>(cx: &'c mut Context<'_, Job>) -> &'c mut super::Socks {
        match &mut cx.backend {
            crate::handler::Backend::Uring(socks) => socks,
            crate::handler::Backend::Poll(_) => unreachable!("the io_uring path"),
        }
    }

    /// 검수 P1. 잡는 결함: `close`의 취소와 닫기를 하나씩 넣어, 제출 큐가 그 사이에서 차면 둘이 다른 제출로
    /// 갈라진다(링크가 끊겨 닫기가 먼저 돌 수 있다).
    #[test]
    fn close_keeps_cancel_and_close_in_one_submission_at_a_full_queue() {
        if !available("close_keeps_cancel_and_close_in_one_submission_at_a_full_queue") {
            return;
        }
        let server = Server::start(1, false);
        let (mut client_a, a) = server.accept();
        let (_client_b, b) = server.accept();
        let (splits, shutdowns) = server.call(0, move |_probe, cx| {
            cx.recv(a, 1);
            // B의 쓰기 닫기로 제출 큐를 자리 하나만 남기고 채운다.
            let mut shutdowns = 0u64;
            while uring_socks(cx).ring().sq_len() < 255 {
                cx.shutdown_write(b, 100 + shutdowns);
                shutdowns += 1;
            }
            let before = super::LINK_SPLITS.get();
            cx.close(a, 2);
            (super::LINK_SPLITS.get() - before, shutdowns)
        });
        assert_eq!(splits, 0, "cancel and close went to different submissions");
        let (mut recv_end, mut done, mut seen_shutdowns) = (false, false, 0);
        while !(recv_end && done && seen_shutdowns == shutdowns) {
            match server.next() {
                Seen::Recv(1, Err(error), false) => {
                    assert!(is_canceled(&error), "{error}");
                    recv_end = true;
                }
                Seen::Done(2, result) => {
                    assert!(recv_end, "Done before the receive's end");
                    result.unwrap();
                    done = true;
                }
                Seen::Done(t, _) if t >= 100 => seen_shutdowns += 1,
                other => panic!("{other:?}"),
            }
        }
        // 상대는 닫힌 것을 본다.
        let mut byte = [0; 1];
        assert_eq!(client_a.read(&mut byte).unwrap(), 0);
        server.stop();
    }

    /// 검수 P3(수락). 잡는 결함: 연결 하나에 그치지 않는 accept 오류에 재시도 타이머를 걸지 않거나 곧바로 다시
    /// 걸어 헛돈다. 리슨 소켓의 accept 오류는 시험에서 낼 수 없으므로(io_uring은 파일 디스크립터 한도를 요청을
    /// 걸 때 읽는다) 그 완료를 처리하는 함수에 `EMFILE`을 직접 넣는다.
    #[test]
    fn an_accept_error_retries_after_half_a_second() {
        if !available("an_accept_error_retries_after_half_a_second") {
            return;
        }
        let server = Server::start(1, false);
        let (rearms, failed_at) = server.call(0, |probe, cx| {
            let rearms = super::ACCEPT_REARMS.get();
            let failed_at = Instant::now();
            super::listen::on_accept(probe, cx, &[], 0, -libc::EMFILE, false);
            (rearms, failed_at)
        });
        match server.next() {
            Seen::AcceptError(error) => assert_eq!(error.raw_os_error(), Some(libc::EMFILE)),
            other => panic!("{other:?}"),
        }
        // 0.5초 전에는 다시 걸지 않는다.
        thread::sleep(Duration::from_millis(300));
        assert_eq!(
            server.call(0, |_probe, _cx| super::ACCEPT_REARMS.get()),
            rearms
        );
        let deadline = Instant::now() + TIMEOUT;
        while server.call(0, |_probe, _cx| super::ACCEPT_REARMS.get()) == rearms {
            assert!(Instant::now() < deadline, "the accept was not retried");
            thread::sleep(Duration::from_millis(10));
        }
        assert!(failed_at.elapsed() >= Duration::from_millis(500));
        // 다시 건 뒤에도 수락한다.
        let (_client, _sock) = server.accept();
        server.stop();
    }

    // 그룹마다의 받기 묶음(⑥-2 조각 A)의 테스트. 받은 데이터는 `sink`가 세고 무늬를 확인한다.
    mod groups {
        use super::*;
        use crate::uring::run::{PER_ROUND_BUFS_MAX, REARMS, RING_TOUCHED_MAX, UNREGISTERS};
        use crate::Group;
        use std::sync::atomic::AtomicU64;

        fn counts(n: usize) -> Arc<Vec<AtomicU64>> {
            Arc::new((0..n).map(|_| AtomicU64::new(0)).collect())
        }

        fn sink(server: &Server, counts: &Arc<Vec<AtomicU64>>) {
            let counts = Arc::clone(counts);
            server.call(0, move |probe, _cx| probe.sink = Some(counts));
        }

        // 연결 하나를 받아 `group`에 넣고 토큰 `token`으로 연속 받기를 건다.
        fn accept_into(server: &Server, group: Group, token: u64) -> (TcpStream, Sock) {
            let (client, sock) = server.accept();
            server.call(0, move |_probe, cx| {
                cx.set_group(sock, group).unwrap();
                cx.recv(sock, token);
            });
            (client, sock)
        }

        // `client`에 무늬를 `limit`바이트까지(없으면 `stop`까지) 쓰는 스레드. 쓴 바이트 수를 돌려준다.
        fn pour(
            mut client: TcpStream,
            limit: Option<u64>,
            stop: Arc<AtomicBool>,
        ) -> thread::JoinHandle<u64> {
            client
                .set_write_timeout(Some(Duration::from_millis(100)))
                .unwrap();
            thread::spawn(move || {
                let mut offset = 0u64;
                let mut chunk = vec![0u8; 64 * 1024];
                while !stop.load(Relaxed) && limit.is_none_or(|limit| offset < limit) {
                    let len = limit.map_or(chunk.len(), |limit| {
                        (limit - offset).min(chunk.len() as u64) as usize
                    });
                    for (at, byte) in chunk[..len].iter_mut().enumerate() {
                        *byte = pattern(offset + at as u64);
                    }
                    match client.write(&chunk[..len]) {
                        Ok(n) => offset += n as u64,
                        Err(e)
                            if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                        Err(_) => break,
                    }
                }
                offset
            })
        }

        // `done`이 참이 될 때까지 기다린다.
        fn until(what: &str, limit: Duration, mut done: impl FnMut() -> bool) {
            let deadline = Instant::now() + limit;
            while !done() {
                assert!(Instant::now() < deadline, "timed out waiting for {what}");
                thread::sleep(Duration::from_millis(5));
            }
        }

        fn total(counts: &[AtomicU64], range: std::ops::Range<usize>) -> u64 {
            counts[range].iter().map(|count| count.load(Relaxed)).sum()
        }

        /// A-1. 잡는 결함: 몫을 보지 않고 채운다.
        #[test]
        fn uring_shares_one_to_three_divide_refilled_buffers() {
            if !available("uring_shares_one_to_three_divide_refilled_buffers") {
                return;
            }
            let server = Server::start(1, false);
            let counts = counts(16);
            sink(&server, &counts);
            let [g1, g3] = server.call(0, |_probe, cx| {
                [100, 300].map(|share| cx.create_group(share).unwrap())
            });
            let stop = Arc::new(AtomicBool::new(false));
            let mut writers = Vec::new();
            for token in 0..16u64 {
                let group = if token < 8 { g1 } else { g3 };
                let (client, _sock) = accept_into(&server, group, token);
                writers.push(pour(client, None, Arc::clone(&stop)));
            }
            thread::sleep(Duration::from_millis(300));
            let (a0, b0) = (total(&counts, 0..8), total(&counts, 8..16));
            thread::sleep(Duration::from_secs(2));
            let (a1, b1) = (total(&counts, 0..8), total(&counts, 8..16));
            stop.store(true, Relaxed);
            for writer in writers {
                writer.join().unwrap();
            }
            let ratio = (b1 - b0) as f64 / (a1 - a0) as f64;
            eprintln!("A-1 bytes: {} : {} (ratio {ratio:.2})", a1 - a0, b1 - b0);
            assert!((2.4..3.6).contains(&ratio), "ratio {ratio}");
            server.stop();
        }

        /// A-2. 잡는 결함: 모든 그룹이 묶음 하나를 같이 쓴다 / A 때문에 바퀴가 막힌다.
        ///
        /// 묶음 상태를 직접 본다(⑥-2 A 검수 P3-5): A와 B의 묶음 번호가 다르고, B가 받기만 걸고 쉬는 동안 B 묶음에
        /// 버퍼가 있고, A가 쥔 버퍼는 모두 A 묶음에서 왔다(그 버퍼의 그룹이 A다).
        #[test]
        fn an_empty_group_ring_does_not_stop_another_group() {
            if !available("an_empty_group_ring_does_not_stop_another_group") {
                return;
            }
            let server = Server::start(1, false);
            let counts = counts(2);
            sink(&server, &counts);
            let [ga, gb] = server.call(0, |_probe, cx| {
                [100, 100].map(|share| cx.create_group(share).unwrap())
            });
            // A가 받은 버퍼는 핸들러가 쥔다. A 묶음은 쓰는 대로 빈다.
            server.call(0, |probe, _cx| probe.hold = Some(0));
            let stop = Arc::new(AtomicBool::new(false));
            let (client_a, _) = accept_into(&server, ga, 0);
            let writer = pour(client_a, Some(32 << 20), Arc::clone(&stop));
            let (mut client_b, _) = accept_into(&server, gb, 1);
            let (bgid_a, bgid_b) = server.call(0, move |_probe, cx| {
                let rings = &uring_socks(cx).ring().rings;
                (rings.bgid(ga), rings.bgid(gb))
            });
            assert_ne!(bgid_a, bgid_b, "both groups use one ring");
            let started = Instant::now();
            let mut offset = 0u64;
            let mut released = Instant::now();
            for _ in 0..100 {
                let message: Vec<u8> = (offset..offset + 100).map(pattern).collect();
                client_b.write_all(&message).unwrap();
                offset += 100;
                until("B's message", TIMEOUT, || counts[1].load(Relaxed) == offset);
                // B는 다음 메시지를 기다린다. 바퀴 끝의 채우기가 B 묶음에 버퍼를 넣을 때까지 본다.
                until("a buffer in B's ring", TIMEOUT, || {
                    server.call(0, move |_probe, cx| {
                        let rings = &uring_socks(cx).ring().rings;
                        rings.get(bgid_b).inring > 0
                    })
                });
                let foreign = server.call(0, move |probe, cx| {
                    let crate::buf::Store::Uring(pool) = &cx.buffers.store else {
                        unreachable!("the io_uring path");
                    };
                    probe
                        .held
                        .iter()
                        .filter(|buf| pool.owner(buf.bid) != Some(ga))
                        .count()
                });
                assert_eq!(foreign, 0, "buffers A holds came from another ring");
                if released.elapsed() >= Duration::from_secs(1) {
                    server.call(0, |probe, cx| {
                        if let Some(buf) = probe.held.pop() {
                            cx.release(buf);
                        }
                    });
                    released = Instant::now();
                }
            }
            eprintln!("A-2: B's 100 messages in {:?}", started.elapsed());
            stop.store(true, Relaxed);
            server.call(0, |probe, cx| {
                probe.hold = None;
                for buf in probe.held.drain(..) {
                    cx.release(buf);
                }
            });
            writer.join().unwrap();
            server.stop();
        }

        /// A-3. 잡는 결함: `ENOBUFS`를 핸들러에 내거나 다시 걸지 않는다.
        #[test]
        fn enobufs_rearm_keeps_every_byte_in_order() {
            if !available("enobufs_rearm_keeps_every_byte_in_order") {
                return;
            }
            const LEN: u64 = 32 << 20;
            let server = Server::start(1, false);
            let counts = counts(2);
            sink(&server, &counts);
            let [ga, gb] = server.call(0, |_probe, cx| {
                [100, 100].map(|share| cx.create_group(share).unwrap())
            });
            // B에 받기만 걸어 흐름 있는 그룹을 둘로 만든다(몫 모드).
            let (_client_b, _) = accept_into(&server, gb, 1);
            let (client_a, _) = accept_into(&server, ga, 0);
            let writer = pour(client_a, Some(LEN), Arc::new(AtomicBool::new(false)));
            until("A's bytes", Duration::from_secs(30), || {
                counts[0].load(Relaxed) == LEN
            });
            assert_eq!(writer.join().unwrap(), LEN);
            // 쓰는 쪽이 끝나며 연결을 닫으므로 EOF 하나만 온다. 그 전에 받기가 끝나 핸들러에 보이면 안 된다.
            match server.next() {
                Seen::Recv(0, Ok(None), false) => {}
                other => panic!("the handler saw a receive end before EOF: {other:?}"),
            }
            let rearms = server.call(0, |_probe, _cx| REARMS.get());
            eprintln!("A-3 rearms: {rearms}");
            assert!(rearms > 0);
            server.stop();
        }

        /// A-4. 잡는 결함: `ENOBUFS`로 끝난 소켓을 다시 걸지 않아 EOF를 잃는다 / `ENOBUFS`를 EOF로 읽는다.
        #[test]
        fn peer_close_on_an_empty_ring_is_delivered_as_eof() {
            if !available("peer_close_on_an_empty_ring_is_delivered_as_eof") {
                return;
            }
            const LEN: u64 = 128 << 10;
            let server = Server::start(1, false);
            let counts = counts(2);
            sink(&server, &counts);
            let [ga, gb] = server.call(0, |_probe, cx| {
                [100, 100].map(|share| cx.create_group(share).unwrap())
            });
            let (_client_b, _) = accept_into(&server, gb, 1);
            let (client_a, _) = accept_into(&server, ga, 0);
            // A 묶음에는 대기용 버퍼 하나뿐이다. 그보다 많이 보내고 닫으면 묶음이 비어 받기가 끝난 뒤에 EOF가 남는다.
            let writer = pour(client_a, Some(LEN), Arc::new(AtomicBool::new(false)));
            assert_eq!(writer.join().unwrap(), LEN);
            match server.next() {
                Seen::Recv(0, Ok(None), false) => {}
                other => panic!("expected EOF, got {other:?}"),
            }
            assert_eq!(counts[0].load(Relaxed), LEN);
            assert!(server.call(0, |_probe, _cx| REARMS.get()) > 0);
            server.stop();
        }

        /// A-5. 잡는 결함: 걸린 받기가 있는데 해제 / 같은 bgid를 다시 등록 / 묶음 안 버퍼를 돌려받지 않음.
        #[test]
        fn removing_a_group_unregisters_after_the_last_receive() {
            if !available("removing_a_group_unregisters_after_the_last_receive") {
                return;
            }
            let server = Server::start(1, false);
            let (_client, sock) = server.accept();
            let (group, free, unregisters) = server.call(0, |_probe, cx| {
                let group = cx.create_group(100).unwrap();
                (group, cx.free_buffers(), UNREGISTERS.get())
            });
            // 받기를 걸고, 바퀴 끝의 채우기가 G 묶음에 대기용 버퍼를 넣어 받기를 걸 때까지 기다린다. 메시지가
            // 한 바퀴에 여럿 꺼내질 수 있으므로 바퀴 수가 아니라 걸린 받기 수를 본다.
            server.call(0, move |_probe, cx| {
                cx.set_group(sock, group).unwrap();
                cx.recv(sock, 1);
            });
            until("the receive on G", TIMEOUT, || {
                server.call(0, move |_probe, cx| {
                    let rings = &uring_socks(cx).ring().rings;
                    rings.get(rings.bgid(group)).armed == 1
                })
            });
            let during = server.call(0, move |_probe, cx| {
                cx.close(sock, 2);
                cx.remove_group(group).unwrap();
                let during = UNREGISTERS.get();
                // 없애는 중인 묶음이 등록된 채로 새 그룹을 만들 수 있다(`EEXIST` 없음).
                let fresh = cx.create_group(100).unwrap();
                cx.remove_group(fresh).unwrap();
                during
            });
            assert_eq!(during, unregisters, "unregistered before the receive ended");
            match server.next() {
                Seen::Recv(1, Err(error), false) => assert!(is_canceled(&error), "{error}"),
                other => panic!("{other:?}"),
            }
            assert!(matches!(server.next(), Seen::Done(2, Ok(()))));
            let (after, free_after) =
                server.call(0, |_probe, cx| (UNREGISTERS.get(), cx.free_buffers()));
            // G와, 걸린 받기가 없어 곧바로 해제된 새 그룹.
            assert_eq!(after, unregisters + 2);
            assert_eq!(free_after, free, "buffers in the removed ring came back");
            server.stop();
        }

        /// A-6. 잡는 결함: 같은 버퍼를 두 묶음에, 또는 핸들러가 쥔 버퍼를 묶음에 넣는다.
        #[test]
        fn no_buffer_is_in_two_places_at_once() {
            if !available("no_buffer_is_in_two_places_at_once") {
                return;
            }
            const CONNS: usize = 32;
            let server = Server::start(1, false);
            let counts = counts(256);
            sink(&server, &counts);
            let mut groups = vec![Group::default()];
            groups.extend(server.call(0, |_probe, cx| {
                [100, 200, 300].map(|share| cx.create_group(share).unwrap())
            }));
            let stop = Arc::new(AtomicBool::new(false));
            let mut writers = Vec::new();
            // (토큰, 소켓, 받기가 걸렸는가)
            let mut conns = Vec::new();
            let mut next_token = 0u64;
            let mut seed = 0x2545_f491_4f6c_dd1du64;
            let mut random = move |n: usize| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                (seed % n as u64) as usize
            };
            for at in 0..CONNS {
                let (client, sock) = accept_into(&server, groups[at % 4], next_token);
                writers.push(pour(client, None, Arc::clone(&stop)));
                conns.push((next_token, sock, true));
                next_token += 1;
            }
            // 받기가 끝나는 것(취소, 닫기)을 기다린다.
            let ended = |token: u64, done: u64| {
                let (mut end, mut finished) = (false, false);
                while !(end && finished) {
                    match server.next() {
                        Seen::Recv(t, _, false) if t == token => end = true,
                        Seen::Done(t, _) if t == done => finished = true,
                        Seen::Recv(_, _, false) => {}
                        other => panic!("{other:?}"),
                    }
                }
            };
            let deadline = Instant::now() + Duration::from_secs(3);
            let mut ops = 0;
            while Instant::now() < deadline {
                ops += 1;
                let at = random(CONNS);
                let (token, sock, armed) = conns[at];
                match random(4) {
                    0 if armed => {
                        server.call(0, move |_probe, cx| cx.cancel_recv(sock, 1 << 40));
                        ended(token, 1 << 40);
                        conns[at].2 = false;
                    }
                    0 | 1 if !armed => {
                        let group = groups[random(4)];
                        server.call(0, move |_probe, cx| {
                            cx.set_group(sock, group).unwrap();
                            cx.recv(sock, token);
                        });
                        conns[at].2 = true;
                    }
                    2 => {
                        let (group, share) = (groups[1 + random(3)], 1 + random(1000) as u32);
                        server.call(0, move |_probe, cx| cx.set_share(group, share).unwrap());
                    }
                    3 if next_token < 256 => {
                        server.call(0, move |_probe, cx| cx.close(sock, 2 << 40));
                        if armed {
                            ended(token, 2 << 40);
                        } else {
                            assert!(matches!(server.next(), Seen::Done(_, Ok(()))));
                        }
                        let (client, sock) = accept_into(&server, groups[random(4)], next_token);
                        writers.push(pour(client, None, Arc::clone(&stop)));
                        conns[at] = (next_token, sock, true);
                        next_token += 1;
                    }
                    _ => {}
                }
            }
            stop.store(true, Relaxed);
            for writer in writers {
                writer.join().unwrap();
            }
            eprintln!("A-6: {ops} operations, {} bytes", total(&counts, 0..256));
            assert!(total(&counts, 0..256) > 0);
            server.stop();
        }

        /// A-7. 잡는 결함: 묶음을 늘 크게 채워 버퍼를 다 건드린다.
        #[test]
        fn a_single_group_ring_holds_only_what_it_uses() {
            if !available("a_single_group_ring_holds_only_what_it_uses") {
                return;
            }
            let server = Server::start(1, true);
            let mut clients: Vec<TcpStream> = (0..4).map(|_| server.accept().0).collect();
            let mut byte = [0; 1];
            for at in 0..1000u32 {
                let client = &mut clients[at as usize % 4];
                client.write_all(&[at as u8]).unwrap();
                client.read_exact(&mut byte).unwrap();
                assert_eq!(byte[0], at as u8);
            }
            let (ring_max, touched) = server.call(0, |_probe, cx| {
                let touched = match &cx.buffers.store {
                    crate::buf::Store::Uring(pool) => pool.touched(),
                    crate::buf::Store::Poll(_) => unreachable!("the io_uring path"),
                };
                (RING_TOUCHED_MAX.get(), touched)
            });
            eprintln!("A-7: RING_TOUCHED_MAX {ring_max}, touched {touched}");
            assert!(ring_max <= 8, "{ring_max} buffers published in one round");
            assert!(touched <= 16, "{touched} buffers touched");
            server.stop();
        }

        /// A-8. 잡는 결함: 채우기가 시계를 읽거나 enter를 더 한다. 한 소켓 부하에서 바퀴당 버퍼 수의 최댓값
        /// (`PER_ROUND_BUFS_MAX`)을 기록한다(단언하지 않는다).
        #[test]
        fn a_plain_round_is_still_one_enter_and_no_clock() {
            if !available("a_plain_round_is_still_one_enter_and_no_clock") {
                return;
            }
            const LEN: u64 = 32 << 20;
            let server = Server::start(1, false);
            let counts = counts(1);
            sink(&server, &counts);
            let (client, _sock) = accept_into(&server, Group::default(), 0);
            let before = server.call(0, |_probe, cx| {
                (cx.enters(), URING_ROUNDS.get(), CLOCK_READS.get())
            });
            let writer = pour(client, Some(LEN), Arc::new(AtomicBool::new(false)));
            until("the bytes", Duration::from_secs(30), || {
                counts[0].load(Relaxed) == LEN
            });
            writer.join().unwrap();
            let after = server.call(0, |_probe, cx| {
                (
                    cx.enters(),
                    URING_ROUNDS.get(),
                    CLOCK_READS.get(),
                    PER_ROUND_BUFS_MAX.get(),
                    REARMS.get(),
                )
            });
            let (enters, rounds, clock) =
                (after.0 - before.0, after.1 - before.1, after.2 - before.2);
            eprintln!(
                "A-8: {rounds} rounds, {enters} enters, {clock} clock reads, PER_ROUND_BUFS_MAX {}, rearms {}",
                after.3, after.4
            );
            assert_eq!(enters, rounds, "enters per round");
            assert_eq!(clock, 0, "clock reads");
            server.stop();
        }

        /// ⑥-2 A 검수 P2-1. 잡는 결함: 바퀴 끝에 남은 묶음을 버릴 때 몫의 앞섬이 지워져 몫이 작은 그룹도 바퀴마다
        /// 버퍼를 받는다(1:10이 1:7로 갇힌다). B는 한 바퀴 예산을 넘게 채울 만큼 연결이 많다. 바퀴 예산이 작아야
        /// (버퍼 8개) 바퀴마다 하나씩이 몫을 넘으므로 버퍼를 64 KiB로 띄운다(검수 재현과 같다).
        ///
        /// 받은 바이트로 견주면 다른 테스트와 함께 돌 때 쓰는 쪽이 느려져 A가 몫만큼 받을 데이터를 갖지 못한다(그때
        /// A의 `deferred`는 0인데 비율이 13.7로 올랐다). 그래서 예산이 다했는데 채우고 싶던 묶음이 남은 바퀴
        /// (`FULL_FILLS`)에서 그룹마다 채운 버퍼 수로 견준다.
        #[test]
        fn uring_shares_one_to_ten_hold_across_rounds() {
            if !available("uring_shares_one_to_ten_hold_across_rounds") {
                return;
            }
            const A: u64 = 8;
            const B: u64 = 48;
            let server = Server::start_sized(1, false, 64 * 1024);
            let counts = counts((A + B) as usize);
            sink(&server, &counts);
            let [ga, gb] = server.call(0, |_probe, cx| {
                [100, 1000].map(|share| cx.create_group(share).unwrap())
            });
            let stop = Arc::new(AtomicBool::new(false));
            let mut writers = Vec::new();
            for token in 0..A + B {
                let group = if token < A { ga } else { gb };
                let (client, _sock) = accept_into(&server, group, token);
                writers.push(pour(client, None, Arc::clone(&stop)));
            }
            thread::sleep(Duration::from_millis(300));
            server.call(0, |_probe, _cx| super::super::FULL_FILLS.take());
            thread::sleep(Duration::from_secs(2));
            let (rounds, fills) = server.call(0, |_probe, _cx| super::super::FULL_FILLS.take());
            stop.store(true, Relaxed);
            for writer in writers {
                writer.join().unwrap();
            }
            let filled = |group| {
                fills
                    .iter()
                    .find(|(g, _)| *g == group)
                    .map_or(0, |(_, c)| *c)
            };
            let (a, b) = (filled(ga), filled(gb));
            assert!(rounds >= 100, "only {rounds} saturated rounds");
            let ratio = b as f64 / a as f64;
            eprintln!("P2-1 buffers over {rounds} saturated rounds: {a} : {b} (ratio {ratio:.2})");
            assert!((8.0..=12.0).contains(&ratio), "ratio {ratio:.2}");
            server.stop();
        }

        /// ⑥-2 A 검수 P2-2. 잡는 결함: 바퀴 예산이 다해 못 채운 묶음이 다음 바퀴에 한가한 묶음으로 보여 예산 밖
        /// 대기용 버퍼를 받는다. 모든 그룹이 쉬지 않고 받으므로 한가한 묶음이 없고, 몫 모드 바퀴의 평균 채움이 바퀴
        /// 예산을 넘지 않아야 한다(부하가 자리 잡기 전의 대기용 몇 개만큼 여유를 둔다).
        #[test]
        fn rings_short_of_budget_get_no_standby_buffer() {
            if !available("rings_short_of_budget_get_no_standby_buffer") {
                return;
            }
            const LIGHT: u64 = 15;
            let server = Server::start(1, false);
            let counts = counts(8 + LIGHT as usize);
            sink(&server, &counts);
            let heavy = server.call(0, |_probe, cx| cx.create_group(10000).unwrap());
            let stop = Arc::new(AtomicBool::new(false));
            let mut writers = Vec::new();
            for token in 0..8 {
                let (client, _sock) = accept_into(&server, heavy, token);
                writers.push(pour(client, None, Arc::clone(&stop)));
            }
            for token in 8..8 + LIGHT {
                let light = server.call(0, |_probe, cx| cx.create_group(100).unwrap());
                let (client, _sock) = accept_into(&server, light, token);
                writers.push(pour(client, None, Arc::clone(&stop)));
            }
            thread::sleep(Duration::from_millis(300));
            let before = server.call(0, |_probe, _cx| super::super::SHARED_FILLS.get());
            thread::sleep(Duration::from_secs(1));
            let (after, budget) = server.call(0, |_probe, cx| {
                let sizes = match &cx.buffers.store {
                    crate::buf::Store::Uring(pool) => pool.sizes(),
                    crate::buf::Store::Poll(_) => unreachable!("the io_uring path"),
                };
                (
                    super::super::SHARED_FILLS.get(),
                    crate::flows::R / sizes.buffer,
                )
            });
            stop.store(true, Relaxed);
            for writer in writers {
                writer.join().unwrap();
            }
            let (rounds, buffers) = (after.0 - before.0, after.1 - before.1);
            let average = buffers as f64 / rounds as f64;
            eprintln!("P2-2: {buffers} buffers over {rounds} rounds, {average:.2} per round, budget {budget}");
            assert!(rounds > 0, "never divided");
            assert!(average <= budget as f64 + 0.5, "{average:.2} per round");
            server.stop();
        }

        /// ⑥-2 A 검수 P2-3. 잡는 결함: 받기를 모두 거둔 그룹 묶음에 넣어 둔 버퍼가 그룹을 없애기 전까지 공용 풀로
        /// 돌아오지 않는다.
        #[test]
        fn a_ring_without_receives_returns_its_buffers() {
            if !available("a_ring_without_receives_returns_its_buffers") {
                return;
            }
            const CONNS: u64 = 8;
            const LEN: u64 = 16 << 20;
            let server = Server::start(1, false);
            let counts = counts(CONNS as usize);
            sink(&server, &counts);
            let free = server.call(0, |_probe, cx| cx.free_buffers());
            let mut socks = Vec::new();
            // 연결은 열어 둔다(받기는 EOF가 아니라 취소로 끝난다).
            let mut clients = Vec::new();
            let mut writers = Vec::new();
            for token in 0..CONNS {
                let (client, sock) = accept_into(&server, Group::default(), token);
                let writer = client.try_clone().unwrap();
                writers.push(pour(writer, Some(LEN), Arc::new(AtomicBool::new(false))));
                clients.push(client);
                socks.push(sock);
            }
            until("the bytes", Duration::from_secs(30), || {
                total(&counts, 0..CONNS as usize) == CONNS * LEN
            });
            for writer in writers {
                assert_eq!(writer.join().unwrap(), LEN);
            }
            let inring = server.call(0, |_probe, cx| {
                let rings = &uring_socks(cx).ring().rings;
                rings.get(rings.bgid(Group::default())).inring
            });
            eprintln!("P2-3: {inring} buffers in the ring before the receives end");
            for (token, sock) in socks.into_iter().enumerate() {
                server.call(0, move |_probe, cx| {
                    cx.cancel_recv(sock, 100 + token as u64)
                });
            }
            // 받기마다 취소된 끝과 취소의 `Done`이 온다.
            for _ in 0..2 * CONNS {
                match server.next() {
                    Seen::Recv(_, Err(error), false) => assert!(is_canceled(&error), "{error}"),
                    Seen::Done(_, result) => result.unwrap(),
                    other => panic!("{other:?}"),
                }
            }
            // INC에서 부분 사용 중인 버퍼(묶음마다 많아야 하나)는 다음 받기가 이어 쓰도록 묶음에 남는다.
            until("the ring's buffers", Duration::from_millis(500), || {
                server.call(0, |_probe, cx| {
                    let (inring, partial) = {
                        let rings = &uring_socks(cx).ring().rings;
                        let ring = rings.get(rings.bgid(Group::default()));
                        (ring.inring, ring.partial)
                    };
                    (inring == partial && partial <= 1).then(|| cx.free_buffers() + partial)
                }) == Some(free)
            });
            drop(clients);
            server.stop();
        }
    }

    // INC(`IOU_PBUF_RING_INC`) 길의 테스트. 스레드가 INC로 등록했을 때만 돈다(`CORGIO_TEST_REQUIRE_URING=1`이면
    // INC로 등록했어야 한다).
    mod inc {
        use super::*;
        use crate::release::KEEP_MIN;
        use crate::uring::pool::{Loc, Pool};
        use crate::uring::run::INC;
        use crate::Group;
        use std::rc::Rc;
        use std::sync::atomic::AtomicU64;

        const BUFFER: usize = crate::buf::DEFAULT_BUFFER_SIZE;

        // 스레드가 INC로 등록했는가. `CORGIO_TEST_REQUIRE_URING=1`이면 등록했어야 한다.
        fn inc_on(server: &Server, name: &str) -> bool {
            let on = server.call(0, |_probe, _cx| INC.get());
            if !on {
                // INC는 6.12부터다. io_uring이 필수인 줄에서도 6.11 이하 커널이면 건너뛴다.
                assert!(
                    std::env::var("CORGIO_TEST_REQUIRE_URING").as_deref() != Ok("1")
                        || kernel() < (6, 12, 0),
                    "the thread did not register IOU_PBUF_RING_INC"
                );
                eprintln!("skipped {name}: no IOU_PBUF_RING_INC");
            }
            on
        }

        // 커널 판(`uname`의 release 앞 세 수).
        fn kernel() -> (u32, u32, u32) {
            crate::uring::kernel::parse(&crate::uring::kernel::release().unwrap())
        }

        fn pool<'c>(cx: &'c Context<'_, Job>) -> &'c Rc<Pool> {
            match &cx.buffers.store {
                crate::buf::Store::Uring(pool) => pool,
                crate::buf::Store::Poll(_) => unreachable!("the io_uring path"),
            }
        }

        // 무늬를 흐름의 `offset`부터 `len`바이트 쓴다.
        fn write_pattern(client: &mut TcpStream, offset: &mut u64, len: usize) {
            let bytes: Vec<u8> = (0..len as u64).map(|at| pattern(*offset + at)).collect();
            client.write_all(&bytes).unwrap();
            *offset += len as u64;
        }

        // 핸들러가 쥔 조각의 바이트 합이 `total`이 될 때까지 기다린다.
        fn wait_held(server: &Server, total: u64) {
            let deadline = Instant::now() + TIMEOUT;
            loop {
                let held = server.call(0, |probe, _cx| {
                    probe.held.iter().map(|buf| buf.len() as u64).sum::<u64>()
                });
                if held == total {
                    return;
                }
                assert!(Instant::now() < deadline, "held {held} of {total} bytes");
                thread::sleep(Duration::from_millis(1));
            }
        }

        // 조각이 흐름의 `base + start`부터의 무늬와 같은가.
        fn intact(cx: &Context<'_, Job>, buf: &Buf, base: u64) -> bool {
            let start = base + buf.start as u64;
            cx.bytes(buf)
                .iter()
                .enumerate()
                .all(|(at, &byte)| byte == pattern(start + at as u64))
        }

        // 연결 하나를 받아 받은 조각을 모두 쥐는 받기를 건다.
        fn keeping(server: &Server) -> (TcpStream, Sock) {
            let (client, sock) = server.accept();
            server.call(0, move |probe, cx| {
                probe.keep = true;
                cx.recv(sock, 1);
            });
            (client, sock)
        }

        /// INC-1. 잡는 결함: 작은 받기마다 버퍼 하나를 쓴다. 100 B 메시지를 버퍼 8개어치 받아 모두 쥐어도 그룹의
        /// 버퍼는 9개 이하이고, 바이트는 차례대로다.
        #[test]
        fn small_messages_share_buffers() {
            if !available("small_messages_share_buffers") {
                return;
            }
            let server = Server::start(1, false);
            if !inc_on(&server, "small_messages_share_buffers") {
                return server.stop();
            }
            let (mut client, _sock) = keeping(&server);
            let mut offset = 0;
            for _ in 0..8 * BUFFER / 100 {
                write_pattern(&mut client, &mut offset, 100);
                wait_held(&server, offset);
            }
            let (held, pieces, intact) = server.call(0, |probe, cx| {
                // 조각을 받은 차례대로 이으면 흐름이다.
                let mut at = 0u64;
                let intact = probe.held.iter().all(|buf| {
                    let base = at - buf.start as u64;
                    at += buf.len() as u64;
                    intact(cx, buf, base)
                });
                let held = cx.buffer_stats(Group::default()).unwrap().held;
                let pieces = probe.held.len();
                for buf in probe.held.drain(..) {
                    cx.release(buf);
                }
                (held, pieces, intact)
            });
            eprintln!("INC-1: {pieces} pieces in {held} buffers");
            assert!(intact, "the bytes are out of order");
            assert!(held <= 9, "{pieces} pieces held {held} buffers");
            server.stop();
        }

        // 조각을 놓는 차례: 앞부터, 뒤부터, 가운데 먼저.
        fn orders(n: usize) -> [Vec<usize>; 3] {
            let front: Vec<usize> = (0..n).collect();
            let back = front.iter().rev().copied().collect();
            let mut middle = vec![n / 2];
            middle.extend((0..n).filter(|&at| at != n / 2));
            [front, back, middle]
        }

        /// INC-2. 잡는 결함: 커널이 다 쓰기 전에, 또는 쥔 조각이 남았는데 버퍼를 빈 줄로 돌려준다(그러면 그 버퍼를
        /// 꺼내 쓴 곳과 커널·쥔 조각이 겹친다).
        ///
        /// 한 판은 버퍼 하나를 1000 B 조각 셋과 나머지로 채운다. 놓을 때마다 빈 버퍼 하나를 꺼내 0xEE로 채워 쥔다.
        /// - 부분 사용 중: 앞 조각 셋을 여러 차례로 모두 놓은 뒤 나머지를 받는다. 꺼낸 버퍼가 0xEE 그대로이고, 그
        ///   버퍼는 마지막 조각을 놓은 뒤에만 빈 줄로 간다.
        /// - 다 쓴 뒤: 조각을 모두 쥔 채 여러 차례로 하나씩 놓는다. 남은 조각의 바이트가 그대로이고, 마지막 조각
        ///   뒤에만 빈 줄로 간다.
        #[test]
        fn a_buffer_returns_after_its_last_piece() {
            if !available("a_buffer_returns_after_its_last_piece") {
                return;
            }
            let server = Server::start(1, false);
            if !inc_on(&server, "a_buffer_returns_after_its_last_piece") {
                return server.stop();
            }
            let (mut client, _sock) = keeping(&server);
            let mut offset = 0u64;
            for partial in [true, false] {
                for which in 0..3 {
                    let base = offset;
                    for _ in 0..3 {
                        write_pattern(&mut client, &mut offset, 1000);
                        wait_held(&server, offset - base);
                    }
                    if partial {
                        server.call(0, move |probe, cx| {
                            let pieces = std::mem::take(&mut probe.held);
                            let bid = pieces[0].bid;
                            assert!(pieces.iter().all(|buf| buf.bid == bid), "one buffer");
                            let mut pieces: Vec<Option<Buf>> =
                                pieces.into_iter().map(Some).collect();
                            for at in orders(3)[which].clone() {
                                cx.release(pieces[at].take().unwrap());
                                let mut spare = cx.alloc().unwrap();
                                cx.spare(&mut spare).fill(0xee);
                                spare.fill(BUFFER);
                                probe.kept.push(spare);
                            }
                        });
                    }
                    write_pattern(&mut client, &mut offset, BUFFER - 3000);
                    let held = if partial { BUFFER - 3000 } else { BUFFER } as u64;
                    wait_held(&server, held);
                    server.call(0, move |probe, cx| {
                        let mut pieces: Vec<Option<Buf>> = probe.held.drain(..).map(Some).collect();
                        let bid = pieces[0].as_ref().unwrap().bid;
                        assert_eq!(pool(cx).loc(bid), Loc::Held, "the kernel is done");
                        let order: Vec<usize> = if partial {
                            (0..pieces.len()).collect()
                        } else {
                            orders(pieces.len())[which].clone()
                        };
                        let last = order.len() - 1;
                        for (step, at) in order.into_iter().enumerate() {
                            cx.release(pieces[at].take().unwrap());
                            for buf in pieces.iter().flatten() {
                                assert_eq!(buf.bid, bid, "one buffer");
                                assert!(intact(cx, buf, base), "a held piece changed");
                            }
                            if step < last {
                                assert_eq!(pool(cx).loc(bid), Loc::Held, "step {step}");
                                let mut spare = cx.alloc().unwrap();
                                cx.spare(&mut spare).fill(0xee);
                                spare.fill(BUFFER);
                                probe.kept.push(spare);
                            }
                        }
                        assert_eq!(pool(cx).loc(bid), Loc::Free, "back after the last piece");
                        for spare in probe.kept.drain(..) {
                            assert!(
                                cx.bytes(&spare).iter().all(|&byte| byte == 0xee),
                                "a buffer taken from the pool was written by the kernel"
                            );
                            cx.release(spare);
                        }
                    });
                }
            }
            server.stop();
        }

        /// INC-3. 잡는 결함: 조각을 이을 때 시작이나 끝을 잘못 센다. 작은 쓰기와 큰 쓰기를 섞은 16 MiB가 차례대로
        /// 온다.
        #[test]
        fn a_mixed_stream_arrives_in_order() {
            if !available("a_mixed_stream_arrives_in_order") {
                return;
            }
            const TOTAL: u64 = 16 << 20;
            let server = Server::start(1, false);
            if !inc_on(&server, "a_mixed_stream_arrives_in_order") {
                return server.stop();
            }
            let counts: Arc<Vec<AtomicU64>> = Arc::new(vec![AtomicU64::new(0)]);
            let sink = Arc::clone(&counts);
            let (mut client, sock) = server.accept();
            server.call(0, move |probe, cx| {
                probe.sink = Some(sink);
                cx.recv(sock, 0);
            });
            let mut offset = 0;
            for len in [1, 100, 5000, 70_000, 37, 16_384, 3].into_iter().cycle() {
                let len = len.min((TOTAL - offset) as usize);
                write_pattern(&mut client, &mut offset, len);
                if offset == TOTAL {
                    break;
                }
            }
            let deadline = Instant::now() + TIMEOUT;
            while counts[0].load(Relaxed) < TOTAL {
                assert!(
                    Instant::now() < deadline,
                    "{} bytes",
                    counts[0].load(Relaxed)
                );
                thread::sleep(Duration::from_millis(5));
            }
            assert_eq!(counts[0].load(Relaxed), TOTAL);
            server.stop();
        }

        /// INC-4. 잡는 결함: 받기가 끝난 묶음에 부분 사용 중인 버퍼만 남았는데 거둔다(시스템 콜 2번과 남은 자리를
        /// 버린다). 또 묶음을 해제할 때 부분 사용 중인 버퍼를 쥔 조각과 상관없이 빈 줄로 보내거나, 영영 돌려받지
        /// 않는다. 받기를 끝내도 그 버퍼는 묶음에 남고, 그룹을 없애 묶음을 해제하면 조각의 바이트가 그대로이고 놓은
        /// 뒤 빈 줄로 간다.
        #[test]
        fn a_withdrawn_ring_keeps_held_pieces() {
            if !available("a_withdrawn_ring_keeps_held_pieces") {
                return;
            }
            const CANCEL: u64 = 1 << 20;
            let server = Server::start(1, false);
            if !inc_on(&server, "a_withdrawn_ring_keeps_held_pieces") {
                return server.stop();
            }
            let (mut client, sock) = server.accept();
            let group = server.call(0, move |probe, cx| {
                let group = cx.create_group(1).unwrap();
                cx.set_group(sock, group).unwrap();
                probe.keep = true;
                cx.recv(sock, 1);
                group
            });
            let mut offset = 0;
            for _ in 0..2 {
                write_pattern(&mut client, &mut offset, 1000);
                wait_held(&server, offset);
            }
            server.call(0, move |_probe, cx| cx.cancel_recv(sock, CANCEL));
            while !matches!(server.next(), Seen::Done(CANCEL, Ok(()))) {}
            // 바퀴 끝을 하나 더 지나도 부분 사용 중인 버퍼는 묶음에 남는다.
            server.call(0, |_probe, _cx| ());
            let (bid, bgid, loc) = server.call(0, move |probe, cx| {
                let bid = probe.held[0].bid;
                let bgid = uring_socks(cx).ring().rings.bgid(group);
                (bid, bgid, pool(cx).loc(bid))
            });
            assert_eq!(
                loc,
                Loc::Partial(bgid),
                "a partly used buffer stays in its ring"
            );
            let loc = server.call(0, move |_probe, cx| {
                cx.set_group(sock, Group::default()).unwrap();
                cx.remove_group(group).unwrap();
                pool(cx).loc(bid)
            });
            assert_eq!(
                loc,
                Loc::Held,
                "the released ring's buffer is no longer written"
            );
            // 다른 버퍼를 꺼내 쓰고 다시 받아도 쥔 조각은 그대로다.
            server.call(0, move |_probe, cx| cx.recv(sock, 2));
            write_pattern(&mut client, &mut offset, 3000);
            wait_held(&server, offset);
            let (intact, loc) = server.call(0, move |probe, cx| {
                let intact = probe.held[..2].iter().all(|buf| intact(cx, buf, 0));
                for buf in probe.held.drain(..2) {
                    cx.release(buf);
                }
                (intact, pool(cx).loc(bid))
            });
            assert!(intact, "a held piece changed");
            assert_eq!(loc, Loc::Free, "back after the last piece");
            server.stop();
        }

        /// INC-5. 잡는 결함: 메모리 돌려주기가 부분 사용 중인 버퍼를 돌려준다. 조각을 쥔 채 `KEEP_MIN`의 3배를 쓰고
        /// 돌려준 뒤 창이 여러 번 지나도 쥔 조각의 바이트가 그대로다.
        #[test]
        fn releasing_memory_spares_held_pieces() {
            if !available("releasing_memory_spares_held_pieces") {
                return;
            }
            let server = Server::start(1, false);
            if !inc_on(&server, "releasing_memory_spares_held_pieces") {
                return server.stop();
            }
            let (mut client, _sock) = keeping(&server);
            let mut offset = 0;
            write_pattern(&mut client, &mut offset, 1000);
            wait_held(&server, offset);
            server.call(0, |_probe, cx| {
                let bufs: Vec<Buf> = (0..3 * KEEP_MIN / BUFFER)
                    .map(|_| {
                        let mut buf = cx.alloc().unwrap();
                        cx.spare(&mut buf).fill(0xa5);
                        buf
                    })
                    .collect();
                for buf in bufs {
                    cx.release(buf);
                }
            });
            thread::sleep(Duration::from_millis(1500));
            let (intact, warm, keep_min) = server.call(0, |probe, cx| {
                let free = pool(cx).free_bufs();
                let intact = intact(cx, &probe.held[0], 0);
                (intact, free.warm_bufs(), free.keep_min_bufs())
            });
            assert!(
                warm <= keep_min + 2,
                "memory was not returned: {warm} warm buffers"
            );
            assert!(intact, "a held piece lost its bytes");
            server.stop();
        }
    }
}
