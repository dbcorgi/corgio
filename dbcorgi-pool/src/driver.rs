//! 스레드 하나의 이벤트 루프. 스레드는 자기 Poll 하나를 혼자 쓴다.
//!
//! 한 바퀴는 Poll에서 이벤트 묶음을 받고, 그 묶음의 소식을 전하고, 우편함에서 상한까지 꺼내고,
//! 그때 청해져 있는 차례를 돌린다. 차례를 돌리는 동안 새로 청해진 차례는 다음 바퀴로 넘어간다.
//! 그래서 청한 차례는 그 스레드의 다른 일이 돌 기회를 가진 뒤에 꼭 한 번 전해진다. 차례들 사이의
//! 순서는 약속이 아니다.
//!
//! 멈춤 표시는 Poll에서 돌아온 직후에만 본다. 한 바퀴를 돌던 스레드는 그 바퀴를 마저 돌고 끝난다.

use crate::handle::{Handle, Mail, Remote};
use crate::handler::{Context, Handler, Ready};
use crate::net::{self, Listener};
use crate::sources::{Id, Kind, Sources};
use mio::{Events, Poll, Token, Waker};
use std::io::{self, ErrorKind};
use std::sync::mpsc::{self, Receiver};
use std::time::Duration;

// 깨우개의 토큰. 자리 번호 부분이 u32::MAX라서 등록 번호와 겹치지 않는다(sources::Sources::insert).
const WAKER: Token = Token(usize::MAX);

// 한 바퀴에 우편함에서 꺼내는 우편 수의 상한. 우편이 몰려와도 같은 스레드의 다른 일이 굶지 않게 한다.
const INBOX_BATCH: usize = 256;

/// 스레드 하나의 자리: 그 스레드가 쓸 Poll과 우편함의 받는 쪽 끝.
pub(crate) struct Seat<M> {
    poll: Poll,
    inbox: Receiver<Mail<M>>,
}

/// 스레드 하나의 자리와, 다른 스레드가 그 스레드에 우편을 넣고 깨우는 데 쓰는 창구를 만든다.
/// Poll 하나에 깨우개는 하나만 둘 수 있다.
pub(crate) fn seat<M>() -> io::Result<(Seat<M>, Remote<M>)> {
    let poll = Poll::new()?;
    let waker = Waker::new(poll.registry(), WAKER)?;
    let (sender, inbox) = mpsc::channel();
    Ok((Seat { poll, inbox }, Remote { sender, waker }))
}

pub(crate) struct Driver<M> {
    poll: Poll,
    events: Events,
    sources: Sources,
    // 이 스레드에 놓인 듣기 소켓.
    listeners: Vec<Listener>,
    inbox: Receiver<Mail<M>>,
    handle: Handle<M>,
    thread: usize,
    turn_budget: usize,
}

impl<M> Driver<M> {
    pub(crate) fn new(
        seat: Seat<M>,
        handle: Handle<M>,
        thread: usize,
        event_capacity: usize,
        turn_budget: usize,
    ) -> Driver<M> {
        Driver {
            poll: seat.poll,
            events: Events::with_capacity(event_capacity),
            sources: Sources::default(),
            listeners: Vec::new(),
            inbox: seat.inbox,
            handle,
            thread,
            turn_budget,
        }
    }

    /// 듣기 소켓을 이 스레드의 Poll에 등록한다.
    pub(crate) fn listen(&mut self, mut listener: Listener) -> io::Result<()> {
        let id = self
            .sources
            .insert(Kind::Listener(self.listeners.len()), listener.raw_fd())
            .expect("a new listening socket has an fd of its own");
        listener.register(self.poll.registry(), id)?;
        self.listeners.push(listener);
        Ok(())
    }

    /// 이 스레드의 핸들러를 만들고, 런타임이 멈출 때까지 루프를 돈다. 돌아갈 때 핸들러가 먼저 버려지고
    /// 그 뒤에 Poll이 닫힌다.
    pub(crate) fn run<H, F>(self, factory: F) -> io::Result<()>
    where
        H: Handler<Message = M>,
        F: FnOnce(&mut Context<'_, M>) -> H,
    {
        // 나중에 선언한 것이 먼저 버려지므로 Poll을 맨 앞에, 핸들러를 그 뒤에 둔다.
        let Driver {
            mut poll,
            mut events,
            mut sources,
            listeners,
            inbox,
            handle,
            thread,
            turn_budget,
        } = self;
        let mut handler = factory(&mut Context {
            registry: poll.registry(),
            sources: &mut sources,
            handle: &handle,
            thread,
            turn_budget,
        });
        // 우편함에 아직 꺼내지 않은 우편이 있을 수 있는가.
        let mut mail_pending = false;
        loop {
            // 차례나 우편이 남아 있으면 기다리지 않고 살펴보기만 하고, 없으면 소식이 올 때까지 잔다.
            let idle = sources.queued_turns() == 0 && !mail_pending;
            let timeout = if idle { None } else { Some(Duration::ZERO) };
            wait(&mut poll, &mut events, timeout)?;
            if handle.is_stopped() {
                return Ok(());
            }
            let mut cx = Context {
                registry: poll.registry(),
                sources: &mut sources,
                handle: &handle,
                thread,
                turn_budget,
            };

            for event in events.iter() {
                if event.token() == WAKER {
                    mail_pending = true;
                    continue;
                }
                let id = Id::from_token(event.token());
                match cx.sources.get(id) {
                    Some(Kind::Source) => handler.ready(&mut cx, id, Ready::from_event(event)),
                    Some(Kind::Listener(at)) => listeners[at].turn(id, &mut handler, &mut cx),
                    // 같은 묶음의 앞선 소식을 처리하다가 등록이 풀린 소스의 소식이다.
                    None => {}
                }
            }

            if mail_pending {
                mail_pending = open_mail(&inbox, &mut handler, &mut cx);
            }

            // 지금 큐에 있는 만큼만 돌린다. 도는 동안 청해진 차례는 다음 바퀴의 몫이다.
            for _ in 0..cx.sources.queued_turns() {
                match cx.sources.next_turn() {
                    Some((id, Kind::Source)) => handler.turn(&mut cx, id),
                    Some((id, Kind::Listener(at))) => listeners[at].turn(id, &mut handler, &mut cx),
                    // 차례를 청한 뒤에 등록이 풀렸다.
                    None => {}
                }
            }
        }
    }
}

/// Poll에서 이벤트 묶음을 받는다. `mio`는 신호로 끊긴 poll을 다시 부르지 않으므로 여기서 다시 부른다.
fn wait(poll: &mut Poll, events: &mut Events, timeout: Option<Duration>) -> io::Result<()> {
    loop {
        match poll.poll(events, timeout) {
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            result => return result,
        }
    }
}

/// 우편함에서 상한까지 꺼내 핸들러에 준다. 상한을 채워 우편이 남아 있을 수 있으면 `true`를 돌려준다.
fn open_mail<H: Handler>(
    inbox: &Receiver<Mail<H::Message>>,
    handler: &mut H,
    cx: &mut Context<'_, H::Message>,
) -> bool {
    for _ in 0..INBOX_BATCH {
        match inbox.try_recv() {
            Ok(Mail::Accepted {
                listener,
                stream,
                peer,
            }) => net::deliver(handler, cx, listener, stream, peer),
            Ok(Mail::Message(message)) => handler.message(cx, message),
            // 비었다. 보내는 쪽 끝은 이 스레드의 손잡이도 갖고 있으므로 끊기는 일은 없다.
            Err(_) => return false,
        }
    }
    true
}
