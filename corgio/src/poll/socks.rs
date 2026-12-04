//! poll 길의 소켓 표: 런타임이 가진 소켓과 소켓마다 걸린 요청, 그리고 핸들러에 전할 완료 줄.
//!
//! 소켓은 받거나 만들 때 한 번 읽기·쓰기 에지로 등록한다. 소켓마다 「읽어 볼 만한가」(`readable`), 「써 볼
//! 만한가」(`writable`), 「상대가 보내기를 끝냈는가」(`read_closed`)를 적어 두고, `WouldBlock`을 받은 쪽은 그
//! 방향의 이벤트가 올 때까지 다시 해 보지 않는다. Windows에서 `mio`가 에지 트리거를 흉내 내는 방식 때문에 이
//! 규칙을 런타임이 지킨다.
//!
//! - Linux(epoll)와 macOS(kqueue): 이벤트는 상태가 바뀔 때만 온다. 막힌 쪽을 다시 해 보면 헛된 시스템 콜
//!   하나로 끝난다.
//! - Windows(IOCP): `mio`가 에지 트리거를 흉내 낸다. 이벤트를 한 번 전한 방향은 꺼 두었다가
//!   (`mio` 1.2.5 `src/sys/windows/selector.rs`의 `SockState::feed_event`), 그 소켓의 읽기나 쓰기가
//!   `WouldBlock`을 돌려주면 그 소켓에 등록된 방향을 **모두** 다시 켠다
//!   (`src/sys/windows/mod.rs`의 `IoSourceState::do_io`). 다시 켠 방향이 그때 준비돼 있으면 이벤트가
//!   곧바로 또 온다. 그래서 읽기와 쓰기를 함께 등록한 소켓에서 읽기가 `WouldBlock`으로 끝나면, 소켓에
//!   쓸 자리가 있는 한 쓰기 이벤트가 한 번 더 온다. 그 이벤트에 또 읽어 `WouldBlock`을 받으면 쓰기 이벤트가
//!   또 오고, 이것이 끝없이 되풀이된다(한가한 연결 하나에 0.5초 동안 수만 번). 같은 식으로, 쓰기가
//!   막힌 소켓에 읽지 않은 데이터가 남아 있으면 쓰기를 다시 해 볼 때마다 읽기 이벤트가 다시 온다.
//!   규칙을 지키면 `WouldBlock`마다 이벤트가 한 번 더 올 뿐이고, 그 이벤트에는 할 일이 없다.
//!
//! 요청이 그 자리에서 끝나더라도 완료는 줄에 넣기만 하고, 루프가 요청 메서드가 돌아간 뒤에 전한다.
//!
//! 소켓마다 그룹이 하나 있고(처음에는 기본 그룹), 받기가 걸린 동안 그 소켓은 그룹의 흐름 하나다
//! (`flows`). 받기를 끄는 곳은 [`Entry::take_recv`] 하나뿐이고, 흐름은 거기서만 뺀다. 흐름 있는
//! 그룹이 하나 이하이면 읽을 줄의 소켓마다 한 번씩 읽고, 둘 이상이면 읽을 줄을 그룹 큐에 넣어 몫대로
//! 꺼내 읽는다([`Socks::read_round`]).
//!
//! 한 번 읽기는 버퍼 하나다. 다만 소켓의 직전 읽기가 꺼낸 버퍼를 꽉 채웠으면 다음 읽기는 버퍼
//! `Sizes::read / Sizes::buffer`개를 `readv` 한 번으로 채운다([`Socks::read_one`]). 받은 버퍼마다 받기 완료를
//! 차례대로 낸다.
//!
//! 그룹마다 받기로 함께 쥘 수 있는 버퍼 수에 한도가 있다(`Flows::limit`). 한도에 이른 그룹의 소켓은 읽지 않고
//! 그 그룹의 기다리는 줄(`waiting`)에 둔다. 받기는 끝나지 않는다. 그 그룹의 버퍼가 돌아오면 다음 바퀴 처음에 그
//! 줄을 읽을 줄 앞에 붙인다.

use crate::buf::{Buf, BufferStats, MAX_BUFFER_SIZE, MIN_BUFFER_SIZE};
use crate::flows::Flows;
use crate::handler::Completion;
use crate::poll::pool::Pool;
use crate::shares::Group;
use crate::slab::Slab;
use crate::sock::{canceled, no_buffers, not_found, Sock};
use mio::event::Event;
use mio::net::TcpStream;
use mio::{Interest, Registry};
use std::cell::RefMut;
use std::collections::VecDeque;
use std::io::{self, ErrorKind, IoSliceMut, Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::rc::Rc;

// 한 번 읽기에 채우는 버퍼 수의 상한: 한 번에 읽는 바이트의 상한을 버퍼 크기의 하한으로 나눈 수(`buf::Sizes`).
const MAX_READ_BUFS: usize = MAX_BUFFER_SIZE / MIN_BUFFER_SIZE;

/// 핸들러에 전할 완료 하나.
pub(crate) struct Finished {
    pub(crate) token: u64,
    pub(crate) completion: Completion,
    /// 보내기의 완료면 그 소켓과 버퍼. 전하기 바로 앞에서 「보내는 중」을 끈다.
    pub(crate) sent: Option<(Sock, u16)>,
}

struct Recv {
    token: u64,
    // 버퍼 하나를 받으면 끝나는 받기인가.
    once: bool,
}

struct Sending {
    token: u64,
    bid: u16,
    // 보낼 범위. 요청할 때의 `Buf` 범위이고, 쓸 때마다 `start`가 나아간다.
    start: u32,
    end: u32,
    // 처음 범위의 시작. 보낸 수를 셀 때 쓴다.
    first: u32,
    // 결과를 완료 줄에 넣었다. 전할 때까지는 보내기가 걸려 있는 것으로 친다.
    finished: bool,
}

struct Entry {
    stream: TcpStream,
    group: Group,
    readable: bool,
    writable: bool,
    read_closed: bool,
    // 읽을 소켓 줄(`reads`)이나 그룹 큐에 들어 있다. 둘 가운데 한 곳에 한 번만 든다.
    queued: bool,
    // 그룹 한도에 걸려 그 그룹의 기다리는 줄(`Socks::waiting`)에 있다. 받기가 끝나면 끈다(줄에 남은 번호는
    // 꺼낼 때 건너뛴다).
    waiting: bool,
    // 한도에 걸렸다가 다시 보려고 꺼냈다. 또 걸려도 `deferred`를 다시 세지 않는다. 읽으면 끈다.
    woken: bool,
    // 직전 읽기가 꺼낸 버퍼를 꽉 채웠다. 다음 읽기는 버퍼를 여러 개 채운다.
    full: bool,
    // 맺기를 기다리는 connect의 토큰.
    connect: Option<u64>,
    recv: Option<Recv>,
    send: Option<Sending>,
}

impl Entry {
    // 걸린 받기를 끈다. 받기를 끄는 곳은 여기뿐이고, 걸려 있었으면 그 그룹의 흐름을 뺀다.
    fn take_recv(&mut self, flows: &mut Flows) -> Option<Recv> {
        let recv = self.recv.take()?;
        self.waiting = false;
        self.woken = false;
        flows.end(self.group);
        Some(recv)
    }
}

pub(crate) struct Socks {
    registry: Registry,
    table: Slab<Entry>,
    pool: Rc<Pool>,
    flows: Flows,
    // 전할 완료. 넣은 순서대로 전한다.
    finished: VecDeque<Finished>,
    // 이번 바퀴에 읽을 소켓. 몫을 나누는 바퀴에서는 바퀴 처음에 그룹 큐로 옮긴다.
    reads: Vec<Sock>,
    // 이번 바퀴에 읽는 중인 줄. `reads`와 바꿔 쓰고 비워 두어, 바퀴마다 할당하지 않는다.
    reading: Vec<Sock>,
    // 그룹 자리 번호마다 그룹 한도에 걸려 기다리는 소켓.
    waiting: Vec<Vec<Sock>>,
    // 한도에 걸린 뒤 버퍼가 돌아온 그룹. 바퀴 처음에 그 그룹의 기다리는 줄을 읽을 줄 앞에 붙인다.
    returned: Vec<Group>,
    // request_turn이 있었다.
    turn: bool,
}

impl Socks {
    pub(crate) fn new(registry: Registry, pool: Rc<Pool>) -> Socks {
        Socks {
            registry,
            table: Slab::new(),
            pool,
            flows: Flows::new(),
            finished: VecDeque::new(),
            reads: Vec::new(),
            reading: Vec::new(),
            waiting: Vec::new(),
            returned: Vec::new(),
            turn: false,
        }
    }

    /// 기다리지 않고 다음 바퀴를 돌아야 하는가: 전할 완료나 읽을 소켓(읽을 줄이나 그룹 큐)이 남았거나, 차례를
    /// 요청했거나, 한도에 걸렸던 그룹에 버퍼가 돌아왔다.
    pub(crate) fn busy(&self) -> bool {
        self.turn
            || !self.finished.is_empty()
            || !self.reads.is_empty()
            || self.flows.queued() > 0
            || self.pool.groups().has_returned()
            || (self.flows.limit_rose() && self.pool.groups().any_blocked())
    }

    pub(crate) fn request_turn(&mut self) {
        self.turn = true;
    }

    /// 지난 바퀴에 요청한 차례를 꺼낸다.
    pub(crate) fn take_turn(&mut self) -> bool {
        std::mem::take(&mut self.turn)
    }

    fn push(&mut self, token: u64, completion: Completion) {
        self.finished.push_back(Finished {
            token,
            completion,
            sent: None,
        });
    }

    /// 전할 완료를 하나 꺼낸다. 보내기의 완료면 「보내는 중」을 끄고 소켓의 보내기를 푼다.
    pub(crate) fn pop(&mut self) -> Option<Finished> {
        let finished = self.finished.pop_front()?;
        if let Some((sock, bid)) = finished.sent {
            self.pool.end_send(bid);
            if let Some(entry) = self.table.get_mut(sock.key()) {
                entry.send = None;
            }
        }
        Some(finished)
    }

    // 소켓을 표에 넣고 읽기·쓰기 에지로 등록하고 기본 그룹에 넣는다. `ready`면 읽기와 쓰기를 처음부터 해 볼
    // 만한 것으로 친다.
    fn insert(&mut self, stream: TcpStream, ready: bool, connect: Option<u64>) -> io::Result<Sock> {
        let key = self.table.insert(Entry {
            stream,
            group: Group::default(),
            readable: ready,
            writable: ready,
            read_closed: false,
            queued: false,
            waiting: false,
            woken: false,
            full: false,
            connect,
            recv: None,
            send: None,
        });
        let sock = Sock::from_key(key);
        let entry = self.table.get_mut(key).expect("just inserted");
        let registered = self.registry.register(
            &mut entry.stream,
            sock.token(),
            Interest::READABLE | Interest::WRITABLE,
        );
        if let Err(error) = registered {
            self.table.remove(key);
            return Err(error);
        }
        self.flows
            .join(Group::default())
            .expect("the default group is alive");
        Ok(sock)
    }

    /// 받은 연결을 넣는다. 아직 막힌 적이 없으므로 읽기와 쓰기를 해 볼 만한 것으로 친다.
    pub(crate) fn adopt(&mut self, stream: TcpStream) -> io::Result<Sock> {
        stream.set_nodelay(true)?;
        self.insert(stream, true, None)
    }

    /// 연결을 시작한다. 표에 넣었으면 `true`도 돌려준다. 그 자리에서 실패하면 죽은 번호와 `Done(Err)`다.
    ///
    /// `TCP_NODELAY`는 맺어진 뒤에 켠다. macOS에서는 루프백 연결이 그 자리에서 거절되면 맺기 전에 켜려던
    /// `setsockopt`가 `EINVAL`로 실패해, 거절이 다른 오류로 보였다.
    pub(crate) fn connect(&mut self, addr: SocketAddr, token: u64) -> (Sock, bool) {
        let started = TcpStream::connect(addr);
        match started.and_then(|stream| self.insert(stream, false, Some(token))) {
            Ok(sock) => (sock, true),
            Err(error) => {
                self.push(token, Completion::Done(Err(error)));
                (Sock::DEAD, false)
            }
        }
    }

    pub(crate) fn attach(&mut self, stream: std::net::TcpStream) -> io::Result<Sock> {
        stream.set_nonblocking(true)?;
        self.insert(TcpStream::from_std(stream), true, None)
    }

    /// 소켓을 떼어 낸다. 둘째 값은 표에서 자리를 뺐는가다.
    pub(crate) fn detach(&mut self, sock: Sock) -> (io::Result<std::net::TcpStream>, bool) {
        let Some(entry) = self.table.get(sock.key()) else {
            return (Err(not_found()), false);
        };
        if entry.recv.is_some() || entry.send.is_some() || entry.connect.is_some() {
            let busy = io::Error::new(ErrorKind::ResourceBusy, "socket has a pending request");
            return (Err(busy), false);
        }
        let mut entry = self.table.remove(sock.key()).expect("live socket");
        self.flows.leave(entry.group);
        let detached = self
            .registry
            .deregister(&mut entry.stream)
            .map(|()| entry.stream.into());
        (detached, true)
    }

    /// 몫이 `share`인 그룹을 만든다.
    pub(crate) fn create_group(&mut self, share: u32) -> io::Result<Group> {
        self.flows.create(share)
    }

    pub(crate) fn set_share(&mut self, group: Group, share: u32) -> io::Result<()> {
        self.flows.set_share(group, share)
    }

    pub(crate) fn remove_group(&mut self, group: Group) -> io::Result<()> {
        self.flows.remove(group)
    }

    /// 그룹의 받기 버퍼 지표. 죽은 번호면 `NotFound`다.
    pub(crate) fn buffer_stats(&self, group: Group) -> io::Result<BufferStats> {
        let limit = self.flows.limit(group, self.pool.sizes().count)?;
        let groups = self.pool.groups();
        Ok(BufferStats {
            held: groups.held(group),
            limit,
            deferred: groups.deferred(group),
        })
    }

    /// 스레드 전체의 받기 버퍼 지표.
    pub(crate) fn buffer_stats_total(&self) -> BufferStats {
        let (held, deferred) = self.pool.groups().totals();
        BufferStats {
            held,
            limit: self.pool.sizes().count,
            deferred,
        }
    }

    /// 소켓을 `group`으로 옮긴다. 받기가 걸려 있거나 읽을 줄·그룹 큐에 남아 있으면 그 그룹의 흐름 수와 큐가
    /// 어긋나므로 `ResourceBusy`다.
    pub(crate) fn set_group(&mut self, sock: Sock, group: Group) -> io::Result<()> {
        let entry = self.table.get_mut(sock.key()).ok_or_else(not_found)?;
        if entry.group == group {
            return Ok(());
        }
        if entry.recv.is_some() || entry.queued {
            return Err(io::Error::new(
                ErrorKind::ResourceBusy,
                "socket has a pending receive or is waiting to be read",
            ));
        }
        self.flows.join(group)?;
        self.flows.leave(entry.group);
        entry.group = group;
        Ok(())
    }

    pub(crate) fn recv(&mut self, sock: Sock, token: u64, once: bool) {
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return self.push(token, Completion::Recv(Err(not_found()), false));
        };
        assert!(
            entry.recv.is_none(),
            "a receive is already pending on this socket"
        );
        entry.recv = Some(Recv { token, once });
        self.flows.start(entry.group);
        if entry.readable && !entry.queued && !entry.waiting {
            entry.queued = true;
            self.reads.push(sock);
        }
    }

    pub(crate) fn cancel_recv(&mut self, sock: Sock, token: u64) {
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return self.push(token, Completion::Done(Err(not_found())));
        };
        match entry.take_recv(&mut self.flows) {
            Some(recv) => {
                self.push(recv.token, Completion::Recv(Err(canceled()), false));
                self.push(token, Completion::Done(Ok(())));
            }
            None => {
                let none = io::Error::new(ErrorKind::NotFound, "no receive is pending");
                self.push(token, Completion::Done(Err(none)));
            }
        }
    }

    pub(crate) fn send(&mut self, sock: Sock, buf: &Buf, token: u64) {
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return self.push(token, Completion::Sent(Err(not_found())));
        };
        assert!(
            entry.send.is_none(),
            "a send is already pending on this socket"
        );
        self.pool.start_send(buf.bid);
        entry.send = Some(Sending {
            token,
            bid: buf.bid,
            start: buf.start,
            end: buf.end,
            first: buf.start,
            finished: false,
        });
        if entry.writable {
            self.write(sock);
        }
    }

    pub(crate) fn shutdown_write(&mut self, sock: Sock, token: u64) {
        let Some(entry) = self.table.get(sock.key()) else {
            return self.push(token, Completion::Done(Err(not_found())));
        };
        assert!(
            entry.send.is_none(),
            "shutdown_write while a send is pending on this socket"
        );
        let result = entry.stream.shutdown(Shutdown::Write);
        self.push(token, Completion::Done(result));
    }

    /// 소켓을 닫는다. 살아 있는 소켓의 자리를 닫았으면 `true`다.
    pub(crate) fn close(&mut self, sock: Sock, token: u64) -> bool {
        let Some(mut entry) = self.table.remove(sock.key()) else {
            self.push(token, Completion::Done(Err(not_found())));
            return false;
        };
        if let Some(recv) = entry.take_recv(&mut self.flows) {
            self.push(recv.token, Completion::Recv(Err(canceled()), false));
        }
        self.flows.leave(entry.group);
        if let Some(send) = entry.send.take() {
            // 결과를 이미 줄에 넣은 보내기는 그 완료가 마지막 완료다.
            if !send.finished {
                self.finished.push_back(Finished {
                    token: send.token,
                    completion: Completion::Sent(Err(canceled())),
                    sent: Some((sock, send.bid)),
                });
            }
        }
        if let Some(connect) = entry.connect.take() {
            self.push(connect, Completion::Done(Err(canceled())));
        }
        // 해제가 실패해도 소켓은 아래에서 닫히므로 등록도 사라진다.
        let _ = self.registry.deregister(&mut entry.stream);
        drop(entry);
        self.push(token, Completion::Done(Ok(())));
        true
    }

    pub(crate) fn peer_addr(&self, sock: Sock) -> io::Result<SocketAddr> {
        let entry = self.table.get(sock.key()).ok_or_else(not_found)?;
        entry.stream.peer_addr()
    }

    pub(crate) fn local_addr(&self, sock: Sock) -> io::Result<SocketAddr> {
        let entry = self.table.get(sock.key()).ok_or_else(not_found)?;
        entry.stream.local_addr()
    }

    /// 소켓에 온 준비 이벤트로 표시를 올리고, 기다리던 요청(맺기, 보내기, 받기)을 나아가게 한다.
    pub(crate) fn event(&mut self, event: &Event) {
        let sock = Sock::from_token(event.token());
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return;
        };
        let failed = event.is_error();
        entry.read_closed |= event.is_read_closed();
        entry.readable |= event.is_readable() || event.is_read_closed() || failed;
        entry.writable |= event.is_writable() || event.is_write_closed() || failed;
        if !entry.writable {
            return self.queue_read(sock);
        }
        if let Some(token) = entry.connect {
            // 맺어졌는지 본다. 쓰기 이벤트를 받은 뒤 `take_error`가 오류를 돌려주면 실패한 것이고, `peer_addr`가
            // `NotConnected`를 돌려주면 아직 맺어지지 않은 것이다(이유 없이 온 이벤트). 그때는 다음 쓰기 이벤트를
            // 기다린다. Windows에서는 맺어지는 중인 소켓의 `peer_addr`가 오류 없이 주소를 돌려주므로, 쓰기
            // 이벤트를 받기 전에 물으면 맺어진 것으로 잘못 본다.
            let result = match entry.stream.take_error() {
                Ok(Some(error)) | Err(error) => Err(error),
                // 맺어진 뒤에 `TCP_NODELAY`를 켠다(`connect`의 설명).
                Ok(None) => entry
                    .stream
                    .peer_addr()
                    .and_then(|_| entry.stream.set_nodelay(true)),
            };
            match result {
                Err(error) if error.kind() == ErrorKind::NotConnected => {
                    entry.writable = false;
                }
                result => {
                    entry.connect = None;
                    self.push(token, Completion::Done(result));
                }
            }
        }
        let entry = self.table.get(sock.key()).expect("live socket");
        if entry.writable && entry.send.as_ref().is_some_and(|send| !send.finished) {
            self.write(sock);
        }
        self.queue_read(sock);
    }

    // 받기가 걸려 있고 읽어 볼 만하면 이번 바퀴에 읽을 줄에 넣는다.
    fn queue_read(&mut self, sock: Sock) {
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return;
        };
        if entry.recv.is_some() && entry.readable && !entry.queued && !entry.waiting {
            entry.queued = true;
            self.reads.push(sock);
        }
    }

    // 걸린 보내기를 막힐 때까지 쓴다. 한 바이트라도 썼거나 오류가 나면 결과를 줄에 넣는다.
    fn write(&mut self, sock: Sock) {
        let entry = self.table.get_mut(sock.key()).expect("live socket");
        let send = entry.send.as_mut().expect("pending send");
        let storage = self.pool.whole(send.bid);
        let result = loop {
            if send.start == send.end {
                break Some(Ok(()));
            }
            match (&entry.stream).write(&storage[send.start as usize..send.end as usize]) {
                Ok(0) => break Some(Err(ErrorKind::WriteZero.into())),
                Ok(n) => send.start += n as u32,
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    entry.writable = false;
                    break None;
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => break Some(Err(error)),
            }
        };
        drop(storage);
        let written = (send.start - send.first) as usize;
        let result = match result {
            // 막혔지만 앞서 쓴 것이 있으면 그만큼을 알린다. 없으면 쓰기 이벤트를 기다린다.
            None if written == 0 => return,
            None | Some(Ok(())) => Ok(written),
            Some(Err(_)) if written > 0 => Ok(written),
            Some(Err(error)) => Err(error),
        };
        send.finished = true;
        let (token, bid) = (send.token, send.bid);
        self.finished.push_back(Finished {
            token,
            completion: Completion::Sent(result),
            sent: Some((sock, bid)),
        });
    }

    /// 이번 바퀴의 받기. 흐름 있는 그룹이 하나 이하이면 읽을 줄의 소켓마다 한 번 읽고(버퍼 하나, 직전 읽기가 꽉
    /// 찼으면 `read_size`만큼), 둘 이상이면 몫대로 나눠 읽는다([`share_round`](Socks::share_round)). 받기가
    /// 이어지고 아직 읽어 볼 만한 소켓은 다음 바퀴의 줄에 다시 넣는다.
    ///
    /// 나누다가 나누지 않게 됐는데 그룹 큐에 소켓이 남아 있으면, 매기지 않고 모두 꺼내 읽을 줄 앞에 둔다.
    /// 걸린 받기는 그대로 둔다.
    pub(crate) fn read_round(&mut self) {
        self.wake_returned();
        if self.flows.shared() {
            return self.share_round();
        }
        if self.flows.queued() > 0 {
            let mut front = Vec::with_capacity(self.flows.queued() + self.reads.len());
            self.flows.drain(&mut front);
            front.append(&mut self.reads);
            self.reads = front;
        }
        std::mem::swap(&mut self.reads, &mut self.reading);
        // 도는 동안 `queue_read`가 `self.reads`에 넣으므로 줄을 잠시 꺼내 둔다. 빈 `Vec`는 할당하지 않는다.
        let mut reading = std::mem::take(&mut self.reading);
        for &sock in &reading {
            let Some(entry) = self.table.get_mut(sock.key()) else {
                continue;
            };
            entry.queued = false;
            if entry.recv.is_none() || !entry.readable {
                continue;
            }
            self.read_one(sock, MAX_READ_BUFS);
            self.queue_read(sock);
        }
        reading.clear();
        self.reading = reading;
    }

    // 한도에 걸린 뒤 버퍼가 돌아왔거나 한도가 올라간 그룹의 기다리는 소켓을 읽을 줄 앞에 붙인다. 그 그룹으로
    // 기다리던 것만 꺼낸다(받기가 끝났거나 다른 그룹으로 옮긴 소켓의 번호는 건너뛴다).
    fn wake_returned(&mut self) {
        let mut groups = self.pool.groups();
        if self.flows.take_limit_rose() {
            groups.wake_blocked();
        }
        groups.take_returned(&mut self.returned);
        drop(groups);
        if self.returned.is_empty() {
            return;
        }
        let mut front = Vec::new();
        for group in self.returned.drain(..) {
            let Some(waiting) = self.waiting.get_mut(group.slot()) else {
                continue;
            };
            for sock in waiting.drain(..) {
                let Some(entry) = self.table.get_mut(sock.key()) else {
                    continue;
                };
                if !entry.waiting || entry.group != group {
                    continue;
                }
                entry.waiting = false;
                entry.woken = true;
                if entry.readable && !entry.queued {
                    entry.queued = true;
                    front.push(sock);
                }
            }
        }
        front.append(&mut self.reads);
        self.reads = front;
    }

    // 몫을 나누는 바퀴. 읽을 줄의 소켓을 그 그룹 큐에 넣고, 이번 바퀴에 내줄 바이트(`flows::R`)가 남은 동안
    // 몫대로 하나씩 꺼내 한 번씩 읽어 읽은 바이트를 그 그룹에 매긴다. 한 번 읽기가 채우는 버퍼 수는 이번 바퀴에
    // 남은 바이트를 버퍼 크기로 올림한 수까지다. 그래서 한 바퀴는 버퍼 하나 미만만큼 넘을 수 있다. 다 읽은 소켓은
    // 이번 바퀴의 그룹 큐가 아니라 다음 바퀴의 읽을 줄에 넣으므로, 바퀴는 처음에 큐에 있던 것까지만 돈다. 큐에
    // 남은 소켓은 다음 바퀴에 먼저 나온다.
    fn share_round(&mut self) {
        for &sock in &self.reads {
            let Some(entry) = self.table.get_mut(sock.key()) else {
                continue;
            };
            if entry.recv.is_none() || !entry.readable {
                entry.queued = false;
                continue;
            }
            // `queued`는 그대로 둔다. 이제 그룹 큐에 들어 있다.
            self.flows.push(entry.group, sock);
        }
        self.reads.clear();
        #[cfg(test)]
        let mut round = 0;
        #[cfg(test)]
        let mut by_group: Vec<(Group, usize)> = Vec::new();
        self.flows.begin_round();
        while let Some(sock) = self.flows.next() {
            #[cfg(test)]
            super::run::SHARE_POPS.with(|pops| pops.set(pops.get() + 1));
            let Some(entry) = self.table.get_mut(sock.key()) else {
                continue;
            };
            entry.queued = false;
            if entry.recv.is_none() || !entry.readable {
                continue;
            }
            #[cfg(test)]
            let group = entry.group;
            let most = self.flows.left().div_ceil(self.pool.sizes().buffer);
            let read = self.read_one(sock, most);
            self.flows.charge(read);
            #[cfg(test)]
            {
                round += read;
                match by_group.iter_mut().find(|(g, _)| *g == group) {
                    Some((_, bytes)) => *bytes += read,
                    None => by_group.push((group, read)),
                }
            }
            self.queue_read(sock);
        }
        #[cfg(test)]
        super::run::ROUND_BYTES_MAX.with(|max| max.set(max.get().max(round)));
        #[cfg(test)]
        if round >= crate::flows::R {
            super::run::FULL_ROUNDS.with(|full| {
                let (rounds, totals) = &mut *full.borrow_mut();
                *rounds += 1;
                for (group, bytes) in by_group {
                    match totals.iter_mut().find(|(g, _)| *g == group) {
                        Some((_, total)) => *total += bytes,
                        None => totals.push((group, bytes)),
                    }
                }
            });
        }
    }

    /// 소켓을 한 번 읽고 읽은 바이트 수를 돌려준다. 받은 것이 없으면(막혔다, EOF, 오류, 버퍼가 없다) 0이다.
    ///
    /// 채우는 버퍼 수는 직전 읽기가 꽉 찼으면 `Sizes::read / Sizes::buffer`, 아니면(한 번 받기도) 하나다. 그
    /// 수를 `most`와 공용 풀의 빈 수 안으로 줄인다(풀이 비었으면 하나를 꺼내려다 `ENOBUFS`로 끝낸다). 받은
    /// 버퍼마다 받기 완료를 차례대로 넣고, 마지막 버퍼가 덜 찼으면 그 버퍼까지만 넣는다. 쓰지 않은 버퍼는 풀로
    /// 돌려준다.
    fn read_one(&mut self, sock: Sock, most: usize) -> usize {
        let sizes = self.pool.sizes();
        let entry = self.table.get(sock.key()).expect("live socket");
        let group = entry.group;
        let once = entry.recv.as_ref().expect("pending receive").once;
        // 그룹 한도: 남은 수가 없으면 읽지 않고 기다린다. 받기는 이어지고, 읽어 볼 만하다는 표시도 그대로다. 흐름
        // 있는 그룹이 하나뿐이면 한도가 버퍼 수라서 한도에 이른 것은 공용 풀 바닥이다. 그때는 아래에서 `ENOBUFS`로
        // 끝낸다.
        let limit = self
            .flows
            .limit(group, sizes.count)
            .expect("a socket's group is alive");
        let room = limit.saturating_sub(self.pool.groups().held(group));
        if room == 0 && (self.pool.free() > 0 || self.flows.shared()) {
            let entry = self.table.get_mut(sock.key()).expect("live socket");
            let mut groups = self.pool.groups();
            if !std::mem::take(&mut entry.woken) {
                groups.defer(group);
            }
            groups.block(group);
            entry.waiting = true;
            let slot = group.slot();
            if self.waiting.len() <= slot {
                self.waiting.resize_with(slot + 1, Vec::new);
            }
            self.waiting[slot].push(sock);
            return 0;
        }
        let want = if entry.full && !once {
            sizes.read / sizes.buffer
        } else {
            1
        };
        let want = want.min(most).min(room).min(self.pool.free()).max(1);
        let mut bids = [0u16; MAX_READ_BUFS];
        let Some(first) = self.pool.take() else {
            // 읽어 볼 만하다는 표시는 그대로 둔다. 버퍼가 돌아온 뒤 다시 걸면 곧바로 읽는다.
            self.pool.groups().defer(group);
            let entry = self.table.get_mut(sock.key()).expect("live socket");
            let recv = entry.take_recv(&mut self.flows).expect("pending receive");
            self.push(recv.token, Completion::Recv(Err(no_buffers()), false));
            return 0;
        };
        bids[0] = first;
        for bid in &mut bids[1..want] {
            *bid = self.pool.take().expect("counted free buffer");
        }
        let bids = &bids[..want];
        let entry = self.table.get_mut(sock.key()).expect("live socket");
        let read = {
            // 버퍼마다 따로 빌린다. 빌림이 읽기 동안만 산다.
            let mut storage: [Option<RefMut<'_, [u8]>>; MAX_READ_BUFS] =
                std::array::from_fn(|_| None);
            let mut slices: [IoSliceMut<'_>; MAX_READ_BUFS] =
                std::array::from_fn(|_| IoSliceMut::new(&mut []));
            for ((held, slice), &bid) in storage.iter_mut().zip(&mut slices).zip(bids) {
                *slice = IoSliceMut::new(held.insert(self.pool.whole_mut(bid)));
            }
            (&entry.stream).read_vectored(&mut slices[..want])
        };
        let total = want * sizes.buffer;
        #[cfg(test)]
        super::run::READS.with(|reads| {
            reads
                .borrow_mut()
                .push((want, *read.as_ref().unwrap_or(&0)))
        });
        let (completion, read) = match read {
            Ok(0) => {
                entry.full = false;
                for &bid in bids {
                    self.pool.give(bid);
                }
                let recv = entry.take_recv(&mut self.flows).expect("pending receive");
                (Some((recv.token, Completion::Recv(Ok(None), false))), 0)
            }
            Ok(n) => {
                // 짧게 읽었으면 소켓이 비었다. 다만 상대가 보내기를 끝냈으면 다음 읽기가 EOF를 알려야 하므로
                // 표시를 남긴다. Windows에서는 `WouldBlock`을 받아야 `mio`가 이벤트를 다시 켜므로, 짧게
                // 읽어도 표시를 남기고 다음 읽기의 `WouldBlock`에서 내린다.
                if n < total && !entry.read_closed && !cfg!(windows) {
                    entry.readable = false;
                }
                entry.full = n == total;
                entry.woken = false;
                let recv = entry.recv.as_ref().expect("pending receive");
                let (token, more) = (recv.token, !recv.once);
                if !more {
                    entry.take_recv(&mut self.flows);
                }
                for (at, &bid) in bids.iter().enumerate() {
                    let start = at * sizes.buffer;
                    if start < n {
                        let len = (n - start).min(sizes.buffer);
                        let buf = Buf::new(bid, len, sizes.buffer);
                        self.pool.groups().received(bid, group);
                        self.push(token, Completion::Recv(Ok(Some(buf)), more));
                    } else {
                        self.pool.give(bid);
                    }
                }
                (None, n)
            }
            Err(error) => {
                entry.full = false;
                for &bid in bids {
                    self.pool.give(bid);
                }
                let completion = match error.kind() {
                    ErrorKind::WouldBlock => {
                        entry.readable = false;
                        None
                    }
                    ErrorKind::Interrupted => None,
                    _ => {
                        let recv = entry.take_recv(&mut self.flows).expect("pending receive");
                        Some((recv.token, Completion::Recv(Err(error), false)))
                    }
                };
                (completion, 0)
            }
        };
        if let Some((token, completion)) = completion {
            self.push(token, completion);
        }
        read
    }
}
