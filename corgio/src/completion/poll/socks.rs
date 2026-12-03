//! poll 길의 소켓 표: 런타임이 가진 소켓과 소켓마다 걸린 요청, 그리고 핸들러에 전할 완료 줄.
//!
//! 소켓은 받거나 만들 때 한 번 읽기·쓰기 에지로 등록한다. 소켓마다 「읽어 볼 만한가」(`readable`), 「써 볼
//! 만한가」(`writable`), 「상대가 보내기를 끝냈는가」(`read_closed`)를 적어 두고, `WouldBlock`을 받은 쪽은 그
//! 방향의 이벤트가 올 때까지 다시 해 보지 않는다. Windows에서 `mio`가 에지 트리거를 흉내 내는 방식
//! (`crate::Handler::ready`의 「막힌 쪽은 다시 해 보지 않는다」) 때문에 이 규칙을 런타임이 지킨다.
//!
//! 요청이 그 자리에서 끝나더라도 완료는 줄에 넣기만 하고, 루프가 요청 메서드가 돌아간 뒤에 전한다.

use crate::completion::buf::{Buf, BUF_SIZE};
use crate::completion::context::Completion;
use crate::completion::poll::pool::Pool;
use crate::completion::{canceled, no_buffers, not_found, Sock};
use crate::slab::Slab;
use mio::event::Event;
use mio::net::TcpStream;
use mio::{Interest, Registry};
use std::collections::VecDeque;
use std::io::{self, ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::rc::Rc;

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
    readable: bool,
    writable: bool,
    read_closed: bool,
    // 이번 바퀴에 읽을 소켓 줄에 들어 있다.
    queued: bool,
    // 맺기를 기다리는 connect의 토큰.
    connect: Option<u64>,
    recv: Option<Recv>,
    send: Option<Sending>,
}

pub(crate) struct Socks {
    registry: Registry,
    table: Slab<Entry>,
    pool: Rc<Pool>,
    // 전할 완료. 넣은 순서대로 전한다.
    finished: VecDeque<Finished>,
    // 이번 바퀴에 버퍼 하나씩 읽을 소켓.
    reads: Vec<Sock>,
    // 이번 바퀴에 읽는 중인 줄. `reads`와 바꿔 쓰고 비워 두어, 바퀴마다 할당하지 않는다.
    reading: Vec<Sock>,
    // request_turn이 있었다.
    turn: bool,
}

impl Socks {
    pub(crate) fn new(registry: Registry, pool: Rc<Pool>) -> Socks {
        Socks {
            registry,
            table: Slab::new(),
            pool,
            finished: VecDeque::new(),
            reads: Vec::new(),
            reading: Vec::new(),
            turn: false,
        }
    }

    /// 기다리지 않고 다음 바퀴를 돌아야 하는가: 전할 완료나 읽을 소켓이 남았거나 차례를 요청했다.
    pub(crate) fn busy(&self) -> bool {
        self.turn || !self.finished.is_empty() || !self.reads.is_empty()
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

    // 소켓을 표에 넣고 읽기·쓰기 에지로 등록한다. `ready`면 읽기와 쓰기를 처음부터 해 볼 만한 것으로 친다.
    fn insert(&mut self, stream: TcpStream, ready: bool, connect: Option<u64>) -> io::Result<Sock> {
        let key = self.table.insert(Entry {
            stream,
            readable: ready,
            writable: ready,
            read_closed: false,
            queued: false,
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
        Ok(sock)
    }

    /// 받은 연결을 넣는다. 아직 막힌 적이 없으므로 읽기와 쓰기를 해 볼 만한 것으로 친다.
    pub(crate) fn adopt(&mut self, stream: TcpStream) -> io::Result<Sock> {
        stream.set_nodelay(true)?;
        self.insert(stream, true, None)
    }

    /// 연결을 시작한다. 표에 넣었으면 `true`도 돌려준다. 그 자리에서 실패하면 죽은 번호와 `Done(Err)`다.
    ///
    /// `TCP_NODELAY`는 맺어진 뒤에 켠다(지금 `rt`의 `TcpStream::connect`와 같다). macOS에서는 루프백 연결이
    /// 그 자리에서 거절되면 맺기 전에 켜려던 `setsockopt`가 `EINVAL`로 실패해, 거절이 다른 오류로 보였다.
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
        let detached = self
            .registry
            .deregister(&mut entry.stream)
            .map(|()| entry.stream.into());
        (detached, true)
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
        if entry.readable && !entry.queued {
            entry.queued = true;
            self.reads.push(sock);
        }
    }

    pub(crate) fn cancel_recv(&mut self, sock: Sock, token: u64) {
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return self.push(token, Completion::Done(Err(not_found())));
        };
        match entry.recv.take() {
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
        if let Some(recv) = entry.recv.take() {
            self.push(recv.token, Completion::Recv(Err(canceled()), false));
        }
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
            // 맺어졌는지 본다(`crate::net::TcpStream::connect`의 절차). 이유 없이 온 이벤트면 상대 주소가 아직
            // 없으므로 다음 쓰기 이벤트를 기다린다.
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
        if entry.recv.is_some() && entry.readable && !entry.queued {
            entry.queued = true;
            self.reads.push(sock);
        }
    }

    // 걸린 보내기를 막힐 때까지 쓴다. 한 바이트라도 썼거나 오류가 나면 결과를 줄에 넣는다.
    fn write(&mut self, sock: Sock) {
        let entry = self.table.get_mut(sock.key()).expect("live socket");
        let send = entry.send.as_mut().expect("pending send");
        let storage = self.pool.storage(send.bid).borrow();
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

    /// 읽을 줄의 소켓마다 버퍼 하나씩 읽는다. 받기가 이어지고 아직 읽어 볼 만한 소켓은 다음 바퀴의 줄에 다시
    /// 넣는다.
    pub(crate) fn read_round(&mut self) {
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
            self.read_one(sock);
            self.queue_read(sock);
        }
        reading.clear();
        self.reading = reading;
    }

    // 버퍼 하나만큼 읽는다.
    fn read_one(&mut self, sock: Sock) {
        let Some(bid) = self.pool.take() else {
            // 읽어 볼 만하다는 표시는 그대로 둔다. 버퍼가 돌아온 뒤 다시 걸면 곧바로 읽는다.
            let entry = self.table.get_mut(sock.key()).expect("live socket");
            let recv = entry.recv.take().expect("pending receive");
            return self.push(recv.token, Completion::Recv(Err(no_buffers()), false));
        };
        let entry = self.table.get_mut(sock.key()).expect("live socket");
        let read = {
            let mut storage = self.pool.storage(bid).borrow_mut();
            (&entry.stream).read(&mut storage[..])
        };
        let completion = match read {
            Ok(0) => {
                self.pool.give(bid);
                let recv = entry.recv.take().expect("pending receive");
                Some((recv.token, Completion::Recv(Ok(None), false)))
            }
            Ok(n) => {
                // 짧게 읽었으면 소켓이 비었다. 다만 상대가 보내기를 끝냈으면 다음 읽기가 EOF를 알려야 하므로
                // 표시를 남긴다. Windows에서는 `WouldBlock`을 받아야 `mio`가 이벤트를 다시 켜므로, 짧게
                // 읽어도 표시를 남기고 다음 읽기의 `WouldBlock`에서 내린다.
                if n < BUF_SIZE && !entry.read_closed && !cfg!(windows) {
                    entry.readable = false;
                }
                let recv = entry.recv.as_ref().expect("pending receive");
                let token = recv.token;
                let more = !recv.once;
                if !more {
                    entry.recv = None;
                }
                Some((token, Completion::Recv(Ok(Some(Buf::new(bid, n))), more)))
            }
            Err(error) => {
                self.pool.give(bid);
                match error.kind() {
                    ErrorKind::WouldBlock => {
                        entry.readable = false;
                        None
                    }
                    ErrorKind::Interrupted => None,
                    _ => {
                        let recv = entry.recv.take().expect("pending receive");
                        Some((recv.token, Completion::Recv(Err(error), false)))
                    }
                }
            }
        };
        if let Some((token, completion)) = completion {
            self.push(token, completion);
        }
    }
}
