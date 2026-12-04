//! io_uring 길의 소켓 표: 런타임이 가진 소켓, 링에 넣은 요청의 표, 런타임이 그 자리에서 끝내는 완료의 줄,
//! 받기 방식, 닫기 기록.
//!
//! **요청 표.** 링에 넣는 요청마다 요청 표(`ops`)에 한 칸을 만들고, 그 번호(자리 번호와 세대)를 `user_data`로
//! 싣는다. 완료가 오면 그 번호로 요청을 찾는다. 요청이 끝나면(`more`가 없는 완료) 칸을 비우고 세대를 올리므로,
//! 닫은 소켓의 늦은 완료가 같은 자리를 다시 쓴 새 요청에 붙지 않는다. multishot 요청(accept, 연속 받기)은
//! 마지막 완료가 올 때까지 칸을 지킨다.
//!
//! **그 자리에서 끝내는 완료.** 죽은 `Sock`으로 한 요청, 걸린 받기가 없는 `cancel_recv`, 아직 걸지 않은 받기의
//! `cancel_recv`, 그 자리에서 실패한 `connect`는 커널에 갈 요청이 없다. 런타임은 그 완료를 줄(`local`)에 넣고
//! `NOP` 요청 하나를 링에 건다. `NOP`의 완료가 오면 줄의 완료를 넣은 순서대로 전한다. `request_turn`도 같은
//! `NOP`을 건다. 그래서 완료는 늘 요청 메서드가 돌아간 뒤에 전해지고, 기다리기는 따로 바쁨 표시를 보지 않는다.
//!
//! **받기.** 그룹마다 받기 묶음(bgid, `rings`)이 하나 있고, 소켓의 받기는 늘 자기 그룹의 묶음으로 건다. 연속
//! 받기는 multishot `RecvMulti`, 한 번 받기는 버퍼를 골라 받는 `Recv` 하나다. 묶음에는 공용 풀의 버퍼를 바퀴
//! 끝에 쓸 만큼만 넣는다([`Socks::fill_round`]). 받는 양은 그 채우기로 정해진다: 흐름 있는 그룹이 하나 이하이면
//! 지난 바퀴에 쓴 만큼, 둘 이상이면 바퀴당 버퍼 `R / 버퍼 크기`개를 몫대로 나눈다. 묶음이 비어 받기가 `ENOBUFS`로
//! 끝나면 핸들러에 보이지 않고, 채운 뒤 다시 건다(데이터는 소켓에 남는다). 공용 풀까지 바닥나 채우지 못했을
//! 때만 `ENOBUFS`로 끝낸다. 방식이 바뀌어도 걸린 받기는 그대로다. 흐름은 poll 길과 같이 받기를 켜고 끄는
//! 곳(`recv`와 `take_recv`)에서만 더하고 뺀다.
//!
//! **닫기.** `close`는 표에서 소켓을 빼고(번호가 죽는다), 그 소켓의 걸린 요청에 닫기 기록을 달고, 소켓의 요청을
//! 모두 취소하는 `AsyncCancel2`와 fd를 닫는 `Close`를 링에 넣는다. fd를 닫는 곳은 이 `Close` 하나뿐이다. 걸린
//! 요청의 마지막 완료는 평소대로 전하고, 그 모두와 취소·닫기의 완료가 오면 `Done`을 전한다. 그래서 `Done`은
//! 언제나 그 소켓의 마지막 완료다.

use super::pool::Pool;
use super::ring::Ring;
use super::rings::RING_ENTRIES;
use crate::buf::{Buf, BufferStats};
use crate::flows::Flows;
use crate::handler::Completion;
use crate::shares::Group;
use crate::slab::{Key, Slab};
use crate::sock::{canceled, no_buffers, not_found, Sock};
use io_uring::types::{CancelBuilder, Fd};
use io_uring::{cqueue, opcode, squeue};
use socket2::{Domain, SockAddr, Socket, Type};
use std::collections::VecDeque;
use std::io::{self, ErrorKind};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::{AsRawFd, IntoRawFd, RawFd};
use std::ptr;
use std::rc::Rc;
use std::time::Duration;

/// 핸들러에 전할 완료 하나.
pub(crate) struct Finished {
    pub(crate) token: u64,
    pub(crate) completion: Completion,
}

/// 완료 큐에서 하나를 거둔 결과 가운데 루프가 할 일.
pub(crate) enum Reaped {
    /// 루프가 할 일은 없다(전할 완료가 있으면 [`Socks::pop_ready`]로 나온다).
    Nothing,
    /// 리슨 소켓 `at`의 accept 완료. `result`는 새 fd이거나 음의 errno이고, `more`가 거짓이면 multishot이 끝났다.
    Accept { at: usize, result: i32, more: bool },
    /// eventfd가 읽혔다. 메시지 큐를 볼 차례다.
    Mail,
    /// `request_turn`의 차례가 왔다.
    Turn,
}

// 받기 요청 하나. 값이 모두 복사되므로 multishot 완료에서 칸을 지킨 채 읽는다.
#[derive(Clone, Copy)]
struct RecvOp {
    sock: Sock,
    token: u64,
    // 받기를 건 묶음.
    bgid: u16,
    // 사용자가 `cancel_recv`로 취소했다. 받기가 끝나면 그 뒤에 이 토큰의 `Done(Ok)`를 전한다.
    cancel_done: Option<u64>,
    closing: Option<Key>,
}

// 링에 넣은 요청 하나.
enum Op {
    Accept {
        at: usize,
    },
    EventFd,
    Nop,
    Recv(RecvOp),
    Send {
        sock: Sock,
        token: u64,
        bid: u16,
        closing: Option<Key>,
    },
    // 주소는 이 요청이 끝날 때까지 산다(커널은 제출 때 읽는다).
    Connect {
        sock: Sock,
        token: u64,
        _addr: Box<SockAddr>,
        closing: Option<Key>,
    },
    Shutdown {
        sock: Sock,
        token: u64,
        closing: Option<Key>,
    },
    // 사용자의 `cancel_recv`. 결과는 받기 쪽(`RecvOp::cancel_done`)이 전한다.
    CancelRecv,
    CancelAll {
        closing: Key,
    },
    Close {
        closing: Key,
    },
}

impl Op {
    // 닫는 소켓의 걸린 요청에 닫기 기록을 단다.
    fn set_closing(&mut self, key: Key) {
        match self {
            Op::Recv(RecvOp { closing, .. })
            | Op::Send { closing, .. }
            | Op::Connect { closing, .. }
            | Op::Shutdown { closing, .. } => *closing = Some(key),
            _ => unreachable!("only socket requests are closed with their socket"),
        }
    }
}

struct RecvState {
    token: u64,
    // 버퍼 하나를 받으면 끝나는 받기인가.
    once: bool,
    // 링에 건 받기 요청. `None`이면 걸려 있지 않다(묶음이 비어 채우기를 기다린다).
    op: Option<Key>,
    // `cancel_recv`로 취소를 넣었고 그 요청의 마지막 완료를 기다린다.
    canceling: bool,
    // 취소를 기다리는 동안 다시 건 받기(토큰, 한 번 받기인가). 옛 받기의 마지막 완료 뒤에 건다.
    next: Option<(u64, bool)>,
}

struct Entry {
    stream: TcpStream,
    group: Group,
    recv: Option<RecvState>,
    send: Option<Key>,
    connect: Option<Key>,
    shutdowns: Vec<Key>,
}

impl Entry {
    // 걸린 받기를 끈다. 받기를 끄는 곳은 여기뿐이고(닫기는 따로), 걸려 있었으면 그 그룹의 흐름을 뺀다.
    fn take_recv(&mut self, flows: &mut Flows<u16>) -> Option<RecvState> {
        let recv = self.recv.take()?;
        flows.end(self.group);
        Some(recv)
    }
}

// 닫는 소켓 하나의 기록.
struct Closing {
    token: u64,
    // 아직 오지 않은 완료 수: 걸린 요청의 마지막 완료, 취소 요청, 닫기 요청.
    left: usize,
    // 걸린 요청의 마지막 완료와 그 차례(받기, 보내기, 맺기, 쓰기 닫기). 다 오면 이 차례로 전하고 `Done`을
    // 전한다. 커널이 취소를 끝내는 순서는 정해져 있지 않으므로, poll 길과 같은 차례로 맞춘다.
    held: Vec<(u8, Finished)>,
    // 닫기 요청의 결과.
    result: io::Result<()>,
}

// 닫는 소켓의 완료를 전하는 차례.
const RECV_RANK: u8 = 0;
// `cancel_recv`를 기다리는 동안 다시 건 받기. 옛 받기의 끝 뒤에 온다.
const RECV_NEXT_RANK: u8 = 1;
const SEND_RANK: u8 = 2;
const CONNECT_RANK: u8 = 3;
const SHUTDOWN_RANK: u8 = 4;

pub(crate) struct Socks {
    // 첫 필드라 먼저 버려진다: 걸린 요청을 모두 끝낸 뒤에 요청 표(connect 주소)와 소켓 표(열린 fd)가 버려진다.
    ring: Ring,
    ops: Slab<Op>,
    table: Slab<Entry>,
    closings: Slab<Closing>,
    pool: Rc<Pool>,
    flows: Flows<u16>,
    // 그 자리에서 끝낸 완료. `NOP`의 완료가 오면 `ready`로 옮긴다.
    local: VecDeque<Finished>,
    // 루프가 핸들러에 전할 완료.
    ready: VecDeque<Finished>,
    // `NOP`이 걸려 있다.
    nop: bool,
    // `request_turn`이 있었다.
    turn: bool,
    // 읽기를 걸어 둔 eventfd. 읽기가 끝날 때마다 다시 건다.
    eventfd: RawFd,
    // 채우기가 쓰는 묶음 줄. 바퀴마다 할당하지 않도록 비워 두고 다시 쓴다.
    filling: Vec<u16>,
    // 몫 모드 채우기가 쓰는 묶음마다의 목표와, 예산이 다해 남은 묶음. `filling`처럼 비워 두고 다시 쓴다.
    wanted: Vec<(u16, usize)>,
    left: Vec<u16>,
    // 한도에 걸린 뒤 버퍼가 돌아온 그룹. 바퀴 끝 채우기 처음에 그 묶음을 채울 줄에 넣는다.
    returned: Vec<Group>,
}

fn os_error(result: i32) -> io::Error {
    io::Error::from_raw_os_error(-result)
}

fn done(result: i32) -> io::Result<()> {
    if result < 0 {
        Err(os_error(result))
    } else {
        Ok(())
    }
}

impl Socks {
    pub(crate) fn new(ring: Ring, pool: Rc<Pool>) -> Socks {
        Socks {
            ring,
            ops: Slab::new(),
            table: Slab::new(),
            closings: Slab::new(),
            pool,
            flows: Flows::new(),
            local: VecDeque::new(),
            ready: VecDeque::new(),
            nop: false,
            turn: false,
            eventfd: -1,
            filling: Vec::new(),
            wanted: Vec::new(),
            left: Vec::new(),
            returned: Vec::new(),
        }
    }

    pub(crate) fn enters(&self) -> u64 {
        self.ring.enters()
    }

    /// 쌓인 요청을 제출하고 기다린다([`Ring::enter`]).
    pub(crate) fn enter(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        self.ring.enter(timeout)
    }

    // 요청을 표에 넣고 그 번호를 `user_data`로 실어 링에 넣는다.
    fn submit(&mut self, op: Op, entry: squeue::Entry) -> Key {
        let key = self.ops.insert(op);
        self.ring.push(entry.user_data(key.as_usize() as u64));
        key
    }

    // 그 자리에서 끝낸 완료를 줄에 넣고, `NOP`이 걸려 있지 않으면 건다.
    fn finish_local(&mut self, token: u64, completion: Completion) {
        self.local.push_back(Finished { token, completion });
        self.arm_nop();
    }

    fn arm_nop(&mut self) {
        if !self.nop {
            self.nop = true;
            self.submit(Op::Nop, opcode::Nop::new().build());
        }
    }

    pub(crate) fn request_turn(&mut self) {
        self.turn = true;
        self.arm_nop();
    }

    /// eventfd에 8바이트 읽기를 건다. 다른 스레드가 깨우면 완료가 온다.
    pub(crate) fn arm_eventfd(&mut self, eventfd: RawFd) {
        self.eventfd = eventfd;
        let buf = self.ring.wake_buf();
        let entry = opcode::Read::new(Fd(eventfd), buf, 8).build();
        self.submit(Op::EventFd, entry);
    }

    /// 리슨 소켓 `at`에 multishot accept를 건다. 받은 연결은 논블로킹이고 `CLOEXEC`이다.
    pub(crate) fn accept(&mut self, at: usize, listener: RawFd) {
        let entry = opcode::AcceptMulti::new(Fd(listener))
            .flags(libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK)
            .build();
        self.submit(Op::Accept { at }, entry);
    }

    /// 전할 완료를 하나 꺼낸다.
    pub(crate) fn pop_ready(&mut self) -> Option<Finished> {
        self.ready.pop_front()
    }

    // 닫기 기록의 남은 수를 하나 줄인다. 다 왔으면 쥔 완료를 차례대로, 그 뒤에 `Done`을 전할 줄에 넣는다.
    fn close_step(&mut self, key: Key) {
        let closing = self.closings.get_mut(key).expect("live closing record");
        closing.left -= 1;
        if closing.left > 0 {
            return;
        }
        let mut closing = self.closings.remove(key).expect("live closing record");
        // 같은 차례 안에서는 넣은 순서를 지킨다(받기의 끝 다음에 그 받기를 취소한 요청의 `Done`).
        closing.held.sort_by_key(|(rank, _)| *rank);
        self.ready
            .extend(closing.held.into_iter().map(|(_, finished)| finished));
        self.ready(closing.token, Completion::Done(closing.result));
    }

    fn ready(&mut self, token: u64, completion: Completion) {
        self.ready.push_back(Finished { token, completion });
    }

    // 닫는 소켓의 요청이 낸 마지막 완료(`closing`이 있으면). 닫기 기록이 쥐었다가 차례대로 전한다. 아니면
    // 곧바로 전할 줄에 넣는다.
    fn finish(&mut self, closing: Option<Key>, rank: u8, token: u64, completion: Completion) {
        let Some(key) = closing else {
            return self.ready(token, completion);
        };
        let record = self.closings.get_mut(key).expect("live closing record");
        record.held.push((rank, Finished { token, completion }));
        self.close_step(key);
    }

    /// 완료 큐에서 완료 하나를 거둬 처리한다. 큐가 비었으면 `None`이다. 핸들러에 전할 완료는
    /// [`pop_ready`](Socks::pop_ready)로 나온다. `budget`은 이번 바퀴에 더 전할 수 있는 완료 수다(`NOP`이
    /// 그 자리에서 끝낸 완료를 옮기는 상한).
    pub(crate) fn reap(&mut self, budget: usize) -> Option<Reaped> {
        let entry = self.ring.next()?;
        let (result, flags) = (entry.result(), entry.flags());
        let more = cqueue::more(flags);
        let bid = cqueue::buffer_select(flags);
        let buf_more = cqueue::buffer_more(flags);
        let key = Key::from_usize(entry.user_data() as usize);
        let Some(op) = self.ops.get(key) else {
            debug_assert!(false, "a completion of a finished request");
            return Some(Reaped::Nothing);
        };
        if more {
            // multishot 요청은 칸을 지킨다.
            return Some(match op {
                Op::Accept { at } => Reaped::Accept {
                    at: *at,
                    result,
                    more,
                },
                Op::Recv(recv) => {
                    let recv = *recv;
                    self.on_recv(key, recv, result, bid, buf_more, false);
                    Reaped::Nothing
                }
                _ => unreachable!("only accept and receive are multishot"),
            });
        }
        let op = self.ops.remove(key).expect("live request");
        Some(match op {
            Op::Accept { at } => Reaped::Accept { at, result, more },
            Op::EventFd => {
                self.arm_eventfd(self.eventfd);
                Reaped::Mail
            }
            Op::Nop => self.on_nop(budget),
            Op::Recv(recv) => {
                self.on_recv(key, recv, result, bid, buf_more, true);
                Reaped::Nothing
            }
            Op::Send {
                sock,
                token,
                bid,
                closing,
            } => {
                // 「보내는 중」을 끈 바로 뒤에 `Sent`를 전한다(루프가 곧바로 `pop_ready`로 꺼낸다).
                self.pool.end_send(bid);
                if closing.is_none() {
                    self.table.get_mut(sock.key()).expect("live socket").send = None;
                }
                let sent = if result < 0 {
                    Err(os_error(result))
                } else {
                    Ok(result as usize)
                };
                self.finish(closing, SEND_RANK, token, Completion::Sent(sent));
                Reaped::Nothing
            }
            Op::Connect {
                sock,
                token,
                closing,
                ..
            } => {
                let mut connected = done(result);
                if closing.is_none() {
                    let entry = self.table.get_mut(sock.key()).expect("live socket");
                    entry.connect = None;
                    // 맺어진 뒤에 `TCP_NODELAY`를 켠다(poll 길과 같다).
                    connected = connected.and_then(|()| entry.stream.set_nodelay(true));
                }
                self.finish(closing, CONNECT_RANK, token, Completion::Done(connected));
                Reaped::Nothing
            }
            Op::Shutdown {
                sock,
                token,
                closing,
            } => {
                if closing.is_none() {
                    let entry = self.table.get_mut(sock.key()).expect("live socket");
                    entry.shutdowns.retain(|&k| k != key);
                }
                self.finish(
                    closing,
                    SHUTDOWN_RANK,
                    token,
                    Completion::Done(done(result)),
                );
                Reaped::Nothing
            }
            Op::CancelRecv => Reaped::Nothing,
            Op::CancelAll { closing } => {
                self.close_step(closing);
                Reaped::Nothing
            }
            Op::Close { closing } => {
                self.closings
                    .get_mut(closing)
                    .expect("live closing record")
                    .result = done(result);
                self.close_step(closing);
                Reaped::Nothing
            }
        })
    }

    // `NOP`의 완료: 그 자리에서 끝낸 완료를 상한까지 전할 줄로 옮기고, 남으면 `NOP`을 다시 건다.
    fn on_nop(&mut self, budget: usize) -> Reaped {
        self.nop = false;
        for _ in 0..budget.max(1) {
            let Some(finished) = self.local.pop_front() else {
                break;
            };
            self.ready.push_back(finished);
        }
        if !self.local.is_empty() {
            self.arm_nop();
        }
        if std::mem::take(&mut self.turn) {
            Reaped::Turn
        } else {
            Reaped::Nothing
        }
    }

    // 묶음 `bgid`의 받기 완료가 실어 온 버퍼 `bid`의 `len`바이트 조각을 호출자 몫으로 넘기고 그 조각의 시작을
    // 돌려준다. `more`는 완료의 `IORING_CQE_F_BUF_MORE`다. 묶음의 셈(`inring`, `used`)은 커널이 그 버퍼를 다 썼을
    // 때만 고친다.
    fn consume(&mut self, bgid: u16, bid: u16, len: usize, more: bool) -> usize {
        let rings = &mut self.ring.rings;
        let ring = rings.get_mut(bgid);
        let piece = self.pool.received(bid, bgid, ring.group, len, more);
        match (piece.first, piece.done) {
            (true, false) => ring.partial += 1,
            (false, true) => ring.partial -= 1,
            _ => {}
        }
        if piece.done {
            debug_assert!(
                ring.inring > 0,
                "bgid {bgid}: a buffer done outside the ring"
            );
            ring.inring -= 1;
            ring.used += 1;
            rings.mark(bgid);
            #[cfg(test)]
            super::run::ROUND_BUFS.with(|bufs| bufs.set(bufs.get() + 1));
        }
        piece.start
    }

    // 묶음 `bgid`로 걸린 받기 요청 하나가 끝났다. 그 묶음의 그룹이 없어졌고 마지막 받기였으면 해제한다. 그룹이
    // 살아 있고 마지막 받기였으면 바퀴 끝에 남은 버퍼를 거두도록 채울 줄에 넣는다(`fill_round`. INC에서 부분 사용
    // 중인 버퍼만 남았으면 거두지 않는다).
    fn disarm(&mut self, bgid: u16) {
        let ring = self.ring.rings.get_mut(bgid);
        ring.armed -= 1;
        if ring.armed == 0 {
            if ring.retiring {
                self.ring.retire(bgid);
            } else {
                self.ring.rings.mark(bgid);
            }
        }
    }

    // 받기의 완료. `buf_more`는 `IORING_CQE_F_BUF_MORE`, `last`면 그 요청의 마지막 완료다. multishot 받기가 완료
    // 큐가 차서 끝나면 커널은 데이터가 실린 마지막 완료를 `IORING_CQE_F_MORE` 없이 보낸다(커널 6.12 `net.c`
    // 854-888). 그 데이터는 평소대로 전하고 받기를 다시 건다(아래 「연속 받기의 요청 하나가 끝났다」).
    fn on_recv(
        &mut self,
        key: Key,
        recv: RecvOp,
        result: i32,
        bid: Option<u16>,
        buf_more: bool,
        last: bool,
    ) {
        let received = match (result, bid) {
            (len, Some(bid)) if len > 0 => {
                let start = self.consume(recv.bgid, bid, len as usize, buf_more);
                let end = start + len as usize;
                // INC 조각은 더 채울 수 없다(뒤 조각을 커널이 쓴다).
                let cap = if self.ring.rings.inc() {
                    end
                } else {
                    self.pool.sizes().buffer
                };
                Ok(Some(Buf::piece(bid, start, end, cap)))
            }
            (result, bid) => {
                // 데이터 없이 버퍼가 실려 오면 곧바로 돌려준다.
                if let Some(bid) = bid {
                    self.consume(recv.bgid, bid, 0, buf_more);
                    self.pool.give(bid);
                }
                match result {
                    0 => Ok(None),
                    result if result < 0 => Err(os_error(result)),
                    _ => unreachable!("a receive with bytes but no buffer"),
                }
            }
        };
        if last {
            self.disarm(recv.bgid);
        }
        // 닫는 소켓: 번호는 이미 죽었으므로 받은 데이터는 전하지 않고 버퍼를 돌려준다. 받기는 poll 길과 같이
        // `ECANCELED`로 끝난다(취소가 닿기 전에 EOF나 오류로 끝났으면 그 결과). 받기를 다시 걸지 않는다.
        if let Some(closing) = recv.closing {
            let received = match received {
                Ok(Some(buf)) => {
                    self.pool.give(buf.bid);
                    Err(canceled())
                }
                Err(error) if error.raw_os_error() == Some(libc::ENOBUFS) => Err(canceled()),
                other => other,
            };
            if !last {
                return;
            }
            let record = self.closings.get_mut(closing).expect("live closing record");
            let ended = Completion::Recv(received, false);
            record.held.push((
                RECV_RANK,
                Finished {
                    token: recv.token,
                    completion: ended,
                },
            ));
            if let Some(token) = recv.cancel_done {
                let finished = Finished {
                    token,
                    completion: Completion::Done(Ok(())),
                };
                record.held.push((RECV_RANK, finished));
            }
            return self.close_step(closing);
        }
        if !last {
            return self.ready(recv.token, Completion::Recv(received, true));
        }
        let entry = self.table.get_mut(recv.sock.key()).expect("live socket");
        let state = entry.recv.as_mut().expect("pending receive");
        debug_assert_eq!(state.op, Some(key));
        // `cancel_recv`로 취소한 받기의 마지막 완료: 데이터가 실려 왔으면 먼저 전하고(취소 전에 받은 것), 받기는
        // poll 길과 같이 `ECANCELED`로 끝낸다. 다만 취소가 닿기 전에 소켓 오류로 끝났으면 그 오류로 끝낸다. 소켓
        // 오류는 한 번 읽으면 지워지므로(커널 `sock_error`) 다시 건 받기는 그것을 다시 보지 못하고 EOF를 본다. EOF와
        // 묶음이 비어 끝난 것(`ENOBUFS`, 데이터는 소켓에 남는다)은 다시 건 받기가 다시 본다. 그동안 다시 건 받기가
        // 있으면 이제 건다.
        if let Some(done_token) = recv.cancel_done {
            let (received, ended) = match received {
                Ok(Some(buf)) => (Some(buf), canceled()),
                Err(error)
                    if !matches!(error.raw_os_error(), Some(libc::ECANCELED | libc::ENOBUFS)) =>
                {
                    (None, error)
                }
                _ => (None, canceled()),
            };
            let recv_state = entry.take_recv(&mut self.flows).expect("pending receive");
            if let Some(buf) = received {
                self.ready(recv.token, Completion::Recv(Ok(Some(buf)), true));
            }
            self.ready(recv.token, Completion::Recv(Err(ended), false));
            self.ready(done_token, Completion::Done(Ok(())));
            if let Some((token, once)) = recv_state.next {
                self.start_recv(recv.sock, token, once);
            }
            return;
        }
        // 묶음이 비어 끝났다(`ENOBUFS`). 데이터는 소켓에 남아 있다. 핸들러에 보이지 않고, 바퀴 끝에 묶음을 채운 뒤
        // 다시 건다(`fill_round`). 공용 풀까지 바닥나 채우지 못하면 그때 `ENOBUFS`로 끝낸다.
        if result == -libc::ENOBUFS {
            state.op = None;
            let rings = &mut self.ring.rings;
            let ring = rings.get_mut(recv.bgid);
            ring.dry = true;
            ring.starved.push(recv.sock);
            rings.mark(recv.bgid);
            return;
        }
        if !state.once && matches!(received, Ok(Some(_))) {
            // 연속 받기의 요청 하나가 끝났다(커널이 multishot을 끝냈다). 받기는 이어진다.
            state.op = None;
            self.ready(recv.token, Completion::Recv(received, true));
            return self.arm_recv(recv.sock);
        }
        entry.take_recv(&mut self.flows);
        self.ready(recv.token, Completion::Recv(received, false));
    }

    // 받기가 켜졌고 요청이 걸리지 않은 소켓에 그 그룹 묶음으로 받기를 건다: 연속 받기는 multishot, 한 번 받기는
    // 버퍼 하나를 받는 `Recv`다. 묶음이 비었으면 빈 묶음으로 걸지 않고(곧바로 `ENOBUFS`로 끝난다) 바퀴 끝의
    // 채우기를 기다린다.
    fn arm_recv(&mut self, sock: Sock) {
        let entry = self.table.get(sock.key()).expect("live socket");
        let recv = entry.recv.as_ref().expect("pending receive");
        debug_assert!(recv.op.is_none());
        let bgid = self.ring.rings.bgid(entry.group);
        if self.ring.rings.get(bgid).inring == 0 {
            self.ring.rings.get_mut(bgid).starved.push(sock);
            self.ring.rings.mark(bgid);
            return;
        }
        let (token, once, fd) = (recv.token, recv.once, entry.stream.as_raw_fd());
        let op = self.recv_request(sock, token, fd, bgid, !once);
        self.ring.rings.get_mut(bgid).armed += 1;
        let entry = self.table.get_mut(sock.key()).expect("live socket");
        entry.recv.as_mut().expect("pending receive").op = Some(op);
    }

    // 묶음 `bgid`로 받기 요청을 넣는다. `multishot`이면 `RecvMulti`, 아니면 버퍼 하나를 받는 `Recv`다.
    fn recv_request(
        &mut self,
        sock: Sock,
        token: u64,
        fd: RawFd,
        bgid: u16,
        multishot: bool,
    ) -> Key {
        let entry = if multishot {
            opcode::RecvMulti::new(Fd(fd), bgid).build()
        } else {
            opcode::Recv::new(Fd(fd), ptr::null_mut(), self.pool.sizes().buffer as u32)
                .buf_group(bgid)
                .build()
                .flags(squeue::Flags::BUFFER_SELECT)
        };
        let op = RecvOp {
            sock,
            token,
            bgid,
            cancel_done: None,
            closing: None,
        };
        self.submit(Op::Recv(op), entry)
    }

    /// 바퀴 끝의 채우기. 이번 바퀴에 버퍼를 쓴 묶음과 다시 걸기를 기다리는 묶음에 공용 풀의 버퍼를 넣고, 버퍼가
    /// 생긴 묶음의 기다리던 받기를 다시 건다.
    ///
    /// - 흐름 있는 그룹이 하나 이하: 묶음마다 목표(`GroupRing::target`)까지 채운다. 몫과 시계를 보지 않는다.
    /// - 둘 이상: 받기만 걸리고 쓴 것이 없는 묶음에 대기용 1개를 넣고(매기지 않는다), 그다음 바퀴 예산
    ///   `R / 버퍼 크기`개를 몫대로 하나씩 나눈다. 채운 버퍼 하나마다 버퍼 크기를 그 그룹에 매긴다. 예산이 모자라 남은 다시
    ///   걸기는 다음 바퀴에 보고, 그 묶음은 다음 바퀴에 대기용을 받지 않는다(`GroupRing::short`). 그룹의 몫 앞섬은
    ///   바퀴를 넘어 이어진다(`Flows::drain`).
    /// - 공용 풀이 바닥나 버퍼를 하나도 못 받은 묶음의 기다리던 받기는 `ENOBUFS`로 끝낸다.
    /// - 걸린 받기가 없고 다시 걸기를 기다리는 받기도 없는 묶음은 채우지 않고, 조각을 넘기지 않은 버퍼가 남았으면
    ///   빈 줄로 거둔다. INC에서 부분 사용 중인 버퍼만 남은 묶음은 거두지 않고 둔다(다음 받기가 이어 쓴다). 거둔
    ///   묶음을 다시 등록하지 못하면 그 오류를 돌려준다.
    pub(crate) fn fill_round(&mut self) -> io::Result<()> {
        let mut bgids = std::mem::take(&mut self.filling);
        // 한도에 걸린 뒤 버퍼가 돌아왔거나 한도가 올라간 그룹의 묶음을 다시 본다.
        {
            let mut groups = self.pool.groups();
            if self.flows.take_limit_rose() {
                groups.wake_blocked();
            }
            groups.take_returned(&mut self.returned);
        }
        for group in self.returned.drain(..) {
            let rings = &mut self.ring.rings;
            if let Some(bgid) = rings.bgid_of(group) {
                rings.mark(bgid);
            }
        }
        self.ring.rings.take_dirty(&mut bgids);
        bgids.retain(|&bgid| self.ring.rings.live(bgid));
        let mut withdrawn = Ok(());
        bgids.retain(|&bgid| {
            self.prune_starved(bgid);
            let ring = self.ring.rings.get(bgid);
            if ring.armed > 0 || !ring.starved.is_empty() {
                return true;
            }
            if ring.unreceived() > 0 && withdrawn.is_ok() {
                withdrawn = self.ring.withdraw(bgid);
            }
            let ring = self.ring.rings.get_mut(bgid);
            ring.used = 0;
            ring.dry = false;
            ring.short = false;
            false
        });
        if let Err(error) = withdrawn {
            bgids.clear();
            self.filling = bgids;
            return Err(error);
        }
        #[cfg(test)]
        let refilled_before = super::run::REFILLED.get();
        let mut exhausted = false;
        if self.flows.shared() {
            let mut wanted = std::mem::take(&mut self.wanted);
            for &bgid in &bgids {
                let room = self.room(bgid);
                let ring = self.ring.rings.get(bgid);
                let target = ring.target().min(RING_ENTRIES as usize);
                let allowed = target.min(ring.inring + room);
                // 대기용: 받기만 걸리고 지난 바퀴에 쓴 것이 없는 묶음. 예산 밖이고 매기지 않는다. 지난 바퀴 예산이
                // 다해 못 채운 묶음은 한가한 것이 아니므로 뺀다. 그룹 한도 안에서만 넣는다.
                let idle = ring.used == 0 && !ring.dry && !ring.short && ring.inring == 0;
                if idle && allowed > 0 && !self.publish(bgid) {
                    exhausted = true;
                }
                if self.ring.rings.get(bgid).inring < allowed {
                    wanted.push((bgid, allowed));
                    self.flows.push(self.ring.rings.get(bgid).group, bgid);
                }
            }
            self.flows.begin_round();
            #[cfg(test)]
            let mut filled: Vec<(Group, usize)> = Vec::new();
            while !exhausted {
                let Some(bgid) = self.flows.next() else {
                    break;
                };
                if !self.publish(bgid) {
                    exhausted = true;
                    break;
                }
                self.flows.charge(self.pool.sizes().buffer);
                #[cfg(test)]
                {
                    let group = self.ring.rings.get(bgid).group;
                    match filled.iter_mut().find(|(g, _)| *g == group) {
                        Some((_, count)) => *count += 1,
                        None => filled.push((group, 1)),
                    }
                }
                let target = wanted
                    .iter()
                    .find(|(b, _)| *b == bgid)
                    .map_or(0, |(_, t)| *t);
                if self.ring.rings.get(bgid).inring < target {
                    self.flows.push(self.ring.rings.get(bgid).group, bgid);
                }
            }
            // 예산이 다해 남은 것은 매기지 않고 버린다. 다음 바퀴에 목표를 새로 셈한다.
            let mut left = std::mem::take(&mut self.left);
            self.flows.drain(&mut left);
            // 예산이 다했는데 채우고 싶던 묶음이 남은 바퀴(포화된 바퀴)에서 그룹마다 채운 버퍼 수를 모은다.
            #[cfg(test)]
            if self.flows.left() == 0 && !left.is_empty() {
                super::run::FULL_FILLS.with(|full| {
                    let (rounds, totals) = &mut *full.borrow_mut();
                    *rounds += 1;
                    for &(bgid, _) in &wanted {
                        let group = self.ring.rings.get(bgid).group;
                        let count = filled
                            .iter()
                            .find(|(g, _)| *g == group)
                            .map_or(0, |(_, c)| *c);
                        match totals.iter_mut().find(|(g, _)| *g == group) {
                            Some((_, total)) => *total += count,
                            None => totals.push((group, count)),
                        }
                    }
                });
            }
            wanted.clear();
            left.clear();
            self.wanted = wanted;
            self.left = left;
        } else {
            for &bgid in &bgids {
                let room = self.room(bgid);
                let ring = self.ring.rings.get_mut(bgid);
                let target = ring.target().min(RING_ENTRIES as usize);
                let allowed = target.min(ring.inring + room);
                while self.ring.rings.get(bgid).inring < allowed {
                    if !self.publish(bgid) {
                        exhausted = true;
                        break;
                    }
                }
            }
        }
        #[cfg(test)]
        {
            let published = super::run::REFILLED.get() - refilled_before;
            super::run::RING_TOUCHED_MAX.with(|max| max.set(max.get().max(published)));
            if self.flows.shared() {
                super::run::SHARED_FILLS.with(|fills| {
                    let (rounds, buffers) = fills.get();
                    fills.set((rounds + 1, buffers + published));
                });
            }
            let bufs = super::run::ROUND_BUFS.with(|bufs| bufs.replace(0));
            super::run::PER_ROUND_BUFS_MAX.with(|max| max.set(max.get().max(bufs)));
        }
        for &bgid in &bgids {
            // 그룹이 한도 안에서 더 쥘 수 있는 버퍼 수. 0이면 한도에 이른 것이다.
            let room = self.room(bgid);
            let ring = self.ring.rings.get_mut(bgid);
            ring.used = 0;
            ring.dry = false;
            if ring.starved.is_empty() {
                continue;
            }
            let starved = std::mem::take(&mut ring.starved);
            if ring.inring > 0 {
                for sock in starved {
                    let waiting = self
                        .table
                        .get(sock.key())
                        .and_then(|entry| entry.recv.as_ref())
                        .is_some_and(|recv| recv.op.is_none());
                    if waiting {
                        #[cfg(test)]
                        super::run::REARMS.with(|count| count.set(count.get() + 1));
                        self.arm_recv(sock);
                    }
                }
            } else if room == 0 && (self.pool.free() > 0 || self.flows.shared()) {
                // 그룹 한도에 걸렸다. 받기는 끝내지 않고 그대로 기다린다. 다시 보는 것은 그 그룹의 버퍼가 돌아온
                // 뒤거나 한도가 올라간 뒤다(`GroupBufs::returned`). 그때까지 이 묶음은 채울 줄에 넣지 않는다.
                // `deferred`는 받기가 처음 미뤄질 때 소켓마다 한 번 센다: 줄에 새로 든 소켓만 센다.
                let group = ring.group;
                ring.starved = starved;
                let waiting = ring.starved.len().saturating_sub(ring.counted);
                ring.counted = ring.starved.len();
                let mut groups = self.pool.groups();
                groups.block(group);
                for _ in 0..waiting {
                    groups.defer(group);
                }
            } else if (exhausted || room == 0) && self.pool.free() == 0 {
                // 공용 풀이 바닥났다. 지금 약속대로 받기를 `ENOBUFS`로 끝낸다. 바퀴 끝이라 전할 줄에 바로 넣으면
                // 루프가 잠들어 버리므로 `NOP`의 완료로 전한다.
                ring.counted = 0;
                for sock in starved {
                    let Some(entry) = self.table.get_mut(sock.key()) else {
                        continue;
                    };
                    if entry.recv.as_ref().is_some_and(|recv| recv.op.is_none()) {
                        self.pool.groups().defer(entry.group);
                        let recv = entry.take_recv(&mut self.flows).expect("pending receive");
                        self.finish_local(recv.token, Completion::Recv(Err(no_buffers()), false));
                    }
                }
            } else {
                // 한도 아래인데 몫 모드의 예산이 다했다. 다음 바퀴에 다시 본다(`deferred`로 세지 않는다). 그 바퀴에
                // 대기용을 받지 않게 표시한다.
                let rings = &mut self.ring.rings;
                let ring = rings.get_mut(bgid);
                ring.starved = starved;
                ring.short = true;
                rings.mark(bgid);
            }
        }
        bgids.clear();
        self.filling = bgids;
        Ok(())
    }

    // 묶음 `bgid`의 기다리는 줄에서 다시 걸 받기가 없는 소켓(닫았거나, 받기를 끝냈거나, 이미 걸었다)을 뺀다. 그런
    // 소켓만 남은 묶음은 채우지 않고 거두며, 한도에 걸렸을 때 `deferred`로 세지도 않는다. 앞쪽의 센 수
    // (`counted`)는 남은 소켓 가운데 센 것으로 맞춘다.
    fn prune_starved(&mut self, bgid: u16) {
        let table = &self.table;
        let ring = self.ring.rings.get_mut(bgid);
        let (counted, mut index, mut kept) = (ring.counted, 0, 0);
        ring.starved.retain(|sock| {
            let waiting = table
                .get(sock.key())
                .and_then(|entry| entry.recv.as_ref())
                .is_some_and(|recv| recv.op.is_none());
            if waiting && index < counted {
                kept += 1;
            }
            index += 1;
            waiting
        });
        ring.counted = kept;
    }

    // 묶음 `bgid`의 그룹이 한도 안에서 더 쥘 수 있는 버퍼 수. 받기로 넘긴 것과 묶음에 넣어 둔 것을 함께 센다.
    fn room(&self, bgid: u16) -> usize {
        let ring = self.ring.rings.get(bgid);
        let limit = self
            .flows
            .limit(ring.group, self.pool.sizes().count)
            .expect("a live ring's group is alive");
        limit.saturating_sub(self.pool.groups().held(ring.group) + ring.unreceived())
    }

    // 묶음 `bgid`에 빈 버퍼 하나를 넣는다. 공용 풀이 비었으면 `false`다.
    fn publish(&mut self, bgid: u16) -> bool {
        let published = self.ring.publish(bgid);
        #[cfg(test)]
        if published {
            super::run::REFILLED.with(|count| count.set(count.get() + 1));
        }
        published
    }

    /// 바퀴 끝에 채울 묶음이 남았는가(다시 걸기를 기다리는 받기, 한도에 걸렸다가 버퍼가 돌아온 그룹). 남았으면
    /// 기다리지 않고 다음 바퀴를 돈다.
    pub(crate) fn waiting(&self) -> bool {
        self.ring.rings.pending()
            || self.pool.groups().has_returned()
            || (self.flows.limit_rose() && self.pool.groups().any_blocked())
    }

    // 소켓을 표에 넣고 기본 그룹에 넣는다.
    fn insert(&mut self, stream: TcpStream) -> Sock {
        let key = self.table.insert(Entry {
            stream,
            group: Group::default(),
            recv: None,
            send: None,
            connect: None,
            shutdowns: Vec::new(),
        });
        self.flows
            .join(Group::default())
            .expect("the default group is alive");
        Sock::from_key(key)
    }

    /// 받은 연결을 넣는다(`TCP_NODELAY`는 부른 쪽이 켰다).
    pub(crate) fn adopt(&mut self, stream: TcpStream) -> Sock {
        self.insert(stream)
    }

    /// 연결을 시작한다. 소켓 만들기는 동기 시스템 콜이고, `Connect` 요청만 링에 넣는다. 표에 넣었으면 `true`도
    /// 돌려준다. 그 자리에서 실패하면 죽은 번호와 `Done(Err)`다.
    pub(crate) fn connect(&mut self, addr: SocketAddr, token: u64) -> (Sock, bool) {
        let socket = Socket::new(
            Domain::for_address(addr),
            Type::STREAM.nonblocking().cloexec(),
            None,
        );
        let socket = match socket {
            Ok(socket) => socket,
            Err(error) => {
                self.finish_local(token, Completion::Done(Err(error)));
                return (Sock::DEAD, false);
            }
        };
        let stream: TcpStream = socket.into();
        let fd = stream.as_raw_fd();
        let sock = self.insert(stream);
        let addr = Box::new(SockAddr::from(addr));
        let entry = opcode::Connect::new(Fd(fd), addr.as_ptr().cast(), addr.len()).build();
        let op = Op::Connect {
            sock,
            token,
            _addr: addr,
            closing: None,
        };
        let op = self.submit(op, entry);
        self.table.get_mut(sock.key()).expect("live socket").connect = Some(op);
        (sock, true)
    }

    pub(crate) fn attach(&mut self, stream: TcpStream) -> io::Result<Sock> {
        stream.set_nonblocking(true)?;
        Ok(self.insert(stream))
    }

    /// 소켓을 떼어 낸다. 둘째 값은 표에서 자리를 뺐는가다.
    pub(crate) fn detach(&mut self, sock: Sock) -> (io::Result<TcpStream>, bool) {
        let Some(entry) = self.table.get(sock.key()) else {
            return (Err(not_found()), false);
        };
        if entry.recv.is_some()
            || entry.send.is_some()
            || entry.connect.is_some()
            || !entry.shutdowns.is_empty()
        {
            let busy = io::Error::new(ErrorKind::ResourceBusy, "socket has a pending request");
            return (Err(busy), false);
        }
        let entry = self.table.remove(sock.key()).expect("live socket");
        self.flows.leave(entry.group);
        (Ok(entry.stream), true)
    }

    pub(crate) fn create_group(&mut self, share: u32) -> io::Result<Group> {
        let group = self.flows.create(share)?;
        if let Err(error) = self.ring.add_group(group) {
            self.flows.remove(group).expect("a new group is empty");
            return Err(error);
        }
        Ok(group)
    }

    pub(crate) fn set_share(&mut self, group: Group, share: u32) -> io::Result<()> {
        self.flows.set_share(group, share)
    }

    pub(crate) fn remove_group(&mut self, group: Group) -> io::Result<()> {
        self.flows.remove(group)?;
        // 그 그룹에는 소켓이 없다. 닫는 소켓의 받기가 남았으면 그 마지막 완료 뒤에 묶음을 해제한다.
        self.ring.remove_group(group);
        Ok(())
    }

    /// 그룹의 받기 버퍼 지표. 쥔 수에 그룹 묶음에 넣어 둔 버퍼도 센다(INC에서 부분 사용 중인 버퍼는 한 번만 센다).
    /// 죽은 번호면 `NotFound`다.
    pub(crate) fn buffer_stats(&self, group: Group) -> io::Result<BufferStats> {
        let limit = self.flows.limit(group, self.pool.sizes().count)?;
        let unreceived = self
            .ring
            .rings
            .bgid_of(group)
            .map_or(0, |bgid| self.ring.rings.get(bgid).unreceived());
        let groups = self.pool.groups();
        Ok(BufferStats {
            held: groups.held(group) + unreceived,
            limit,
            deferred: groups.deferred(group),
        })
    }

    /// 스레드 전체의 받기 버퍼 지표. 쥔 수에 묶음들에 넣어 둔 버퍼도 센다.
    pub(crate) fn buffer_stats_total(&self) -> BufferStats {
        let (held, deferred) = self.pool.groups().totals();
        BufferStats {
            held: held + self.pool.ringed(),
            limit: self.pool.sizes().count,
            deferred,
        }
    }

    /// 소켓을 `group`으로 옮긴다. 받기가 걸려 있으면 `ResourceBusy`다(poll 길과 같다).
    pub(crate) fn set_group(&mut self, sock: Sock, group: Group) -> io::Result<()> {
        let entry = self.table.get_mut(sock.key()).ok_or_else(not_found)?;
        if entry.group == group {
            return Ok(());
        }
        if entry.recv.is_some() {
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
            return self.finish_local(token, Completion::Recv(Err(not_found()), false));
        };
        if let Some(recv) = entry.recv.as_mut() {
            // `cancel_recv`한 받기의 마지막 완료를 기다리는 중이면 그 뒤에 건다(poll 길처럼 곧바로 다시 걸 수 있다).
            assert!(
                recv.canceling && recv.next.is_none(),
                "a receive is already pending on this socket"
            );
            recv.next = Some((token, once));
            return;
        }
        self.start_recv(sock, token, once);
    }

    // 받기를 켜고 건다. 소켓에 켜진 받기가 없어야 한다.
    fn start_recv(&mut self, sock: Sock, token: u64, once: bool) {
        let entry = self.table.get_mut(sock.key()).expect("live socket");
        debug_assert!(entry.recv.is_none());
        entry.recv = Some(RecvState {
            token,
            once,
            op: None,
            canceling: false,
            next: None,
        });
        self.flows.start(entry.group);
        self.arm_recv(sock);
    }

    pub(crate) fn cancel_recv(&mut self, sock: Sock, token: u64) {
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return self.finish_local(token, Completion::Done(Err(not_found())));
        };
        let pending = entry
            .recv
            .as_mut()
            .map(|recv| (recv.op, recv.canceling, recv.next.take()));
        let target = match pending {
            // 취소를 기다리는 동안 다시 건 받기: 아직 걸지 않았으므로 그 자리에서 끝낸다.
            Some((_, true, Some((next, _)))) => {
                self.finish_local(next, Completion::Recv(Err(canceled()), false));
                return self.finish_local(token, Completion::Done(Ok(())));
            }
            // 이미 취소했다. 받기는 그 취소로 끝난다.
            Some((_, true, None)) => {
                let none = io::Error::new(ErrorKind::NotFound, "no receive is pending");
                return self.finish_local(token, Completion::Done(Err(none)));
            }
            // 걸려 있지 않은(묶음이 비어 채우기를 기다리는) 받기: 그 자리에서 끝낸다. 소켓은 기다리는 줄에
            // 남지만 다시 걸 때 받기가 없으면 건너뛴다.
            Some((None, false, _)) => {
                let recv = entry.take_recv(&mut self.flows).expect("pending receive");
                self.finish_local(recv.token, Completion::Recv(Err(canceled()), false));
                return self.finish_local(token, Completion::Done(Ok(())));
            }
            Some((Some(target), false, _)) => target,
            None => {
                let none = io::Error::new(ErrorKind::NotFound, "no receive is pending");
                return self.finish_local(token, Completion::Done(Err(none)));
            }
        };
        entry.recv.as_mut().expect("pending receive").canceling = true;
        let Some(Op::Recv(recv)) = self.ops.get_mut(target) else {
            unreachable!("a pending receive has its request");
        };
        recv.cancel_done = Some(token);
        let entry = opcode::AsyncCancel::new(target.as_usize() as u64).build();
        self.submit(Op::CancelRecv, entry);
    }

    pub(crate) fn send(&mut self, sock: Sock, buf: &Buf, token: u64) {
        let Some(entry) = self.table.get(sock.key()) else {
            return self.finish_local(token, Completion::Sent(Err(not_found())));
        };
        assert!(
            entry.send.is_none(),
            "a send is already pending on this socket"
        );
        let fd = entry.stream.as_raw_fd();
        let ptr = self.pool.start_send(buf);
        let entry = opcode::Send::new(Fd(fd), ptr, buf.len() as u32)
            .flags(libc::MSG_NOSIGNAL)
            .build();
        let op = Op::Send {
            sock,
            token,
            bid: buf.bid,
            closing: None,
        };
        let op = self.submit(op, entry);
        self.table.get_mut(sock.key()).expect("live socket").send = Some(op);
    }

    pub(crate) fn shutdown_write(&mut self, sock: Sock, token: u64) {
        let Some(entry) = self.table.get(sock.key()) else {
            return self.finish_local(token, Completion::Done(Err(not_found())));
        };
        assert!(
            entry.send.is_none(),
            "shutdown_write while a send is pending on this socket"
        );
        let fd = entry.stream.as_raw_fd();
        let entry = opcode::Shutdown::new(Fd(fd), libc::SHUT_WR).build();
        let op = self.submit(
            Op::Shutdown {
                sock,
                token,
                closing: None,
            },
            entry,
        );
        let entry = self.table.get_mut(sock.key()).expect("live socket");
        entry.shutdowns.push(op);
    }

    /// 소켓을 닫는다. 살아 있는 소켓의 자리를 닫았으면 `true`다.
    pub(crate) fn close(&mut self, sock: Sock, token: u64) -> bool {
        let Some(mut entry) = self.table.remove(sock.key()) else {
            self.finish_local(token, Completion::Done(Err(not_found())));
            return false;
        };
        let mut held = Vec::new();
        let mut ops = Vec::new();
        if let Some(recv) = entry.take_recv(&mut self.flows) {
            if let Some((next, _)) = recv.next {
                held.push((
                    RECV_NEXT_RANK,
                    Finished {
                        token: next,
                        completion: Completion::Recv(Err(canceled()), false),
                    },
                ));
            }
            match recv.op {
                Some(op) => ops.push(op),
                // 아직 걸지 않은 받기는 그 자리에서 취소로 끝낸다.
                None => held.push((
                    RECV_RANK,
                    Finished {
                        token: recv.token,
                        completion: Completion::Recv(Err(canceled()), false),
                    },
                )),
            }
        }
        self.flows.leave(entry.group);
        ops.extend(entry.send);
        ops.extend(entry.connect);
        ops.append(&mut entry.shutdowns);
        // 걸린 요청의 마지막 완료, 취소 요청, 닫기 요청.
        let left = ops.len() + 2;
        let closing = self.closings.insert(Closing {
            token,
            left,
            held,
            result: Ok(()),
        });
        for op in ops {
            self.ops
                .get_mut(op)
                .expect("a pending request has its entry")
                .set_closing(closing);
        }
        let fd = entry.stream.into_raw_fd();
        // 취소가 끝난 뒤에 닫도록 잇는다(`IO_HARDLINK`: 취소할 것이 없어 실패해도 닫기는 한다). fd로 찾는 취소가
        // 닫기보다 먼저 돌아야 그 소켓의 요청을 찾는다. 둘은 같은 제출에 들어야 하므로 한꺼번에 넣는다.
        let cancel_key = self.ops.insert(Op::CancelAll { closing });
        let close_key = self.ops.insert(Op::Close { closing });
        let cancel = opcode::AsyncCancel2::new(CancelBuilder::fd(Fd(fd)).all())
            .build()
            .flags(squeue::Flags::IO_HARDLINK)
            .user_data(cancel_key.as_usize() as u64);
        let close = opcode::Close::new(Fd(fd))
            .build()
            .user_data(close_key.as_usize() as u64);
        self.ring.push_linked(&[cancel, close]);
        // 취소와 닫기가 같은 제출 큐 묶음에 들었는지(시험 빌드). 갈라졌으면 닫기만 남는다.
        #[cfg(test)]
        if self.ring.sq_len() < 2 {
            super::run::LINK_SPLITS.with(|count| count.set(count.get() + 1));
        }
        true
    }

    /// 이 스레드의 링(시험 빌드).
    #[cfg(test)]
    pub(crate) fn ring(&mut self) -> &mut Ring {
        &mut self.ring
    }

    pub(crate) fn peer_addr(&self, sock: Sock) -> io::Result<SocketAddr> {
        let entry = self.table.get(sock.key()).ok_or_else(not_found)?;
        entry.stream.peer_addr()
    }

    pub(crate) fn local_addr(&self, sock: Sock) -> io::Result<SocketAddr> {
        let entry = self.table.get(sock.key()).ok_or_else(not_found)?;
        entry.stream.local_addr()
    }
}
