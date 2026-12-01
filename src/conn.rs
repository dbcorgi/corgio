// 연결 하나의 수명과 바이트 전달. 프로토콜은 해석하지 않는다.
// 0쪽은 클라이언트, 1쪽은 백엔드다. s쪽은 socks[s]에서 읽어 socks[1 - s]에 쓰는 방향 하나를 맡는다.
use mio::event::Event;
use mio::net::TcpStream;
use mio::{Interest, Registry, Token};
use std::io::{self, ErrorKind, Read, Write};
use std::net::Shutdown;
use std::sync::atomic::{AtomicU8, Ordering::SeqCst};
use std::sync::Mutex;

// 방향마다 하나인 버퍼의 크기이자, 한 차례에 읽는 양의 상한.
const BUF: usize = 65536;

// 쪽의 상태. mio는 준비 소식을 상태가 바뀔 때 한 번만 알려 주므로(에지 트리거), 소식을 받은 쪽은
// WouldBlock이 날 때까지 일해야 다음 소식이 온다. 기다리는 상태로 가는 길은 그래서 WouldBlock뿐이다.
// 읽기가 WouldBlock으로 끝났다. socks[s]를 읽을 수 있다는 소식을 기다린다.
const WAIT_READ: u8 = 0;
// 쓰기가 WouldBlock으로 끝나 버퍼에 못 쓴 바이트가 남았다. socks[1 - s]에 쓸 수 있다는 소식을 기다린다.
const WAIT_WRITE: u8 = 1;
// 그룹 큐에 꼭 한 번 들어 있다.
const QUEUED: u8 = 2;
// 큐에서 꺼낸 스레드 하나가 처리하고 있다.
const RUNNING: u8 = 3;
// 처리하는 중에 소식이 또 왔다. 처리하던 스레드가 한 번 더 돈다.
const PENDING: u8 = 4;
// 이 방향은 끝났다.
const DONE: u8 = 5;

// 읽어 놓고 아직 다 쓰지 못한 바이트는 buf[start..end]다.
struct Pipe {
    buf: Vec<u8>,
    start: usize,
    end: usize,
}

impl Pipe {
    // 못 쓴 바이트를 dst에 쓴다. 다 썼으면 true, 더 쓸 수 없으면(WouldBlock) false.
    fn flush(&mut self, mut dst: &TcpStream) -> io::Result<bool> {
        while self.start < self.end {
            match dst.write(&self.buf[self.start..self.end]) {
                Ok(0) => return Err(ErrorKind::WriteZero.into()),
                Ok(n) => self.start += n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(false),
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(true)
    }

    // 비어 있는 버퍼에 src에서 max바이트까지 한 번 읽는다.
    fn fill(&mut self, mut src: &TcpStream, max: usize) -> io::Result<usize> {
        let n = src.read(&mut self.buf[..max])?;
        (self.start, self.end) = (0, n);
        Ok(n)
    }
}

struct Side {
    state: AtomicU8,
    // RUNNING으로 만든 스레드만 잠그므로 다투는 일이 없다.
    pipe: Mutex<Pipe>,
}

impl Side {
    fn new() -> Side {
        Side {
            state: AtomicU8::new(WAIT_READ),
            pipe: Mutex::new(Pipe { buf: vec![0; BUF], start: 0, end: 0 }),
        }
    }

    // 기다리던 소식(wait)이 왔다. 그 소식을 기다리는 중이었으면 QUEUED로 바꾸고 true를 돌려주며,
    // 부른 쪽이 큐에 넣는다. 처리 중이면 PENDING 표시만 남긴다. 그 밖에는 아무것도 하지 않는다:
    // QUEUED와 PENDING은 어차피 이 뒤에 한 번 더 돌고, 다른 소식을 기다리는 쪽에는 이 소식이 필요 없다.
    fn kick(&self, wait: u8) -> bool {
        let mut cur = self.state.load(SeqCst);
        loop {
            let next = match cur {
                v if v == wait => QUEUED,
                RUNNING => PENDING,
                _ => return false,
            };
            // 읽은 뒤에 상태가 바뀌었으면 바뀐 상태로 다시 정한다.
            match self.state.compare_exchange(cur, next, SeqCst, SeqCst) {
                Ok(_) => return cur == wait,
                Err(v) => cur = v,
            }
        }
    }
}

// 한 차례가 어떻게 끝났는지.
enum Turn {
    // WouldBlock. 담긴 값(WAIT_READ 또는 WAIT_WRITE)의 소식을 기다려야 한다.
    Wait(u8),
    // 한 차례의 상한만큼 읽었다. 소켓에 데이터가 남아 있을 수 있고 새 소식은 오지 않는다.
    Yield,
    // 읽는 쪽이 보내기를 끝냈고, 반대쪽 소켓에 그 사실을 전했다.
    Eof,
}

// 한 차례를 마친 쪽을 부른 쪽이 어떻게 해야 하는지.
pub enum After {
    // 할 일이 없다. 다음 소식이 오면 큐에 다시 들어간다.
    Idle,
    // 큐 뒤에 다시 넣는다.
    Requeue,
    // 연결을 표에서 뺀다.
    Close,
}

// 표의 참조 하나와, 큐에 들어 있거나 처리 중인 쪽마다 참조 하나가 연결을 붙든다.
pub struct Conn {
    registry: &'static Registry,
    key: usize,
    socks: [TcpStream; 2],
    sides: [Side; 2],
}

impl Conn {
    // 두 소켓을 registry에 등록해 연결로 묶는다. 토큰은 표의 열쇠 key에 쪽 번호를 더한 값이다.
    // 읽기와 쓰기 소식을 처음부터 함께 받고, 등록은 닫을 때까지 바꾸지 않는다.
    pub fn new(registry: &'static Registry, key: usize, socks: [TcpStream; 2]) -> io::Result<Conn> {
        let mut conn = Conn { registry, key, socks, sides: [Side::new(), Side::new()] };
        for (s, sock) in conn.socks.iter_mut().enumerate() {
            registry.register(sock, Token(key | s), Interest::READABLE | Interest::WRITABLE)?;
        }
        Ok(conn)
    }

    pub fn key(&self) -> usize {
        self.key
    }

    // sock쪽 소켓에 온 이벤트를 두 쪽에 전한다. 읽을 수 있다는 소식은 그 소켓에서 읽는 sock쪽에,
    // 쓸 수 있다는 소식은 그 소켓에 쓰는 반대쪽에 간다. 닫힘과 오류는 OS에 따라 어느 표시로 올지
    // 정해져 있지 않아 양쪽 소식으로 다 친다. 돌려주는 값은 쪽별로 큐에 넣어야 하는지다.
    pub fn notify(&self, sock: usize, ev: &Event) -> [bool; 2] {
        let readable = ev.is_readable() || ev.is_read_closed() || ev.is_error();
        let writable = ev.is_writable() || ev.is_write_closed() || ev.is_error();
        let mut queued = [false; 2];
        queued[sock] = readable && self.sides[sock].kick(WAIT_READ);
        queued[1 - sock] = writable && self.sides[1 - sock].kick(WAIT_WRITE);
        queued
    }

    // 큐에서 꺼낸 s쪽을 처리한다. QUEUED인 쪽은 큐에 한 번만 들어 있으므로 꺼낸 스레드만 여기에 온다.
    pub fn run(&self, s: usize) -> After {
        let state = &self.sides[s].state;
        state.store(RUNNING, SeqCst);
        loop {
            let wait = match self.pump(s) {
                Ok(Turn::Wait(wait)) => wait,
                Ok(Turn::Yield) => {
                    state.store(QUEUED, SeqCst);
                    return After::Requeue;
                }
                Ok(Turn::Eof) => {
                    state.store(DONE, SeqCst);
                    return self.after_eof(1 - s);
                }
                Err(_) => {
                    state.store(DONE, SeqCst);
                    self.abort();
                    return After::Close;
                }
            };
            if state.compare_exchange(RUNNING, wait, SeqCst, SeqCst).is_ok() {
                return After::Idle;
            }
            // PENDING이었다. WouldBlock을 본 뒤에 온 소식일 수 있으므로 기다리러 가지 않고 한 번 더 돈다.
            state.store(RUNNING, SeqCst);
        }
    }

    // s쪽의 한 차례. 못 쓴 바이트를 먼저 내보내고, 버퍼가 비었을 때만 읽는다. 그래서 쓰기가 막힌
    // 동안에는 그 방향의 읽기도 멈추고, 읽는 쪽이 끝났을 때(0바이트)에는 밀린 바이트가 없다.
    fn pump(&self, s: usize) -> io::Result<Turn> {
        let (src, dst) = (&self.socks[s], &self.socks[1 - s]);
        let mut pipe = self.sides[s].pipe.lock().unwrap();
        let mut budget = BUF;
        loop {
            if !pipe.flush(dst)? {
                return Ok(Turn::Wait(WAIT_WRITE));
            }
            if budget == 0 {
                return Ok(Turn::Yield);
            }
            match pipe.fill(src, budget) {
                Ok(0) => {
                    // 받은 FIN을 반대쪽에 전한다. 반대 방향은 그대로 둔다.
                    dst.shutdown(Shutdown::Write)?;
                    return Ok(Turn::Eof);
                }
                Ok(n) => budget -= n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(Turn::Wait(WAIT_READ)),
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
    }

    // 한 방향이 끝났다. 반대 방향(other쪽)도 끝났으면 연결을 닫는다. 양쪽이 동시에 끝나도
    // 저마다 자기 상태를 DONE으로 쓴 뒤에 상대 상태를 읽으므로 적어도 한쪽은 닫기로 한다.
    fn after_eof(&self, other: usize) -> After {
        if self.sides[other].state.load(SeqCst) == DONE {
            After::Close
        } else {
            After::Idle
        }
    }

    // 오류가 난 연결의 두 소켓을 양방향 모두 끊는다. 반대쪽을 처리 중인 스레드가 있어도
    // 이 뒤의 쓰기는 실패하므로 그 차례에서 끝난다.
    fn abort(&self) {
        for sock in &self.socks {
            let _ = sock.shutdown(Shutdown::Both);
        }
    }
}

impl Drop for Conn {
    // 마지막 참조가 사라질 때, 곧 어떤 스레드도 소켓을 더 만질 수 없을 때 한 번 불린다.
    // mio는 소스를 버리기 전에 등록을 풀라고 요구한다. 여기서 풀고 나면 필드가 버려지면서 소켓이 닫힌다.
    fn drop(&mut self) {
        for sock in &mut self.socks {
            let _ = self.registry.deregister(sock);
        }
    }
}
