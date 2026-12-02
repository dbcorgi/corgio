//! Redis 바이트 전달 프록시. 프로토콜은 해석하지 않고, 클라이언트와 대상 서버 사이에서 바이트만
//! 양쪽으로 옮긴다. `corgio`(`tls` 모듈 포함)의 공개 API만으로 만들었다.
//!
//! ```sh
//! redis_relay -pair LISTEN=TARGET[@SHARE] [-pair ...] -threads N [-connect-timeout-ms MS] [-idle-timeout-s S] [-stats]
//!             [-tls-cert FILE -tls-key FILE] [-backend-tls -backend-ca FILE [-backend-name NAME]]
//! ```
//!
//! 연결 하나는 소켓 둘(클라이언트 쪽, 대상 쪽)과 방향 둘로 이뤄진다. `s`쪽 방향은 `socks[s]`에서 읽어
//! `socks[1 - s]`에 쓴다. 두 소켓은 읽기와 쓰기 이벤트를 처음부터 함께 받도록 한 번만 등록한다. 그래서
//! 등록을 바꾸는 시스템 콜 없이 쓰기가 막힌 방향이 다시 풀리는 때를 안다.
//!
//! 소켓마다 읽기와 쓰기가 막혀 있는지를 적어 둔다. `WouldBlock`을 받은 쪽은 그 방향의 준비 이벤트가 올
//! 때까지 다시 해 보지 않는다(`Handler::ready`의 문서). Linux와 macOS에서는 이벤트가 상태가 바뀔 때만
//! 오므로 이렇게 하면 헛된 시스템 콜이 없다. Windows에서는 꼭 이렇게 해야 한다. Windows에서는 소켓의 어느
//! 연산이든 `WouldBlock`을 돌려주면 그 소켓에 등록된 방향이 모두 다시 켜져서, 한가한 소켓의 쓰기 이벤트에
//! 읽어 보는 프록시는 그 `WouldBlock`이 부른 쓰기 이벤트를 끝없이 받는다.
//!
//! `-pair` 하나(대상 하나)가 스레드마다 그룹 하나다. 연결의 두 소켓은 그 연결이 들어온 `-pair`의 그룹에
//! 등록한다. 그래서 한 스레드가 여러 대상의 연결을 맡아도, 연결이 많거나 큰 답을 옮기는 대상이 스레드를
//! 차지하지 못하고 스레드의 시간이 `@SHARE`로 준 몫(1~`MAX_SHARE`, 주지 않으면 `DEFAULT_SHARE`)에 비례해
//! 나뉜다.
//! `-stats`를 켜면 핸들러가 준비 이벤트와 차례마다 걸린 시간을 직접 재서 `-pair`별로 모으고, 1초마다 모든
//! 스레드의 합을 찍는다. 런타임이 몫을 나눌 때 셈한 값을 읽어 오는 것이 아니다.
//!
//! 그룹을 만든 스레드에서는 한 소켓의 차례와 준비 이벤트가 잇달아 올 수 있다(`Handler::ready`의 문서).
//! 그때 이벤트 쪽에서 차례 예산만큼을 또 옮기면 그 연결이 한 번에 예산의 두 배를 쓰므로, 바로 앞의 호출이
//! 같은 소켓의 차례였던 이벤트에서는 옮기지 않고 차례를 요청해 다음 차례로 미룬다.
//!
//! TLS는 쪽마다 따로 켠다. `-tls-cert`와 `-tls-key`를 주면 클라이언트의 TLS를 여기서 받고,
//! `-backend-tls`를 주면 대상에 TLS로 붙는다. 켜지 않은 쪽은 평문 그대로다. TLS인 쪽의 소켓은
//! `TlsStream`에 싸여 있고, 방향을 돌리는 코드는 평문 소켓과 똑같이 읽고 쓴다. 다른 점은 셋이다.
//! 핸드셰이크가 끝난 뒤에야 방향을 돌리고, 쓰기 이벤트가 오면 쓸 평문이 없어도 세션에 남은 암호문을
//! 내보내며, 양쪽 방향이 끝났거나 오류로 끝나도 세션에 남은 암호문이 다 나간 뒤에 닫는다.
//!
//! 연결마다 타이머를 하나만 쓴다. 다 맺어질 때까지(대상과의 TCP 연결, 켜져 있다면 양쪽의 TLS
//! 핸드셰이크)는 연결 제한 시간(`-connect-timeout-ms`, 기본 5000)이고, 맺어진 뒤에는 유휴 제한 시간
//! (`-idle-timeout-s`, 기본 0 = 끔)이다. 타이머에는 연결 표의 열쇠를 실어 두어, 울렸을 때 어느 연결의
//! 것인지 바로 안다.
//!
//! 유휴 제한 시간은 바이트를 옮길 때마다 타이머를 건드리지 않는다. 어느 방향으로든 읽거나 쓴 바이트가
//! 있으면 마지막 활동 시각만 적어 둔다. 타이머가 울렸을 때 그 시각에서 제한 시간이 아직 지나지 않았으면
//! 남은 만큼 다시 걸고, 지났으면 닫는다. 그래서 전달하는 명령마다 드는 타이머 연산은 없다.

use corgio::mio::net::TcpStream;
use corgio::mio::Interest;
use corgio::tls::rustls::pki_types::pem::PemObject;
use corgio::tls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use corgio::tls::rustls::{ClientConfig, RootCertStore, ServerConfig};
use corgio::tls::TlsStream;
use corgio::{
    Balance, Builder, Context, Group, Handler, Id, Numa, Placement, Ready, TimerId, DEFAULT_SHARE,
    MAX_SHARE,
};
use std::io::{self, ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

// 방향마다 하나인 버퍼의 크기. 라이브러리의 기본 차례 예산과 같다.
const BUF: usize = 64 * 1024;

const CLIENT: usize = 0;
const BACKEND: usize = 1;

// 스레드별 집계. 다른 스레드의 것과 캐시 줄을 나눠 쓰지 않도록 128바이트 경계에 맞춘다.
#[repr(align(128))]
struct Counters {
    // 지금 열려 있는 연결 수.
    conns: AtomicUsize,
    // 읽어서 반대쪽으로 넘긴 횟수. 통계 스레드가 읽고 0으로 되돌린다.
    forwards: AtomicU64,
    // `-pair`별로, 이 스레드가 그 그룹의 연결을 돌리는 데 쓴 시간(나노초). `-stats`를 켰을 때만 잰다.
    // 통계 스레드가 읽고 0으로 되돌린다.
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

// 연결의 한쪽 소켓. 평문이거나 TLS다. 방향을 돌리는 코드는 둘을 가리지 않고 읽고 쓴다. TLS 스트림은
// 세션을 품고 있어 평문 소켓보다 훨씬 크므로(1 KiB 남짓) 따로 두어, 평문 연결이 그 자리를 차지하지 않게
// 한다.
enum Sock {
    Plain(TcpStream),
    Tls(Box<TlsStream>),
}

impl Sock {
    // 등록하거나 등록을 해제할 때, 연결이 맺어졌는지 물을 때 쓰는 소켓.
    fn socket_mut(&mut self) -> &mut TcpStream {
        match self {
            Sock::Plain(stream) => stream,
            Sock::Tls(tls) => tls.socket_mut(),
        }
    }

    // TLS 핸드셰이크를 막히지 않는 데까지 진행한다. 끝났으면 true다. 평문 소켓은 언제나 끝나 있다.
    fn handshake(&mut self) -> io::Result<bool> {
        match self {
            Sock::Plain(_) => Ok(true),
            Sock::Tls(tls) => tls.handshake(),
        }
    }

    // 이 소켓에 온 준비 이벤트를 TLS 스트림에 알린다(`TlsStream`의 0번 규칙). 스트림은 이벤트가 알려 준
    // 방향의 막힘을 푼다. 평문 소켓은 막힌 방향을 핸들러의 표시(`readable`, `writable`)로만 다룬다.
    fn ready(&mut self, ready: Ready) {
        if let Sock::Tls(tls) = self {
            tls.ready(ready);
        }
    }

    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Sock::Plain(stream) => stream.read(buf),
            Sock::Tls(tls) => tls.read(buf),
        }
    }

    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Sock::Plain(stream) => stream.write(buf),
            Sock::Tls(tls) => tls.write(buf),
        }
    }

    // TLS 세션에 남은 암호문을 소켓으로 내보낸다. 다 나갔으면 true, 소켓이 더 받지 않으면 false다.
    // 평문 소켓에는 남는 것이 없다.
    fn flush(&mut self) -> io::Result<bool> {
        let Sock::Tls(tls) = self else {
            return Ok(true);
        };
        match tls.flush() {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == ErrorKind::WouldBlock => Ok(false),
            Err(e) => Err(e),
        }
    }

    // TLS 핸드셰이크가 아직 끝나지 않았는가. 평문 소켓은 언제나 끝나 있다.
    fn handshaking(&self) -> bool {
        match self {
            Sock::Plain(_) => false,
            Sock::Tls(tls) => tls.connection().is_handshaking(),
        }
    }

    // 소켓이 받지 않아 TLS 세션에 남은 암호문이 있는가. 있다면 이 소켓의 쓰기는 막혀 있다. 평문 소켓에는
    // 남는 것이 없다.
    fn stuck(&self) -> bool {
        match self {
            Sock::Plain(_) => false,
            Sock::Tls(tls) => tls.interest().is_writable(),
        }
    }

    // 보내기를 끝낸다. 평문 소켓은 FIN을 보낸다. TLS는 close_notify를 세션에 넣고, 남은 암호문과 함께
    // 다 나간 뒤에 FIN을 보낸다. 소켓이 받지 않아 남았으면 쓰기 이벤트에 부르는 flush가 마저 한다.
    fn close_write(&mut self) -> io::Result<()> {
        match self {
            Sock::Plain(stream) => stream.shutdown(Shutdown::Write),
            Sock::Tls(tls) => match tls.close_write() {
                Err(e) if e.kind() != ErrorKind::WouldBlock => Err(e),
                _ => Ok(()),
            },
        }
    }
}

// 한 방향의 버퍼. 읽어 놓고 아직 다 쓰지 못한 바이트는 buf[start..end]다.
struct Pipe {
    buf: Box<[u8]>,
    start: usize,
    end: usize,
}

impl Pipe {
    fn new() -> Pipe {
        Pipe {
            buf: vec![0; BUF].into_boxed_slice(),
            start: 0,
            end: 0,
        }
    }

    // 못 쓴 바이트를 dst에 쓴다. 다 썼으면 true, 더 쓸 수 없으면(WouldBlock) false.
    fn flush(&mut self, dst: &mut Sock) -> io::Result<bool> {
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
    fn fill(&mut self, src: &mut Sock, max: usize) -> io::Result<usize> {
        let n = src.read(&mut self.buf[..max])?;
        (self.start, self.end) = (0, n);
        Ok(n)
    }
}

// 한 차례가 어떻게 끝났는지.
enum Turn {
    // WouldBlock. 읽거나 쓸 수 있다는 다음 이벤트를 기다린다.
    Wait,
    // 차례 예산만큼 읽었다. 소켓에 데이터가 남아 있을 수 있고 새 이벤트는 오지 않으므로 차례를 요청해야 한다.
    Yield,
    // 읽는 쪽이 보내기를 끝냈고, 그 사실을 반대쪽 소켓에 전했다.
    Eof,
}

struct Conn {
    // 이 연결이 들어온 리슨 소켓(`-pair`)의 번호.
    pair: usize,
    socks: [Sock; 2],
    ids: [Id; 2],
    pipes: [Pipe; 2],
    // 방향별로 끝났는지.
    done: [bool; 2],
    // 소켓별로 읽기와 쓰기를 해 볼 만한가. `WouldBlock`을 받은 쪽은 내려 두고, 그 방향의 준비 이벤트가
    // 오면 올린다. 내려 둔 쪽은 다시 해 보지 않는다.
    readable: [bool; 2],
    writable: [bool; 2],
    // 대상 주소. 연결이 맺어지지 못했을 때 알리는 데 쓴다.
    target: SocketAddr,
    // 대상과 TCP 연결이 맺어졌는지.
    connected: bool,
    // 다 맺어졌는지: 대상과 연결됐고, 켜져 있다면 양쪽의 TLS 핸드셰이크도 끝났다. 그 전에는 어느
    // 방향도 돌리지 않는다.
    established: bool,
    // 지금 도는 핸들러 호출에서 어느 방향으로든 바이트를 읽거나 썼는지. 호출이 끝날 때 보고 내린다.
    moved: bool,
    // 마지막으로 바이트가 오간 시각. 유휴 제한 시간은 여기서부터 잰다.
    last_activity: Instant,
    // 이 연결의 타이머. 다 맺어질 때까지는 연결 제한 시간이고, 그 뒤에는 유휴 제한 시간이다.
    timer: Option<TimerId>,
}

impl Conn {
    // 맺는 일을 막히지 않는 데까지 진행한다: 대상과의 TCP 연결과 양쪽의 TLS 핸드셰이크. 다 맺어졌으면
    // true다. `backend_writable`은 대상 소켓의 쓰기 이벤트를 받고 부르는 것인지다. 오류에는 어느 단계의
    // 것인지를 붙인다. 붙인 말은 대상 주소 앞에 찍는다.
    fn establish(&mut self, backend_writable: bool) -> Result<bool, (&'static str, io::Error)> {
        // 클라이언트 쪽 핸드셰이크는 대상과 맺어지기를 기다리지 않고 진행한다.
        let client = self
            .handshake(CLIENT)
            .map_err(|e| ("client TLS handshake, target", e))?;
        if !self.connected {
            // 대상과 맺어졌다는 사실은 대상 소켓의 쓰기 이벤트만 알려 준다. 다른 때에는 묻지 않는다.
            if !backend_writable {
                return Ok(false);
            }
            match connected(self.socks[BACKEND].socket_mut()) {
                Ok(true) => self.connected = true,
                Ok(false) => return Ok(false),
                Err(e) => return Err(("connect", e)),
            }
        }
        // 대상 쪽 핸드셰이크는 TCP 연결이 맺어진 뒤에 시작한다. 맺어지지 않은 소켓에는 쓸 수 없다.
        let backend = self
            .handshake(BACKEND)
            .map_err(|e| ("backend TLS handshake", e))?;
        Ok(client && backend)
    }

    // s쪽 소켓의 TLS 핸드셰이크를 막히지 않는 데까지 진행한다. 끝났으면 true다. 기다리던 이벤트가 아직 오지
    // 않았으면 스트림을 부르지 않는다: 보낼 것을 소켓이 받지 않았으면 쓰기 이벤트를, 아니면 읽기 이벤트를
    // 기다린다.
    fn handshake(&mut self, s: usize) -> io::Result<bool> {
        let sock = &mut self.socks[s];
        if sock.stuck() {
            if !self.writable[s] {
                return Ok(!sock.handshaking());
            }
        } else if !sock.handshaking() {
            return Ok(true);
        } else if !self.readable[s] {
            return Ok(false);
        }
        let done = sock.handshake()?;
        if sock.stuck() {
            self.writable[s] = false;
        } else if !done {
            self.readable[s] = false;
        }
        Ok(done)
    }

    // s쪽 방향의 한 차례. 못 쓴 바이트를 먼저 내보내고, 버퍼가 비었을 때만 읽는다. 그래서 쓰기가 막힌
    // 동안에는 그 방향의 읽기도 멈추고, 읽는 쪽이 끝났을 때(0바이트)에는 밀린 바이트가 없다.
    fn forward(&mut self, s: usize, mut budget: usize, counters: &Counters) -> io::Result<Turn> {
        let (client, backend) = self.socks.split_at_mut(BACKEND);
        let (src, dst) = match s {
            CLIENT => (&mut client[0], &mut backend[0]),
            _ => (&mut backend[0], &mut client[0]),
        };
        let pipe = &mut self.pipes[s];
        loop {
            // 쓴 바이트가 있으면 그것도 활동이다. 읽지는 못하고 밀린 것만 내보내는 차례도 있다.
            let unsent = pipe.end - pipe.start;
            if unsent > 0 {
                // 받지 않던 소켓에는 쓰기 이벤트가 올 때까지 다시 쓰지 않는다.
                if !self.writable[1 - s] {
                    return Ok(Turn::Wait);
                }
                let flushed = pipe.flush(dst)?;
                self.moved |= pipe.end - pipe.start < unsent;
                if !flushed {
                    self.writable[1 - s] = false;
                    return Ok(Turn::Wait);
                }
            }
            if budget == 0 {
                return Ok(Turn::Yield);
            }
            // 읽을 것이 없던 소켓은 읽기 이벤트가 올 때까지 다시 읽지 않는다.
            if !self.readable[s] {
                return Ok(Turn::Wait);
            }
            match pipe.fill(src, budget.min(BUF)) {
                Ok(0) => {
                    // 읽는 쪽이 보내기를 끝냈다(FIN, TLS라면 close_notify). 반대쪽에 전한다. 반대
                    // 방향은 그대로 둔다.
                    dst.close_write()?;
                    return Ok(Turn::Eof);
                }
                Ok(n) => {
                    budget -= n;
                    self.moved = true;
                    counters.forwards.fetch_add(1, Relaxed);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    self.readable[s] = false;
                    return Ok(Turn::Wait);
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
    }
}

// 논블로킹 connect가 끝났는지 본다(mio::net::TcpStream::connect 문서의 4·5단계). 맺어졌으면 true,
// 아직이면 false다. 아직 맺어지지 않은 소켓의 상대 주소를 물으면 OS에 따라 NotConnected나
// EINPROGRESS가 온다. EINPROGRESS에 해당하는 ErrorKind::InProgress는 아직 안정 버전에 없어
// OS 오류 번호로 견준다.
fn connected(stream: &TcpStream) -> io::Result<bool> {
    if let Some(e) = stream.take_error()? {
        return Err(e);
    }
    match stream.peer_addr() {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotConnected => Ok(false),
        #[cfg(unix)]
        Err(e) if e.raw_os_error() == Some(libc::EINPROGRESS) => Ok(false),
        Err(e) => Err(e),
    }
}

// 리슨 소켓 하나의 대상.
struct Target {
    addr: SocketAddr,
    // 이 대상의 그룹이 스레드마다 갖는 몫.
    share: u32,
    // 대상에 TLS로 붙을 때 쓰는 설정과, 대상의 인증서에서 확인할 이름. 없으면 평문으로 붙는다.
    tls: Option<(Arc<ClientConfig>, ServerName<'static>)>,
}

// 스레드 하나의 프록시. 연결은 받은 스레드에서 끝까지 처리된다.
struct Relay {
    // 리슨 소켓 번호별 대상.
    targets: Arc<[Target]>,
    // 리슨 소켓 번호별로, 그 대상의 연결을 넣는 이 스레드의 그룹.
    groups: Vec<Group>,
    // 클라이언트의 TLS를 받을 때 쓰는 설정. 없으면 클라이언트 쪽은 평문이다.
    client_tls: Option<Arc<ServerConfig>>,
    // 스레드별 집계. 이 스레드는 자기 번호의 것만 쓴다.
    counters: Arc<[Counters]>,
    // 연결 표. 열쇠는 그 연결의 클라이언트 소켓 번호의 자리(Id::slot)다.
    conns: Vec<Option<Conn>>,
    // 소켓 번호의 자리로 찾는 (연결 열쇠, 쪽).
    routes: Vec<(usize, usize)>,
    // 연결이 다 맺어지기를 기다리는 시간의 상한.
    connect_timeout: Duration,
    // 어느 방향으로도 바이트가 오가지 않으면 연결을 닫기까지의 시간. 없으면 닫지 않는다.
    idle_timeout: Option<Duration>,
    // 그룹별로 쓴 시간을 재는가(`-stats`).
    stats: bool,
    // 바로 앞의 핸들러 호출이 차례였으면 그 소켓의 번호. 이어서 온 같은 소켓의 이벤트에서는 바이트를
    // 옮기지 않고 다음 차례로 미룬다. 사이에 스레드가 다른 일을 했더라도(다음 주기의 이벤트) 미루는 것은
    // 차례를 한 번 더 거칠 뿐이라 해가 없다.
    turned: Option<Id>,
}

// v[at]에 값을 둔다. 모자라면 늘린다.
fn put<T: Default>(v: &mut Vec<T>, at: usize, value: T) {
    if v.len() <= at {
        v.resize_with(at + 1, T::default);
    }
    v[at] = value;
}

impl Relay {
    // 받은 클라이언트의 대상에 연결을 걸고, 두 소켓을 그 대상의 그룹에 등록해 연결로 묶는다. connect는
    // 논블로킹이라 여기서 기다리지 않는다. 맺어졌다는 사실은 대상 소켓의 쓰기 이벤트로 안다. TLS를 켠
    // 쪽은 소켓을 TlsStream에 싼다. 싸는 일은 소켓을 읽거나 쓰지 않는다.
    fn open(
        &mut self,
        cx: &mut Context<'_, ()>,
        listener: usize,
        client: TcpStream,
    ) -> io::Result<()> {
        let target = &self.targets[listener];
        let backend = TcpStream::connect(target.addr)?;
        backend.set_nodelay(true)?;
        // 앞서 읽어 둔 바이트가 없으므로 prefix는 비어 있다. 만들지 못하면 오류가 소켓을 돌려주지만,
        // 아직 등록하지 않은 소켓이라 오류와 함께 버린다.
        let mut client = match &self.client_tls {
            Some(config) => {
                let config = Arc::clone(config);
                Sock::Tls(Box::new(TlsStream::server(client, config, &[])?))
            }
            None => Sock::Plain(client),
        };
        let mut backend = match &target.tls {
            Some((config, name)) => {
                let (config, name) = (Arc::clone(config), name.clone());
                Sock::Tls(Box::new(TlsStream::client(backend, config, name, &[])?))
            }
            None => Sock::Plain(backend),
        };
        let group = self.groups[listener];
        let both = Interest::READABLE | Interest::WRITABLE;
        let backend_id = cx.register_in(group, backend.socket_mut(), both)?;
        let client_id = match cx.register_in(group, client.socket_mut(), both) {
            Ok(id) => id,
            Err(e) => {
                let _ = cx.deregister(backend_id, backend.socket_mut());
                return Err(e);
            }
        };
        let key = client_id.slot();
        put(&mut self.routes, client_id.slot(), (key, CLIENT));
        put(&mut self.routes, backend_id.slot(), (key, BACKEND));
        let conn = Conn {
            pair: listener,
            socks: [client, backend],
            ids: [client_id, backend_id],
            pipes: [Pipe::new(), Pipe::new()],
            done: [false; 2],
            // 아직 막힌 적이 없다.
            readable: [true; 2],
            writable: [true; 2],
            target: target.addr,
            connected: false,
            established: false,
            moved: false,
            last_activity: Instant::now(),
            // 다 맺어질 때까지는 연결 제한 시간으로 쓴다. 타이머에는 이 연결의 열쇠를 싣는다.
            timer: Some(cx.set_timer_after(self.connect_timeout, key)),
        };
        put(&mut self.conns, key, Some(conn));
        self.counters[cx.thread()].conns.fetch_add(1, Relaxed);
        // TLS 스트림을 만든 뒤에는 이벤트를 기다리지 않고 핸드셰이크를 한 번 해 본다. 대상 쪽은 연결이
        // 맺어진 뒤에야 시작할 수 있으므로 여기서는 클라이언트 쪽만 나아간다.
        self.establish(cx, key, false);
        Ok(())
    }

    // 맺는 중인 연결을 한 걸음 진행한다. `backend_writable`은 대상 소켓의 쓰기 이벤트를 받고 부르는
    // 것인지다. 다 맺어졌으면 타이머를 바꾸고 두 방향을 돌리기 시작한다.
    fn establish(&mut self, cx: &mut Context<'_, ()>, key: usize, backend_writable: bool) {
        let Some(conn) = self.conns[key].as_mut() else {
            return;
        };
        match conn.establish(backend_writable) {
            Ok(true) => conn.established = true,
            Ok(false) => return,
            Err((stage, e)) => {
                eprintln!("{stage} {}: {e}", conn.target);
                return self.close(cx, key);
            }
        }
        // 연결 제한 시간은 끝났다. 유휴 제한 시간을 쓰면 같은 타이머를 그 기한으로 옮겨 쓰고,
        // 쓰지 않으면 취소한다. 타이머를 옮기는 것은 연결마다 이때 한 번뿐이다.
        if let Some(timer) = conn.timer {
            match self.idle_timeout {
                Some(idle) => {
                    conn.last_activity = Instant::now();
                    cx.reset_timer(timer, conn.last_activity + idle);
                }
                None => {
                    cx.cancel_timer(timer);
                    conn.timer = None;
                }
            }
        }
        // 두 방향을 모두 한 번씩 돌린다. 기다리는 동안 온 이벤트는 흘려보냈고, TLS 핸드셰이크의
        // 마지막 메시지와 함께 온 평문은 이미 세션에 들어 있어 이벤트가 다시 오지 않는다.
        self.pump(cx, key, CLIENT);
        self.pump(cx, key, BACKEND);
        self.touch(key);
    }

    // s쪽 방향을 한 차례 돌리고 그 결과에 따라 기다리거나, 차례를 요청하거나, 닫는다.
    fn pump(&mut self, cx: &mut Context<'_, ()>, key: usize, s: usize) {
        // 같은 이벤트의 앞선 방향이 연결을 닫았을 수 있다.
        let Some(conn) = self.conns[key].as_mut() else {
            return;
        };
        if conn.done[s] {
            return;
        }
        match conn.forward(s, cx.turn_budget(), &self.counters[cx.thread()]) {
            Ok(Turn::Wait) => {}
            Ok(Turn::Yield) => cx.request_turn(conn.ids[s]),
            Ok(Turn::Eof) => {
                conn.done[s] = true;
                self.finish(cx, key);
            }
            Err(_) => self.abort(cx, key),
        }
    }

    // 연결이 오류로 끝났다(한쪽이 끊겼다, TLS가 깨졌다). 어느 방향도 더 돌리지 않는다. 다만 닫기 전에,
    // TLS 세션이 이미 받아 둔 암호문은 소켓으로 마저 내보낸다. 평문 소켓에 써 둔 바이트는 닫은 뒤에도
    // 커널이 마저 보내지만, 세션에 남은 암호문은 스트림을 버리면 사라진다. close_notify는 보내지
    // 않으므로 상대는 데이터가 잘렸을 수 있다는 것(close_notify 없는 TCP 닫힘)을 그대로 본다.
    fn abort(&mut self, cx: &mut Context<'_, ()>, key: usize) {
        let Some(conn) = self.conns[key].as_mut() else {
            return;
        };
        conn.done = [true; 2];
        self.finish(cx, key);
    }

    // 양쪽 방향이 다 끝났으면 닫는다. 다만 TLS 세션에 남은 암호문(마지막 데이터와 close_notify)이 소켓으로
    // 다 나간 뒤에 닫는다. 남아 있으면 그 소켓의 쓰기 이벤트가 왔을 때 다시 본다. 상대가 읽지 않아 끝내
    // 나가지 못하는 연결은 유휴 제한 시간(켜져 있다면)이 닫는다.
    fn finish(&mut self, cx: &mut Context<'_, ()>, key: usize) {
        let Some(conn) = self.conns[key].as_mut() else {
            return;
        };
        if conn.done != [true; 2] {
            return;
        }
        // 두 소켓을 모두 내보내 본다. 오류가 난 소켓에는 더 보낼 수 없으니 남은 것으로 치지 않는다. 받지
        // 않던 소켓에는 쓰기 이벤트가 올 때까지 다시 내보내 보지 않고, 남은 것이 있는지만 본다.
        let mut pending = false;
        for (sock, writable) in conn.socks.iter_mut().zip(&mut conn.writable) {
            if !*writable {
                pending |= sock.stuck();
            } else if let Ok(false) = sock.flush() {
                *writable = false;
                pending = true;
            }
        }
        if !pending {
            self.close(cx, key);
        }
    }

    // 핸들러 호출 하나가 끝날 때 부른다. 그 호출에서 어느 방향으로든 바이트가 오갔으면 마지막 활동
    // 시각을 적는다. 시각은 호출마다 많아야 한 번 재고, 타이머는 건드리지 않는다.
    fn touch(&mut self, key: usize) {
        let Some(conn) = self.conns[key].as_mut() else {
            return;
        };
        if std::mem::take(&mut conn.moved) && self.idle_timeout.is_some() {
            conn.last_activity = Instant::now();
        }
    }

    // 연결 하나의 일(준비 이벤트나 차례)을 한다. `-stats`를 켰으면 걸린 시간을 그 연결의 그룹에 더한다.
    fn timed(
        &mut self,
        cx: &mut Context<'_, ()>,
        key: usize,
        work: impl FnOnce(&mut Relay, &mut Context<'_, ()>),
    ) {
        // 일을 하다가 연결이 닫힐 수 있으므로 어느 그룹의 연결인지 먼저 알아 둔다.
        let Some(conn) = self.conns[key].as_ref() else {
            return;
        };
        let pair = conn.pair;
        let started = self.stats.then(Instant::now);
        work(self, cx);
        if let Some(started) = started {
            let nanos = started.elapsed().as_nanos() as u64;
            self.counters[cx.thread()].group_nanos[pair].fetch_add(nanos, Relaxed);
        }
    }

    // s쪽 방향을 돌린다. `defer`면 지금 돌리지 않고 그 방향의 차례를 요청해 미룬다. 방향 s는 `socks[s]`에서
    // 읽으므로 그 소켓의 번호로 요청한 차례가 그 방향을 돌린다.
    fn drive(&mut self, cx: &mut Context<'_, ()>, key: usize, s: usize, defer: bool) {
        if !defer {
            return self.pump(cx, key, s);
        }
        if let Some(conn) = self.conns[key].as_ref() {
            cx.request_turn(conn.ids[s]);
        }
    }

    // 연결 `key`의 sock쪽 소켓에 이벤트가 왔다. 읽을 수 있다는 이벤트는 그 소켓에서 읽는 sock쪽 방향에,
    // 쓸 수 있다는 이벤트는 그 소켓에 쓰는 반대쪽 방향에 전한다. `defer`면 두 방향을 지금 돌리지 않고
    // 다음 차례로 미룬다. 맺는 일과 TLS 세션에 남은 암호문을 내보내는 일은 미루지 않는다.
    fn on_ready(
        &mut self,
        cx: &mut Context<'_, ()>,
        key: usize,
        sock: usize,
        ready: Ready,
        defer: bool,
    ) {
        let Some(conn) = self.conns[key].as_mut() else {
            return;
        };
        // 이벤트가 알려 준 방향은 다시 해 볼 만하다.
        conn.socks[sock].ready(ready);
        conn.readable[sock] |= ready.is_readable();
        conn.writable[sock] |= ready.is_writable();
        if !conn.established {
            // 맺는 중이다. 이 이벤트로 맺는 일을 한 걸음 진행한다.
            return self.establish(cx, key, sock == BACKEND && ready.is_writable());
        }
        if ready.is_readable() {
            self.drive(cx, key, sock, defer);
        }
        if ready.is_writable() {
            // 앞의 방향이 연결을 닫았을 수 있다.
            let Some(conn) = self.conns[key].as_mut() else {
                return;
            };
            // 이 소켓의 TLS 세션에 남은 암호문을 내보낸다. 이 소켓에 쓰는 방향에 밀린 평문이 없거나
            // 그 방향이 이미 끝났어도, 세션에는 암호문(마지막 데이터, close_notify)이 남아 있을 수 있다.
            match conn.socks[sock].flush() {
                Ok(true) => {}
                Ok(false) => conn.writable[sock] = false,
                Err(_) => return self.abort(cx, key),
            }
            self.drive(cx, key, 1 - sock, defer);
            self.finish(cx, key);
        }
        self.touch(key);
    }

    // 두 소켓의 등록을 해제하고 연결을 버린다. 소켓은 버려지면서 닫힌다.
    fn close(&mut self, cx: &mut Context<'_, ()>, key: usize) {
        let Some(mut conn) = self.conns[key].take() else {
            return;
        };
        for (id, sock) in conn.ids.into_iter().zip(&mut conn.socks) {
            let _ = cx.deregister(id, sock.socket_mut());
        }
        if let Some(timer) = conn.timer {
            cx.cancel_timer(timer);
        }
        self.counters[cx.thread()].conns.fetch_sub(1, Relaxed);
    }
}

impl Handler for Relay {
    type Message = ();

    fn accepted(
        &mut self,
        cx: &mut Context<'_, ()>,
        listener: usize,
        client: TcpStream,
        _peer: SocketAddr,
    ) {
        if let Err(e) = self.open(cx, listener, client) {
            eprintln!("open a connection to {}: {e}", self.targets[listener].addr);
        }
    }

    fn accept_error(&mut self, _cx: &mut Context<'_, ()>, listener: usize, error: io::Error) {
        eprintln!("accept on listener {listener}: {error}");
    }

    fn ready(&mut self, cx: &mut Context<'_, ()>, id: Id, ready: Ready) {
        let (key, sock) = self.routes[id.slot()];
        // 이 소켓의 차례에 곧바로 이어서 온 이벤트인가. 그 차례가 이미 예산만큼 옮겼다.
        let defer = self.turned.take() == Some(id);
        self.timed(cx, key, |relay, cx| {
            relay.on_ready(cx, key, sock, ready, defer)
        });
    }

    // 차례 예산을 다 써서 물러났던 방향, 또는 이벤트에서 미뤄 둔 방향의 다음 차례.
    fn turn(&mut self, cx: &mut Context<'_, ()>, id: Id) {
        let (key, s) = self.routes[id.slot()];
        self.timed(cx, key, |relay, cx| {
            relay.pump(cx, key, s);
            relay.touch(key);
        });
        self.turned = Some(id);
    }

    // 연결의 타이머가 울렸다. `key`는 타이머를 걸 때 실은 연결 열쇠다.
    fn timer(&mut self, cx: &mut Context<'_, ()>, timer: TimerId, key: usize) {
        // 그 열쇠의 연결이 이 타이머를 건 연결인지 번호로 확인한다. 연결이 닫히고 그 자리를 다른 연결이
        // 쓰고 있다면 번호가 다르다.
        let Some(conn) = self.conns.get_mut(key).and_then(Option::as_mut) else {
            return;
        };
        if conn.timer != Some(timer) {
            return;
        }
        // 울린 타이머의 번호는 이미 죽었다.
        conn.timer = None;
        if !conn.established {
            // 연결 제한 시간이 다 됐다. 대상과 맺어지지 않았거나 TLS 핸드셰이크가 끝나지 않았다.
            let stage = match conn.connected {
                true => "TLS handshake, target",
                false => "connect",
            };
            eprintln!(
                "{stage} {}: timed out after {:?}",
                conn.target, self.connect_timeout
            );
            return self.close(cx, key);
        }
        // 유휴 제한 시간. 타이머를 건 뒤에 바이트가 오갔으면 마지막 활동에서 다시 잰 기한으로 새로 걸고,
        // 아니면 닫는다.
        if let Some(idle) = self.idle_timeout {
            let deadline = conn.last_activity + idle;
            if deadline > Instant::now() {
                conn.timer = Some(cx.set_timer(deadline, key));
                return;
            }
        }
        self.close(cx, key);
    }
}

// 1초마다 스레드 수, 스레드별 연결 수, 그 1초 동안의 전달 횟수와 `-pair`별로 쓴 시간을 찍는다.
// `handler_ms`는 그 1초 동안 모든 스레드가 그 `-pair`의 연결을 돌리는 데 쓴 시간(밀리초)의 합이고,
// `handler_pct`는 그 합에서 각 `-pair`가 차지한 비율이다. 둘 다 `-pair`를 준 순서다.
//
// 핸들러가 자기 호출을 직접 잰 값이고, 런타임이 몫을 나눌 때 셈한 값이 아니다. 몫은 스레드마다 따로
// 나뉘므로, 스레드마다 연결의 구성이 다르면 모든 스레드를 합친 이 비율은 몫의 비율과 같지 않다.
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
    // 클라이언트의 TLS를 받을 때 내밀 인증서 사슬과 개인 키의 PEM 파일.
    tls: Option<(String, String)>,
    // 대상에 TLS로 붙을 때 믿을 인증 기관의 PEM 파일과, 대상의 인증서에서 확인할 이름. 이름이 없으면
    // 대상 주소의 호스트 부분을 쓴다.
    backend_tls: Option<(String, Option<String>)>,
    // 스레드를 CPU에 놓는 법: -cpus면 그 목록, -auto면 자동 배치, 둘 다 없으면 고정하지 않는다.
    placement: Placement,
    // 수락한 연결을 스레드에 맡기는 법: -balance fewest면 등록된 소켓이 가장 적은 스레드, 없으면 돌아가며.
    balance: Balance,
}

fn usage() -> ! {
    eprintln!(
        "usage: redis_relay -pair LISTEN=TARGET[@SHARE] [-pair ...] -threads N \
         [-connect-timeout-ms MS] [-idle-timeout-s S] [-stats] \
         [-tls-cert FILE -tls-key FILE] [-backend-tls -backend-ca FILE [-backend-name NAME]] \
         [-cpus LIST | -auto fill|interleave] [-balance fewest]\n\
         SHARE: share of the pair's group on every thread, 1..={MAX_SHARE} (default {DEFAULT_SHARE})\n\
         -stats: every second, per -pair in the order given, handler_ms = time the handler spent on \
         that pair's connections summed over all threads, handler_pct = its part of the total; \
         measured by the example itself, not the runtime's share accounting\n\
         -cpus: comma-separated CPU numbers (e.g. 0,1,2,3); thread i is pinned to the i-th CPU\n\
         -auto: pin threads on CPUs chosen from the machine topology, NUMA nodes filled one by one \
         (fill) or taken in turn (interleave)\n\
         -balance fewest: hand each accepted connection to the thread with the fewest registered \
         sockets (default: threads in turn)"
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
    // 값을 하나 읽는다.
    fn text(value: Option<String>) -> Option<String> {
        Some(value.unwrap_or_else(|| usage()))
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
    // 연결을 맡기는 법을 읽는다.
    fn balance(value: Option<String>) -> Balance {
        match value.as_deref() {
            Some("fewest") => Balance::FewestSources,
            _ => usage(),
        }
    }
    let mut pairs = Vec::new();
    let mut threads = None;
    let mut connect_timeout_ms = 5000;
    let mut idle_timeout_s = 0;
    let mut stats = false;
    let (mut tls_cert, mut tls_key) = (None, None);
    let (mut backend_tls, mut backend_ca, mut backend_name) = (false, None, None);
    let mut placement = Placement::Unpinned;
    let mut balance_mode = Balance::RoundRobin;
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
            "-tls-cert" => tls_cert = text(args.next()),
            "-tls-key" => tls_key = text(args.next()),
            "-backend-tls" => backend_tls = true,
            "-backend-ca" => backend_ca = text(args.next()),
            "-backend-name" => backend_name = text(args.next()),
            "-cpus" | "-auto" if placement != Placement::Unpinned => usage(),
            "-cpus" => placement = Placement::Cpus(cpu_list(args.next())),
            "-auto" => placement = Placement::Auto(numa(args.next())),
            "-balance" => balance_mode = balance(args.next()),
            _ => usage(),
        }
    }
    // 인증서와 키는 함께 주어야 한다.
    let tls = match (tls_cert, tls_key) {
        (Some(cert), Some(key)) => Some((cert, key)),
        (None, None) => None,
        _ => usage(),
    };
    // 대상의 인증서를 확인하려면 믿을 인증 기관이 있어야 한다. 나머지 둘은 -backend-tls와 함께만 쓴다.
    let backend_tls = match (backend_tls, backend_ca, backend_name) {
        (true, Some(ca), name) => Some((ca, name)),
        (false, None, None) => None,
        _ => usage(),
    };
    match threads {
        Some(threads) if !pairs.is_empty() && connect_timeout_ms >= 1 => Args {
            pairs,
            threads,
            connect_timeout: Duration::from_millis(connect_timeout_ms),
            // 0이면 유휴 제한 시간을 쓰지 않는다.
            idle_timeout: (idle_timeout_s > 0).then(|| Duration::from_secs(idle_timeout_s)),
            stats,
            tls,
            backend_tls,
            placement,
            balance: balance_mode,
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
    addr.to_socket_addrs()?
        .next()
        .ok_or_else(|| io::Error::new(ErrorKind::NotFound, "no address"))
}

// 파일 이름을 붙인 InvalidData 오류.
fn invalid(path: &str, error: impl std::fmt::Display) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, format!("{path}: {error}"))
}

// PEM 파일에 든 인증서를 모두 읽는다.
fn certificates(path: &str) -> io::Result<Vec<CertificateDer<'static>>> {
    let certificates = CertificateDer::pem_file_iter(path)
        .and_then(|certificates| certificates.collect::<Result<Vec<_>, _>>())
        .map_err(|e| invalid(path, e))?;
    match certificates.is_empty() {
        true => Err(invalid(path, "no certificate")),
        false => Ok(certificates),
    }
}

// 클라이언트의 TLS를 받는 설정: 내밀 인증서 사슬과 그 개인 키.
fn server_config(cert: &str, key: &str) -> io::Result<Arc<ServerConfig>> {
    let chain = certificates(cert)?;
    let private_key = PrivateKeyDer::from_pem_file(key).map_err(|e| invalid(key, e))?;
    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(chain, private_key)
        .map_err(|e| invalid(cert, e))?;
    Ok(Arc::new(config))
}

// 대상에 TLS로 붙는 설정: 이 파일의 인증 기관만 믿는다.
fn client_config(ca: &str) -> io::Result<Arc<ClientConfig>> {
    let mut roots = RootCertStore::empty();
    for certificate in certificates(ca)? {
        roots.add(certificate).map_err(|e| invalid(ca, e))?;
    }
    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

// 대상의 인증서에서 확인할 이름. 따로 주지 않았으면 대상 주소("호스트:포트")의 호스트 부분이다.
fn backend_name(target: &str, name: Option<&str>) -> io::Result<ServerName<'static>> {
    let host = match name {
        Some(name) => name,
        None => {
            let host = target.rsplit_once(':').map_or(target, |(host, _port)| host);
            // IPv6 주소는 "[::1]:6379"처럼 대괄호에 싸여 있다.
            host.trim_start_matches('[').trim_end_matches(']')
        }
    };
    ServerName::try_from(host.to_string()).map_err(|e| invalid(host, e))
}

fn main() -> io::Result<()> {
    let args = parse();
    let client_tls = match &args.tls {
        Some((cert, key)) => Some(server_config(cert, key)?),
        None => None,
    };
    let backend_tls = match &args.backend_tls {
        Some((ca, name)) => Some((client_config(ca)?, name.as_deref())),
        None => None,
    };
    let mut builder = Builder::new()
        .threads(args.threads)
        .placement(args.placement.clone())
        .balance(args.balance);
    let mut targets = Vec::with_capacity(args.pairs.len());
    for (listen, target, share) in &args.pairs {
        builder = builder.listen(resolve(listen)?);
        let tls = match &backend_tls {
            Some((config, name)) => Some((Arc::clone(config), backend_name(target, *name)?)),
            None => None,
        };
        let addr = resolve(target)?;
        let share = *share;
        targets.push(Target { addr, share, tls });
    }
    let targets: Arc<[Target]> = targets.into();
    let counters: Arc<[Counters]> = (0..args.threads)
        .map(|_| Counters::new(targets.len()))
        .collect();

    let runtime = {
        let (targets, counters) = (Arc::clone(&targets), Arc::clone(&counters));
        let (connect_timeout, idle_timeout) = (args.connect_timeout, args.idle_timeout);
        let stats = args.stats;
        builder.start(move |cx| Relay {
            // 대상마다 이 스레드의 그룹을 하나씩 만든다. 몫은 인자를 읽을 때 범위를 확인했다.
            groups: targets
                .iter()
                .map(|target| cx.create_group(target.share).expect("share in range"))
                .collect(),
            targets: Arc::clone(&targets),
            client_tls: client_tls.clone(),
            counters: Arc::clone(&counters),
            conns: Vec::new(),
            routes: Vec::new(),
            connect_timeout,
            idle_timeout,
            stats,
            turned: None,
        })?
    };
    for (addr, target) in runtime.local_addrs().iter().zip(targets.iter()) {
        eprintln!(
            "redis_relay threads={} listen={addr} target={} share={} connect_timeout={:?} \
             idle_timeout={:?} client_tls={} backend_tls={} placement={} cpus={} balance={:?}",
            args.threads,
            target.addr,
            target.share,
            args.connect_timeout,
            args.idle_timeout,
            args.tls.is_some(),
            target.tls.is_some(),
            placement_name(&args.placement),
            pinned(runtime.cpus()),
            args.balance,
        );
    }
    if args.stats {
        std::thread::spawn(move || stats(&counters));
    }
    runtime.join()
}

// 실제 Redis 없이, 테스트 안에서 띄운 가짜 대상(TCP 서버)을 두고 이 프록시를 끝에서 끝까지 돌려 본다.
// 예제의 Cargo.toml에서 `test = true`로 켜 두어 `cargo test`가 돌린다.
#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;

    // 프록시나 가짜 대상이 답하지 않을 때 테스트가 멈춰 서지 않고 실패하게 하는 제한 시간.
    const TIMEOUT: Duration = Duration::from_secs(10);
    const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";
    const PONG: &[u8] = b"+PONG\r\n";
    const GET: &[u8] = b"*2\r\n$3\r\nGET\r\n$3\r\nbig\r\n";
    // 방향 버퍼(BUF)와 차례 예산보다 큰 값. 한 번에 옮기지 못해 여러 차례에 나눠 옮긴다.
    const VALUE_LEN: usize = 1024 * 1024;

    // 대상 `target` 하나를 두고 평문 프록시를 띄운다. main이 만드는 것과 같고, TLS와 `-stats`는 끈다.
    fn start(target: SocketAddr) -> corgio::Runtime<()> {
        let targets: Arc<[Target]> = vec![Target {
            addr: target,
            share: DEFAULT_SHARE,
            tls: None,
        }]
        .into();
        let threads = 2;
        let counters: Arc<[Counters]> = (0..threads).map(|_| Counters::new(1)).collect();
        Builder::new()
            .threads(threads)
            .listen("127.0.0.1:0".parse().unwrap())
            .start(move |cx| Relay {
                groups: targets
                    .iter()
                    .map(|target| cx.create_group(target.share).expect("share in range"))
                    .collect(),
                targets: Arc::clone(&targets),
                client_tls: None,
                counters: Arc::clone(&counters),
                conns: Vec::new(),
                routes: Vec::new(),
                connect_timeout: TIMEOUT,
                idle_timeout: None,
                stats: false,
                turned: None,
            })
            .unwrap()
    }

    // 큰 답의 값. 자리마다 다른 바이트라 순서가 바뀌거나 빠지면 드러난다.
    fn value() -> Vec<u8> {
        (0..VALUE_LEN).map(|i| (i % 251) as u8).collect()
    }

    // 가짜 대상이 본 것.
    #[derive(Debug, PartialEq)]
    enum Seen {
        // 도착한 요청.
        Request(Vec<u8>),
        // 상대가 보내기를 끝냈다(EOF). 마지막 요청 뒤에 더 온 바이트.
        Closed(Vec<u8>),
    }

    // 연결 하나를 받아, PING에는 PONG을, GET에는 큰 값을 답하는 가짜 대상. 본 것을 차례로 알린다.
    fn backend(listener: TcpListener, seen: mpsc::Sender<Seen>) {
        let (mut conn, _) = listener.accept().unwrap();
        conn.set_read_timeout(Some(TIMEOUT)).unwrap();
        conn.set_write_timeout(Some(TIMEOUT)).unwrap();
        let mut request = vec![0; PING.len()];
        conn.read_exact(&mut request).unwrap();
        seen.send(Seen::Request(request)).unwrap();
        conn.write_all(PONG).unwrap();

        let mut request = vec![0; GET.len()];
        conn.read_exact(&mut request).unwrap();
        seen.send(Seen::Request(request)).unwrap();
        let value = value();
        conn.write_all(format!("${}\r\n", value.len()).as_bytes())
            .unwrap();
        conn.write_all(&value).unwrap();
        conn.write_all(b"\r\n").unwrap();

        let mut rest = Vec::new();
        conn.read_to_end(&mut rest).unwrap();
        seen.send(Seen::Closed(rest)).unwrap();
    }

    #[test]
    fn requests_and_replies_pass_through_and_a_client_close_reaches_the_backend() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let runtime = start(listener.local_addr().unwrap());
        let (seen, seen_by_backend) = mpsc::channel();
        thread::spawn(move || backend(listener, seen));
        let recv = || seen_by_backend.recv_timeout(TIMEOUT).unwrap();

        let mut client =
            std::net::TcpStream::connect_timeout(&runtime.local_addrs()[0], TIMEOUT).unwrap();
        client.set_read_timeout(Some(TIMEOUT)).unwrap();
        client.set_write_timeout(Some(TIMEOUT)).unwrap();

        // 요청은 바이트 그대로 대상에 닿고, 대상의 답은 바이트 그대로 클라이언트에 돌아온다.
        client.write_all(PING).unwrap();
        assert_eq!(recv(), Seen::Request(PING.to_vec()));
        let mut reply = vec![0; PONG.len()];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(reply, PONG);

        // 버퍼보다 큰 답도 빠짐없이 차례대로 온다.
        client.write_all(GET).unwrap();
        assert_eq!(recv(), Seen::Request(GET.to_vec()));
        let value = value();
        let mut expected = format!("${}\r\n", value.len()).into_bytes();
        expected.extend_from_slice(&value);
        expected.extend_from_slice(b"\r\n");
        let mut reply = vec![0; expected.len()];
        client.read_exact(&mut reply).unwrap();
        assert!(reply == expected, "the large reply differs from the value");

        // 클라이언트가 닫으면 프록시는 대상 쪽의 보내기를 닫는다. 대상은 더 온 바이트 없이 EOF를 본다.
        drop(client);
        assert_eq!(recv(), Seen::Closed(Vec::new()));

        runtime.stop();
        runtime.join().unwrap();
    }
}
