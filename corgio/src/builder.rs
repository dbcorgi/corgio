//! 런타임의 설정.

use crate::buf::{Sizes, DEFAULT_BUFFER_MEMORY, DEFAULT_BUFFER_SIZE, DEFAULT_READ_SIZE};
use crate::handler::{Context, Handler};
use crate::runtime::{Config, Runtime};
use crate::topology;
use std::io;
use std::net::SocketAddr;
use std::thread;

const DEFAULT_EVENT_CAPACITY: usize = 1024;

/// 스레드를 CPU에 어떻게 놓을지. [`Builder::placement`]로 정한다.
///
/// CPU 번호는 OS의 논리 CPU 번호다.
///
/// - Linux: 커널이 매긴 논리 CPU 번호(`taskset`, `/proc/cpuinfo`의 `processor`와 같다).
/// - Windows: 프로세서 그룹을 그룹 순서대로 이어 붙여 센 번호. 그룹 `g`의 `k`번 프로세서는 `g`보다 앞선
///   그룹들의 활성 프로세서 수를 더한 값에 `k`를 더한 번호다.
/// - 그 밖의 OS(macOS 포함)는 고정을 지원하지 않는다.
///
/// 고정에 실패한 스레드는 고정되지 않은 채로 돈다. 런타임은 그래도 시작되고, 시작할 때 실패한 스레드와
/// 원인을 표준 오류에 한 줄로 찍는다. 어느 스레드가 고정됐는지는 [`Runtime::cpus`]와 [`Context::cpu`]로
/// 안다.
#[non_exhaustive]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Placement {
    /// 고정하지 않는다. 운영체제가 스레드를 놓는다. 기본값.
    #[default]
    Unpinned,
    /// i번 스레드를 `cpus[i]`번 CPU에 고정한다. 스레드는 핸들러를 만드는 함수를 부르기 전에 고정되므로,
    /// 핸들러가 처음 쓰는 메모리는 고정된 CPU에서 처음 닿는다.
    Cpus(Vec<usize>),
    /// 장비의 CPU 배치(NUMA 노드와 물리 코어)를 읽어 스레드마다 CPU를 골라 고정한다. 고정한 뒤의 동작은
    /// [`Placement::Cpus`]와 같다.
    ///
    /// 고르는 CPU는 후보 CPU 가운데서만 나온다. Linux에서는 [`start`](Builder::start)를 부른 스레드가 돌 수
    /// 있는 CPU(`sched_getaffinity`, `taskset`과 cgroup의 cpuset을 따른다)다. 따로 고정하지 않은 스레드는
    /// 프로세스의 것을 물려받으므로 보통 프로세스가 돌 수 있는 CPU와 같지만, 부른 스레드를 CPU 하나에
    /// 고정해 두었으면 후보도 그 하나뿐이다. Windows에서는 프로세서 그룹이 하나면 프로세스의 친화도
    /// 마스크이고, 여럿이면 모든 그룹의 활성 프로세서다.
    ///
    /// 노드마다 물리 코어 하나에 CPU 하나씩(코어에서 가장 작은 번호, 코어는 그 번호의 오름차순) 먼저
    /// 늘어놓고, 남은 하이퍼스레드를 그 뒤에 같은 방식으로 늘어놓는다. 노드를 쓰는 순서는 [`Numa`]가
    /// 정하고, i번 스레드가 그렇게 만든 목록의 i번째 CPU를 받는다. [`threads`](Builder::threads)를 부르지
    /// 않았으면 후보 CPU 수와 [`std::thread::available_parallelism`] 가운데 작은 쪽이 스레드 수이고, 목록의
    /// 앞에서부터 그만큼 쓴다. cgroup의 CPU 할당량(`docker --cpus`)은 후보 CPU를 줄이지 않고
    /// `available_parallelism`만 줄이기 때문이다. 스레드 수가 후보 CPU 수보다 많으면 설정 실수로 본다.
    ///
    /// 순서는 [`start`](Builder::start)가 한 번 정하고, 그 뒤에 CPU가 켜지거나 꺼지거나 프로세스가 돌 수
    /// 있는 CPU가 바뀌어도 따라가지 않는다. CPU 배치를 읽지 못하면(macOS처럼 지원하지 않는 OS, sysfs가
    /// 없는 Linux) 런타임은 고정하지 않은 채로 시작되고, 시작할 때 원인을 표준 오류에 한 줄로 찍는다.
    Auto(Numa),
}

/// 자동 배치에서 NUMA 노드를 쓰는 순서. 기본값은 두지 않는다.
///
/// 192 vCPU 장비(소켓 1개, NUMA 노드 3개)에서 스레드 32개로 쟀을 때, `Fill`의 지연 p99가 `Interleave`보다
/// 낮았다(0.53\~0.60 ms 대 0.71\~0.73 ms). 소켓이 둘인 장비에서는 부하 발생기가 노드 0에 있으면 `Fill`이
/// 가장 빨랐고, 노드 1에 있으면 가장 느렸다. `Fill`은 노드 0부터 채우므로, 트래픽이 노드 0 쪽으로 오갈 때
/// 쓴다. 수치는 README의 「Performance」에 있다.
///
/// 노드는 번호의 오름차순으로 쓰고, 후보 CPU가 하나도 없는 노드는 없는 셈이다. 노드가 하나뿐이면 두 값은
/// 같은 순서를 만든다.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Numa {
    /// 노드 하나를 다 채운 뒤에 다음 노드로 넘어간다. 스레드가 적으면 한 노드에 모인다.
    Fill,
    /// 노드를 돌아가며 하나씩 고른다(노드 0, 노드 1, …, 다시 노드 0). CPU를 다 쓴 노드는 건너뛴다.
    /// 스레드가 노드마다 고르게 나뉜다.
    Interleave,
}

/// 수락한 연결을 어느 스레드에 맡길지. [`Builder::balance`]로 정한다.
///
/// poll 길에서만 쓴다. io_uring 길에서는 스레드마다 같은 주소에 SO_REUSEPORT 리슨 소켓을 열고 커널이 연결을
/// 나누므로 쓰지 않는다([`Io::Uring`]).
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Balance {
    /// 수락한 순서대로 스레드에 돌아가며 맡긴다. 런타임이 `n`번째(0부터, 리슨 소켓을 통틀어 센다)로
    /// 수락한 연결은 `n % 스레드 수`번 스레드에 맡겨진다. 기본값. 스레드 사이에 세는 것이 없다.
    #[default]
    RoundRobin,
    /// 등록된 소켓이 가장 적은 스레드에 맡긴다.
    ///
    /// 스레드마다 세는 값은 그 스레드의 소켓 표에 지금 든 소켓 수(받은 연결, 그 자리에서 실패하지 않은
    /// [`Context::connect`], [`Context::attach`]로 들고, 아직 [`Context::close`]나 [`Context::detach`]로 떠나지
    /// 않은 것)에, 그 스레드로 보냈지만 아직 [`Handler::accepted`]에 전하지 않은 연결 수를 더한 것이다.
    /// 클라이언트 연결뿐 아니라 백엔드 연결, 쉬는 연결 등 핸들러가 가진 소켓은 모두 센다. 런타임의 리슨
    /// 소켓은 세지 않는다. 연결이 한 번에 몰려와도 보낸 연결이 곧바로 셈에 들어가므로 한 스레드로 몰리지
    /// 않는다.
    ///
    /// 가장 작은 값을 가진 스레드가 여럿이면, 연결마다 시작점을 하나씩 옮겨 가며 그 가운데 처음 만난
    /// 스레드에 맡긴다. 그래서 값이 같은 동안에는 돌아가며 맡긴다.
    ///
    /// 값은 대략이다. 리슨 소켓이 여럿이라 여러 스레드가 동시에 수락하면 같은 순간에 같은 스레드를 고를
    /// 수 있고, 다른 스레드가 소켓을 넣거나 빼는 중인 값을 읽을 수도 있다. 가장 적은 스레드를 정확히
    /// 고르는 것이 아니라 스레드마다 소켓 수가 대략 고르게 되는 것이 목표다.
    ///
    /// 세는 데 드는 비용은 소켓을 넣고 뺄 때와 연결을 보낼 때마다 원자 연산 하나, 연결을 고를 때마다 스레드 수만큼
    /// 원자 값을 읽는 것이다.
    FewestSources,
}

/// 런타임([`Builder::start`])이 I/O를 하는 길. [`Builder::io`]로 고르고, 고른 길은
/// [`Runtime::io`]로 안다.
///
/// 두 길의 동작 약속(핸들러가 보는 완료의 꼴과 전달에 대한 약속)은 같다. 다른 것은 크레이트 문서의
/// 「길에 따라 달라지는 것」에 있다.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Io {
    /// 쓸 수 있는 가장 좋은 길을 고른다. 기본값.
    ///
    /// `uring` 기능이 켜진 Linux에서는 시작할 때 시험 링을 만들어 본다. 되면 [`Io::Uring`]을 고르고 표준
    /// 오류에 `corgio: io: io_uring`을 남긴다. 안 되면(커널이 6.1보다 오래됐거나, multishot 받기의 깨움을 잃는
    /// 버그가 고쳐지지 않은 판이거나, seccomp가 막았거나, 필요한 연산이 없다) [`Io::Poll`]을 고르고
    /// `corgio: io: poll (io_uring unavailable: <단계>: <이유>)`를 남긴다.
    /// 그 밖의 빌드에서는 언제나 [`Io::Poll`]을 고르고 아무것도 남기지 않는다(고를 것이 하나뿐이다).
    #[default]
    Auto,
    /// io_uring 길(Linux 6.1 이상, `uring` 기능). 시작할 때 커널 판을 보고 시험 링을 만들어, 되면 이 길로 돌고
    /// 표준 오류에 `corgio: io: io_uring`을 남긴다. 안 되면 [`Builder::start`]가
    /// `io_uring unavailable: <단계>: <이유>` 오류를 돌려준다. poll 길로 내려가지 않는다.
    ///
    /// 커널 판: multishot 받기가 깨움을 잃어 연결이 멈추는 커널 버그가 고쳐진 판이어야 한다. 6.1.175, 6.6.140,
    /// 6.12.86, 6.18.20, 6.19.10 이상이거나 7.0 이상이다. 그 밖의 판에서는 단계가 `kernel`인 오류다.
    ///
    /// `uring` 기능이 꺼졌거나 Linux가 아닌 빌드에서는 [`Builder::start`]가
    /// [`Unsupported`](io::ErrorKind::Unsupported) 오류를 돌려준다.
    Uring,
    /// `mio`(Linux는 epoll, macOS는 kqueue, Windows는 IOCP) 위에서 런타임이 소켓을 대신 읽고 쓰는 길.
    Poll,
}

/// 런타임의 설정을 모아 [`start`](Builder::start)로 런타임을 띄운다.
#[derive(Clone, Debug)]
pub struct Builder {
    threads: Option<usize>,
    event_capacity: usize,
    listen: Vec<SocketAddr>,
    placement: Placement,
    balance: Balance,
    io: Io,
    buffer_size: usize,
    // 정하지 않았으면 `max(64 KiB, buffer_size)`다.
    read_size: Option<usize>,
    buffer_memory: usize,
}

impl Builder {
    /// 기본 설정: 스레드 수는 [`std::thread::available_parallelism`], 이벤트 버퍼는 1024개, 리슨 소켓은 없음,
    /// CPU에 고정하지 않음, 연결은 스레드에 돌아가며 맡김, 길은 [`Io::Auto`], 버퍼 하나는 16 KiB, 한 번에 읽는
    /// 바이트는 64 KiB, 스레드마다 버퍼 메모리는 128 MiB.
    pub fn new() -> Builder {
        Builder {
            threads: None,
            event_capacity: DEFAULT_EVENT_CAPACITY,
            listen: Vec::new(),
            placement: Placement::Unpinned,
            balance: Balance::RoundRobin,
            io: Io::Auto,
            buffer_size: DEFAULT_BUFFER_SIZE,
            read_size: None,
            buffer_memory: DEFAULT_BUFFER_MEMORY,
        }
    }

    /// 스레드 수. 스레드는 시작할 때 모두 만들어지고, 도는 동안 늘거나 줄지 않는다. 부르지 않았고
    /// [`Placement::Cpus`]를 정했으면 그 목록의 길이가, [`Placement::Auto`]를 정했으면 후보 CPU 수와
    /// [`std::thread::available_parallelism`] 가운데 작은 쪽(후보 CPU를 읽지 못하면
    /// `available_parallelism`)이 스레드 수다.
    pub fn threads(mut self, threads: usize) -> Builder {
        self.threads = Some(threads);
        self
    }

    /// 스레드가 Poll에서 한 번에 받는 이벤트 수의 상한. 넘치는 이벤트는 다음 주기에 받는다. poll 길에서만
    /// 쓴다.
    pub fn event_capacity(mut self, events: usize) -> Builder {
        self.event_capacity = events;
        self
    }

    /// 이 주소에서 TCP 연결을 수락한다. 여러 번 부르면 리슨 소켓이 그만큼 생기고, 부른 순서(0부터)가
    /// [`Handler::accepted`]에 오는 리슨 소켓 번호다.
    ///
    /// 수락한 연결을 맡을 스레드는 [`balance`](Builder::balance)가 정한다. 기본값인
    /// [`Balance::RoundRobin`]에서는 런타임이 `n`번째(0부터, 리슨 소켓을 통틀어 센다)로 수락한 연결이
    /// `n % 스레드 수`번 스레드에 맡겨진다.
    ///
    /// io_uring 길에서는 스레드마다 이 주소에 SO_REUSEPORT 리슨 소켓을 하나씩 열고, 커널이 연결을 나눈다.
    /// 포트 0이면 첫 소켓에 커널이 고른 포트를 나머지 스레드도 쓴다.
    pub fn listen(mut self, addr: SocketAddr) -> Builder {
        self.listen.push(addr);
        self
    }

    /// 스레드를 CPU에 어떻게 놓을지. 기본값은 [`Placement::Unpinned`]다.
    pub fn placement(mut self, placement: Placement) -> Builder {
        self.placement = placement;
        self
    }

    /// 수락한 연결을 어느 스레드에 맡길지. 기본값은 [`Balance::RoundRobin`]이다.
    pub fn balance(mut self, balance: Balance) -> Builder {
        self.balance = balance;
        self
    }

    /// 런타임이 I/O를 하는 길. 기본값은 [`Io::Auto`]다.
    pub fn io(mut self, io: Io) -> Builder {
        self.io = io;
        self
    }

    /// 런타임 버퍼([`Buf`](crate::Buf)) 하나의 바이트. 받기 완료 하나가 많아야 이만큼을 싣고, 보낼 버퍼
    /// ([`Context::alloc`])도 이 크기다. 기본값은 16 KiB다.
    ///
    /// 16 KiB 이상 512 KiB 이하의 2의 거듭제곱이어야 한다. 아니면 [`start`](Builder::start)가
    /// [`InvalidInput`](io::ErrorKind::InvalidInput)을 돌려준다. 위 끝 512 KiB는 그룹 몫을 나누는 바퀴 하나에
    /// 읽는 바이트다. 버퍼 하나가 이보다 크면 바퀴의 몫을 나눌 단위가 없어진다.
    pub fn buffer_size(mut self, bytes: usize) -> Builder {
        self.buffer_size = bytes;
        self
    }

    /// 많이 받는 소켓이 한 번에 읽는 바이트. 정하지 않으면 64 KiB와 [`buffer_size`](Builder::buffer_size) 가운데
    /// 큰 쪽이다(`buffer_size`만 128 KiB로 정하면 이것도 128 KiB).
    ///
    /// poll 길에서 소켓의 직전 읽기가 버퍼를 꽉 채웠으면, 다음 읽기는 버퍼 `read_size / buffer_size`개를 한 번에
    /// 채운다(받은 버퍼마다 받기 완료가 하나씩 차례대로 온다). 덜 채우면 다음은 다시 버퍼 하나다. io_uring 길에서는
    /// 소켓별 효과가 없다(크레이트 문서의 「길에 따라 달라지는 것」).
    ///
    /// [`buffer_size`](Builder::buffer_size) 이상이고 그 배수이며 512 KiB 이하여야 한다. 아니면
    /// [`start`](Builder::start)가 [`InvalidInput`](io::ErrorKind::InvalidInput)을 돌려준다. 위 끝은
    /// `buffer_size`와 같은 까닭이다.
    pub fn read_size(mut self, bytes: usize) -> Builder {
        self.read_size = Some(bytes);
        self
    }

    /// 스레드 하나의 버퍼 메모리. 버퍼 수는 `buffer_memory / buffer_size`(내림)이고, 기본값은 128 MiB다(기본
    /// 버퍼 크기에서 8192개).
    ///
    /// 버퍼 수가 64개 이상 65536개 이하여야 한다. 아니면 [`start`](Builder::start)가
    /// [`InvalidInput`](io::ErrorKind::InvalidInput)을 돌려준다. 위 끝은 버퍼 번호가 16비트라서다(io_uring 받기
    /// 묶음 항목의 버퍼 번호도 16비트다).
    ///
    /// 이만큼을 처음부터 모두 쓰지는 않는다. 버퍼는 처음 쓸 때 메모리를 잡는다. Linux와 macOS에서는 스레드마다
    /// 이만큼의 주소 공간을 잡고(실제 메모리는 쓸 때 붙는다), 잡지 못하면 `start`가 그 OS 오류를 돌려준다.
    /// Windows에서는 버퍼를 처음 쓸 때 하나씩 할당한다.
    ///
    /// 버퍼가 최근 10초 동안 쓰지 않은 메모리는 OS에 돌려준다. 그 10초 동안 가장 많이 쓴 양에 10%를 더한
    /// 만큼(최소 4 MiB)은 남기고, 나머지를 스레드 시간의 1% 안에서 조금씩 돌려준다. 스레드가 바쁜 중에도
    /// 돌려준다. OS마다 다른 점은 크레이트 문서의 「길에 따라 달라지는 것」 6번에 있다.
    ///
    /// 그룹마다 받기 버퍼 한도가 이 버퍼 수를 몫대로 나눈 것이라, 동시에 받는 그룹이 많으면 그룹 하나의 한도가
    /// 작아진다(기본값에서 같은 몫의 그룹 10개면 그룹당 819개, 약 12.8 MiB, 100개면 81개, 약 1.3 MiB). 모자라면 이
    /// 값을 올린다([`Context`]의 「그룹과 몫」 6번).
    pub fn buffer_memory(mut self, bytes: usize) -> Builder {
        self.buffer_memory = bytes;
        self
    }

    /// 스레드를 띄워 런타임을 시작한다.
    ///
    /// `factory`는 스레드마다 그 스레드에서 한 번씩 불려 그 스레드의 핸들러를 만든다. 그래서 핸들러는
    /// `Send`가 아니어도 된다. `factory`가 받는 [`Context`]로 스레드 번호를 알 수 있고, 처음부터 필요한
    /// 연결을 맺거나([`Context::connect`]) 그룹을 만들 수도 있다. 이 함수는 `factory`가 다 불리기를 기다리지
    /// 않고 돌아온다.
    ///
    /// CPU에 고정할 때([`Placement::Cpus`], [`Placement::Auto`])는 모든 스레드가 고정을 마치기(또는
    /// 실패하기)를 기다린 뒤에 돌아오고, 고정하지 못한 스레드가 있으면 표준 오류에 한 줄을 찍는다.
    ///
    /// 길은 [`io`](Builder::io)로 정한다([`Io`]의 각 갈래). 고른 길은 [`Runtime::io`]로 안다.
    ///
    /// # Errors
    ///
    /// 스레드 수·이벤트 버퍼가 0이면 [`InvalidInput`](io::ErrorKind::InvalidInput)을 돌려준다.
    /// [`Placement::Cpus`]의 목록이 비었거나, 같은 CPU가 두 번 들었거나, 길이가 [`threads`](Builder::threads)로
    /// 정한 스레드 수와 다를 때도, [`Placement::Auto`]에서 스레드 수가 후보 CPU 수보다 많을 때도 그렇다.
    /// [`buffer_size`](Builder::buffer_size), [`read_size`](Builder::read_size),
    /// [`buffer_memory`](Builder::buffer_memory)가 각 규칙을 어겨도 그렇다(오류 문구에 규칙이 있다).
    /// 고정에 실패한 것과 CPU 배치를 읽지 못한 것은 오류가 아니다.
    /// 스레드 수를 알아내지 못했거나, Poll을 만들지 못했거나, 주소에 묶지 못했거나, 스레드를 띄우지
    /// 못했으면 그 오류를 돌려준다. 오류를 돌려줄 때 남아 있는 스레드는 없다.
    ///
    /// [`Io::Uring`]을 골랐는데 시험 링을 만들지 못하면 `io_uring unavailable: <단계>: <이유>` 오류(종류는
    /// 원인의 것)를, 이 빌드에 io_uring 길이 없으면 [`Unsupported`](io::ErrorKind::Unsupported)를 돌려준다.
    /// io_uring 길에서 링이나 버퍼 묶음을 만들지 못한 스레드가 있으면 그 오류를 돌려준다(시험 링이 됐더라도
    /// poll 길로 내려가지 않는다). eventfd를 만들지 못했거나 리슨 소켓을 열지 못한 것도 그렇다(리슨 소켓은
    /// `listen <주소>: <이유>`).
    pub fn start<H, F>(self, factory: F) -> io::Result<Runtime<H::Message>>
    where
        H: Handler + 'static,
        F: Fn(&mut Context<'_, H::Message>) -> H + Send + Sync + 'static,
    {
        #[cfg(not(all(target_os = "linux", feature = "uring")))]
        let io =
            match self.io {
                Io::Auto | Io::Poll => Io::Poll,
                Io::Uring => return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "io_uring is not available in this build (Linux with the uring feature only)",
                )),
            };
        #[cfg(all(target_os = "linux", feature = "uring"))]
        let requested = self.io;
        let (config, unread) = self.config()?;
        // 시험 링으로 길을 고르고 고른 길을 한 줄 남긴다. 고정 실패 알림(`runtime::report_failures`)과 같은
        // 방식이다.
        #[cfg(all(target_os = "linux", feature = "uring"))]
        let io = {
            use crate::uring::probe;
            let (io, line) = probe::resolve(requested, probe::check)?;
            if let Some(line) = line {
                eprintln!("{line}");
            }
            io
        };
        let runtime = Runtime::start(config, io, factory)?;
        report_unread(unread);
        Ok(runtime)
    }

    // 설정을 검사해 런타임을 띄울 설정으로 바꾼다. 자동 배치에서 CPU 배치를 읽지 못했으면 그 원인도
    // 돌려준다(오류가 아니다).
    fn config(self) -> io::Result<(Config, Option<io::Error>)> {
        let read_size = self
            .read_size
            .unwrap_or(DEFAULT_READ_SIZE.max(self.buffer_size));
        let sizes = Sizes::new(self.buffer_size, read_size, self.buffer_memory)?;
        // 자동 배치에서 CPU 배치를 읽지 못한 원인.
        let mut unread = None;
        let (threads, cpus) = match self.placement {
            Placement::Unpinned => (self.threads, None),
            Placement::Cpus(cpus) => {
                let threads = self.threads.unwrap_or(cpus.len());
                check_cpus(&cpus, threads)?;
                (Some(threads), Some(cpus))
            }
            Placement::Auto(numa) => {
                let (threads, cpus) = auto(self.threads, numa)?;
                match cpus {
                    Ok(cpus) => (threads, Some(cpus)),
                    Err(error) => {
                        unread = Some(error);
                        (threads, None)
                    }
                }
            }
        };
        let threads = match threads {
            Some(threads) => threads,
            None => thread::available_parallelism()?.get(),
        };
        for (name, value) in [
            ("threads", threads),
            ("event_capacity", self.event_capacity),
        ] {
            if value == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{name} must be at least 1"),
                ));
            }
        }
        let config = Config {
            threads,
            event_capacity: self.event_capacity,
            listen: self.listen,
            cpus,
            balance: self.balance,
            sizes,
        };
        Ok((config, unread))
    }
}

// 자동 배치에서 CPU 배치를 읽지 못했으면 표준 오류에 한 줄을 찍는다.
fn report_unread(unread: Option<io::Error>) {
    if let Some(error) = unread {
        eprintln!("corgio: threads are not pinned: cannot read the CPU topology ({error})");
    }
}

// Placement::Auto: 스레드 수와 스레드마다 고정할 CPU를 정한다. 후보 CPU를 읽었으면 스레드 수가 정해지고
// (넘치면 InvalidInput), CPU 목록은 그 길이다. CPU 배치를 읽지 못하면 목록 대신 그 원인을 돌려준다.
fn auto(threads: Option<usize>, numa: Numa) -> io::Result<(Option<usize>, io::Result<Vec<usize>>)> {
    let allowed = match topology::allowed() {
        Ok(allowed) => allowed,
        Err(error) => return Ok((threads, Err(error))),
    };
    let threads = auto_threads(threads, allowed.len(), || {
        Ok(thread::available_parallelism()?.get())
    })?;
    let cpus = topology::ordered(&allowed, numa).map(|mut cpus| {
        cpus.truncate(threads);
        cpus
    });
    Ok((Some(threads), cpus))
}

// Placement::Auto의 스레드 수. 정하지 않았으면 후보 CPU 수(`allowed`)와 `parallelism()` 가운데 작은 쪽이고,
// 정한 수가 후보 CPU 수보다 많으면 InvalidInput이다.
fn auto_threads(
    threads: Option<usize>,
    allowed: usize,
    parallelism: impl FnOnce() -> io::Result<usize>,
) -> io::Result<usize> {
    match threads {
        None => Ok(allowed.min(parallelism()?)),
        Some(threads) if threads > allowed => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("placement needs {threads} cpus but the calling thread may run on only {allowed} cpus"),
        )),
        Some(threads) => Ok(threads),
    }
}

// Placement::Cpus의 목록이 스레드 수와 맞고, 비지 않았고, 겹치는 CPU가 없는지 본다.
fn check_cpus(cpus: &[usize], threads: usize) -> io::Result<()> {
    let invalid = |message: String| Err(io::Error::new(io::ErrorKind::InvalidInput, message));
    if cpus.is_empty() {
        return invalid("placement lists no cpus".to_string());
    }
    if cpus.len() != threads {
        return invalid(format!(
            "placement lists {} cpus for {threads} threads",
            cpus.len()
        ));
    }
    let mut sorted = cpus.to_vec();
    sorted.sort_unstable();
    if let Some(pair) = sorted.windows(2).find(|pair| pair[0] == pair[1]) {
        return invalid(format!("placement lists cpu {} twice", pair[0]));
    }
    Ok(())
}

impl Default for Builder {
    fn default() -> Builder {
        Builder::new()
    }
}

#[cfg(test)]
mod tests {
    use super::auto_threads;
    use std::io;

    #[test]
    fn auto_thread_count_is_capped_by_available_parallelism() {
        // 후보 CPU 14개에 CPU 할당량 2개(docker --cpus=2)면 스레드 2개.
        assert_eq!(auto_threads(None, 14, || Ok(2)).unwrap(), 2);
        // taskset으로 4개만 허용하면 available_parallelism이 더 커도 4개.
        assert_eq!(auto_threads(None, 4, || Ok(16)).unwrap(), 4);
        // 정한 수는 available_parallelism을 보지 않는다.
        assert_eq!(auto_threads(Some(3), 4, || panic!("not asked")).unwrap(), 3);
        let error = auto_threads(Some(5), 4, || Ok(8)).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("only 4 cpus"), "{error}");
    }
}
