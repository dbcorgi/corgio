//! 코어마다 스레드 하나, 스레드마다 이벤트 루프 하나인 런타임. `mio` 위에서 돌고, Linux는 epoll,
//! macOS는 kqueue, Windows는 IOCP를 쓴다. 지원하는 대상은 포인터가 64비트인 Linux, macOS, Windows다. OS마다
//! 다른 점은 아래 [플랫폼](#플랫폼)에 모았다.
//!
//! 공개 API에는 `mio`의 타입이 없다. 소켓은 [`net`], 이벤트의 종류는 [`Interest`], 등록할 수 있는 것은
//! [`Source`]로 이 크레이트가 따로 둔다. 그래서 이 크레이트가 쓰는 `mio`의 주 버전이 바뀌어도 공개 API는
//! 그대로다.
//!
//! # 기능
//!
//! 기본으로 켜진 기능은 없다. 켜지 않으면 핸들러로 쓰는 코어 런타임만 있다.
//!
//! - `rt`: 코어 런타임 위의 async/await 층인 `rt` 모듈을 켠다.
//! - `aws-lc-rs`, `ring`: TLS 스트림인 `tls` 모듈을 켜고 그 암호화 백엔드를 고른다. 둘 가운데 하나만
//!   켠다. `rt`와 함께 켜면 `rt::tls`도 생긴다.
//! - `tls12`, `logging`: TLS 1.2와 `rustls`의 로그를 켠다. TLS 모듈을 켜지는 않는다.
//! - `tls`: 백엔드 없이 `tls` 모듈만 켠다. 백엔드는 프로그램이 정해 둔다(`tls` 모듈 문서).
//!
//! 완료(completion) 방식 핸들러는 [`completion`] 모듈에 있고 [`Builder::start_completion`]으로 띄운다. 준비
//! 방식을 지우기 전까지만 따로 두는 임시 모듈이다.
//!
//! # 모델
//!
//! - 스레드 N개를 시작할 때 모두 만들고, 도는 동안 늘리거나 줄이지 않는다.
//! - 스레드는 자기 `Poll` 하나를 혼자 쓰며 이벤트 루프 하나를 돈다. 스레드끼리 Poll을 함께 쓰지 않는다.
//! - 연결은 처음 맡은 스레드에서 끝까지 처리된다. 런타임이 연결을 다른 스레드로 옮기는 일(일 훔치기)은
//!   없다. 옮기려면 사용자가 메시지에 실어 직접 넘긴다.
//! - 한 차례의 일에는 상한이 있다. 연결 하나는 한 번에 차례 예산(기본 64 KiB)까지만 처리하고 같은
//!   스레드의 다른 연결에 차례를 넘긴다.
//! - 소스는 그룹([`Group`])에 넣을 수 있고, 그룹마다 몫이 있다. 여러 그룹에 일이 몰리면 스레드의
//!   핸들러 시간을 몫에 비례해 나눠 쓰고, 일이 있는 그룹이 하나뿐이면 그 그룹이 다 쓴다. 그룹을 만들지
//!   않으면 모든 소스가 기본 그룹 하나에 있다.
//! - 타이머는 스레드마다 따로 있고, 건 스레드에서만 울린다([`Context::set_timer`]).
//! - 일이 없는 스레드는 Poll에서 잔다. 헛돌지 않고, 주기적으로 깨지도 않는다. 걸어 둔 타이머가 있으면
//!   가장 가까운 기한까지만 잔다.
//!
//! # 쓰는 법
//!
//! [`Handler`]를 구현하고 [`Builder`]로 런타임을 띄운다. 핸들러는 스레드마다 하나씩, 그 스레드에서
//! 만들어지고 그 스레드에서만 불린다. 그래서 핸들러의 상태는 `Send`일 필요도, 잠글 필요도 없다.
//! 소켓은 핸들러가 갖고, 런타임은 번호([`Id`])와 이벤트만 전한다. 핸들러가 지켜야 할 것(에지 트리거,
//! 차례 예산)은 [`Handler`]에 적혀 있다.
//!
//! # 전달에 대한 약속
//!
//! 스레드는 그룹을 만들었는지에 따라 준비 이벤트와 요청한 차례를 다르게 전한다. 그룹을 만들지 않은 스레드는
//! 이벤트를 Poll에서 받은 자리에서 전하고, 그룹을 만든 스레드는 그 소스의 그룹 큐에 넣었다가 전한다.
//! 어느 쪽에서든 지켜지는 약속은 셋이다.
//!
//! - 살아 있는 등록에 온 준비 이벤트는 그 번호의 [`Handler::ready`]로 전해진다. 따로 전해지거나, 같은
//!   번호에 나중에 전해지는 이벤트에 합쳐진다. 등록을 해제한 번호로는 전해지지 않는다.
//! - 요청한 차례는 그 등록이 살아 있는 동안 [`Handler::turn`]으로 꼭 한 번 전해진다.
//! - 기한이 된 타이머, 메시지, 멈춤은 이벤트와 차례가 아무리 쌓여 있어도 밀리지 않는다.
//!
//! 그 밖의 것은 약속이 아니고 두 스레드에서 다르다: 이벤트가 받은 그 주기에 전해지는지, 읽기 이벤트와 쓰기
//! 이벤트가 합쳐져 오는지, 같은 번호의 `turn`과 `ready`가 잇달아 불리는지. 자세한 것은
//! [`Handler`](Handler#전달에-대한-약속)에 적혀 있다.
//!
//! 스레드 사이의 일은 [`Handle::send`]로 보내는 메시지로 한다. 아래는 소켓 없이 메시지만 주고받는
//! 가장 작은 예다. 연결을 수락해 처리하는 예는 저장소의 `README.md`와 `examples/redis_relay.rs`에 있다.
//!
//! ```
//! use corgio::{Builder, Context, Handler, Id, Ready};
//! use std::sync::mpsc;
//! use std::time::Duration;
//!
//! /// 받은 수를 자기 스레드 번호와 함께 런타임 밖으로 돌려주는 핸들러.
//! struct Reply(mpsc::Sender<(usize, u32)>);
//!
//! impl Handler for Reply {
//!     type Message = u32;
//!
//!     fn ready(&mut self, _cx: &mut Context<'_, u32>, _id: Id, _ready: Ready) {}
//!
//!     fn message(&mut self, cx: &mut Context<'_, u32>, number: u32) {
//!         self.0.send((cx.thread(), number)).unwrap();
//!     }
//! }
//!
//! # fn main() -> std::io::Result<()> {
//! let (tx, rx) = mpsc::channel();
//! // 함수는 스레드마다 한 번씩 불려 그 스레드의 핸들러를 만든다.
//! let runtime = Builder::new().threads(2).start(move |_cx| Reply(tx.clone()))?;
//!
//! runtime.handle().send(1, 7).unwrap();
//! assert_eq!(rx.recv_timeout(Duration::from_secs(10)).unwrap(), (1, 7));
//!
//! runtime.stop();
//! runtime.join()
//! # }
//! ```
//!
//! # 플랫폼
//!
//! Linux, macOS, Windows에서 테스트한다. 포인터가 64비트가 아닌 대상과, 유닉스도 Windows도 아닌 대상에서는
//! 컴파일되지 않는다. 그 밖의 유닉스에서는 컴파일되지만 테스트하지 않는다. 아래는 OS마다 다른 점이다.
//! 여기에 없는 것은 세 OS에서 같다.
//!
//! | | Linux | macOS | Windows |
//! |---|---|---|---|
//! | `mio`가 쓰는 것 | epoll | kqueue | IOCP. 소켓의 준비 이벤트는 `mio`가 그 위에서 흉내 낸다 |
//! | 준비 이벤트 | 상태가 바뀔 때만 온다 | 같다 | 소켓의 읽기나 쓰기가 `WouldBlock`을 돌려줄 때마다 등록된 방향이 모두 다시 켜지고, 준비돼 있는 방향의 이벤트가 또 온다 |
//! | 등록할 수 있는 소스([`Source`]) | 파일 디스크립터가 있는 것(`AsRawFd`) | 같다 | [`net`]의 소켓뿐이다. 리슨 소켓은 직접 등록할 수 없다 |
//! | Poll에서 기다릴 시간 | 밀리초로 올림한다 | 그대로 쓴다 | 밀리초로 올림하고, 시스템 타이머의 눈금(보통 15.6밀리초)에 맞춰 깬다 |
//! | 수락에 실패한 연결 | 대기열에 남는다 | OS가 버린다 | 확인하지 못했다 |
//! | 신호가 Poll을 끊는 일 | 있다 | 있다 | 없다 |
//!
//! - **준비 이벤트.** Windows에서는 `WouldBlock`을 받은 방향을 그 방향의 이벤트가 오기 전에 다시 해 보는
//!   핸들러가 헛돈다. 규칙과 이유는 [`Handler::ready`]의 "막힌 쪽은 다시 해 보지 않는다"에 있다.
//!   Linux와 macOS에서는 같은 핸들러가 헛된 시스템 콜을 할 뿐이다.
//! - **타이머.** 어느 OS에서든 기한 전에는 울리지 않는다. 늦는 폭이 다르다. 일이 없는 스레드는 Poll에서
//!   기한까지 자는데, Linux는 1밀리초 미만을 올림한 만큼, Windows는 시스템 타이머의 눈금만큼(보통
//!   15.6밀리초까지) 늦게 깬다.
//! - **쓰기가 막히는 때.** Windows의 논블로킹 쓰기는 소켓의 보내는 버퍼(`SO_SNDBUF`)보다 훨씬 많이 받아
//!   줄 수 있다. 테스트에서 버퍼를 4 KiB로 줄인 소켓이 읽지 않는 상대에게 40 KiB를 한 번에 받았다. 그래서
//!   Windows에서는 보내는 버퍼의 크기가 상대가 읽지 않을 때 커널에 쌓이는 양의 상한이 아니다.
//! - **거절된 연결.** 리슨하는 곳이 없는 포트로 논블로킹 연결을 맺으면, Windows에서는 거절이 3초쯤 뒤에야
//!   드러났다(CI에서 본 값이다). 연결 제한 시간이 그보다 짧은 핸들러는 Windows에서 "거절"이 아니라
//!   "시간 초과"로 끝난다.
//! - **수락 오류.** 연결 하나에 그치는 것으로 보고 쉬지 않고 넘어가는 오류([`Handler::accept_error`]가
//!   불리지 않는 오류)가 OS마다 다르다. Linux와 macOS에서는 ECONNABORTED, ECONNRESET, ECONNREFUSED,
//!   EPERM과 Linux가 accept로 돌려주는 그 연결의 네트워크 오류이고, Windows에서는 WSAECONNRESET,
//!   WSAECONNABORTED, WSAECONNREFUSED다.
//! - **논블로킹 connect.** 맺어졌는지는 쓰기 이벤트를 받은 뒤에 `take_error`와 `peer_addr`로 확인한다
//!   ([`net::TcpStream::connect`]). Windows에서는 맺어지는 중인 소켓의 `peer_addr`가 오류 없이
//!   주소를 돌려주므로, 쓰기 이벤트를 받기 전에 물으면 맺어진 것으로 잘못 본다.
//! - **오류 번호.** `std::io::Error::raw_os_error`의 값은 OS마다 다르다. `ErrorKind`로 견준다.
//! - **CPU 고정.** [`Placement::Cpus`]와 [`Placement::Auto`]로 스레드를 CPU에 고정하는 것은 Linux와
//!   Windows에서만 된다. macOS에서는 스레드가 고정되지 않은 채로 돈다. CPU 번호를 매기는 법도 OS마다
//!   다르다([`Placement`]). [`Placement::Auto`]는 CPU 배치를 Linux에서는 sysfs(`/sys/devices/system`)에서,
//!   Windows에서는 `GetLogicalProcessorInformationEx`로 읽는다. 이 크레이트에서 `unsafe` 코드는 고정과
//!   CPU 배치 읽기에 쓰는 OS 호출에만 있다.

#![deny(unsafe_code)]
#![warn(missing_docs)]

#[cfg(not(any(unix, windows)))]
compile_error!("corgio supports Unix (epoll, kqueue) and Windows (IOCP) only");

mod affinity;
mod builder;
pub mod completion;
mod driver;
mod handle;
mod handler;
mod interest;
mod listen;
pub mod net;
mod raw;
#[cfg(feature = "rt")]
pub mod rt;
mod runtime;
mod shares;
mod slab;
mod sources;
mod timers;
#[cfg(feature = "tls")]
pub mod tls;
mod topology;

pub use builder::{Balance, Builder, Io, Numa, Placement};
pub use handle::{Handle, SendError};
pub use handler::{Context, Handler};
pub use interest::Interest;
pub use raw::Source;
pub use runtime::Runtime;
pub use shares::{Group, DEFAULT_SHARE, MAX_SHARE};
pub use sources::{Id, Ready};
pub use timers::TimerId;

// README의 예제를 문서 테스트로 컴파일하고 실행해, 코드와 어긋나지 않게 한다.
#[cfg(doctest)]
#[doc = include_str!("../../README.md")]
struct ReadmeDoctests;
