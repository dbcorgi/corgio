//! 코어마다 스레드 하나, 스레드마다 이벤트 루프 하나인 런타임. [`mio`] 위에서 돌고, 리눅스는 epoll,
//! 맥은 kqueue를 쓴다. 유닉스이면서 포인터가 64비트인 대상만 지원하고, 그 밖의 대상에서는 컴파일되지
//! 않는다.
//!
//! `mio`의 타입([`mio::event::Source`], [`mio::Interest`], [`mio::net::TcpStream`])은 이 크레이트의
//! 공개 API에 들어 있다. 그래서 이 크레이트가 쓰는 `mio`의 주 버전이 바뀌면 이 크레이트에도 호환이
//! 깨지는 변경이다.
//!
//! # 모델
//!
//! - 스레드 N개를 시작할 때 모두 만들고, 도는 동안 늘리거나 줄이지 않는다.
//! - 스레드는 자기 `Poll` 하나를 혼자 쓰며 이벤트 루프 하나를 돈다. 스레드끼리 Poll을 함께 쓰지 않는다.
//! - 연결은 처음 맡은 스레드에서 끝까지 처리된다. 런타임이 연결을 다른 스레드로 옮기는 일(일 훔치기)은
//!   없다. 옮기려면 쓰는 쪽이 메시지에 실어 직접 넘긴다.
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
//! 소켓은 핸들러가 갖고, 런타임은 번호([`Id`])와 소식만 전한다. 핸들러가 지켜야 할 것(에지 트리거,
//! 차례 예산)은 [`Handler`]에 적혀 있다.
//!
//! # 전달에 대한 약속
//!
//! 스레드는 그룹을 만들었는지에 따라 준비 소식과 청한 차례를 다르게 전한다. 그룹을 만들지 않은 스레드는
//! 소식을 Poll에서 받은 자리에서 전하고, 그룹을 만든 스레드는 그 소스의 그룹에 줄 세웠다가 전한다.
//! 어느 쪽에서든 지켜지는 약속은 셋이다.
//!
//! - 살아 있는 등록에 온 준비 소식은 그 번호의 [`Handler::ready`]로 전해진다. 따로 전해지거나, 같은
//!   번호에 나중에 전해지는 소식에 합쳐진다. 등록을 푼 번호로는 전해지지 않는다.
//! - 청한 차례는 그 등록이 살아 있는 동안 [`Handler::turn`]으로 꼭 한 번 전해진다.
//! - 기한이 된 타이머, 메시지, 멈춤은 소식과 차례가 아무리 밀려 있어도 굶지 않는다.
//!
//! 그 밖의 것은 약속이 아니고 두 스레드에서 다르다: 소식이 받은 그 바퀴에 전해지는지, 읽기 소식과 쓰기
//! 소식이 합쳐져 오는지, 같은 번호의 `turn`과 `ready`가 잇달아 불리는지. 자세한 것은
//! [`Handler`](Handler#전달에-대한-약속)에 적혀 있다.
//!
//! 스레드 사이의 일은 [`Handle::send`]로 보내는 메시지로 한다. 아래는 소켓 없이 메시지만 주고받는
//! 가장 작은 예다. 연결을 받아 처리하는 예는 저장소의 `README.md`와 `examples/redis_relay.rs`에 있다.
//!
//! ```
//! use dbcorgi_pool::{Builder, Context, Handler, Id, Ready};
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

#![forbid(unsafe_code)]
#![warn(missing_docs)]

#[cfg(not(unix))]
compile_error!("dbcorgi-pool supports Unix only (Linux epoll, macOS kqueue)");

mod builder;
mod driver;
mod handle;
mod handler;
mod net;
mod runtime;
mod shares;
mod sources;
mod timers;

pub use builder::Builder;
pub use handle::{Handle, SendError};
pub use handler::{Context, Handler};
pub use runtime::Runtime;
pub use shares::{Group, DEFAULT_SHARE, MAX_SHARE};
pub use sources::{Id, Ready};
pub use timers::TimerId;

/// 이 크레이트가 쓰는 `mio`. 소스([`mio::event::Source`], [`mio::net::TcpStream`])와
/// [`mio::Interest`]는 이 버전의 것을 써야 한다. 이 타입들은 공개 API의 일부라서, `mio`의 주 버전이
/// 바뀌면 이 크레이트에도 호환이 깨지는 변경이다.
pub use mio;

// README의 예제를 문서 시험으로 컴파일하고 실행해, 코드와 어긋나지 않게 한다.
#[cfg(doctest)]
#[doc = include_str!("../../README.md")]
struct ReadmeDoctests;
