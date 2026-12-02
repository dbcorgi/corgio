//! [`corgio`] 위의 async/await 층. 쓰고 싶을 때만 쓰는 별도 크레이트이고, 쓰지 않으면 `corgio`는
//! 그대로다.
//!
//! `corgio`는 핸들러의 콜백으로 이벤트를 전한다. 이 크레이트는 그 콜백을 받는 핸들러 하나(실행기)를
//! 스레드마다 두고, 그 위에서 태스크를 돌린다. 스레드의 이벤트 루프와 그룹의 몫 계산, 타이머, 연결을
//! 받아 스레드에 맡기는 일은 모두 `corgio`의 것을 그대로 쓴다. 그래서 `corgio`의 모델이 그대로
//! 남는다.
//!
//! - 태스크는 그것을 만든 스레드에서만 돈다. 다른 스레드로 옮겨지지 않으므로 future는 `Send`가
//!   아니어도 되고, 태스크 안의 상태는 잠글 필요가 없다.
//! - 연결은 그것을 처음 기다린 태스크의 스레드에서 끝까지 처리된다.
//! - 태스크는 한 번의 poll에서 차례 예산([`corgio::Builder::turn_budget`])만큼의 바이트만 소켓으로
//!   옮기고 같은 스레드의 다른 태스크에 차례를 넘긴다([`TcpStream`]).
//! - 태스크를 그룹([`Group`])에 넣으면 스레드의 시간이 그룹의 몫에 비례해 나뉜다.
//! - 일이 없는 스레드는 잔다.
//!
//! 이 크레이트는 `corgio`에만 기대고(`tls` 기능을 켜면 `corgio-tls`에도 기댄다), `unsafe` 코드가 없다.
//!
//! # 기능
//!
//! - `tls`(기본으로 꺼져 있음): [`TcpStream`] 위의 TLS 연결인 `tls::TlsStream`을 더한다. 암호화
//!   백엔드는 aws-lc-rs다(`corgio-tls`의 기본 백엔드).
//! - `tls-ring`(기본으로 꺼져 있음): `tls`와 같되 암호화 백엔드가 ring이다.
//!
//! 둘 다 `corgio-tls`의 TLS 1.2와 로그 기능을 함께 켠다. 둘을 함께 켜면 프로세스의 기본 백엔드가 정해지지
//! 않아, 프로그램이 `rustls::crypto::CryptoProvider::install_default`로 정해 두지 않으면
//! `ServerConfig::builder()`와 `ClientConfig::builder()`가 패닉한다.
//!
//! # 쓰는 법
//!
//! [`start`]에 `corgio`의 [`Builder`]와 시작 함수를 준다. 시작 함수는 스레드마다 한
//! 번씩 불려 그 스레드의 첫 태스크가 될 future를 돌려준다. 연결은 [`accept`]로 받고, 연결마다
//! [`spawn`]으로 태스크를 만든다.
//!
//! ```
//! use corgio::Builder;
//! use corgio_async::{accept, spawn, TcpStream};
//! use std::io::{Read, Write};
//!
//! // 받은 바이트를 그대로 돌려보낸다. 상대가 보내기를 끝내면 끝난다.
//! async fn echo(stream: TcpStream) -> std::io::Result<()> {
//!     let mut buf = [0; 4096];
//!     loop {
//!         let n = stream.read(&mut buf).await?;
//!         if n == 0 {
//!             return Ok(());
//!         }
//!         stream.write_all(&buf[..n]).await?;
//!     }
//! }
//!
//! # fn main() -> std::io::Result<()> {
//! let builder = Builder::new()
//!     .threads(2)
//!     .listen("127.0.0.1:0".parse().unwrap());
//! // 시작 함수는 스레드마다 불린다. 스레드마다 받는 태스크가 하나씩 생긴다.
//! let runtime = corgio_async::start(builder, |_thread| async {
//!     loop {
//!         if let Ok((stream, _peer)) = accept(0).await {
//!             // 손잡이를 버려도 태스크는 계속 돈다.
//!             spawn(echo(stream));
//!         }
//!     }
//! })?;
//!
//! let mut client = std::net::TcpStream::connect(runtime.local_addrs()[0])?;
//! client.write_all(b"hello")?;
//! let mut reply = [0; 5];
//! client.read_exact(&mut reply)?;
//! assert_eq!(&reply, b"hello");
//!
//! runtime.stop();
//! runtime.join()
//! # }
//! ```
//!
//! # 태스크 안에서 지킬 것
//!
//! 태스크가 `.await`에서 기다리는 동안에만 같은 스레드의 다른 태스크가 돈다. 그래서 태스크 안에서
//! 막히는 호출(블로킹 I/O, 긴 계산, 잠금 대기)을 하면 그 스레드의 모든 연결이 기다린다. `corgio`의
//! 핸들러가 지킬 것과 같다([`corgio::Handler`]).
//!
//! 이 크레이트의 함수와 타입은 [`start`]로 띄운 런타임의 스레드에서만 쓴다. 다른 곳에서 쓰면
//! 패닉한다.
//!
//! # 패닉
//!
//! 태스크가 패닉하면 그 태스크만 끝난다. 패닉은 그 태스크의 [`JoinHandle`]에
//! [`JoinError`]로 전해지고([`JoinError::is_panic`]), 같은 스레드의 다른 태스크와 런타임은 계속
//! 돈다(tokio와 같다).
//! 손잡이를 버렸더라도 패닉은 표준 패닉 훅이 이미 찍었으므로 조용히 사라지지 않는다. 태스크의 패닉이
//! 런타임을 멈추게 하려면 [`start_with`]에 [`PanicPolicy::Stop`]을 담은 [`Options`]를 준다.
//!
//! # 아직 없는 것
//!
//! 다른 생태계의 I/O 트레이트(`futures-io`, tokio) 구현은 아직 없다.
//! 다른 태스크에 차례를 넘기기만 하는 함수(`yield_now`)와 그룹을 없애거나 몫을 바꾸는 함수도 없다.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod budget;
mod executor;
mod group;
mod net;
mod slab;
pub mod sync;
mod task;
#[cfg(test)]
mod tests;
mod time;
#[cfg(any(feature = "tls", feature = "tls-ring"))]
pub mod tls;

pub use executor::Wakeup;
pub use group::{create_group, Group};
pub use net::{accept, TcpStream};
pub use task::{spawn, spawn_in, JoinError, JoinHandle};
pub use time::{interval, sleep, sleep_until, timeout, Elapsed, Interval, Sleep, Timeout};

use corgio::{Builder, Runtime};
use executor::Executor;
use std::future::Future;
use std::io;

/// 시작 함수가 받는, 자기가 불린 스레드의 정보.
#[derive(Clone, Copy, Debug)]
pub struct ThreadInfo {
    thread: usize,
    threads: usize,
}

impl ThreadInfo {
    /// 이 스레드의 번호. 0부터 [`threads`](ThreadInfo::threads) - 1까지다.
    pub fn thread(&self) -> usize {
        self.thread
    }

    /// 런타임의 스레드 수.
    pub fn threads(&self) -> usize {
        self.threads
    }
}

/// 태스크가 패닉했을 때 할 일.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PanicPolicy {
    /// 그 태스크만 끝낸다. 패닉은 그 태스크의 [`JoinHandle`]에 [`JoinError`]로 전해지고
    /// ([`JoinError::is_panic`]), 다른 태스크와 런타임은 계속 돈다. 기본값이다.
    ///
    /// 런타임이 멈출 때 버려지는 태스크가 패닉해도(그 안의 값의 `Drop`) 런타임 밖으로 나가지 않는다.
    #[default]
    Isolate,
    /// 런타임을 멈춘다. `corgio`의 핸들러가 패닉했을 때와 같다: 그 스레드가 끝나고, 런타임 전체가
    /// 멈추고, [`Runtime::join`]이 그 패닉을 다시 일으킨다.
    ///
    /// 패닉한 태스크의 스레드는 남은 태스크를 모두 버린 뒤에 끝난다. 그때 다른 태스크가 또 패닉해도
    /// (그 안의 값의 `Drop`) [`Runtime::join`]에 닿는 것은 처음 패닉이다.
    Stop,
}

/// [`start_with`]에 주는 설정. [`Options::new`]로 기본값을 만들고 고칠 것만 고친다.
///
/// ```
/// use corgio_async::{Options, PanicPolicy};
///
/// let options = Options::new().panic(PanicPolicy::Stop);
/// # let _ = options;
/// ```
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct Options {
    panic: PanicPolicy,
}

impl Options {
    /// 기본 설정: 태스크의 패닉은 그 태스크만 끝낸다([`PanicPolicy::Isolate`]).
    pub fn new() -> Options {
        Options::default()
    }

    /// 태스크가 패닉했을 때 할 일.
    pub fn panic(mut self, policy: PanicPolicy) -> Options {
        self.panic = policy;
        self
    }
}

/// 런타임을 시작하고, 스레드마다 `main`이 돌려준 future를 그 스레드의 첫 태스크로 돌린다. 태스크의
/// 패닉은 그 태스크만 끝낸다([`PanicPolicy::Isolate`]). 기본 설정([`Options::new`])으로
/// [`start_with`]를 부르는 것과 같다.
///
/// 스레드 수, 리슨 소켓, 차례 예산 같은 설정은 `builder`에 준다. `main`은 스레드마다 그 스레드에서 한
/// 번씩 불린다. `main` 안에서(future를 돌려주기 전에) 이 크레이트의 [`spawn`]과 [`create_group`]을
/// 쓸 수 있다. 돌려준 future는 기본 그룹([`Group::default`])의 태스크가 된다.
///
/// 첫 태스크가 끝나도 런타임은 멈추지 않는다. 멈추려면 돌려받은 [`Runtime`]의
/// [`stop`](Runtime::stop)이나 그 [손잡이](Runtime::handle)의 `stop`을 부른다. 런타임이 멈추면 아직
/// 끝나지 않은 태스크는 그 스레드에서 버려진다.
///
/// # Errors
///
/// [`Builder::start`]의 오류를 그대로 돌려준다.
///
/// # Panics
///
/// `main`이 패닉하면 `corgio`의 핸들러를 만드는 함수가 패닉한 것과 같다. 런타임이 멈추고
/// [`Runtime::join`]이 그 패닉을 다시 일으킨다.
pub fn start<F, Fut>(builder: Builder, main: F) -> io::Result<Runtime<Wakeup>>
where
    F: Fn(ThreadInfo) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + 'static,
{
    start_with(builder, Options::new(), main)
}

/// [`start`]와 같되, 이 층의 설정을 `options`로 준다.
pub fn start_with<F, Fut>(
    builder: Builder,
    options: Options,
    main: F,
) -> io::Result<Runtime<Wakeup>>
where
    F: Fn(ThreadInfo) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + 'static,
{
    let panic = options.panic;
    builder.start(move |cx| {
        let info = ThreadInfo {
            thread: cx.thread(),
            threads: cx.threads(),
        };
        Executor::new(cx, panic, || main(info))
    })
}
