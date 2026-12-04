//! 핸들러가 쓰는 TLS 스트림(`tls` 기능).
//!
//! [`TlsStream`]은 런타임이 가진 소켓 하나의 번호([`Sock`](crate::Sock))와 [`rustls`] 세션 하나를
//! 묶는다. 서버 쪽(클라이언트의 TLS를 받는다)과 클라이언트 쪽(상대 서버에 TLS로 붙는다)이 같은 타입이다.
//! 스트림은 소켓을 직접 읽고 쓰지 않는다. 받은 [`Buf`](crate::Buf)를 세션에 넣고, 세션이 만든
//! 암호문을 `Buf`에 담아 [`Context::send`](crate::Context::send)로 보낸다. 그 소켓의 받기
//! ([`recv_once`](crate::Context::recv_once)), 보내기, 쓰기 닫기
//! ([`shutdown_write`](crate::Context::shutdown_write)) 요청은 스트림이 넣고, 모두 만들 때 받은
//! 토큰을 싣는다. 스트림은 [`Context`](crate::Context)의 공개 API로 요청을 넣고 버퍼를 다룬다.
//!
//! # 핸들러가 지킬 것
//!
//! 1. **시작과 완료 넘기기.** 만든 뒤 [`start`](TlsStream::start)를 한 번 부른다. 스트림 토큰으로 온 완료는
//!    종류에 따라 넘긴다: `Recv`는 [`on_recv`](TlsStream::on_recv), `Sent`는 [`on_sent`](TlsStream::on_sent),
//!    `Done`은 [`on_done`](TlsStream::on_done). 핸드셰이크는 그 안에서 나아간다. 제한 시간은 핸들러가 타이머로
//!    건다. [`server`](TlsStream::server)·[`client`](TlsStream::client)가 실패하면 [`StartError`]에서 `Sock`을
//!    꺼내 [`close`](crate::Context::close)한다(`?`로 올리면 소켓이 닫히지 않고 남는다).
//! 2. **맺어진 자리에서 읽고 쓰기.** [`Progress::established_now`]면 그 자리에서 [`read`](TlsStream::read)와
//!    미뤄 둔 [`write`](TlsStream::write)를 한다. 핸드셰이크의 마지막 메시지와 함께 온 평문이 이미 세션에
//!    들어 있을 수 있다.
//! 3. **`WouldBlock`까지 읽고 `resume`.** [`Progress::readable`]이면 `read`를
//!    [`WouldBlock`](std::io::ErrorKind::WouldBlock)(또는 끝·오류)까지 하고 [`resume`](TlsStream::resume)을
//!    부른다. 스트림은 세션의 평문이 비고 쥔 암호문이 없을 때만 다음 받기를 걸므로, 그 전에 멈추면 받기
//!    완료가 다시 오지 않는다. 예산 때문에 그 전에 멈추면
//!    [`request_turn`](crate::Context::request_turn)을 걸고,
//!    [`after_completions`](crate::Handler::after_completions)에서 마저 읽은 뒤 `resume`을 부른다.
//! 4. **버퍼가 돌아온 뒤 `resume`.** [`Progress::needs_buffers`]면(또는 `write`·`flush`·`close_write`가
//!    `ENOBUFS`를 돌려주면) 버퍼가 돌아온 뒤(예: `after_completions`에서
//!    [`free_buffers`](crate::Context::free_buffers)` > 0`) `resume`을 부른다. `request_turn`으로
//!    곧바로 다시 해 보면 헛돈다.
//!
//! 끝낼 때는 핸들러가 소켓을 스트림 토큰이 아닌 토큰으로 `close`하고, 그 뒤 스트림 토큰으로 오는 완료(취소)를
//! 계속 넘겨 [`in_flight`](TlsStream::in_flight)가 0이 된 뒤 [`into_parts`](TlsStream::into_parts)로 쥔 암호문
//! `Buf`를 꺼내 돌려준다([`TlsStream`]의 「끝내기」).
//!
//! # 예
//!
//! 아래는 TLS로 받은 바이트를 세고 버리는 서버다. 인증서를 읽어 [`rustls::ServerConfig`]를 만드는 일은
//! 사용자의 몫이다(`examples/redis_relay.rs`에 PEM 파일을 읽는 예가 있다).
//!
//! ```
//! use corgio::tls::rustls::ServerConfig;
//! use corgio::tls::{Progress, TlsStream};
//! use corgio::{Builder, Completion, Context, Handler, Runtime, Sock};
//! use std::collections::HashMap;
//! use std::io::{self, ErrorKind};
//! use std::net::SocketAddr;
//! use std::sync::Arc;
//!
//! // 닫기 요청의 토큰에 더하는 비트. 스트림 토큰(연결 번호)과 겹치지 않는다.
//! const CLOSE: u64 = 1 << 40;
//!
//! struct Conn {
//!     tls: TlsStream,
//!     received: usize,
//!     // 버퍼가 모자라 미룬 일이 있다(4번).
//!     starved: bool,
//!     // 소켓을 닫는 중이다.
//!     closing: bool,
//! }
//!
//! impl Conn {
//!     // 진행 상태를 보고 읽는다. 상대가 끝냈으면 `true`다.
//!     fn apply(&mut self, cx: &mut Context<'_, ()>, progress: Progress) -> io::Result<bool> {
//!         self.starved |= progress.needs_buffers;
//!         if !(progress.established_now || progress.readable) {
//!             return Ok(false);
//!         }
//!         // 2번과 3번: `WouldBlock`까지 읽고 `resume`한다.
//!         let mut buf = [0; 4096];
//!         loop {
//!             match self.tls.read(&mut buf) {
//!                 // 상대가 close_notify로 보내기를 끝냈다.
//!                 Ok(0) => return Ok(true),
//!                 Ok(n) => self.received += n,
//!                 Err(e) if e.kind() == ErrorKind::WouldBlock => {
//!                     let progress = self.tls.resume(cx)?;
//!                     self.starved |= progress.needs_buffers;
//!                     if !progress.readable {
//!                         return Ok(false);
//!                     }
//!                 }
//!                 Err(e) => return Err(e),
//!             }
//!         }
//!     }
//! }
//!
//! /// TLS로 받은 바이트를 세고 버리는 핸들러.
//! struct Discard {
//!     config: Arc<ServerConfig>,
//!     next: u64,
//!     conns: HashMap<u64, Conn>,
//! }
//!
//! impl Discard {
//!     // 진행 상태를 연결에 넘긴다. 상대가 끝냈거나 오류가 나면 소켓을 닫는다.
//!     fn step(&mut self, cx: &mut Context<'_, ()>, id: u64, progress: io::Result<Progress>) {
//!         let Some(conn) = self.conns.get_mut(&id) else { return };
//!         // 닫는 중에 오는 완료(취소)는 스트림에 넘기기만 한다.
//!         if conn.closing {
//!             return;
//!         }
//!         if !matches!(progress.and_then(|p| conn.apply(cx, p)), Ok(false)) {
//!             conn.closing = true;
//!             cx.close(conn.tls.sock(), id | CLOSE);
//!         }
//!     }
//! }
//!
//! impl Handler for Discard {
//!     type Message = ();
//!
//!     fn accepted(&mut self, cx: &mut Context<'_, ()>, _listener: usize, sock: Sock) {
//!         self.next += 1;
//!         let id = self.next;
//!         // 앞서 받아 둔 바이트가 없으므로 prefix는 비어 있다. 연결 번호를 스트림 토큰으로 쓴다.
//!         match TlsStream::server(sock, Arc::clone(&self.config), &[], id) {
//!             Ok(mut tls) => {
//!                 // 1번: 만든 뒤 한 번 시작한다.
//!                 let progress = tls.start(cx);
//!                 let conn = Conn { tls, received: 0, starved: false, closing: false };
//!                 self.conns.insert(id, conn);
//!                 self.step(cx, id, progress);
//!             }
//!             // 시작하지 못하면 돌려받은 소켓을 닫는다.
//!             Err(error) => cx.close(error.into_sock(), CLOSE),
//!         }
//!     }
//!
//!     fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
//!         if token & CLOSE != 0 {
//!             // 닫기가 끝났다. 걸린 요청의 취소는 이미 다 왔으므로 쥔 버퍼를 꺼내 돌려준다.
//!             if let Some(conn) = self.conns.remove(&(token & !CLOSE)) {
//!                 if let (_, _, Some(buf)) = conn.tls.into_parts() {
//!                     cx.release(buf);
//!                 }
//!             }
//!             return;
//!         }
//!         let Some(conn) = self.conns.get_mut(&token) else { return };
//!         // 1번: 스트림 토큰으로 온 완료를 종류에 따라 넘긴다.
//!         let progress = match completion {
//!             Completion::Recv(result, _) => conn.tls.on_recv(cx, result),
//!             Completion::Sent(result) => Ok(conn.tls.on_sent(cx, result)),
//!             Completion::Done(result) => conn.tls.on_done(cx, result).map(|()| Progress::default()),
//!         };
//!         self.step(cx, token, progress);
//!     }
//!
//!     fn after_completions(&mut self, cx: &mut Context<'_, ()>) {
//!         // 4번: 버퍼가 돌아왔으면 미룬 일을 `resume`으로 마저 한다.
//!         let starved: Vec<u64> = self
//!             .conns
//!             .iter()
//!             .filter(|(_, conn)| conn.starved && !conn.closing)
//!             .map(|(id, _)| *id)
//!             .collect();
//!         for id in starved {
//!             if cx.free_buffers() == 0 {
//!                 break;
//!             }
//!             let conn = self.conns.get_mut(&id).expect("listed above");
//!             conn.starved = false;
//!             let progress = conn.tls.resume(cx);
//!             self.step(cx, id, progress);
//!         }
//!     }
//! }
//!
//! fn serve(config: Arc<ServerConfig>, addr: SocketAddr) -> io::Result<Runtime<()>> {
//!     Builder::new().listen(addr).start(move |_cx| Discard {
//!         config: Arc::clone(&config),
//!         next: 0,
//!         conns: HashMap::new(),
//!     })
//! }
//! # let _ = serve;
//! ```
//!
//! # rustls와 암호화 백엔드
//!
//! `corgio`가 쓰는 `rustls`를 [`rustls`]로 다시 내보낸다. 설정([`rustls::ServerConfig`],
//! [`rustls::ClientConfig`]), 이름([`rustls::pki_types::ServerName`]), 세션([`rustls::Connection`])은
//! 이 버전의 것을 써야 한다. 이 타입들은 공개 API의 일부라서, `rustls`의 호환이 깨지는 버전이 바뀌면
//! `corgio`에도 호환이 깨지는 변경이다.
//!
//! 기능 이름은 `rustls`의 것을 그대로 잇는다. 모두 기본으로 꺼져 있다.
//!
//! - `tls`: 이 모듈을 켠다. 아래 암호화 백엔드 기능이 함께 켜므로 보통 따로 적지 않는다.
//! - `aws-lc-rs`: 암호화 백엔드로 aws-lc-rs를 쓴다. 빌드에 C 컴파일러가 필요하다. Windows(x86-64)에서
//!   aws-lc-rs는 어셈블러 NASM도 쓰는데, 없어도 빌드된다. `rustls`의 이 기능이 aws-lc-rs의
//!   `prebuilt-nasm`을 켜 두어서, NASM이 없으면 크레이트에 든 미리 어셈블한 목적 파일을 쓴다.
//!   `rustls`의 기본값처럼 `prefer-post-quantum`도 켜서, TLS 1.3 키 교환에서 양자내성 하이브리드 그룹
//!   `X25519MLKEM768`을 가장 먼저 고른다.
//! - `ring`: 암호화 백엔드로 ring을 쓴다. 빌드에 C 컴파일러가 필요하다.
//!   ring에는 ML-KEM이 없어 양자내성 키 교환을 하지 않는다.
//! - `tls12`: TLS 1.2를 쓸 수 있게 한다. 끄면 TLS 1.3만 남는다. 이 기능만으로는 이 모듈이 켜지지 않는다.
//! - `logging`: `rustls`가 `log` 크레이트로 기록을 남긴다. 이 기능만으로는 이 모듈이 켜지지 않는다.
//!
//! `ServerConfig::builder()`와 `ClientConfig::builder()`는 프로세스의 기본 암호화 백엔드를 쓴다. 암호화
//! 백엔드 기능이 하나만 켜져 있으면 그것이 기본 암호화 백엔드다. 둘 다 켜져 있거나 둘 다 꺼져 있으면 프로그램이
//! [`rustls::crypto::CryptoProvider::install_default`]로 정해 두어야 하고, 그러지 않으면 `builder()`가
//! 패닉한다.

#![forbid(unsafe_code)]

mod error;
mod stream;

pub use error::StartError;
pub use stream::{Progress, TlsStream};

/// [`TlsStream`]을 만들 때 걸리는 버퍼 한도(64 KiB). [`TlsStream::set_buffer_limit`]으로 바꾼다.
pub const DEFAULT_BUFFER_LIMIT: usize = 64 * 1024;

/// `corgio`가 쓰는 `rustls`. 설정과 세션 타입은 이 버전의 것을 써야 한다.
pub use rustls;
