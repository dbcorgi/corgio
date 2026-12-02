//! [`corgio`] 핸들러가 쓰는 TLS 스트림. [`rustls`]의 준비 이벤트 기반 API(`read_tls`,
//! `write_tls`, `process_new_packets`) 위에 얹었다.
//!
//! [`TlsStream`]은 핸들러가 가진 논블로킹 소켓 하나와 TLS 세션 하나를 묶는다. 서버 쪽(클라이언트의
//! TLS를 받는다)과 클라이언트 쪽(백엔드 서버에 TLS로 붙는다)이 같은 타입이다. 런타임에 등록하는 것은
//! 여전히 소켓이고, 이벤트를 받은 핸들러가 스트림의 메서드를 부른다. 스트림은 런타임을 모른다.
//!
//! # 쓰는 법
//!
//! 핸들러가 지킬 것은 [`TlsStream`]에 적혀 있다. 줄이면 이렇다.
//!
//! - 만든 뒤 바로, 그리고 기다리던 이벤트가 올 때마다 [`TlsStream::handshake`]를 불러 `true`가 될 때까지
//!   핸드셰이크를 끝낸다. 제한 시간은 핸들러가 타이머로 건다.
//! - `true`가 되면 그 자리에서 읽기와 쓰기를 한 번씩 해 본다.
//! - 읽기 이벤트에는 `WouldBlock`까지 읽거나 차례를 요청한다(소켓과 같은 규칙이다).
//! - 쓰기 이벤트에는 [`flush`](std::io::Write::flush)를 부른다.
//! - `WouldBlock`을 돌려준 호출은 그 방향의 이벤트가 올 때까지 다시 부르지 않는다. Windows에서는 이것을
//!   어기면 스레드가 헛돈다.
//! - 보내기를 끝낼 때는 [`TlsStream::close_write`]를 부른다.
//!
//! 아래는 TLS로 받은 바이트를 세고 버리는 서버다. 인증서를 읽어 [`rustls::ServerConfig`]를 만드는 일은
//! 사용자의 몫이다(`examples/redis_relay.rs`에 PEM 파일을 읽는 예가 있다).
//!
//! ```
//! use corgio::mio::net::TcpStream;
//! use corgio::mio::Interest;
//! use corgio::{Builder, Context, Handler, Id, Ready, Runtime};
//! use corgio_tls::rustls::ServerConfig;
//! use corgio_tls::TlsStream;
//! use std::collections::HashMap;
//! use std::io::{self, ErrorKind, Read, Write};
//! use std::net::SocketAddr;
//! use std::sync::Arc;
//!
//! struct Conn {
//!     tls: TlsStream,
//!     established: bool,
//!     received: usize,
//!     // 소켓의 읽기와 쓰기를 해 볼 만한가. `WouldBlock`을 받은 쪽은 내려 두고, 그 방향의 이벤트가 오면
//!     // 올린다.
//!     readable: bool,
//!     writable: bool,
//! }
//!
//! // 한 차례가 어떻게 끝났는지.
//! enum Turn {
//!     // 소켓의 다음 이벤트를 기다린다.
//!     Wait,
//!     // 차례 예산을 다 썼다. 차례를 요청해야 한다.
//!     Yield,
//!     // 양쪽이 보내기를 끝냈다.
//!     Closed,
//! }
//!
//! impl Conn {
//!     // 쓰기 이벤트의 몫: 소켓이 받지 않아 세션에 남은 암호문을 내보낸다.
//!     fn flush(&mut self) -> io::Result<()> {
//!         match self.tls.flush() {
//!             // 아직 다 받지 않는다. 다음 쓰기 이벤트를 기다린다.
//!             Err(e) if e.kind() == ErrorKind::WouldBlock => self.writable = false,
//!             result => result?,
//!         }
//!         Ok(())
//!     }
//!
//!     fn pump(&mut self, mut budget: usize) -> io::Result<Turn> {
//!         if !self.established {
//!             // 답을 소켓이 받지 않았으면 쓰기 이벤트가, 아니면 읽기 이벤트가 와야 핸드셰이크가 나아간다.
//!             // 기다리던 이벤트가 오기 전에는 다시 부르지 않는다.
//!             let waits_for_write = self.tls.interest().is_writable();
//!             if (waits_for_write && !self.writable) || (!waits_for_write && !self.readable) {
//!                 return Ok(Turn::Wait);
//!             }
//!             if !self.tls.handshake()? {
//!                 if self.tls.interest().is_writable() {
//!                     self.writable = false;
//!                 } else {
//!                     self.readable = false;
//!                 }
//!                 return Ok(Turn::Wait);
//!             }
//!             // 돌아가지 않고 아래에서 바로 읽어 본다. 핸드셰이크와 함께 온 평문에는 이벤트가 다시
//!             // 오지 않는다.
//!             self.established = true;
//!         }
//!         let mut buf = [0; 4096];
//!         loop {
//!             if budget == 0 {
//!                 return Ok(Turn::Yield);
//!             }
//!             // 읽을 것이 없었다면 읽기 이벤트가 오기 전에는 다시 읽지 않는다.
//!             if !self.readable {
//!                 return Ok(Turn::Wait);
//!             }
//!             let max = budget.min(buf.len());
//!             match self.tls.read(&mut buf[..max]) {
//!                 // 상대가 close_notify로 보내기를 끝냈다. 이쪽도 끝낸다. 암호문이 남았으면 쓰기
//!                 // 이벤트에 부르는 flush가 FIN까지 내보낸다. 그 뒤에 읽기는 다시 0을 돌려주므로
//!                 // 이리로 와서 끝난다.
//!                 Ok(0) => {
//!                     return match self.tls.close_write() {
//!                         Ok(()) => Ok(Turn::Closed),
//!                         Err(e) if e.kind() == ErrorKind::WouldBlock => Ok(Turn::Wait),
//!                         Err(e) => Err(e),
//!                     };
//!                 }
//!                 Ok(n) => {
//!                     self.received += n;
//!                     budget -= n;
//!                 }
//!                 Err(e) if e.kind() == ErrorKind::WouldBlock => {
//!                     self.readable = false;
//!                     return Ok(Turn::Wait);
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
//!     conns: HashMap<Id, Conn>,
//! }
//!
//! impl Discard {
//!     // `flush`면 일하기 전에 세션에 남은 암호문을 내보낸다.
//!     fn pump(&mut self, cx: &mut Context<'_, ()>, id: Id, flush: bool) {
//!         let Some(conn) = self.conns.get_mut(&id) else { return };
//!         let flushed = if flush { conn.flush() } else { Ok(()) };
//!         match flushed.and_then(|()| conn.pump(cx.turn_budget())) {
//!             Ok(Turn::Wait) => {}
//!             Ok(Turn::Yield) => cx.request_turn(id),
//!             // 끝났거나 오류가 났다. 등록을 해제하고 나서 스트림을 버린다.
//!             Ok(Turn::Closed) | Err(_) => {
//!                 if let Some(mut conn) = self.conns.remove(&id) {
//!                     let _ = cx.deregister(id, conn.tls.socket_mut());
//!                 }
//!             }
//!         }
//!     }
//! }
//!
//! impl Handler for Discard {
//!     type Message = ();
//!
//!     fn accepted(
//!         &mut self,
//!         cx: &mut Context<'_, ()>,
//!         _listener: usize,
//!         stream: TcpStream,
//!         _peer: SocketAddr,
//!     ) {
//!         // 앞서 읽어 둔 바이트가 없으므로 prefix는 비어 있다.
//!         let Ok(mut tls) = TlsStream::server(stream, Arc::clone(&self.config), &[]) else {
//!             return;
//!         };
//!         // 읽기와 쓰기 이벤트를 함께 받는다.
//!         let both = Interest::READABLE | Interest::WRITABLE;
//!         if let Ok(id) = cx.register(tls.socket_mut(), both) {
//!             let conn = Conn {
//!                 tls,
//!                 established: false,
//!                 received: 0,
//!                 // 아직 막힌 적이 없다.
//!                 readable: true,
//!                 writable: true,
//!             };
//!             self.conns.insert(id, conn);
//!             // 이벤트를 기다리지 않고 핸드셰이크를 한 번 해 본다.
//!             self.pump(cx, id, false);
//!         }
//!     }
//!
//!     // 이 예제는 그룹을 만들지 않으므로 같은 번호의 차례와 이벤트가 붙어 오지 않는다. 그룹을 만든
//!     // 스레드에서는 붙어 올 수 있고, 그때 예산을 두 번 쓰지 않는 법은 `Handler::ready`에 적혀 있다.
//!     fn ready(&mut self, cx: &mut Context<'_, ()>, id: Id, ready: Ready) {
//!         // 이벤트가 알려 준 방향은 다시 해 볼 만하다.
//!         if let Some(conn) = self.conns.get_mut(&id) {
//!             conn.readable |= ready.is_readable();
//!             conn.writable |= ready.is_writable();
//!         }
//!         // 쓰기 이벤트에는 flush부터 한다.
//!         self.pump(cx, id, ready.is_writable());
//!     }
//!
//!     fn turn(&mut self, cx: &mut Context<'_, ()>, id: Id) {
//!         self.pump(cx, id, false);
//!     }
//! }
//!
//! fn serve(config: Arc<ServerConfig>, addr: SocketAddr) -> io::Result<Runtime<()>> {
//!     Builder::new().listen(addr).start(move |_cx| Discard {
//!         config: Arc::clone(&config),
//!         conns: HashMap::new(),
//!     })
//! }
//! # let _ = serve;
//! ```
//!
//! # rustls와 암호화 백엔드
//!
//! 이 크레이트가 쓰는 `rustls`를 [`rustls`]로 다시 내보낸다. 설정([`rustls::ServerConfig`],
//! [`rustls::ClientConfig`]), 이름([`rustls::pki_types::ServerName`]), 세션([`rustls::Connection`])은
//! 이 버전의 것을 써야 한다. 이 타입들은 공개 API의 일부라서, `rustls`의 호환이 깨지는 버전이 바뀌면
//! 이 크레이트에도 호환이 깨지는 변경이다.
//!
//! 기능은 `rustls`의 것을 그대로 잇는다.
//!
//! - `aws-lc-rs`(기본): 암호화 백엔드로 aws-lc-rs를 쓴다. 빌드에 C 컴파일러가 필요하다. Windows(x86-64)에서
//!   aws-lc-rs는 어셈블러 NASM도 쓰는데, 없어도 빌드된다. `rustls`의 이 기능이 aws-lc-rs의
//!   `prebuilt-nasm`을 켜 두어서, NASM이 없으면 크레이트에 든 미리 어셈블한 목적 파일을 쓴다.
//! - `ring`: 암호화 백엔드로 ring을 쓴다. 빌드에 C 컴파일러가 필요하다.
//! - `tls12`(기본): TLS 1.2를 쓸 수 있게 한다. 끄면 TLS 1.3만 남는다.
//! - `logging`(기본): `rustls`가 `log` 크레이트로 기록을 남긴다.
//!
//! `ServerConfig::builder()`와 `ClientConfig::builder()`는 프로세스의 기본 암호화 백엔드를 쓴다. 암호화
//! 백엔드 기능이 하나만 켜져 있으면 그것이 기본 암호화 백엔드다. 둘 다 켜져 있거나 둘 다 꺼져 있으면 프로그램이
//! [`rustls::crypto::CryptoProvider::install_default`]로 정해 두어야 하고, 그러지 않으면 `builder()`가
//! 패닉한다.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod error;
mod stream;

pub use error::StartError;
pub use stream::{TlsStream, DEFAULT_BUFFER_LIMIT};

/// 이 크레이트가 쓰는 `rustls`. 설정과 세션 타입은 이 버전의 것을 써야 한다.
pub use rustls;
