//! TLS: [`TlsStream`]. `tls` 기능을 켜야 있다.
//!
//! [`corgio_tls::TlsStream`]을 [`TcpStream`]의 등록 위에서 돌린다. 소켓의 준비 이벤트는 실행기가 TLS
//! 스트림에 그대로 알리고(`corgio_tls::TlsStream::ready`), 스트림이 `WouldBlock`을 돌려준 방향만
//! 기다린다. 그래서 `corgio-tls`의 "핸들러가 지킬 것"은 이 층이 지키고, 쓰는 쪽은 신경 쓰지 않는다.
//!
//! ```
//! use corgio::Builder;
//! use corgio_async::tls::rustls::ServerConfig;
//! use corgio_async::tls::TlsStream;
//! use corgio_async::{accept, spawn};
//! use std::sync::Arc;
//!
//! // TLS로 받은 바이트를 그대로 돌려보낸다.
//! async fn echo(stream: corgio_async::TcpStream, config: Arc<ServerConfig>) -> std::io::Result<()> {
//!     // 평문 단계가 없으므로 앞서 읽어 둔 TLS 바이트(prefix)는 없다.
//!     let tls = TlsStream::server(stream, config, &[]).await?;
//!     let mut buf = [0; 4096];
//!     loop {
//!         let n = tls.read(&mut buf).await?;
//!         if n == 0 {
//!             // 상대가 close_notify로 보내기를 끝냈다. 이쪽도 끝낸다.
//!             return tls.close_write().await;
//!         }
//!         tls.write_all(&buf[..n]).await?;
//!     }
//! }
//!
//! fn serve(config: Arc<ServerConfig>) -> std::io::Result<corgio::Runtime<corgio_async::Wakeup>> {
//!     let builder = Builder::new().listen("127.0.0.1:0".parse().unwrap());
//!     corgio_async::start(builder, move |_thread| {
//!         let config = Arc::clone(&config);
//!         async move {
//!             loop {
//!                 if let Ok((stream, _peer)) = accept(0).await {
//!                     spawn(echo(stream, Arc::clone(&config)));
//!                 }
//!             }
//!         }
//!     })
//! }
//! # let _ = serve;
//! ```

use crate::budget;
use crate::net::{Side, TcpStream};
use corgio_tls::rustls::pki_types::ServerName;
use corgio_tls::rustls::{ClientConfig, Connection, ServerConfig};
use std::fmt;
use std::future::poll_fn;
use std::io::{self, ErrorKind, Read, Write};
use std::net::SocketAddr;
#[cfg(test)]
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;

/// `corgio-tls`가 쓰는 `rustls`. 설정과 이름 타입은 이 버전의 것을 써야 한다.
pub use corgio_tls::rustls;

/// 태스크가 쓰는 TLS 연결. [`server`](TlsStream::server)나 [`client`](TlsStream::client)로
/// [`TcpStream`] 위에서 핸드셰이크를 끝내고 얻는다.
///
/// [`TcpStream`]과 같은 규칙을 따른다: 만든 스레드를 떠나지 못하고, 같은 방향(읽기, 또는 쓰기)은 한
/// 번에 한 태스크만 기다리며, 읽거나 쓴 평문 바이트는 태스크의 차례 예산에서 깎인다. 읽기와 쓰기는
/// `&self`를 받으므로 한 태스크가 읽는 동안 다른 태스크가 쓸 수 있다.
///
/// 읽다가 세션이 만든 답(경보)은 읽는 호출이 소켓에 써 보고, 소켓이 받지 않으면 쓰기 이벤트가 올 때
/// 실행기가 내보낸다. 그래서 읽는 태스크는 쓰는 태스크가 없어도 쓰기 방향을 기다리지 않는다. 다만 TLS
/// 1.3에서 상대가 요청한 키 갱신의 답은 `rustls`가 세션에 쥐고 있다가 이쪽이 다음에 보내는 레코드(쓴
/// 평문, `close_notify`)와 함께 내보낸다. 이쪽이 아무것도 보내지 않는 동안에는 나가지 않는다.
///
/// 값을 버리면 `close_notify`도, 아직 소켓에 쓰지 못한 암호문도 나가지 않고 소켓이 닫힌다. 보내기를
/// 깔끔히 끝내려면 [`close_write`](TlsStream::close_write)를 기다린다.
///
/// # 오류
///
/// `corgio_tls::TlsStream`과 같다: TLS 오류는 [`InvalidData`](ErrorKind::InvalidData)에 싸인
/// [`rustls::Error`]이고, 상대가 `close_notify` 없이 TCP를 닫았으면
/// [`UnexpectedEof`](ErrorKind::UnexpectedEof)다. `WouldBlock`이 아닌 오류를 돌려준 스트림은 버린다.
///
/// # 취소 안전성
///
/// - [`read`](TlsStream::read), [`write`](TlsStream::write): 안전하다. 버려진 future는 평문을 읽거나
///   받지 않았다.
/// - [`flush`](TlsStream::flush), [`close_write`](TlsStream::close_write): 안전하다. 다시 부르면
///   남은 일을 이어서 한다.
/// - [`write_all`](TlsStream::write_all): 안전하지 않다. 앞부분만 받고 버려졌을 수 있다.
/// - [`server`](TlsStream::server), [`client`](TlsStream::client): 버리면 연결이 닫힌다.
pub struct TlsStream {
    stream: TcpStream,
}

impl TlsStream {
    /// 수락한 연결 위에서 TLS 서버 쪽 핸드셰이크를 끝낸다.
    ///
    /// `prefix`는 TLS를 시작하기 전에 소켓에서 이미 읽어 버린, 상대의 TLS 바이트다. 평문으로 시작해
    /// 같은 연결에서 TLS로 넘어가는 프로토콜(STARTTLS, MySQL 등)에서는 마지막 평문과 첫 TLS 바이트가
    /// 한 번의 읽기에 함께 올 수 있다. 그 TLS 바이트를 여기에 주면 소켓의 바이트보다 먼저 세션에
    /// 들어간다. 없으면 `&[]`를 준다(`corgio_tls::TlsStream::server`와 같다).
    ///
    /// 제한 시간은 없다. 핸드셰이크를 끝내지 않는 상대를 막으려면 [`timeout`](crate::timeout)으로
    /// 감싼다.
    ///
    /// # Errors
    ///
    /// 설정으로 세션을 만들지 못했거나(0-RTT 데이터를 받게 한 설정이면
    /// [`InvalidInput`](ErrorKind::InvalidInput)), `prefix`가 TLS로 읽히지 않거나
    /// ([`InvalidData`](ErrorKind::InvalidData)), 핸드셰이크가 실패했으면 그 오류를 돌려준다. 연결은
    /// 닫힌다.
    ///
    /// # Panics
    ///
    /// 런타임의 태스크 밖에서 기다리면 패닉한다.
    pub async fn server(
        stream: TcpStream,
        config: Arc<ServerConfig>,
        prefix: &[u8],
    ) -> io::Result<TlsStream> {
        stream
            .io()
            .start_tls(|socket| corgio_tls::TlsStream::server(socket, config, prefix))?;
        TlsStream::handshake(stream).await
    }

    /// 맺어진 연결 위에서 TLS 클라이언트 쪽 핸드셰이크를 끝낸다. `name`은 상대 인증서에서 확인할
    /// 이름이고, DNS 이름이면 SNI로도 보낸다. `prefix`와 그 밖의 것은 [`server`](TlsStream::server)와
    /// 같다.
    ///
    /// # Errors
    ///
    /// 설정으로 세션을 만들지 못했거나 핸드셰이크가 실패했으면(인증서를 믿을 수 없다, 이름이 다르다
    /// 등) 그 오류를 돌려준다. 연결은 닫힌다.
    ///
    /// # Panics
    ///
    /// 런타임의 태스크 밖에서 기다리면 패닉한다.
    pub async fn client(
        stream: TcpStream,
        config: Arc<ClientConfig>,
        name: ServerName<'static>,
        prefix: &[u8],
    ) -> io::Result<TlsStream> {
        stream
            .io()
            .start_tls(|socket| corgio_tls::TlsStream::client(socket, config, name, prefix))?;
        TlsStream::handshake(stream).await
    }

    // 핸드셰이크를 끝낸다. 막히면 스트림이 알려 주는 방향(`interest`에 쓰기가 들어 있으면 쓰기, 아니면
    // 읽기)을 기다린다.
    async fn handshake(stream: TcpStream) -> io::Result<TlsStream> {
        let io = stream.io();
        poll_fn(|cx| {
            let side = io.with_tls(|tls| match tls.handshake() {
                Ok(true) => Ok(None),
                Ok(false) if tls.interest().is_writable() => Ok(Some(Side::Write)),
                Ok(false) => Ok(Some(Side::Read)),
                Err(error) => Err(error),
            });
            match side {
                Ok(None) => Poll::Ready(Ok(())),
                Ok(Some(side)) => io.poll_wait(cx, side),
                Err(error) => Poll::Ready(Err(error)),
            }
        })
        .await?;
        Ok(TlsStream { stream })
    }

    /// 상대의 주소.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.stream.peer_addr()
    }

    /// 이쪽의 주소.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.stream.io().with_tls(|tls| tls.socket().local_addr())
    }

    /// TLS 세션을 빌려 `f`를 부른다. 핸드셰이크의 결과(프로토콜 버전, ALPN, 상대 인증서, 암호 스위트)를
    /// 여기서 읽는다. 클라이언트가 보낸 SNI는 [`Connection::Server`]의
    /// [`server_name`](rustls::ServerConnection::server_name)에 있다.
    ///
    /// 세션은 `f`가 도는 동안만 빌린다. 빌린 것을 `.await` 너머로 쥘 수 없게 하려는 것이다.
    ///
    /// # Panics
    ///
    /// `f` 안에서 이 스트림의 메서드를 부르면 패닉한다.
    pub fn with_connection<R>(&self, f: impl FnOnce(&Connection) -> R) -> R {
        self.stream.io().with_tls(|tls| f(tls.connection()))
    }

    /// 실행기와 함께 쓰는 소켓의 상태.
    #[cfg(test)]
    pub(crate) fn io(&self) -> &Rc<crate::net::Io> {
        self.stream.io()
    }

    /// 평문을 `buf`에 읽고 읽은 수를 돌려준다. 읽을 것이 올 때까지 기다린다. 0은 상대가
    /// `close_notify`로 보내기를 끝냈다는 뜻이다(`buf`가 비어 있지 않을 때).
    ///
    /// 한 번에 남은 차례 예산까지만 읽는다.
    pub async fn read(&self, buf: &mut [u8]) -> io::Result<usize> {
        let len = buf.len();
        self.poll_plaintext(Side::Read, len, |tls, max| tls.read(&mut buf[..max]))
            .await
    }

    /// `buf`의 앞부분을 평문으로 받아 암호문으로 만들고, 받은 수를 돌려준다. 한 바이트라도 받을 수
    /// 있을 때까지 기다린다. 받은 것이 소켓에 다 나갔다는 뜻은 아니다. 남은 암호문은 쓰기 이벤트가 올 때
    /// 실행기가 내보내고, 다 나가기를 기다리려면 [`flush`](TlsStream::flush)를 기다린다.
    ///
    /// 한 번에 남은 차례 예산까지만 받는다.
    pub async fn write(&self, buf: &[u8]) -> io::Result<usize> {
        self.poll_plaintext(Side::Write, buf.len(), |tls, max| tls.write(&buf[..max]))
            .await
    }

    /// `buf`를 모두 쓴다.
    ///
    /// # Errors
    ///
    /// 쓰기가 실패하면 그 오류를 돌려준다. 그때까지 얼마나 받았는지는 알 수 없다.
    pub async fn write_all(&self, mut buf: &[u8]) -> io::Result<()> {
        while !buf.is_empty() {
            match self.write(buf).await? {
                0 => return Err(ErrorKind::WriteZero.into()),
                n => buf = &buf[n..],
            }
        }
        Ok(())
    }

    /// 세션에 남은 암호문이 소켓으로 다 나갈 때까지 기다린다.
    pub async fn flush(&self) -> io::Result<()> {
        self.poll_ciphertext(Write::flush).await
    }

    /// 보내기를 끝낸다. `close_notify`를 보내고, 그것과 그 앞의 암호문이 소켓으로 다 나간 뒤 TCP FIN을
    /// 보낼 때까지 기다린다. 읽기는 그대로 할 수 있다. 이 뒤의 [`write`](TlsStream::write)는
    /// [`BrokenPipe`](ErrorKind::BrokenPipe) 오류다.
    pub async fn close_write(&self) -> io::Result<()> {
        self.poll_ciphertext(corgio_tls::TlsStream::close_write)
            .await
    }

    // 평문을 옮기는 연산 `op`를 끝날 때까지 한다. `op`는 TLS 스트림과, 이번에 옮겨도 되는 바이트 수의
    // 상한(`len`과 남은 예산 가운데 작은 쪽)을 받는다. `WouldBlock`이면 `side`를 기다린다. 막힌 방향의
    // 이벤트가 오기 전에는 스트림이 소켓을 건드리지 않으므로, 다시 해 보는 일은 헛된 시스템 콜이 아니다.
    async fn poll_plaintext(
        &self,
        side: Side,
        len: usize,
        mut op: impl FnMut(&mut corgio_tls::TlsStream, usize) -> io::Result<usize>,
    ) -> io::Result<usize> {
        let io = self.stream.io();
        poll_fn(|cx| {
            // 예산을 다 썼으면 다른 태스크에 차례를 넘긴다. 스스로 깨워 둔다.
            let budget = budget::remaining();
            if budget == 0 {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            match io.with_tls(|tls| op(tls, len.min(budget))) {
                Ok(n) => {
                    // 0바이트로 끝난 연산도 하나로 센다(`TcpStream`과 같다).
                    budget::charge(n.max(1));
                    Poll::Ready(Ok(n))
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => io.poll_wait(cx, side),
                Err(error) => Poll::Ready(Err(error)),
            }
        })
        .await
    }

    // 암호문을 내보내는 연산 `op`(flush, close_write)를 끝날 때까지 한다. `WouldBlock`이면 쓰기 방향을
    // 기다린다. 옮기는 암호문은 평문을 받을 때 예산에서 이미 깎았으므로 다시 깎지 않는다.
    async fn poll_ciphertext(
        &self,
        mut op: impl FnMut(&mut corgio_tls::TlsStream) -> io::Result<()>,
    ) -> io::Result<()> {
        let io = self.stream.io();
        poll_fn(|cx| match io.with_tls(&mut op) {
            Err(error) if error.kind() == ErrorKind::WouldBlock => io.poll_wait(cx, Side::Write),
            result => Poll::Ready(result),
        })
        .await
    }
}

impl fmt::Debug for TlsStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsStream")
            .field("stream", &self.stream)
            .finish_non_exhaustive()
    }
}
