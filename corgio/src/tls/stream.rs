//! 런타임 버퍼 위의 TLS 스트림 [`TlsStream`]과, 핸들러에 알리는 진행 상태 [`Progress`].

use crate::sock::{no_buffers, Sock};
use crate::tls::error::StartError;
use crate::tls::rustls::pki_types::ServerName;
use crate::tls::rustls::{
    self, ClientConfig, ClientConnection, Connection, ServerConfig, ServerConnection,
};
use crate::tls::DEFAULT_BUFFER_LIMIT;
use crate::{Buf, Context};
use std::io::{self, ErrorKind, Read, Write};
use std::sync::Arc;

#[cfg(test)]
thread_local! {
    /// 평문 줄이 차서 받은 암호문 `Buf`를 쥔 횟수. 그 길을 실제로 탔는지 테스트가 본다.
    pub(crate) static TLS_HELD: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// 쥔 암호문이 있는데 받기를 건 횟수. 늘 0이어야 한다.
    pub(crate) static TLS_RECV_WHILE_HELD: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn count(counter: &'static std::thread::LocalKey<std::cell::Cell<usize>>) {
    counter.with(|count| count.set(count.get() + 1));
}

/// 핸들러에 알리는 진행 상태. [`TlsStream::start`], [`on_recv`](TlsStream::on_recv),
/// [`on_sent`](TlsStream::on_sent), [`resume`](TlsStream::resume)이 돌려준다.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Progress {
    /// 이 호출에서 핸드셰이크가 끝났다. 그 자리에서 [`read`](TlsStream::read)와 미뤄 둔
    /// [`write`](TlsStream::write)를 한다.
    pub established_now: bool,
    /// [`read`](TlsStream::read)로 꺼낼 평문이 있거나, 알릴 끝(`close_notify`, 오류)이 있다. 핸드셰이크가 끝난
    /// 뒤에만 참이다. `read`를 [`WouldBlock`](ErrorKind::WouldBlock)까지 하고
    /// [`resume`](TlsStream::resume)을 부른다.
    pub readable: bool,
    /// 버퍼가 없어 받기나 보내기를 미뤘다. 버퍼가 돌아온 뒤 [`resume`](TlsStream::resume)을 부른다.
    pub needs_buffers: bool,
}

// 보내는 쪽이 어디까지 닫혔는지.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sending {
    // 평문을 받는다.
    Open,
    // close_notify를 세션에 넣었다. 암호문이 다 나가면 쓰기 닫기를 넣는다.
    Closing,
    // 쓰기 닫기를 넣었다.
    Closed,
}

/// 런타임 소켓 하나 위의 TLS 스트림. 서버 쪽([`server`](TlsStream::server))과 클라이언트 쪽
/// ([`client`](TlsStream::client))이 같은 타입이다.
///
/// 스트림은 자기 소켓에 받기([`recv_once`](Context::recv_once)), 보내기([`send`](Context::send)), 쓰기 닫기
/// ([`shutdown_write`](Context::shutdown_write))만 넣고, 모두 만들 때 받은 토큰을 싣는다. 핸들러는 그 토큰으로
/// 온 완료를 `Recv`는 [`on_recv`](TlsStream::on_recv), `Sent`는 [`on_sent`](TlsStream::on_sent), `Done`은
/// [`on_done`](TlsStream::on_done)에 넘긴다. 소켓 닫기([`close`](Context::close))는 핸들러가 다른 토큰으로 한다.
/// 핸들러가 지킬 것 넷은 [모듈 문서](super#핸들러가-지킬-것)에 있다.
///
/// # 받기
///
/// 받기는 한 번 받기로만 걸고, 아래 넷이 모두 맞을 때만 건다. 그래서 스트림 하나가 받기 쪽에서 쥐는 `Buf`는
/// 많아야 1개다(걸린 받기 또는 쥔 암호문 가운데 하나).
///
/// - 쥔 암호문이 없다.
/// - 받기가 걸려 있지 않다.
/// - 세션이 더 받으려 한다(`wants_read`: 평문이 비었고, `close_notify`를 받지 않았고, 핸드셰이크 중이면 보낼
///   암호문이 비었다).
/// - 받기의 끝(EOF, 오류)을 아직 보지 않았다.
///
/// 받은 암호문은 세션에 넣고 처리한다. 세션의 평문 줄(16 KiB)이 차서 더 받지 않으면 남은 `Buf`를 쥐고
/// [`Progress::readable`]을 알린다. 핸들러가 평문을 꺼낸 뒤 부르는 [`resume`](TlsStream::resume)이 쥔 것을
/// 마저 넣는다. 받은 것의 답(핸드셰이크 메시지, 경보, KeyUpdate의 답)은 받은 자리에서 보낸다.
///
/// 상대의 `close_notify` 뒤에 온 바이트는 rustls가 하는 대로 말없이 버린다(RFC 8446 6.1: `close_notify` 뒤의
/// 데이터는 무시한다). 그 뒤로는 받기를 더 걸지 않는다.
///
/// # 보내기
///
/// 세션에 보낼 암호문이 있고 보내는 중이 아니면 [`alloc`](Context::alloc)한 버퍼에 담아 보낸다. 소켓마다
/// 보내기는 하나라는 약속을 이 타입이 지킨다. 덜 보냈으면 나머지를 같은 버퍼로 다시 보낸다. 버퍼가 없으면 보낼
/// 일을 남기고 [`Progress::needs_buffers`]를 알린다.
///
/// 세션이 쌓아 두는 보낼 암호문에는 한도가 있다([`set_buffer_limit`](TlsStream::set_buffer_limit), 처음은
/// [`DEFAULT_BUFFER_LIMIT`](crate::tls::DEFAULT_BUFFER_LIMIT)). 상대가 읽지 않아 한도에 차면
/// [`write`](TlsStream::write)가 [`WouldBlock`](ErrorKind::WouldBlock)을 돌려준다.
///
/// # 오류
///
/// TLS 오류([`rustls::Error`])는 [`InvalidData`](ErrorKind::InvalidData)에 싸여 나온다. 받은 바이트가 TLS
/// 오류를 일으키면 rustls가 넣어 둔 경보를 한 번 보내 보고, [`on_recv`](TlsStream::on_recv)나
/// [`resume`](TlsStream::resume)이 그 오류를 바로 돌려준다. 같은 받기에 든 평문은 내주지 않는다. 핸드셰이크
/// 실패도 여기로 온다. 소켓은 살아 있으므로 핸들러가 닫는다.
///
/// 그 밖의 오류는 늦게 알린다.
///
/// - **받기 쪽**: 받기 오류(`ENOBUFS` 빼고), `close_notify` 없는 TCP 끝
///   ([`UnexpectedEof`](ErrorKind::UnexpectedEof)). [`read`](TlsStream::read)가 남은 평문을 다 내준 뒤에
///   돌려준다. 핸드셰이크가 끝나기 전의 받기 오류와 TCP 끝은 `read`로 알릴 수 없으므로 `on_recv`가 바로
///   돌려준다.
/// - **보내기 쪽**: 보내기 오류. 다음 [`write`](TlsStream::write), [`flush`](TlsStream::flush),
///   [`close_write`](TlsStream::close_write)가 돌려준다. `read`는 돌려주지 않는다. 그래서 상대가 보내고 끊은
///   평문과 `close_notify`를 먼저 다 읽을 수 있다.
///
/// 늦게 알리는 오류는 한 번 돌려준다. `WouldBlock`이 아닌 오류를 돌려준 스트림은 더 쓸 수 없다. 핸들러가 소켓을
/// 닫는다. 보내기가 실패한 뒤로는 더 보내지 않고, 쓰는 호출은 [`BrokenPipe`](ErrorKind::BrokenPipe)다.
///
/// # 닫기
///
/// - 상대가 `close_notify`를 보냈으면 그때까지 온 평문을 다 내준 뒤 `read`가 `Ok(0)`이다. 이쪽의 쓰기는 계속할
///   수 있다.
/// - 이쪽의 보내기는 [`close_write`](TlsStream::close_write)로 끝낸다. `close_notify`와 그 앞의 암호문이 다
///   나간 뒤 쓰기 닫기(TCP FIN)를 넣고, 그 결과가 `on_done`으로 온다.
///
/// # 끝내기
///
/// 1. 핸들러가 소켓을 스트림 토큰이 아닌 토큰으로 [`close`](Context::close)한다.
/// 2. 그 뒤 스트림 토큰으로 오는 완료(걸린 요청의 취소)를 계속 `on_recv`·`on_sent`·`on_done`에 넘긴다.
/// 3. [`in_flight`](TlsStream::in_flight)가 0이 되면 [`into_parts`](TlsStream::into_parts)로 쥔 암호문 `Buf`를
///    꺼내 [`release`](Context::release)한다. 보내는 중인 `Buf`는 그 `Sent`가 와야 돌려줄 수 있으므로, 보내는
///    중에 `into_parts`를 부르면 패닉한다.
///
/// 이 순서를 따르지 않고 버리면 쥔 버퍼가 그 스레드에서 줄어든다.
///
/// # 다루지 않는 것
///
/// TLS 1.3의 0-RTT 데이터는 받지 않는다. 0-RTT 데이터를 받게 한 설정으로는 [`server`](TlsStream::server)가
/// 시작하지 않는다.
#[derive(Debug)]
pub struct TlsStream {
    sock: Sock,
    session: Connection,
    token: u64,
    // 세션이 복호화해 들고 있는 평문 바이트 수.
    plaintext: usize,
    // 상대의 close_notify를 받았다.
    peer_closed: bool,
    // 평문 줄이 차서 세션에 다 넣지 못한 받은 암호문.
    held: Option<Buf>,
    // 보내는 중인 버퍼.
    out: Option<Buf>,
    // 받기가 걸려 있다.
    receiving: bool,
    // 쓰기 닫기가 걸려 있다.
    shutting: bool,
    // 받기의 끝(EOF, 오류, 상대의 close_notify 뒤 바이트, TLS 오류)을 보았다. 더 받지 않는다.
    recv_ended: bool,
    // 받기가 버퍼 부족으로 끝났다. resume이 다시 건다.
    starved: bool,
    sending: Sending,
    // 아직 알리지 않은 받기 쪽 오류.
    recv_error: Option<io::Error>,
    // 아직 알리지 않은 보내기 쪽 오류.
    send_error: Option<io::Error>,
    // 보내기가 실패한 적이 있다. 더 보내지 않는다.
    send_failed: bool,
}

impl TlsStream {
    /// 받은 연결 `sock` 위에서 TLS 서버 쪽을 만든다. 이 호출은 소켓에 요청을 넣지 않는다. 만든 뒤
    /// [`start`](TlsStream::start)를 부른다.
    ///
    /// `prefix`는 TLS를 시작하기 전에 핸들러가 그 소켓에서 이미 받아 버린 상대의 TLS 바이트다. 평문으로 시작해
    /// 같은 연결에서 TLS로 넘어가는 프로토콜에서는 마지막 평문과 첫 TLS 바이트가 한 번의 받기에 함께 올 수
    /// 있다. 그 TLS 바이트를 주면 소켓의 바이트보다 먼저 세션에 들어간다. 없으면 `&[]`를 준다. 빈 조각은
    /// 세션에 넣지 않는다(세션은 빈 조각을 TCP 끝으로 여긴다).
    ///
    /// `token`은 스트림이 그 소켓에 넣는 모든 요청에 싣는다. [`MAX_TOKEN`](crate::MAX_TOKEN)보다
    /// 크면 요청을 넣는 첫 호출이 패닉한다.
    ///
    /// # Errors
    ///
    /// 아래의 경우 [`StartError`]를 돌려준다. 그 안에 넘겨받은 `sock`이 있다. 핸들러가 꺼내 닫는다.
    ///
    /// - `config`가 0-RTT 데이터를 받게 돼 있다(`max_early_data_size`가 0이 아니다):
    ///   [`InvalidInput`](ErrorKind::InvalidInput).
    /// - `config`로 세션을 만들지 못했거나 `prefix`가 TLS로 읽히지 않는다: [`InvalidData`](ErrorKind::InvalidData).
    /// - 세션이 `prefix`를 끝까지 받지 않는다: [`InvalidData`](ErrorKind::InvalidData).
    pub fn server(
        sock: Sock,
        config: Arc<ServerConfig>,
        prefix: &[u8],
        token: u64,
    ) -> Result<TlsStream, StartError> {
        if config.max_early_data_size > 0 {
            let error = io::Error::new(
                ErrorKind::InvalidInput,
                "TLS 1.3 early data is not supported: ServerConfig::max_early_data_size must be 0",
            );
            return Err(StartError::new(error, sock));
        }
        match ServerConnection::new(config) {
            Ok(session) => TlsStream::new(sock, session.into(), prefix, token),
            Err(error) => Err(StartError::new(tls_error(error), sock)),
        }
    }

    /// 소켓 `sock` 위에서 TLS 클라이언트 쪽을 만든다. 이 호출은 소켓에 요청을 넣지 않는다.
    ///
    /// `name`은 상대 인증서에서 확인할 이름이고, DNS 이름이면 SNI로도 보낸다. `prefix`와 `token`은
    /// [`server`](TlsStream::server)와 같다.
    ///
    /// [`Context::connect`]로 만든 소켓이면 그 `Done(Ok)`를 받은 뒤에 [`start`](TlsStream::start)를 부른다.
    ///
    /// # Errors
    ///
    /// [`server`](TlsStream::server)와 같다. 다만 0-RTT 데이터의 경우는 없다.
    pub fn client(
        sock: Sock,
        config: Arc<ClientConfig>,
        name: ServerName<'static>,
        prefix: &[u8],
        token: u64,
    ) -> Result<TlsStream, StartError> {
        match ClientConnection::new(config, name) {
            Ok(session) => TlsStream::new(sock, session.into(), prefix, token),
            Err(error) => Err(StartError::new(tls_error(error), sock)),
        }
    }

    fn new(
        sock: Sock,
        mut session: Connection,
        prefix: &[u8],
        token: u64,
    ) -> Result<TlsStream, StartError> {
        session.set_buffer_limit(Some(DEFAULT_BUFFER_LIMIT));
        let mut stream = TlsStream {
            sock,
            session,
            token,
            plaintext: 0,
            peer_closed: false,
            held: None,
            out: None,
            receiving: false,
            shutting: false,
            recv_ended: false,
            starved: false,
            sending: Sending::Open,
            recv_error: None,
            send_error: None,
            send_failed: false,
        };
        // 세션은 한 번에 조금씩만 받으므로 다 들어갈 때까지 넣고 처리한다.
        let mut rest = prefix;
        while !rest.is_empty() {
            let fed = match stream.session.read_tls(&mut rest) {
                // 세션은 상대의 close_notify를 받은 뒤로는 바이트를 받지 않는다. 받아 줄 때까지 돌지 않는다.
                Ok(0) => Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "the TLS session accepts no more of the prefix",
                )),
                Ok(_) => stream.process(),
                Err(error) => Err(error),
            };
            if let Err(error) = fed {
                return Err(StartError::new(error, stream.sock));
            }
        }
        Ok(stream)
    }

    /// 스트림을 시작한다. 첫 비행(클라이언트의 ClientHello, 서버가 `prefix`에 답할 것)을 보내고, 받을 수
    /// 있으면 첫 받기를 건다. 만든 뒤 한 번 부른다.
    ///
    /// # Errors
    ///
    /// 지금은 오류를 돌려주지 않는다. 버퍼가 없어 미룬 일은 [`Progress::needs_buffers`]로 알린다.
    pub fn start<M>(&mut self, cx: &mut Context<'_, M>) -> io::Result<Progress> {
        Ok(self.progress(cx, self.session.is_handshaking()))
    }

    /// 스트림 토큰으로 온 [`Recv`](crate::Completion::Recv) 완료의 결과를 넘긴다.
    ///
    /// 받은 암호문을 세션에 넣고, 그 답을 보내고, 조건이 맞으면 다음 받기를 건다. EOF(`Ok(None)`)는 세션에 TCP
    /// 끝을 알린다. `ENOBUFS`로 끝난 받기는 오류가 아니다. [`Progress::needs_buffers`]를 알리고, 버퍼가 돌아온
    /// 뒤의 [`resume`](TlsStream::resume)이 다시 건다.
    ///
    /// # Errors
    ///
    /// 받은 바이트가 TLS 오류를 일으키면(핸드셰이크 실패 포함) 경보를 한 번 보내 보고
    /// [`InvalidData`](ErrorKind::InvalidData)에 싼 [`rustls::Error`]를 돌려준다. 핸드셰이크가 끝나기 전의 받기
    /// 오류는 그 오류를, TCP 끝은 [`UnexpectedEof`](ErrorKind::UnexpectedEof)를 돌려준다. 핸드셰이크가 끝난 뒤의
    /// 받기 오류는 [`read`](TlsStream::read)가 늦게 알린다.
    pub fn on_recv<M>(
        &mut self,
        cx: &mut Context<'_, M>,
        result: io::Result<Option<Buf>>,
    ) -> io::Result<Progress> {
        self.receiving = false;
        let handshaking = self.session.is_handshaking();
        match result {
            Ok(Some(buf)) => self.feed(cx, buf)?,
            Ok(None) => {
                self.recv_ended = true;
                // 빈 조각은 세션에 TCP 끝을 적는다. 그 뒤의 read가 평문 다음에 끝을 알린다.
                let _ = self.session.read_tls(&mut io::empty());
                if handshaking {
                    return Err(io::Error::new(
                        ErrorKind::UnexpectedEof,
                        "peer closed the connection during the TLS handshake",
                    ));
                }
            }
            Err(error) if is_no_buffers(&error) => self.starved = true,
            Err(error) => {
                self.recv_ended = true;
                if handshaking {
                    return Err(error);
                }
                self.recv_error.get_or_insert(error);
            }
        }
        Ok(self.progress(cx, handshaking))
    }

    /// 스트림 토큰으로 온 [`Sent`](crate::Completion::Sent) 완료의 결과를 넘긴다.
    ///
    /// 덜 보냈으면 나머지를 같은 버퍼로 다시 보낸다. 다 보냈으면 버퍼를 돌려주고 다음 암호문을 보낸다.
    /// [`close_write`](TlsStream::close_write)를 불렀고 남은 것이 없으면 쓰기 닫기를 넣는다. 보내기 오류(우리가
    /// 소켓을 닫아 취소된 것도)는 버퍼를 돌려주고 늦게 알릴 오류로 적는다.
    ///
    /// # Panics
    ///
    /// 이 스트림의 보내기가 걸려 있지 않으면 패닉한다.
    pub fn on_sent<M>(&mut self, cx: &mut Context<'_, M>, result: io::Result<usize>) -> Progress {
        let mut buf = self
            .out
            .take()
            .expect("on_sent without a send of this TLS stream");
        match result {
            Ok(n) => {
                buf.advance(n);
                if buf.is_empty() {
                    cx.release(buf);
                } else {
                    cx.send(self.sock, &buf, self.token);
                    self.out = Some(buf);
                }
            }
            Err(error) => {
                cx.release(buf);
                self.send_failed = true;
                self.send_error.get_or_insert(error);
            }
        }
        self.progress(cx, self.session.is_handshaking())
    }

    /// 스트림 토큰으로 온 [`Done`](crate::Completion::Done) 완료(쓰기 닫기의 결과)를 넘긴다. 받은
    /// 결과를 그대로 돌려준다. `Ok(())`면 `close_notify`와 그 앞의 암호문이 다 나간 뒤 쓰기 닫기가 끝났다.
    ///
    /// # Errors
    ///
    /// 쓰기 닫기의 오류다.
    pub fn on_done<M>(
        &mut self,
        cx: &mut Context<'_, M>,
        result: io::Result<()>,
    ) -> io::Result<()> {
        let _ = cx;
        self.shutting = false;
        result
    }

    /// 평문을 읽는다. `cx`를 받지 않고 소켓을 건드리지 않는다.
    ///
    /// - `Ok(n)` (`n > 0`): 평문 `n`바이트.
    /// - `Ok(0)`: 상대가 `close_notify`로 보내기를 끝냈다(`buf`가 비어 있을 때도 0이다).
    /// - [`WouldBlock`](ErrorKind::WouldBlock): 세션에 평문이 없다. [`resume`](TlsStream::resume)을 부른다.
    ///
    /// # Errors
    ///
    /// 핸드셰이크가 끝나기 전이면 [`NotConnected`](ErrorKind::NotConnected)다. 평문이 비었을 때 늦게 알릴 받기 쪽
    /// 오류가 있으면 `Ok(0)`이나 `WouldBlock` 대신 그 오류를 한 번 돌려준다. 상대가 `close_notify` 없이 TCP를
    /// 닫았으면 [`UnexpectedEof`](ErrorKind::UnexpectedEof)다.
    pub fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.established()?;
        let result = self.session.reader().read(buf);
        match result {
            Ok(n) if n > 0 || buf.is_empty() => {
                self.plaintext = self.plaintext.saturating_sub(n);
                Ok(n)
            }
            Ok(_) => self.recv_error.take().map_or(Ok(0), Err),
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                self.recv_error.take().map_or(Err(e), Err)
            }
            Err(e) => Err(e),
        }
    }

    /// 쥔 암호문을 세션에 마저 넣고, 그 답과 미룬 보내기를 보내고, 조건이 맞으면 받기를 건다. `read`가
    /// [`WouldBlock`](ErrorKind::WouldBlock)을 돌려준 뒤, 그리고 버퍼가 모자라 미룬 일([`Progress::needs_buffers`])
    /// 은 버퍼가 돌아온 뒤 부른다.
    ///
    /// # Errors
    ///
    /// 쥔 암호문이 TLS 오류를 일으키면 [`on_recv`](TlsStream::on_recv)와 같다.
    pub fn resume<M>(&mut self, cx: &mut Context<'_, M>) -> io::Result<Progress> {
        let handshaking = self.session.is_handshaking();
        self.starved = false;
        if let Some(buf) = self.held.take() {
            self.feed(cx, buf)?;
        }
        Ok(self.progress(cx, handshaking))
    }

    /// 평문을 쓴다. 받은 만큼을 세션에 넣고 보내기를 해 본다. `Ok(n)`은 평문 `n`바이트를 받았다는 뜻이고, 그
    /// 암호문이 다 나갔다는 뜻은 아니다.
    ///
    /// # Errors
    ///
    /// - 핸드셰이크가 끝나기 전이면 [`NotConnected`](ErrorKind::NotConnected),
    ///   [`close_write`](TlsStream::close_write)를 부른 뒤면 [`BrokenPipe`](ErrorKind::BrokenPipe)다.
    /// - 적어 둔 보내기 오류가 있으면 그것을 돌려준다.
    /// - 세션의 암호문이 한도에 차서 한 바이트도 받지 못하면 [`WouldBlock`](ErrorKind::WouldBlock)이다. 보내는
    ///   중이므로 다음 [`on_sent`](TlsStream::on_sent) 뒤에 다시 쓴다.
    /// - 보내는 중이 아닌데 남은 버퍼가 없으면 평문을 받지 않고 `ENOBUFS`(Windows에서는 `WSAENOBUFS`)를
    ///   돌려준다. 버퍼가 돌아온 뒤 [`resume`](TlsStream::resume)을 부르고 다시 쓴다.
    pub fn write<M>(&mut self, cx: &mut Context<'_, M>, buf: &[u8]) -> io::Result<usize> {
        self.established()?;
        self.send_failure()?;
        if self.sending != Sending::Open {
            return Err(io::Error::new(
                ErrorKind::BrokenPipe,
                "close_write() was called on this TLS stream",
            ));
        }
        if buf.is_empty() {
            return Ok(0);
        }
        // 받은 평문을 보낼 버퍼가 있어야 받는다. 보내는 중이면 그 `Sent` 뒤에 보낸다.
        if self.out.is_none() && cx.free_buffers() == 0 {
            return Err(no_buffers());
        }
        let taken = self.session.writer().write(buf)?;
        self.send(cx);
        match taken {
            0 => Err(ErrorKind::WouldBlock.into()),
            taken => Ok(taken),
        }
    }

    /// 보낼 암호문도 보내는 중인 버퍼도 없으면 `Ok(())`다. 아니면 보내기를 해 보고
    /// [`WouldBlock`](ErrorKind::WouldBlock)을 돌려준다. 핸드셰이크 중에도 부를 수 있다.
    ///
    /// # Errors
    ///
    /// 적어 둔 보내기 오류가 있으면 그것을 돌려준다. 버퍼가 없어 보내지 못했으면 `ENOBUFS`다
    /// ([`write`](TlsStream::write)).
    pub fn flush<M>(&mut self, cx: &mut Context<'_, M>) -> io::Result<()> {
        self.send_failure()?;
        if self.out.is_none() && !self.session.wants_write() {
            return Ok(());
        }
        match self.send(cx) {
            true => Err(no_buffers()),
            false => Err(ErrorKind::WouldBlock.into()),
        }
    }

    /// 보내기를 끝낸다. `close_notify`를 세션에 한 번만 넣고 보내기를 해 본다. 남은 암호문이 다 나간 뒤 쓰기
    /// 닫기(TCP FIN)를 넣고, 그 결과가 [`on_done`](TlsStream::on_done)으로 온다. 여러 번 불러도
    /// `close_notify`는 한 번만 나간다. 읽기는 그대로 할 수 있다.
    ///
    /// # Errors
    ///
    /// 핸드셰이크가 끝나기 전이면 [`NotConnected`](ErrorKind::NotConnected)이고 아무 일도 하지 않는다. 적어 둔
    /// 보내기 오류가 있으면 그것을 돌려준다. 버퍼가 없어 보내지 못했으면 `ENOBUFS`다. 그때도 `close_notify`는
    /// 세션에 들어갔고, 버퍼가 돌아온 뒤의 [`resume`](TlsStream::resume)이 마저 보낸다.
    pub fn close_write<M>(&mut self, cx: &mut Context<'_, M>) -> io::Result<()> {
        self.established()?;
        self.send_failure()?;
        if self.sending == Sending::Open {
            self.session.send_close_notify();
            self.sending = Sending::Closing;
        }
        match self.send(cx) {
            true => Err(no_buffers()),
            false => Ok(()),
        }
    }

    /// 스트림 토큰으로 넣고 아직 마지막 완료가 오지 않은 요청 수(받기, 보내기, 쓰기 닫기. 0~3).
    pub fn in_flight(&self) -> usize {
        usize::from(self.receiving) + usize::from(self.out.is_some()) + usize::from(self.shutting)
    }

    /// 핸드셰이크가 아직 끝나지 않았는가.
    pub fn is_handshaking(&self) -> bool {
        self.session.is_handshaking()
    }

    /// 세션이 복호화해 들고 있고 아직 [`read`](TlsStream::read)로 내주지 않은 평문의 바이트 수.
    pub fn buffered_plaintext(&self) -> usize {
        self.plaintext
    }

    /// 보낼 암호문을 세션이 얼마나 쌓아 둘지의 한도를 바이트로 정한다. 처음은
    /// [`DEFAULT_BUFFER_LIMIT`](crate::tls::DEFAULT_BUFFER_LIMIT)이다. rustls는 한도를 평문 바이트로 세고,
    /// 핸드셰이크 메시지와 경보는 한도와 상관없이 쌓인다.
    ///
    /// # Panics
    ///
    /// `limit`이 0이면 패닉한다. 0이면 [`write`](TlsStream::write)가 평문을 영영 받지 못한다.
    pub fn set_buffer_limit(&mut self, limit: usize) {
        assert!(limit > 0, "the buffer limit must be at least 1 byte");
        self.session.set_buffer_limit(Some(limit));
    }

    /// TLS 세션. 핸드셰이크의 결과(프로토콜 버전, ALPN, 상대 인증서 등)를 여기서 읽는다.
    pub fn connection(&self) -> &Connection {
        &self.session
    }

    /// 소켓 번호. 핸들러가 소켓을 닫거나 주소를 물을 때 쓴다. 이 소켓에 받기나 보내기를 직접 넣으면 TLS
    /// 스트림이 깨진다.
    pub fn sock(&self) -> Sock {
        self.sock
    }

    /// 스트림을 소켓 번호, 세션, 쥔 암호문 `Buf`로 나눈다. 쥔 `Buf`는 핸들러가 돌려준다
    /// ([`TlsStream`]의 「끝내기」). 걸린 받기가 있으면 그 완료가 버퍼를 싣고 올 수 있으므로,
    /// [`in_flight`](TlsStream::in_flight)가 0일 때 부른다.
    ///
    /// # Panics
    ///
    /// 보내는 중이면 패닉한다. 보내는 중인 `Buf`는 그 `Sent`가 와야 돌려줄 수 있다.
    pub fn into_parts(self) -> (Sock, Connection, Option<Buf>) {
        assert!(
            self.out.is_none(),
            "into_parts while a send of this TLS stream is pending"
        );
        (self.sock, self.session, self.held)
    }

    // 핸드셰이크가 끝났는지 본다.
    fn established(&self) -> io::Result<()> {
        if self.session.is_handshaking() {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "the TLS handshake is not complete",
            ));
        }
        Ok(())
    }

    // 늦게 알릴 보내기 오류. 한 번 돌려준 뒤에는 BrokenPipe다.
    fn send_failure(&mut self) -> io::Result<()> {
        if let Some(error) = self.send_error.take() {
            return Err(error);
        }
        if self.send_failed {
            return Err(io::Error::new(
                ErrorKind::BrokenPipe,
                "an earlier send on this TLS stream failed",
            ));
        }
        Ok(())
    }

    // 받은 암호문을 다 넣을 때까지 세션에 넣고 처리한다. 평문 줄이 차면 남은 것을 쥔다.
    fn feed<M>(&mut self, cx: &mut Context<'_, M>, mut buf: Buf) -> io::Result<()> {
        while !buf.is_empty() {
            let read = {
                let bytes = cx.bytes(&buf);
                let mut rest: &[u8] = &bytes;
                self.session.read_tls(&mut rest)
            };
            match read {
                // 상대의 close_notify를 받은 세션은 더 받지 않는다. 그 뒤에 남은 바이트는 rustls처럼 말없이 버린다
                // (RFC 8446 6.1, rustls-0.23.46 `conn.rs` 949-958). 되풀이하면 헛도므로 여기서 멈춘다. rustls가
                // `close_notify`와 한 번에 받은 바이트를 이미 버렸으면 여기에 오지 않고, `read_tls` 한 번이 받는
                // 조각(4096바이트)의 경계 뒤에 바이트가 남았을 때 온다.
                Ok(0) => {
                    self.recv_ended = true;
                    break;
                }
                Ok(n) => {
                    buf.advance(n);
                    if let Err(error) = self.process() {
                        cx.release(buf);
                        self.recv_ended = true;
                        // rustls가 넣어 둔 경보를 한 번 보내 본다. 연결은 이미 끝났다.
                        self.send(cx);
                        return Err(error);
                    }
                }
                // 받은 바이트의 Read는 오류를 내지 않으므로 Other는 rustls의 평문 줄이 찼다는 것뿐이다.
                // 오류가 아니다. 남은 것을 쥐고 받기를 더 걸지 않는다.
                Err(error) if error.kind() == ErrorKind::Other => {
                    #[cfg(test)]
                    count(&TLS_HELD);
                    self.held = Some(buf);
                    return Ok(());
                }
                // 세션이 읽어 둘 수 있는 크기를 넘은 메시지다.
                Err(error) => {
                    cx.release(buf);
                    self.recv_ended = true;
                    return Err(error);
                }
            }
        }
        cx.release(buf);
        Ok(())
    }

    // 넣은 암호문을 처리하고 세션이 든 평문의 양과 상대의 close_notify를 적는다.
    fn process(&mut self) -> io::Result<()> {
        let state = self.session.process_new_packets().map_err(tls_error)?;
        self.plaintext = state.plaintext_bytes_to_read();
        self.peer_closed = state.peer_has_closed();
        Ok(())
    }

    // 미룬 보내기를 해 보고, 조건이 맞으면 받기를 걸고, 진행 상태를 만든다.
    fn progress<M>(&mut self, cx: &mut Context<'_, M>, was_handshaking: bool) -> Progress {
        let needs_buffers = self.send(cx) | self.starved;
        self.arm(cx);
        let established = !self.session.is_handshaking();
        Progress {
            established_now: was_handshaking && established,
            readable: established
                && (self.plaintext > 0
                    || self.held.is_some()
                    || self.peer_closed
                    || self.recv_ended),
            needs_buffers,
        }
    }

    // 보낼 암호문이 있고 보내는 중이 아니면 보낸다. close_write를 불렀고 남은 것이 없으면 쓰기 닫기를 넣는다.
    // 버퍼가 없어 미뤘으면 참이다.
    fn send<M>(&mut self, cx: &mut Context<'_, M>) -> bool {
        if self.out.is_some() || self.send_failed {
            return false;
        }
        if self.session.wants_write() {
            let Some(mut buf) = cx.alloc() else {
                return true;
            };
            let written = {
                let mut spare = cx.spare(&mut buf);
                let mut into: &mut [u8] = &mut spare;
                self.session.write_tls(&mut into)
            };
            buf.fill(written.expect("writing into a buffer does not fail"));
            cx.send(self.sock, &buf, self.token);
            self.out = Some(buf);
        } else if self.sending == Sending::Closing {
            cx.shutdown_write(self.sock, self.token);
            self.sending = Sending::Closed;
            self.shutting = true;
        }
        false
    }

    // 쥔 암호문이 없고, 받기가 걸려 있지 않고, 세션이 더 받으려 하고, 받기의 끝을 보지 않았으면 받기를 건다.
    fn arm<M>(&mut self, cx: &mut Context<'_, M>) {
        if self.held.is_none()
            && !self.receiving
            && !self.recv_ended
            && !self.starved
            && self.session.wants_read()
        {
            #[cfg(test)]
            if self.held.is_some() {
                count(&TLS_RECV_WHILE_HELD);
            }
            cx.recv_once(self.sock, self.token);
            self.receiving = true;
        }
    }
}

// 버퍼가 모자라 끝난 받기의 오류인가.
fn is_no_buffers(error: &io::Error) -> bool {
    error.raw_os_error().is_some() && error.raw_os_error() == no_buffers().raw_os_error()
}

// TLS 오류를 io::Error에 싼다. rustls의 `complete_io`와 같은 종류(InvalidData)를 쓴다.
fn tls_error(error: rustls::Error) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, error)
}

#[cfg(all(test, feature = "tls"))]
mod tests {
    use super::*;
    use crate::poll::run::POLL_WAKEUPS;
    use crate::tls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
    use crate::tls::rustls::{RootCertStore, StreamOwned, SupportedProtocolVersion};
    use crate::{Builder, Runtime};
    use crate::{Completion, Handler};
    use std::net::TcpStream;
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    const TIMEOUT: Duration = Duration::from_secs(10);
    const TOKEN: u64 = 1;
    // 끝난 뒤 한가한 동안을 포함해, 테스트 하나에서 루프가 깨도 되는 횟수의 상한. 헛도는 루프는 수천 번 깬다.
    const WAKEUPS: usize = 20;

    type Versions = &'static [&'static SupportedProtocolVersion];

    fn versions() -> Vec<Versions> {
        static TLS13: Versions = &[&rustls::version::TLS13];
        #[cfg(feature = "tls12")]
        static TLS12: Versions = &[&rustls::version::TLS12];
        vec![
            TLS13,
            #[cfg(feature = "tls12")]
            TLS12,
        ]
    }

    // 테스트마다 새로 만든 자체 서명 인증서로 서버 설정과, 그 인증서만 믿는 클라이언트 설정.
    fn configs(versions: Versions) -> (Arc<ServerConfig>, Arc<ClientConfig>) {
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let certificate: CertificateDer<'static> = certified.cert.der().clone();
        let key = PrivateKeyDer::try_from(certified.signing_key.serialize_der()).unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(certificate.clone()).unwrap();
        let server = ServerConfig::builder_with_protocol_versions(versions)
            .with_no_client_auth()
            .with_single_cert(vec![certificate], key)
            .unwrap();
        let client = ClientConfig::builder_with_protocol_versions(versions)
            .with_root_certificates(roots)
            .with_no_client_auth();
        (Arc::new(server), Arc::new(client))
    }

    type Work = dyn for<'a> FnOnce(&mut Probe, &mut Context<'a, Job>) + Send;

    struct Job(Box<Work>);

    // 받은 연결 하나에 TLS 서버 쪽을 얹고, 한 차례에 한 번만 읽어 평문을 모으는 핸들러.
    struct Probe {
        config: Arc<ServerConfig>,
        // 한 번에 읽는 평문의 상한.
        chunk: usize,
        // `read`가 `WouldBlock`이면 곧바로 `resume`하지 않고, 답 한 바이트를 보내 그 `Sent`가 온 뒤에 한다.
        ack: bool,
        tls: Option<TlsStream>,
        got: Vec<u8>,
        // `read`가 끝(`Ok(0)`)이나 오류로 끝났으면 그 결과.
        end: Option<io::Result<()>>,
        // 답을 보내고 `resume`을 미뤘다. `Sent`가 오면 `acked`가 된다.
        acking: bool,
        acked: bool,
        // 다음 차례에 더 읽는다.
        more: bool,
    }

    impl Probe {
        fn apply(&mut self, cx: &mut Context<'_, Job>, progress: Progress) {
            assert!(!progress.needs_buffers, "the pool never runs dry here");
            if (progress.established_now || progress.readable) && !self.acking {
                self.pump(cx);
            }
        }

        // 한 번 읽는다. 읽었으면 다음 차례를 요청하고, `WouldBlock`이면 `resume`한다(또는 답을 보내고 미룬다).
        fn pump(&mut self, cx: &mut Context<'_, Job>) {
            let Some(tls) = self.tls.as_mut() else { return };
            let mut buf = vec![0; self.chunk];
            while self.end.is_none() {
                match tls.read(&mut buf) {
                    Ok(0) => self.end = Some(Ok(())),
                    Ok(n) => {
                        self.got.extend_from_slice(&buf[..n]);
                        self.more = true;
                        cx.request_turn();
                        return;
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock && self.ack => {
                        tls.write(cx, b"k").unwrap();
                        self.acking = true;
                        return;
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => match tls.resume(cx) {
                        Ok(progress) if progress.readable => {}
                        Ok(_) => return,
                        Err(e) => self.end = Some(Err(e)),
                    },
                    Err(e) => self.end = Some(Err(e)),
                }
            }
        }
    }

    impl Handler for Probe {
        type Message = Job;

        fn accepted(&mut self, cx: &mut Context<'_, Job>, _listener: usize, sock: Sock) {
            let config = Arc::clone(&self.config);
            let mut tls = TlsStream::server(sock, config, &[], TOKEN).unwrap();
            let progress = tls.start(cx).unwrap();
            self.tls = Some(tls);
            self.apply(cx, progress);
        }

        fn completed(&mut self, cx: &mut Context<'_, Job>, token: u64, completion: Completion) {
            assert_eq!(token, TOKEN);
            let tls = self.tls.as_mut().unwrap();
            match completion {
                Completion::Recv(result, _) => match tls.on_recv(cx, result) {
                    Ok(progress) => self.apply(cx, progress),
                    Err(e) => self.end = Some(Err(e)),
                },
                Completion::Sent(result) => {
                    let progress = tls.on_sent(cx, result);
                    self.acked |= self.acking;
                    self.apply(cx, progress);
                }
                Completion::Done(result) => tls.on_done(cx, result).unwrap(),
            }
        }

        fn after_completions(&mut self, cx: &mut Context<'_, Job>) {
            if std::mem::take(&mut self.acked) {
                self.acking = false;
                match self.tls.as_mut().unwrap().resume(cx) {
                    Ok(progress) => self.apply(cx, progress),
                    Err(e) => self.end = Some(Err(e)),
                }
            } else if std::mem::take(&mut self.more) {
                self.pump(cx);
            }
        }

        fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
            (job.0)(self, cx);
        }
    }

    // `buffer`는 런타임 버퍼 하나의 바이트다.
    fn start(config: Arc<ServerConfig>, chunk: usize, ack: bool, buffer: usize) -> Runtime<Job> {
        Builder::new()
            .threads(1)
            .listen("127.0.0.1:0".parse().unwrap())
            .buffer_size(buffer)
            .read_size(buffer)
            .start(move |_cx| Probe {
                config: Arc::clone(&config),
                chunk,
                ack,
                tls: None,
                got: Vec::new(),
                end: None,
                acking: false,
                acked: false,
                more: false,
            })
            .unwrap()
    }

    fn call<R: Send + 'static>(
        runtime: &Runtime<Job>,
        f: impl FnOnce(&mut Probe, &mut Context<'_, Job>) -> R + Send + 'static,
    ) -> R {
        let (reply, answer) = mpsc::channel();
        let job = Job(Box::new(move |probe, cx| reply.send(f(probe, cx)).unwrap()));
        assert!(runtime.handle().send(0, job).is_ok());
        answer.recv_timeout(TIMEOUT).unwrap()
    }

    // `done`이 참이 될 때까지 런타임 스레드에 묻는다.
    fn wait_for(runtime: &Runtime<Job>, done: fn(&Probe) -> bool) {
        let deadline = Instant::now() + TIMEOUT;
        while !call(runtime, move |probe, _cx| done(probe)) {
            assert!(Instant::now() < deadline, "timed out");
            thread::sleep(Duration::from_millis(5));
        }
    }

    // 블로킹 TLS 클라이언트로 붙고 핸드셰이크를 끝낸다.
    fn client(
        addr: std::net::SocketAddr,
        config: Arc<ClientConfig>,
    ) -> StreamOwned<ClientConnection, TcpStream> {
        let sock = TcpStream::connect_timeout(&addr, TIMEOUT).unwrap();
        sock.set_read_timeout(Some(TIMEOUT)).unwrap();
        sock.set_write_timeout(Some(TIMEOUT)).unwrap();
        let name = ServerName::try_from("localhost").unwrap();
        let mut stream = StreamOwned::new(ClientConnection::new(config, name).unwrap(), sock);
        while stream.conn.is_handshaking() {
            stream.conn.complete_io(&mut stream.sock).unwrap();
        }
        stream
    }

    fn payload(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i * 31 % 251) as u8).collect()
    }

    // 평문, `close_notify`, TLS가 아닌 16바이트를 이은 바이트열과 그 평문. `close_notify` 레코드가 4096바이트(세션이
    // `read_tls` 한 번에 받는 양)에서 끝나도록 평문의 길이를 맞춘다. 그래서 16바이트가 다음 `read_tls`로 남아
    // `feed`의 `Ok(0)` 갈래를 탄다. 레코드 하나에 덧붙는 크기는 평문 길이와 상관없으므로 첫 레코드로 잰다.
    fn close_notify_then_junk(conn: &mut ClientConnection) -> (Vec<u8>, Vec<u8>) {
        const FIRST: usize = 1000;
        let mut plain = payload(FIRST);
        conn.writer().write_all(&plain).unwrap();
        let mut wire = Vec::new();
        while conn.wants_write() {
            conn.write_tls(&mut wire).unwrap();
        }
        let overhead = wire.len() - FIRST;
        // 둘째 레코드(평문 rest)와 close_notify 레코드(경보 2바이트)를 더해 4096이 되게 한다.
        let rest = 4096 - wire.len() - overhead - (overhead + 2);
        let second = vec![b'p'; rest];
        conn.writer().write_all(&second).unwrap();
        plain.extend_from_slice(&second);
        conn.send_close_notify();
        while conn.wants_write() {
            conn.write_tls(&mut wire).unwrap();
        }
        assert_eq!(wire.len(), 4096, "records grow by a fixed size");
        wire.extend_from_slice(&[0xab; 16]);
        (wire, plain)
    }

    // 이 테스트가 잡는 결함: 쥔 암호문이 있는데 받기를 걸어 스트림 하나가 받기 쪽 버퍼를 둘 이상 쥠.
    // 상대가 평문 200 KiB를 한 번에 보내고 핸들러는 차례마다 1 KiB만 읽으므로 평문 줄이 차서 암호문을 쥔다.
    // `read`가 `WouldBlock`이면 답을 보내고 그 `Sent`가 온 뒤에 `resume`하므로, 평문이 비었고 암호문을 쥔 채로
    // `on_sent`가 받기를 걸지 정하는 때가 생긴다.
    // 버퍼 하나의 암호문이 rustls의 평문 줄(16 KiB)보다 커야 줄이 차므로 버퍼를 64 KiB로 띄운다.
    #[test]
    fn a_held_buffer_blocks_the_next_receive() {
        const LEN: usize = 200 * 1024;
        for versions in versions() {
            let (server, client_config) = configs(versions);
            let runtime = start(server, 1024, true, 64 * 1024);
            let addr = runtime.local_addrs()[0];
            let (finished, finish) = mpsc::channel::<()>();
            let peer = thread::spawn(move || {
                let mut stream = client(addr, client_config);
                stream.write_all(&payload(LEN)).unwrap();
                stream.flush().unwrap();
                let _ = finish.recv_timeout(TIMEOUT);
            });
            wait_for(&runtime, |probe| {
                probe.got.len() >= LEN || probe.end.is_some()
            });
            let (got, end, held, recv_while_held) = call(&runtime, |probe, _cx| {
                let counters = (TLS_HELD.get(), TLS_RECV_WHILE_HELD.get());
                (
                    probe.got.clone(),
                    probe.end.is_some(),
                    counters.0,
                    counters.1,
                )
            });
            // 받기를 쥔 암호문 위에 걸면 그 뒤의 순서도 깨지므로, 그 횟수를 먼저 본다.
            assert_eq!(recv_while_held, 0, "a receive was armed over a held buffer");
            assert!(held > 0, "the plaintext line never filled");
            assert!(!end, "the connection ended");
            assert!(got == payload(LEN), "the plaintext differs");
            finished.send(()).unwrap();
            peer.join().unwrap();
            runtime.stop();
            runtime.join().unwrap();
        }
    }

    // 이 테스트가 잡는 결함: `close_notify` 뒤 바이트에서 `read_tls`의 `Ok(0)`을 되풀이하는 헛돌기, 그 앞의 평문을
    // 잃음. 상대는 평문, `close_notify`, TLS가 아닌 16바이트를 한 번의 쓰기로 보낸다(`close_notify_then_junk`).
    // 뒤의 바이트는 rustls처럼 말없이 버리므로 읽기는 `Ok(0)`으로 끝난다.
    #[test]
    fn bytes_after_close_notify_end_the_read_once() {
        for versions in versions() {
            let (server, client_config) = configs(versions);
            let runtime = start(server, 64 * 1024, false, crate::buf::DEFAULT_BUFFER_SIZE);
            let addr = runtime.local_addrs()[0];
            let (go, ready) = mpsc::channel::<()>();
            let (plain_tx, plain_rx) = mpsc::channel();
            let (finished, finish) = mpsc::channel::<()>();
            let peer = thread::spawn(move || {
                let mut stream = client(addr, client_config);
                ready.recv_timeout(TIMEOUT).unwrap();
                let (wire, plain) = close_notify_then_junk(&mut stream.conn);
                plain_tx.send(plain).unwrap();
                stream.sock.write_all(&wire).unwrap();
                let _ = finish.recv_timeout(TIMEOUT);
            });
            wait_for(&runtime, |probe| {
                probe.tls.as_ref().is_some_and(|tls| !tls.is_handshaking())
            });
            let before = call(&runtime, |_probe, _cx| POLL_WAKEUPS.get());
            go.send(()).unwrap();
            let plain = plain_rx.recv_timeout(TIMEOUT).unwrap();
            wait_for(&runtime, |probe| probe.end.is_some());
            thread::sleep(Duration::from_millis(200));
            let (got, end, woke) = call(&runtime, move |probe, _cx| {
                let end = probe
                    .end
                    .as_ref()
                    .unwrap()
                    .as_ref()
                    .map_err(|e| e.kind())
                    .copied();
                let woke = POLL_WAKEUPS.get() - before;
                (probe.got.clone(), end, woke)
            });
            assert!(got == plain, "the plaintext differs");
            assert_eq!(end, Ok(()));
            assert!(woke < WAKEUPS, "woke {woke} times");
            finished.send(()).unwrap();
            peer.join().unwrap();
            runtime.stop();
            runtime.join().unwrap();
        }
    }
}
