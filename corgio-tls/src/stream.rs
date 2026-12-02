//! 소켓 하나와 TLS 세션 하나를 묶은 [`TlsStream`].

use crate::error::StartError;
use corgio::mio::net::TcpStream;
use corgio::mio::Interest;
use corgio::Ready;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, Connection, ServerConfig, ServerConnection};
use std::io::{self, ErrorKind, Read, Write};
use std::net::Shutdown;
use std::sync::Arc;

/// [`TlsStream`]을 만들 때 걸리는 버퍼 한도(64 KiB). [`TlsStream::set_buffer_limit`]으로 바꾼다.
pub const DEFAULT_BUFFER_LIMIT: usize = 64 * 1024;

// 보내는 쪽이 어디까지 닫혔는지.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sending {
    // 평문을 받는다.
    Open,
    // close_notify를 세션에 넣었다. 암호문이 소켓으로 다 나가면 FIN을 보낸다.
    Closing,
    // FIN까지 보냈다.
    Closed,
}

/// 논블로킹 소켓 위의 TLS 스트림. 서버 쪽([`server`](TlsStream::server))과 클라이언트 쪽
/// ([`client`](TlsStream::client))이 같은 타입이다.
///
/// **이벤트를 받을 때마다 [`ready`](TlsStream::ready)를 불러야 한다.** 스트림은 소켓이
/// [`WouldBlock`](ErrorKind::WouldBlock)을 돌려준 방향을 막힌 것으로 적고, 그 방향의 이벤트를 `ready`로
/// 받기 전에는 다시 해 보지 않는다. 그래서 `ready`를 부르지 않으면 첫 `WouldBlock` 뒤로 연결이 멈춘다
/// (아래 "핸들러가 지킬 것"의 0번).
///
/// 소켓은 스트림이 갖는다. 런타임에 등록하고 해제하는 일은 핸들러가 [`socket_mut`](TlsStream::socket_mut)으로
/// 한다. 스트림은 런타임을 모르고, 핸들러가 부를 때만 소켓을 읽고 쓴다. 모든 호출은 막히지 않는다.
///
/// # 핸들러가 지킬 것
///
/// 0. **이벤트를 받으면 `read`나 `flush`보다 먼저 [`ready`](TlsStream::ready)에 그 이벤트를 준다.**
///    스트림은 소켓의 읽기나 쓰기가 [`WouldBlock`](ErrorKind::WouldBlock)을 돌려준 방향을 기억하고, 그
///    방향의 이벤트를 `ready`로 받기 전에는 그 방향으로 소켓을 건드리지 않는다(6번). 그래서 `ready`를
///    부르지 않으면 막힌 방향이 영영 풀리지 않아 연결이 멈춘다.
/// 1. **핸드셰이크를 먼저 끝낸다.** 만든 뒤에 이벤트를 기다리지 말고 [`handshake`](TlsStream::handshake)를
///    한 번 부르고, `false`면 기다리던 이벤트(6번)가 올 때마다 다시 부른다. `true`가 되기 전의
///    [`read`](Read::read), [`write`](Write::write), [`close_write`](TlsStream::close_write)는
///    [`NotConnected`](ErrorKind::NotConnected) 오류다.
/// 2. **`handshake`가 처음 `true`를 돌려주면 그 자리에서 읽기와 쓰기를 한 번씩 해 본다.** 핸드셰이크의
///    마지막 바이트와 함께 온 평문이 이미 세션에 들어 있을 수 있고, 그 이벤트는 다시 오지 않는다.
/// 3. **읽기는 소켓과 같은 규칙이다.** 읽기 이벤트가 오면 `read`가
///    [`WouldBlock`](ErrorKind::WouldBlock)을 돌려줄 때까지 읽는다. 차례 예산을 다 써서 그 전에 멈추면
///    [`Context::request_turn`](corgio::Context::request_turn)으로 차례를 요청한다. 복호화된 평문이
///    세션에 남아 있는 동안에는 소켓에서 더 오는 것이 없어도 `read`가 바이트를 돌려주고, 평문이 남아
///    있는데 `WouldBlock`을 돌려주는 일은 없다.
/// 4. **쓰기 이벤트가 오면 [`flush`](Write::flush)를 부른다.** 세션이 만든 암호문(`write`가 받은 평문,
///    핸드셰이크 메시지, 읽은 것에 답하는 경보)은 그것을 만든 호출이 바로 소켓에 써 본다. 소켓이 받지
///    않을 때만 세션에 남고, 그래서 남았다면 쓰기 이벤트가 온다. 남은 암호문은 스트림의 메서드가 불릴
///    때만 나가므로, 쓸 평문이 없어도 `flush`는 불러야 한다. `write`와 `close_write`는 안에서
///    `flush`를 한다.
/// 5. **받을 이벤트**는 읽기와 쓰기를 처음부터 함께 등록해 두거나, [`interest`](TlsStream::interest)가
///    알려 주는 대로 바꾼다.
/// 6. **[`WouldBlock`](ErrorKind::WouldBlock)을 돌려준 호출은 그 방향의 이벤트를 기다린다.** 그 전에
///    다시 불러도 소켓을 건드리지 않고 같은 값을 돌려주므로 해가 없다. 그래서 이벤트가 무엇이든
///    `ready`를 부른 뒤 `read`와 `flush`를 모두 부르는 단순한 핸들러도 헛돌지 않는다.
///    - `read`가 `WouldBlock`을 돌려줬으면 소켓에 읽을 것이 없는 것이다. 읽기 이벤트를 기다린다. 그
///      전의 `read`는 세션에 남은 평문만 돌려주고, 없으면 소켓을 읽지 않고 `WouldBlock`을 돌려준다.
///    - `write`, `flush`, `close_write`가 `WouldBlock`을 돌려줬으면 소켓이 암호문을 받지 않는 것이다.
///      쓰기 이벤트를 기다린다. 그 전의 쓰는 호출은 암호문을 세션에 둔 채 소켓에 쓰지 않는다. `write`는
///      버퍼 한도까지는 평문을 받아 `Ok`를 돌려준다. `close_write`가 `WouldBlock`을 돌려줬을 때 남은
///      일은 쓰기 이벤트에 부르는 `flush`가 한다(4번).
///    - `handshake`가 `false`를 돌려줬으면 [`interest`](TlsStream::interest)가 알려 준다. 쓰기가 들어
///      있으면 답을 소켓이 받지 않은 것이니 쓰기 이벤트를, 아니면 읽을 것이 없는 것이니 읽기 이벤트를
///      기다렸다가 다시 부른다.
///
///    스트림이 막힌 방향을 기억하는 까닭은 Windows다. Windows에서는 소켓의 어느 연산이든
///    `WouldBlock`을 돌려주면 `mio`가 등록된 방향을 모두 다시 켜고, 다시 켠 방향이 준비돼 있으면
///    이벤트가 또 온다([`Handler::ready`](corgio::Handler::ready)의 "막힌 쪽은 다시 해 보지 않는다").
///    그 이벤트에 막힌 방향을 다시 해 보면 같은 일이 끝없이 되풀이되어 스레드가 헛돈다. Linux와
///    macOS에서는 막힌 방향의 헛된 시스템 콜 하나가 줄어들 뿐이다.
///
/// `read`, `write`, `flush`, `handshake`, `close_write`는 [`Interrupted`](ErrorKind::Interrupted)를
/// 돌려주지 않는다. 소켓이 그 오류를 내면 안에서 다시 해 본다.
///
/// # 오류
///
/// TLS 오류([`rustls::Error`]: 핸드셰이크 실패, 읽히지 않는 레코드, 상대가 보낸 경보 등)는
/// [`InvalidData`](ErrorKind::InvalidData) 종류의 [`io::Error`]에 싸여 나온다. 원래 오류는
/// [`io::Error::get_ref`]와 `downcast_ref::<rustls::Error>()`로 꺼낸다. 다만 `InvalidData`가 모두
/// [`rustls::Error`]인 것은 아니다. 상대가 보낸 메시지가 `rustls`가 읽어 둘 수 있는 크기(핸드셰이크 중
/// 64 KiB)를 넘으면 `rustls`는 이유를 적은 글만 싼 `InvalidData`를 내고, 그때 `downcast_ref`는
/// `None`이다.
///
/// 받은 바이트가 TLS 오류를 일으키면, rustls가 만든 경보를 소켓에 한 번 써 보고 나서 오류를 돌려준다.
/// 오류를 일으킨 바이트와 같은 읽기에 들어온 평문은 내주지 않는다.
///
/// 읽는 호출(`read`)은 소켓의 쓰기 쪽 오류를 알리지 않는다. 읽다가 세션에 남은 암호문을 내보내려 했는데
/// 소켓이 오류를 내도, 읽어서 복호화한 평문과 상대의 `close_notify`를 먼저 내준다. 쓰기 쪽 오류는 다음
/// `write`, `flush`, `close_write`, `handshake`가 알린다.
///
/// `WouldBlock`이 아닌 오류를 돌려준 스트림은 더 쓸 수 없다. 등록을 해제하고 버린다.
///
/// # 닫기
///
/// - 상대가 `close_notify`를 보냈으면 그때까지 온 평문을 다 돌려준 뒤 `read`가 `Ok(0)`을 돌려준다.
///   상대가 보내기만 끝낸 것이고, 이쪽의 쓰기는 계속할 수 있다.
/// - 상대가 `close_notify` 없이 TCP를 닫았으면 그때까지 온 평문을 다 돌려준 뒤 `read`가
///   [`UnexpectedEof`](ErrorKind::UnexpectedEof) 오류를 돌려준다. 데이터가 중간에 잘렸을 수 있다.
/// - 이쪽의 보내기는 [`close_write`](TlsStream::close_write)로 끝낸다. `close_notify`와 그 앞의 암호문이
///   소켓으로 다 나간 뒤에 TCP FIN이 나간다.
/// - 스트림을 그냥 버리면 `close_notify`도, 아직 소켓에 쓰지 못한 암호문도 나가지 않는다.
///
/// # 다루지 않는 것
///
/// TLS 1.3의 0-RTT 데이터(early data)는 받지 않는다. 0-RTT 데이터를 받게 한 설정
/// ([`ServerConfig`]의 `max_early_data_size`가 0이 아니다)으로는 [`server`](TlsStream::server)가
/// 스트림을 만들지 않는다. 그 데이터는 `read`로 나오지 않아, 받았다고 믿는 상대의 데이터를 말없이 잃게
/// 되기 때문이다.
#[derive(Debug)]
pub struct TlsStream {
    socket: TcpStream,
    session: Connection,
    // 세션이 복호화해 들고 있는 평문 바이트 수.
    plaintext: usize,
    sending: Sending,
    // 소켓의 읽기, 쓰기가 `WouldBlock`을 돌려준 뒤 그 방향의 준비 이벤트를 아직 받지 못했다.
    blocked_read: bool,
    blocked_write: bool,
}

impl TlsStream {
    /// 받은 연결 위에서 TLS 서버 쪽을 시작한다. 이 호출은 소켓을 읽거나 쓰지 않는다.
    ///
    /// `socket`은 논블로킹이어야 하고, 런타임에 등록돼 있어도 되고 아니어도 된다.
    ///
    /// `prefix`는 TLS를 시작하기 전에 핸들러가 소켓에서 이미 읽어 버린, 상대의 TLS 바이트다. 평문으로
    /// 시작해 같은 연결에서 TLS로 넘어가는 프로토콜(MySQL 등)에서는 마지막 평문과 첫 TLS 바이트가 한 번의
    /// 읽기에 함께 올 수 있다. 그 TLS 바이트를 여기에 주면 소켓의 바이트보다 먼저 세션에 들어간다. 없으면
    /// `&[]`를 준다. 반대로 핸들러가 쓰려던 평문은 이 호출 전에 소켓에 다 써 두어야 한다.
    ///
    /// # Errors
    ///
    /// 아래의 경우에 [`StartError`]를 돌려준다. 그 안에 원인과 함께 넘겨받은 소켓이 들어 있다. 등록된
    /// 소켓이면 핸들러가 꺼내어 등록을 해제하고 버린다. 이때 상대에게 경보는 보내지 않는다.
    ///
    /// - `config`가 0-RTT 데이터를 받게 돼 있다(`max_early_data_size`가 0이 아니다):
    ///   [`InvalidInput`](ErrorKind::InvalidInput).
    /// - `config`로 세션을 만들지 못했거나 `prefix`가 TLS로 읽히지 않는다:
    ///   [`InvalidData`](ErrorKind::InvalidData).
    /// - 세션이 `prefix`를 끝까지 받지 않는다(상대의 `close_notify` 뒤에 바이트가 더 있을 때다):
    ///   [`InvalidData`](ErrorKind::InvalidData).
    pub fn server(
        socket: TcpStream,
        config: Arc<ServerConfig>,
        prefix: &[u8],
    ) -> Result<TlsStream, StartError> {
        if config.max_early_data_size > 0 {
            let error = io::Error::new(
                ErrorKind::InvalidInput,
                "TLS 1.3 early data is not supported: ServerConfig::max_early_data_size must be 0",
            );
            return Err(StartError::new(error, socket));
        }
        match ServerConnection::new(config) {
            Ok(session) => TlsStream::start(socket, session.into(), prefix),
            Err(error) => Err(StartError::new(tls_error(error), socket)),
        }
    }

    /// 맺은 연결 위에서 TLS 클라이언트 쪽을 시작한다. 이 호출은 소켓을 읽거나 쓰지 않는다.
    ///
    /// `name`은 상대 인증서에서 확인할 이름이고, DNS 이름이면 SNI로도 보낸다. `socket`과 `prefix`는
    /// [`server`](TlsStream::server)와 같다.
    ///
    /// 연결이 맺어지기 전의 소켓으로 만들어도 되지만, [`handshake`](TlsStream::handshake)는 연결이
    /// 맺어진 것을 확인한 뒤에 처음 부른다. 맺어지지 않은 소켓에 쓰면 OS에 따라 오류가 난다.
    ///
    /// # Errors
    ///
    /// [`server`](TlsStream::server)와 같다. 다만 0-RTT 데이터의 경우는 없다. 이 스트림은 핸드셰이크가
    /// 끝나기 전에 평문을 받지 않으므로 클라이언트 쪽에서 0-RTT 데이터를 보내는 일이 없다.
    pub fn client(
        socket: TcpStream,
        config: Arc<ClientConfig>,
        name: ServerName<'static>,
        prefix: &[u8],
    ) -> Result<TlsStream, StartError> {
        match ClientConnection::new(config, name) {
            Ok(session) => TlsStream::start(socket, session.into(), prefix),
            Err(error) => Err(StartError::new(tls_error(error), socket)),
        }
    }

    fn start(
        socket: TcpStream,
        mut session: Connection,
        prefix: &[u8],
    ) -> Result<TlsStream, StartError> {
        session.set_buffer_limit(Some(DEFAULT_BUFFER_LIMIT));
        let mut stream = TlsStream {
            socket,
            session,
            plaintext: 0,
            sending: Sending::Open,
            blocked_read: false,
            blocked_write: false,
        };
        // 세션은 한 번에 조금씩만 받으므로 다 들어갈 때까지 넣고 처리한다. 빈 조각을 넣으면 세션이
        // 그것을 TCP의 끝으로 여기므로, 남은 것이 있을 때만 넣는다.
        let mut rest = prefix;
        while !rest.is_empty() {
            let fed = stream.session.read_tls(&mut rest).and_then(|taken| {
                if taken == 0 {
                    // 세션은 상대의 close_notify를 받은 뒤로는 바이트를 받지 않는다. 남은 것을 말없이
                    // 버리지도, 받아 줄 때까지 돌지도 않는다.
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "the TLS session accepts no more of the prefix",
                    ));
                }
                stream.process()
            });
            if let Err(error) = fed {
                return Err(StartError::new(error, stream.socket));
            }
        }
        Ok(stream)
    }

    /// 핸드셰이크를 막히지 않는 데까지 진행한다. 끝났으면 `true`, 소켓의 다음 이벤트를 기다려야 하면
    /// `false`를 돌려준다. 끝난 뒤에 불러도 되고, 그때는 남은 암호문을 내보내 보고 `true`를 돌려준다.
    ///
    /// 만든 뒤에 이벤트를 기다리지 말고 한 번 부른다. 클라이언트 쪽은 첫 메시지를 보내야 하고, 서버 쪽은
    /// `prefix`로 받은 바이트의 답을 보내야 하는데, 어느 쪽에도 새 이벤트는 오지 않는다. `false`면
    /// 기다리던 이벤트가 왔을 때 다시 부른다. [`interest`](TlsStream::interest)에 쓰기가 들어 있으면 답을
    /// 소켓이 받지 않은 것이니 쓰기 이벤트를, 아니면 상대의 다음 메시지가 아직 오지 않은 것이니 읽기
    /// 이벤트를 기다린다([`TlsStream`]의 6번). 핸드셰이크에서는 읽은 것의 답을 써야 다음 것이 오므로,
    /// 쓰기가 막혔으면 쓰기 이벤트가 와야 나아간다. 그래서 소켓은 읽기와 쓰기 이벤트를 모두 받도록
    /// 등록돼 있거나, 호출 뒤마다 `interest`에 맞춰져 있어야 한다.
    ///
    /// 처음 `true`를 돌려준 호출 뒤에는 그 자리에서 `read`와 `write`를 해 본다. 상대가 핸드셰이크의
    /// 마지막 메시지에 이어 보낸 평문이 이미 세션에 들어 있을 수 있고
    /// ([`buffered_plaintext`](TlsStream::buffered_plaintext)), 그 이벤트는 다시 오지 않는다. `true`여도
    /// 이쪽의 마지막 메시지가 소켓에 다 나가지 못했을 수 있다. 그것은 쓰기 이벤트에 부르는
    /// [`flush`](Write::flush)가 내보낸다.
    ///
    /// 제한 시간은 없다. 핸드셰이크를 끝내지 않는 상대는 핸들러가 타이머로 닫는다.
    ///
    /// # Errors
    ///
    /// 핸드셰이크가 실패하면(인증서를 믿을 수 없다, 이름이 다르다, 상대가 경보를 보냈다 등)
    /// [`InvalidData`](ErrorKind::InvalidData)에 싸인 [`rustls::Error`]를, 상대가 도중에 TCP를 닫았으면
    /// [`UnexpectedEof`](ErrorKind::UnexpectedEof)를, 소켓 오류면 그 오류를 돌려준다.
    pub fn handshake(&mut self) -> io::Result<bool> {
        loop {
            // 보낼 것을 먼저 보낸다. 상대는 이쪽 차례의 메시지를 다 받아야 다음 메시지를 보낸다.
            match self.flush() {
                Ok(()) => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    return Ok(!self.session.is_handshaking());
                }
                Err(e) => return Err(e),
            }
            if !self.session.is_handshaking() {
                return Ok(true);
            }
            match self.pull() {
                Ok(0) => {
                    return Err(io::Error::new(
                        ErrorKind::UnexpectedEof,
                        "peer closed the connection during the TLS handshake",
                    ));
                }
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(false),
                Err(e) => return Err(e),
            }
        }
    }

    /// 보내기를 끝낸다. `close_notify`를 세션에 넣고, 그 앞의 암호문과 함께 소켓으로 다 내보낸 뒤 TCP
    /// FIN을 보낸다. 읽기는 그대로 할 수 있다.
    ///
    /// `Ok(())`면 FIN까지 나갔다. [`WouldBlock`](ErrorKind::WouldBlock)이면 암호문이 아직 남았고 FIN은
    /// 나가지 않았다. 남은 일은 쓰기 이벤트에 부르는 [`flush`](Write::flush)가 마저 하고, `flush`가
    /// `Ok(())`를 돌려주면 FIN까지 나간 것이다. 여러 번 불러도 `close_notify`는 한 번만 나간다.
    ///
    /// 이 호출 뒤의 `write`는 [`BrokenPipe`](ErrorKind::BrokenPipe) 오류다.
    ///
    /// # Errors
    ///
    /// 핸드셰이크가 끝나기 전이면 [`NotConnected`](ErrorKind::NotConnected)를 돌려주고 아무 일도 하지
    /// 않는다. 그 밖에는 [`flush`](Write::flush)의 오류다.
    pub fn close_write(&mut self) -> io::Result<()> {
        self.established()?;
        if self.sending == Sending::Open {
            self.session.send_close_notify();
            self.sending = Sending::Closing;
        }
        self.flush()
    }

    /// 이 소켓에 온 준비 이벤트를 알린다. 이벤트가 알려 준 방향의 막힘을 푼다: 읽기 이벤트면 다음
    /// `read`와 `handshake`가 소켓을 다시 읽고, 쓰기 이벤트면 다음 쓰는 호출이 소켓에 다시 쓴다.
    ///
    /// 이벤트를 받을 때마다 `read`나 `flush`보다 먼저 부른다([`TlsStream`]의 0번). 소켓을 건드리지
    /// 않는다.
    pub fn ready(&mut self, ready: Ready) {
        if ready.is_readable() {
            self.blocked_read = false;
        }
        if ready.is_writable() {
            self.blocked_write = false;
        }
    }

    /// 이 소켓이 지금 받아야 할 이벤트. 언제나 읽기가 들어 있고, 세션에 소켓으로 나가지 못한 암호문이
    /// 남아 있으면 쓰기가 더해진다.
    ///
    /// 읽기와 쓰기 이벤트를 처음부터 함께 등록해 두는 핸들러는 이 값에 맞춰 등록을 바꿀 필요가 없다.
    /// Linux와 macOS에서는 이벤트가 상태가 바뀔 때만 오므로 쓸 것이 없을 때 쓰기 이벤트가 거듭 오지 않는다.
    /// Windows에서는 소켓의 읽기가 `WouldBlock`으로 끝날 때마다 쓰기 이벤트가 한 번 더 올 수 있는데,
    /// 그 이벤트에 `ready`를 부르고 `read`와 `flush`를 불러도 막힌 읽기는 소켓을 건드리지 않으므로
    /// ([`TlsStream`]의 6번) 이벤트가 되풀이되지 않는다. 소켓의 어느 방향이 막혔는지는 이 값이 아니라
    /// 스트림이 기억한다. 읽기만 등록해 두는 핸들러는 스트림의 메서드를 부른 뒤마다 이 값을 보고,
    /// 등록해 둔 것과 다르면 [`Context::reregister`](corgio::Context::reregister)로 바꾼다. 쓰기가
    /// 들어 있는 동안에는 쓰기 이벤트가 와야 나아가는 일이 있다: 핸드셰이크의 답을 못 보냈거나,
    /// `write`가 `WouldBlock`을 돌려줬거나, `write`나 `close_write`가 받은 것이 소켓에 다 나가지 못했다.
    pub fn interest(&self) -> Interest {
        if self.session.wants_write() {
            Interest::READABLE | Interest::WRITABLE
        } else {
            Interest::READABLE
        }
    }

    /// 세션이 복호화해 들고 있고 아직 `read`로 내주지 않은 평문의 바이트 수.
    ///
    /// 0이 아니면 다음 `read`는 소켓을 읽지 않고 바이트를 돌려준다. 이 바이트에는 소켓의 이벤트가 다시
    /// 오지 않으므로, 핸들러가 읽기를 멈출 때 이 값이 0이 아니면 반드시 차례를 요청해야 한다. 0이어도
    /// `read`가 `WouldBlock`을 돌려주기 전이라면 소켓에 읽지 않은 바이트가 남아 있을 수 있으니, 그때의
    /// 규칙은 소켓과 같다(차례를 요청한다).
    pub fn buffered_plaintext(&self) -> usize {
        self.plaintext
    }

    /// 보낼 암호문을 세션이 얼마나 쌓아 둘지의 한도를 바이트로 정한다. 기본값은
    /// [`DEFAULT_BUFFER_LIMIT`]이다.
    ///
    /// 상대가 읽지 않아 소켓이 받지 않으면 `write`가 받은 평문은 암호문으로 세션에 남는다. 남은 것이
    /// 한도에 이르면 `write`는 더 받지 않고 [`WouldBlock`](ErrorKind::WouldBlock)을 돌려준다. 그래서
    /// 읽지 않는 상대가 이쪽에 쌓게 할 수 있는 양이 한도로 묶인다. rustls는 한도를 평문 바이트로 세므로
    /// 실제 암호문은 레코드마다 붙는 머리와 인증 태그만큼 더 크다. 핸드셰이크 메시지와 경보는 한도와
    /// 상관없이 쌓인다.
    ///
    /// 받는 쪽은 이 한도와 상관없이 묶여 있다. 스트림은 평문이 비었을 때만 소켓을 읽고, rustls가 읽어
    /// 두는 암호문은 핸드셰이크 중에는 64 KiB, 그 뒤에는 레코드 하나 남짓(약 18 KiB)을 넘지 않는다.
    ///
    /// # Panics
    ///
    /// `limit`이 0이면 패닉한다. 0이면 `write`가 평문을 영영 받지 못한다.
    pub fn set_buffer_limit(&mut self, limit: usize) {
        assert!(limit > 0, "the buffer limit must be at least 1 byte");
        self.session.set_buffer_limit(Some(limit));
    }

    /// TLS 세션. 핸드셰이크의 결과(프로토콜 버전, ALPN, 상대 인증서, 암호 스위트 등)를 여기서 읽는다.
    /// 클라이언트가 보낸 SNI는 [`Connection::Server`]의
    /// [`server_name`](rustls::ServerConnection::server_name)에 있다.
    pub fn connection(&self) -> &Connection {
        &self.session
    }

    /// 소켓. 상대 주소를 묻거나 소켓 옵션을 바꿀 때 쓴다. 이 소켓을 직접 읽거나 쓰면 TLS 스트림이
    /// 깨진다.
    pub fn socket(&self) -> &TcpStream {
        &self.socket
    }

    /// 소켓. 런타임에 등록하거나([`Context::register`](corgio::Context::register)), 받을 이벤트를
    /// 바꾸거나, 등록을 해제할 때 쓴다. 이 소켓을 직접 읽거나 쓰면 TLS 스트림이 깨진다.
    pub fn socket_mut(&mut self) -> &mut TcpStream {
        &mut self.socket
    }

    /// 스트림을 소켓과 세션으로 나눈다. TLS를 그만 쓰거나 세션을 직접 다룰 때 쓴다.
    ///
    /// 주고받던 바이트는 모두 세션에 그대로 있다: `read`로 내주지 않은 평문
    /// ([`buffered_plaintext`](TlsStream::buffered_plaintext)바이트)은 [`Connection::reader`]로 읽고,
    /// 소켓에 쓰지 못한 암호문([`interest`](TlsStream::interest)에 쓰기가 들어 있으면 있다)은
    /// [`Connection::write_tls`]로 내보낸다. 소켓의 등록은 건드리지 않는다.
    ///
    /// 스트림이 세션 밖에 따로 적어 두던 것은 하나이고, 나누면 사라진다:
    /// [`close_write`](TlsStream::close_write)를 불렀는지, 불렀다면 TCP FIN까지 보냈는지다. 나누기 전에
    /// 호출자가 확인할 것은 이렇다.
    ///
    /// - `close_write`를 부른 적이 없다: 세션에 `close_notify`가 들어 있지 않고 FIN도 나가지 않았다.
    ///   보내기를 끝내는 일은 모두 호출자의 몫이다.
    /// - `close_write`가 `Ok(())`를 돌려줬거나, 그 뒤의 `flush`가 `Ok(())`를 돌려줬다: `close_notify`와
    ///   FIN이 모두 나갔다. 더 할 일이 없다.
    /// - `close_write`가 `WouldBlock`을 돌려준 뒤 `flush`가 아직 `Ok(())`를 돌려주지 않았다:
    ///   `close_notify`는 세션의 암호문 안에 들어 있지만 FIN은 나가지 않았다. 호출자가 그 암호문을
    ///   `write_tls`로 다 내보낸 다음 소켓의 보내기를 직접 닫아야(`shutdown(Shutdown::Write)`) 한다.
    ///   `flush`가 `Ok(())`를 돌려줄 때까지 기다렸다가 나누면 이 일이 없다.
    ///
    /// 상대의 `close_notify` 뒤에 온 바이트는 여기에 없다. rustls는 `close_notify`를 받으면 소켓을 더
    /// 읽지 않지만, 같은 읽기에 딸려 온 바이트는 버린다. 그래서 TLS를 끝내고 같은 연결에서 평문을
    /// 이어 가는 프로토콜은, 상대가 `close_notify`의 답을 받은 뒤에 평문을 보내야 한다.
    pub fn into_parts(self) -> (TcpStream, Connection) {
        (self.socket, self.session)
    }

    // 핸드셰이크가 끝났는지 본다.
    fn established(&self) -> io::Result<()> {
        if self.session.is_handshaking() {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "the TLS handshake is not complete: call handshake() until it returns true",
            ));
        }
        Ok(())
    }

    // 소켓에서 암호문을 한 번 읽어 세션에 넣고 처리한다. 읽은 바이트 수를 돌려준다. 0이면 상대가 TCP를
    // 닫았다. 세션에 보낼 암호문이 있으면(처리하다가 만든 답, 앞서 못 보낸 것) 내보내 본다.
    fn pull(&mut self) -> io::Result<usize> {
        // 읽기가 막힌 뒤 읽기 이벤트가 아직 오지 않았다. 소켓을 건드리지 않는다.
        if self.blocked_read {
            return Err(ErrorKind::WouldBlock.into());
        }
        let read = loop {
            match self.session.read_tls(&mut self.socket) {
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    self.blocked_read = true;
                    return Err(e);
                }
                result => break result?,
            }
        };
        if read > 0 {
            // 받은 것의 답(핸드셰이크 메시지, 경보)은 받은 자리에서 내보낸다. 소켓이 쓸 수 있는 상태로
            // 그대로라면 쓰기 이벤트는 새로 오지 않으므로, 미뤄 두면 다음 쓰기까지 나가지 않는다. 소켓이
            // 받지 않아 남으면(WouldBlock) 쓰기 이벤트가 오고, 그때의 flush가 마저 내보낸다.
            //
            // 내보내다 난 오류는 여기서 알리지 않는다. 방금 읽어서 복호화한 평문과 상대의 close_notify를
            // 먼저 내줘야 하고, 평문 소켓도 받아 둔 데이터를 읽기에서 먼저 내준 뒤 쓰기에서 오류를
            // 알린다. 소켓의 쓰기 오류는 사라지지 않으므로 다음 write, flush, handshake가 알린다. 처리가
            // 실패했을 때의 flush는 rustls가 넣어 둔 경보를 실어 보내는 것이고, 연결은 이미 끝났다.
            let processed = self.process();
            let _ = self.flush();
            processed?;
        }
        Ok(read)
    }

    // 세션에 넣은 암호문을 처리하고, 그 결과로 세션이 들고 있는 평문의 양을 적는다.
    fn process(&mut self) -> io::Result<()> {
        let state = self.session.process_new_packets().map_err(tls_error)?;
        self.plaintext = state.plaintext_bytes_to_read();
        Ok(())
    }
}

impl Read for TlsStream {
    /// 평문을 읽는다. 세션에 평문이 있으면 그것을 돌려주고, 없으면 소켓에서 암호문을 읽어 푼다.
    ///
    /// - `Ok(n)` (`n > 0`): 평문 `n`바이트. 더 있을 수 있으니 계속 읽거나 차례를 요청한다.
    /// - `Ok(0)`: 상대가 `close_notify`로 보내기를 끝냈다(`buf`가 비어 있을 때도 0이다).
    /// - [`WouldBlock`](ErrorKind::WouldBlock): 세션에 평문이 없고 소켓도 비었다. 읽기 이벤트를 기다린다.
    ///
    /// 읽은 바이트에 세션이 답할 것(경보 등)이 있으면 이 호출이 소켓에 써 본다.
    /// 그러다 소켓이 쓰기 오류를 내도 이 호출은 그 오류를 돌려주지 않는다. 읽은 평문을 먼저 내주고, 쓰기
    /// 오류는 다음 `write`나 `flush`가 알린다.
    ///
    /// # Errors
    ///
    /// 핸드셰이크가 끝나기 전이면 [`NotConnected`](ErrorKind::NotConnected), 상대가 `close_notify` 없이
    /// TCP를 닫았으면 [`UnexpectedEof`](ErrorKind::UnexpectedEof), 받은 바이트가 TLS로 읽히지 않으면
    /// [`InvalidData`](ErrorKind::InvalidData)에 싸인 [`rustls::Error`], 소켓 오류면 그 오류다.
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.established()?;
        loop {
            match self.session.reader().read(buf) {
                Ok(n) => {
                    // 오류를 돌려준 뒤에도 불리면 세션에는 적어 둔 것보다 많은 평문이 있을 수 있다.
                    self.plaintext = self.plaintext.saturating_sub(n);
                    return Ok(n);
                }
                // 평문이 없고 연결은 살아 있다. 소켓에서 더 읽어 온다.
                Err(e) if e.kind() == ErrorKind::WouldBlock => {}
                Err(e) => return Err(e),
            }
            // 0바이트(TCP의 끝)도 세션이 적어 두므로, 다음 주기의 읽기가 끝을 알린다.
            self.pull()?;
        }
    }
}

impl Write for TlsStream {
    /// 평문을 쓴다. 받은 만큼을 암호문으로 만들어 세션에 넣고, 소켓이 받는 만큼 내보낸다.
    ///
    /// - `Ok(n)`: 평문 `n`바이트를 받았다. 그 암호문이 소켓에 다 나갔다는 뜻은 아니다. 남은 것은
    ///   쓰기 이벤트에 부르는 [`flush`](Write::flush)가 내보낸다.
    /// - [`WouldBlock`](ErrorKind::WouldBlock): 세션에 남은 암호문이 버퍼 한도
    ///   ([`set_buffer_limit`](TlsStream::set_buffer_limit))에 이르렀고 소켓도 받지 않는다. 한 바이트도
    ///   받지 않았다. 쓰기 이벤트를 기다렸다가 다시 쓴다.
    ///
    /// # Errors
    ///
    /// 핸드셰이크가 끝나기 전이면 [`NotConnected`](ErrorKind::NotConnected),
    /// [`close_write`](TlsStream::close_write)를 부른 뒤면 [`BrokenPipe`](ErrorKind::BrokenPipe)다.
    /// 그 밖에는 소켓 오류이거나, 앞서 난 TLS 오류다.
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.established()?;
        if self.sending != Sending::Open {
            return Err(io::Error::new(
                ErrorKind::BrokenPipe,
                "close_write() was called on this TLS stream",
            ));
        }
        let mut taken = self.session.writer().write(buf)?;
        if taken == 0 && !buf.is_empty() {
            // 세션에 남은 암호문이 한도까지 찼다. 소켓으로 내보내 자리를 만든다. 소켓이 받지 않으면
            // 그 WouldBlock을 그대로 돌려준다. 소켓이 막힌 것이므로 쓰기 이벤트가 온다.
            self.flush()?;
            taken = self.session.writer().write(buf)?;
            if taken == 0 {
                return Err(ErrorKind::WriteZero.into());
            }
        }
        match self.flush() {
            Err(e) if e.kind() != ErrorKind::WouldBlock => Err(e),
            _ => Ok(taken),
        }
    }

    /// 세션에 남은 암호문을 소켓으로 내보낸다. [`close_write`](TlsStream::close_write)를 부른 뒤라면
    /// 다 내보낸 다음 TCP FIN도 보낸다.
    ///
    /// `Ok(())`면 남은 것이 없다. [`WouldBlock`](ErrorKind::WouldBlock)이면 소켓이 더 받지 않아 남았다.
    /// 쓰기 이벤트가 오면 다시 부른다. 핸드셰이크 중에도 부를 수 있다.
    fn flush(&mut self) -> io::Result<()> {
        while self.session.wants_write() {
            // 쓰기가 막힌 뒤 쓰기 이벤트가 아직 오지 않았다. 암호문을 세션에 둔 채 소켓을 건드리지 않는다.
            if self.blocked_write {
                return Err(ErrorKind::WouldBlock.into());
            }
            match self.session.write_tls(&mut self.socket) {
                Ok(0) => return Err(ErrorKind::WriteZero.into()),
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    self.blocked_write = true;
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        }
        if self.sending == Sending::Closing {
            self.socket.shutdown(Shutdown::Write)?;
            self.sending = Sending::Closed;
        }
        Ok(())
    }
}

// TLS 오류를 io::Error에 싼다. rustls의 `complete_io`와 같은 종류(InvalidData)를 쓴다.
fn tls_error(error: rustls::Error) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::pki_types::PrivateKeyDer;
    use rustls::RootCertStore;
    use std::net::TcpListener;
    use std::thread;
    use std::time::{Duration, Instant};

    const TIMEOUT: Duration = Duration::from_secs(10);

    // 한쪽 세션이 보낼 것을 모두 다른 쪽 세션에 넣고 처리한다.
    fn transfer(from: &mut Connection, to: &mut Connection) {
        let mut wire = Vec::new();
        while from.wants_write() {
            from.write_tls(&mut wire).unwrap();
        }
        let mut rest = &wire[..];
        while !rest.is_empty() {
            to.read_tls(&mut rest).unwrap();
            to.process_new_packets().unwrap();
        }
    }

    // 핸드셰이크를 메모리에서 끝낸 서버 쪽과 클라이언트 쪽 세션.
    fn established_sessions() -> (Connection, Connection) {
        let name = "localhost".to_string();
        let certified = rcgen::generate_simple_self_signed(vec![name.clone()]).unwrap();
        let certificate = certified.cert.der().clone();
        let key = PrivateKeyDer::try_from(certified.signing_key.serialize_der()).unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(certificate.clone()).unwrap();
        let server = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![certificate], key)
            .unwrap();
        let client = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let mut server = Connection::from(ServerConnection::new(Arc::new(server)).unwrap());
        let name = ServerName::try_from(name).unwrap();
        let mut client = Connection::from(ClientConnection::new(Arc::new(client), name).unwrap());
        while server.is_handshaking() || client.is_handshaking() {
            transfer(&mut client, &mut server);
            transfer(&mut server, &mut client);
        }
        (server, client)
    }

    // 맺어진 소켓 한 쌍: 스트림에 줄 논블로킹 소켓과 논블로킹 상대 소켓.
    fn sockets() -> (TcpStream, std::net::TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let local = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (peer, _) = listener.accept().unwrap();
        local.set_nonblocking(true).unwrap();
        peer.set_nonblocking(true).unwrap();
        (TcpStream::from_std(local), peer)
    }

    // 상대 소켓에서 읽을 수 있는 것을 다 읽는다. 새 바이트가 `quiet` 동안 오지 않으면 멈추고, 읽은 바이트
    // 수를 돌려준다.
    fn drain(peer: &mut std::net::TcpStream, quiet: Duration) -> usize {
        let mut buf = vec![0; 64 * 1024];
        let mut total = 0;
        let mut last = Instant::now();
        while last.elapsed() < quiet {
            match peer.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    total += n;
                    last = Instant::now();
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(1))
                }
                Err(e) => panic!("peer read: {e}"),
            }
        }
        total
    }

    // 읽기가 `WouldBlock`을 받은 뒤에는 소켓에 바이트가 와도, 읽기 이벤트를 `ready`로 받기 전에는 소켓을
    // 읽지 않는다. 쓰기 이벤트로는 풀리지 않는다.
    #[test]
    fn blocked_read_is_not_retried_until_a_read_event() {
        let (mut server, client) = established_sessions();
        let (socket, mut peer) = sockets();
        let mut stream = TlsStream::start(socket, client, &[]).unwrap();
        let mut buf = [0; 64];
        assert_eq!(
            stream.read(&mut buf).unwrap_err().kind(),
            ErrorKind::WouldBlock
        );

        server.writer().write_all(b"hello").unwrap();
        while server.wants_write() {
            server.write_tls(&mut peer).unwrap();
        }
        // 바이트가 이쪽 소켓에 닿을 때까지 기다린다. peek은 바이트를 소켓에 남겨 둔다.
        let deadline = Instant::now() + TIMEOUT;
        while !matches!(stream.socket().peek(&mut buf), Ok(n) if n > 0) {
            assert!(Instant::now() < deadline, "the record never arrived");
            thread::sleep(Duration::from_millis(1));
        }

        assert_eq!(
            stream.read(&mut buf).unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
        stream.ready(Ready::new(false, true));
        assert_eq!(
            stream.read(&mut buf).unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
        // 스트림은 소켓을 읽지 않았다. 바이트가 그대로 있다.
        assert!(matches!(stream.socket().peek(&mut buf), Ok(n) if n > 0));

        stream.ready(Ready::new(true, false));
        let n = stream.read(&mut buf).unwrap();
        assert_eq!(&buf[..n], b"hello");
    }

    // 쓰기가 `WouldBlock`을 받은 뒤에는 소켓에 자리가 나도, 쓰기 이벤트를 `ready`로 받기 전에는 소켓에
    // 쓰지 않는다. 암호문은 세션에 남아 있다가 쓰기 이벤트 뒤의 `flush`로 나간다.
    #[test]
    fn blocked_write_is_not_retried_until_a_write_event() {
        const QUIET: Duration = Duration::from_millis(100);
        let (_server, client) = established_sessions();
        let (socket, mut peer) = sockets();
        let mut stream = TlsStream::start(socket, client, &[]).unwrap();
        let chunk = [7; 16 * 1024];
        let mut taken = 0;
        loop {
            match stream.write(&chunk) {
                Ok(n) => taken += n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) => panic!("write: {e}"),
            }
            assert!(taken < 1024 * 1024 * 1024, "the socket never refused");
        }
        assert!(stream.interest().is_writable());

        // 상대가 다 읽어 이쪽 소켓에 자리가 난다. 세션에는 암호문이 남아 있다.
        assert!(drain(&mut peer, QUIET) > 0);
        assert_eq!(stream.flush().unwrap_err().kind(), ErrorKind::WouldBlock);
        stream.ready(Ready::new(true, false));
        assert_eq!(stream.flush().unwrap_err().kind(), ErrorKind::WouldBlock);
        // 스트림은 소켓에 쓰지 않았다.
        assert_eq!(drain(&mut peer, QUIET), 0);
        assert!(stream.interest().is_writable());

        stream.ready(Ready::new(false, true));
        let deadline = Instant::now() + TIMEOUT;
        let mut sent = 0;
        loop {
            match stream.flush() {
                Ok(()) => break,
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    sent += drain(&mut peer, Duration::from_millis(10));
                    stream.ready(Ready::new(false, true));
                }
                Err(e) => panic!("flush: {e}"),
            }
            assert!(Instant::now() < deadline, "the session never emptied");
        }
        sent += drain(&mut peer, QUIET);
        assert!(sent > 0);
        assert!(!stream.interest().is_writable());
    }

    // 세션은 상대의 close_notify를 받은 뒤로는 바이트를 받지 않는다. 그런 세션에 prefix를 넣으면 한
    // 바이트도 줄지 않는데, 그때 받아 줄 때까지 돌지 않고 오류와 함께 소켓을 돌려주는지 본다. 소켓에서
    // 읽은 바이트만으로는 세션이 이 상태에 이르지 못하므로(핸드셰이크는 이쪽의 답이 나가야 끝난다),
    // 세션을 메모리에서 그 상태로 만들어 넣는다.
    #[test]
    fn prefix_after_close_notify_is_an_error_not_a_loop() {
        let (mut server, mut client) = established_sessions();
        client.send_close_notify();
        transfer(&mut client, &mut server);

        // 스트림을 만드는 일은 소켓을 읽거나 쓰지 않는다. 맺어지기를 기다릴 필요도 없다.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let socket = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let error = TlsStream::start(socket, server, b"after the end").unwrap_err();
        assert_eq!(error.error().kind(), ErrorKind::InvalidData);
    }
}
