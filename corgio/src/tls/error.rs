//! 스트림을 시작하지 못했을 때의 오류 [`StartError`].

use crate::sock::Sock;
use std::error::Error;
use std::fmt;
use std::io;

/// [`TlsStream::server`](super::TlsStream::server)와 [`TlsStream::client`](super::TlsStream::client)가
/// 스트림을 시작하지 못했을 때 돌려주는 오류. 원인과, 넘겨받았던 [`Sock`]을 함께 든다.
///
/// 생성자는 소켓 번호를 값으로 넘겨받으므로, 실패했을 때 돌려주지 않으면 핸들러가 그 소켓을 닫을 길을 잃는다.
/// 표준 라이브러리의 [`std::io::IntoInnerError`]와 같은 꼴이다.
///
/// 핸들러는 [`into_sock`](StartError::into_sock)이나 [`into_parts`](StartError::into_parts)로 번호를 꺼내
/// [`Context::close`](crate::Context::close)로 닫는다. 생성자는 소켓에 요청을 넣지 않으므로 걸린
/// 요청은 없다.
#[derive(Debug)]
pub struct StartError {
    error: io::Error,
    sock: Sock,
}

impl StartError {
    pub(crate) fn new(error: io::Error, sock: Sock) -> StartError {
        StartError { error, sock }
    }

    /// 시작하지 못한 원인.
    ///
    /// - [`InvalidInput`](io::ErrorKind::InvalidInput): 설정이 0-RTT 데이터를 받게 돼 있다
    ///   (`ServerConfig::max_early_data_size`가 0이 아니다).
    /// - [`InvalidData`](io::ErrorKind::InvalidData): `rustls`가 설정으로 세션을 만들지 못했거나 `prefix`를
    ///   TLS로 읽지 못했으면 [`rustls::Error`](crate::tls::rustls::Error)가 싸여 있고, 세션이 `prefix`를
    ///   끝까지 받지 않았으면 이유를 적은 글이 싸여 있다.
    pub fn error(&self) -> &io::Error {
        &self.error
    }

    /// 넘겨받았던 소켓 번호. 생성자는 소켓에 요청을 넣지 않으므로 넘겨받았을 때 그대로다.
    pub fn into_sock(self) -> Sock {
        self.sock
    }

    /// 원인과 소켓 번호로 나눈다.
    pub fn into_parts(self) -> (io::Error, Sock) {
        (self.error, self.sock)
    }
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(f)
    }
}

impl Error for StartError {}

/// 원인만 남긴다. [`Sock`]은 버려지지만 소켓은 닫히지 않고 그 스레드의 표에 남는다. 그래서 `?`로 올리기 전에
/// 번호를 꺼내 [`Context::close`](crate::Context::close)로 닫아야 한다.
impl From<StartError> for io::Error {
    fn from(error: StartError) -> io::Error {
        error.error
    }
}
