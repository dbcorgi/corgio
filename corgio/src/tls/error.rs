//! 스트림을 만들지 못했을 때의 오류 [`StartError`].

use crate::net::TcpStream;
use std::error::Error;
use std::fmt;
use std::io;

/// [`TlsStream::server`](crate::tls::TlsStream::server)와 [`TlsStream::client`](crate::tls::TlsStream::client)가
/// 스트림을 만들지 못했을 때 돌려주는 오류. 넘겨받은 소켓을 함께 돌려준다.
///
/// 생성자는 소켓을 값으로 넘겨받으므로, 실패했을 때 소켓을 돌려주지 않으면 핸들러가 그 소켓의 등록을
/// 해제할 길이 없다. 표준 라이브러리의 [`std::io::IntoInnerError`]와 같은 꼴이다: 실패한 원인과, 실패한
/// 연산에 넘겼던 값을 함께 들고 있다.
///
/// 소켓이 런타임에 등록돼 있었다면 [`into_socket`](StartError::into_socket)이나
/// [`into_parts`](StartError::into_parts)로 꺼내 등록을 해제하고 나서 버린다. 등록하기 전의 소켓이라면
/// 오류를 그냥 버려도 되고(소켓은 닫힌다), `?`로 [`io::Error`]로 바꿔 올려도 된다.
#[derive(Debug)]
pub struct StartError {
    error: io::Error,
    socket: TcpStream,
}

impl StartError {
    pub(crate) fn new(error: io::Error, socket: TcpStream) -> StartError {
        StartError { error, socket }
    }

    /// 스트림을 만들지 못한 원인.
    ///
    /// - [`InvalidInput`](io::ErrorKind::InvalidInput): 설정이 0-RTT 데이터를 받게 돼 있다
    ///   (`ServerConfig::max_early_data_size`가 0이 아니다).
    /// - [`InvalidData`](io::ErrorKind::InvalidData): `rustls`가 설정으로 세션을 만들지 못했거나
    ///   `prefix`를 TLS로 읽지 못했으면 [`rustls::Error`]가 싸여 있고, 세션이 `prefix`를 끝까지 받지
    ///   않았으면 이유를 적은 글이 싸여 있다.
    pub fn error(&self) -> &io::Error {
        &self.error
    }

    /// 넘겨받았던 소켓. 생성자는 소켓을 읽거나 쓰지 않으므로 넘겨받았을 때 그대로다.
    pub fn into_socket(self) -> TcpStream {
        self.socket
    }

    /// 원인과 소켓으로 나눈다.
    pub fn into_parts(self) -> (io::Error, TcpStream) {
        (self.error, self.socket)
    }
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(f)
    }
}

impl Error for StartError {}

/// 원인만 남기고 소켓은 버린다(닫는다). 등록하기 전의 소켓으로 만들다 실패했을 때 `?`로 올리는 데 쓴다.
impl From<StartError> for io::Error {
    fn from(error: StartError) -> io::Error {
        error.error
    }
}
