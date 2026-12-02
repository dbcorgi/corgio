//! 테스트 클라이언트가 함께 쓰는 것.

use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

// 런타임이 답하지 않을 때 테스트가 멈춰 서지 않고 실패하게 하는 제한 시간.
const TIMEOUT: Duration = Duration::from_secs(10);

/// 런타임에 연결한다. 연결, 읽기, 쓰기에 모두 제한 시간이 걸려 있어, 넘기면 그 호출이 오류로 끝난다.
pub fn connect(addr: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect_timeout(&addr, TIMEOUT).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(TIMEOUT)).unwrap();
    stream
}
