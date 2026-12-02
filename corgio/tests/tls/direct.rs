//! 런타임 없이 스트림을 직접 부르는 테스트. 소켓의 상태(상대가 읽지 않는다, 이쪽의 보내기가 닫혔다)를
//! 테스트가 정해 놓고, 스트림이 그때 돌려주는 값을 하나씩 본다. 준비 이벤트를 기다리는 대신 읽기와 쓰기
//! 이벤트를 흉내 내어 `ready`에 주고, `WouldBlock`이 아닌 값이 나올 때까지 잠깐씩 쉬며 다시 부른다.

use crate::common::{self, BlockingClient, Pki, Versions, NAME, SOCKET_BUFFER, TIMEOUT};
use corgio::mio::net::TcpStream;
use corgio::tls::rustls::{ClientConnection, ServerConfig, StreamOwned};
use corgio::tls::TlsStream;
use corgio::Ready;
use socket2::SockRef;
use std::io::{self, ErrorKind, Read, Write};
use std::net::Shutdown;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

// 맺어진 소켓 한 쌍: 스트림에 줄 논블로킹 소켓과 블로킹 상대의 소켓. 버퍼는 양쪽 모두 `SOCKET_BUFFER`다.
fn sockets() -> (TcpStream, std::net::TcpStream) {
    let (addr, accepting) = common::blocking_listener();
    let peer = common::connect(addr);
    let accepted = accepting();
    accepted.set_nonblocking(true).unwrap();
    SockRef::from(&accepted)
        .set_send_buffer_size(SOCKET_BUFFER)
        .unwrap();
    (TcpStream::from_std(accepted), peer)
}

// `WouldBlock`이 아닌 값이 나올 때까지 다시 부른다. 부르기 전마다 읽기와 쓰기 이벤트가 왔다고 알려
// 막힌 방향을 푼다. 제한 시간을 넘기면 패닉한다.
fn retry<T>(
    stream: &mut TlsStream,
    mut call: impl FnMut(&mut TlsStream) -> io::Result<T>,
) -> io::Result<T> {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        stream.ready(Ready::new(true, true));
        match call(stream) {
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                assert!(
                    Instant::now() < deadline,
                    "the call kept returning WouldBlock"
                );
                thread::sleep(Duration::from_millis(1));
            }
            result => return result,
        }
    }
}

// 핸드셰이크가 끝날 때까지 다시 부른다.
fn handshake(stream: &mut TlsStream) -> io::Result<()> {
    retry(stream, |stream| match stream.handshake()? {
        true => Ok(()),
        false => Err(ErrorKind::WouldBlock.into()),
    })
}

// 핸드셰이크를 끝낸 서버 쪽 스트림과 블로킹 클라이언트.
fn established(pki: &Pki, versions: Versions) -> (TlsStream, BlockingClient) {
    let (socket, peer) = sockets();
    let mut stream = TlsStream::server(socket, pki.server_config(versions, &[]), &[]).unwrap();
    let name = common::server_name(NAME);
    let session = ClientConnection::new(pki.client_config(versions, &[]), name).unwrap();
    let mut client = StreamOwned::new(session, peer);
    thread::scope(|scope| {
        let client = scope.spawn(|| common::finish_handshake(&mut client));
        handshake(&mut stream).unwrap();
        client.join().unwrap().unwrap();
    });
    (stream, client)
}

// 상대가 읽지 않는 동안, 스트림이 받아 주지 않을 때까지 `data`를 쓴다. 받아 준 바이트 수를 돌려준다.
fn write_until_refused(stream: &mut TlsStream, data: &[u8]) -> usize {
    let mut accepted = 0;
    loop {
        let end = data.len().min(accepted + 1024);
        assert!(accepted < end, "the stream never refused to take more");
        match stream.write(&data[accepted..end]) {
            Ok(n) => accepted += n,
            Err(e) => {
                assert_eq!(e.kind(), ErrorKind::WouldBlock);
                return accepted;
            }
        }
    }
}

// 읽다가 세션에 남은 암호문을 내보내려 했는데 소켓이 쓰기 오류를 내는 경우. 읽어서 복호화한 평문과 상대의
// close_notify를 먼저 내주고, 쓰기 오류는 쓰는 호출이 알려야 한다.
#[test]
fn write_side_error_does_not_hide_what_was_read() {
    let pki = Pki::new(0);
    for versions in common::versions() {
        let (mut stream, mut client) = established(&pki, versions);
        // 이쪽 소켓의 보내기를 닫는다. 이 뒤로 소켓에 쓰면 오류가 나고, 읽기는 그대로 된다.
        stream.socket().shutdown(Shutdown::Write).unwrap();
        // close_notify는 소켓으로 나가지 못하고 세션에 남는다.
        assert_eq!(
            stream.close_write().unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );
        assert!(stream.interest().is_writable());

        client.write_all(b"last words").unwrap();
        client.conn.send_close_notify();
        client.flush().unwrap();

        // 읽는 호출은 세션에 남은 암호문을 내보내려다 같은 오류를 만나지만, 읽은 것을 내준다.
        let mut buf = [0; 64];
        let n = retry(&mut stream, |stream| stream.read(&mut buf)).unwrap();
        assert_eq!(&buf[..n], b"last words");
        assert_eq!(
            retry(&mut stream, |stream| stream.read(&mut buf)).unwrap(),
            0
        );
        // 쓰기 쪽 오류는 쓰는 호출이 알린다.
        assert_eq!(stream.flush().unwrap_err().kind(), ErrorKind::BrokenPipe);
    }
}

// 상대가 읽지 않을 때 세션에 쌓이는 암호문이 버퍼 한도로 묶이는지 본다. 쌓인 양은 스트림을 나눠 세션에서
// 직접 꺼내어 잰다.
#[test]
fn pending_ciphertext_is_bounded_by_the_buffer_limit() {
    const LIMIT: usize = 8 * 1024;
    // 한도는 평문 바이트로 세므로, 마지막으로 받은 레코드의 머리와 인증 태그만큼은 넘을 수 있다.
    const RECORD_OVERHEAD: usize = 64;
    let pki = Pki::new(0);
    for versions in common::versions() {
        let (mut stream, client) = established(&pki, versions);
        stream.set_buffer_limit(LIMIT);
        let accepted = write_until_refused(&mut stream, &common::payload(1024 * 1024));
        assert!(accepted > 0);
        // 받지 않은 이유는 소켓이 막혀서이므로, 쓰기 이벤트를 받아야 한다고 알려 준다.
        assert!(stream.interest().is_writable());

        let (_socket, mut session) = stream.into_parts();
        let mut pending = Vec::new();
        while session.wants_write() {
            session.write_tls(&mut pending).unwrap();
        }
        assert!(!pending.is_empty());
        assert!(
            pending.len() <= LIMIT + RECORD_OVERHEAD,
            "{} bytes of ciphertext were pending with a limit of {LIMIT}",
            pending.len()
        );
        drop(client);
    }
}

// 암호문이 남아 있을 때의 close_write: FIN은 나가지 않고 WouldBlock이다. 그 뒤의 flush가 남은 암호문과
// close_notify를 다 내보내고 나서 FIN을 보낸다.
#[test]
fn close_write_that_would_block_sends_fin_once_flushed() {
    let pki = Pki::new(0);
    let data = common::payload(1024 * 1024);
    for versions in common::versions() {
        let (mut stream, mut client) = established(&pki, versions);
        let accepted = write_until_refused(&mut stream, &data);
        assert_eq!(
            stream.close_write().unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
        // 보내기를 끝낸 뒤의 쓰기는 받지 않는다.
        assert_eq!(
            stream.write(b"more").unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );

        let received = thread::scope(|scope| {
            // 상대가 끝까지 읽는다. close_notify를 받지 못하고 TCP가 끝나면 이 읽기는 오류다.
            let reader = scope.spawn(|| {
                let mut received = Vec::new();
                client.read_to_end(&mut received).map(|_| received)
            });
            // 쓰기 이벤트 대신 다시 부른다. Ok(())면 FIN까지 나갔다.
            retry(&mut stream, |stream| stream.flush()).unwrap();
            reader.join().unwrap().unwrap()
        });
        assert!(
            received == data[..accepted],
            "the peer did not receive exactly what was accepted"
        );
        // close_notify 뒤에 TCP FIN이 와 있다.
        assert_eq!(client.sock.read(&mut [0]).unwrap(), 0);
    }
}

#[test]
fn peer_closing_during_the_handshake_is_unexpected_eof() {
    let pki = Pki::new(0);
    for versions in common::versions() {
        let (socket, mut peer) = sockets();
        let config = pki.server_config(versions, &[]);
        let mut stream = TlsStream::server(socket, config, &[]).unwrap();
        // 첫 메시지의 앞부분만 보내고 TCP를 닫는다.
        let name = common::server_name(NAME);
        let mut session = ClientConnection::new(pki.client_config(versions, &[]), name).unwrap();
        let mut hello = Vec::new();
        session.write_tls(&mut hello).unwrap();
        peer.write_all(&hello[..hello.len() / 2]).unwrap();
        drop(peer);

        let error = handshake(&mut stream).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
    }
}

// 스트림을 만들지 못하면 원인과 함께 넘겨준 소켓이 돌아온다.
#[test]
fn start_errors_hand_the_socket_back() {
    let pki = Pki::new(0);
    let config = pki.server_config(common::versions()[0], &[]);

    // TLS가 아닌 prefix.
    let (socket, _peer) = sockets();
    let local = socket.local_addr().unwrap();
    let error =
        TlsStream::server(socket, Arc::clone(&config), b"GET / HTTP/1.1\r\n\r\n").unwrap_err();
    assert_eq!(error.error().kind(), ErrorKind::InvalidData);
    assert!(common::tls_error(error.error()).is_some());
    assert_eq!(error.to_string(), error.error().to_string());
    let (error, socket) = error.into_parts();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(socket.local_addr().unwrap(), local);

    // 0-RTT 데이터를 받게 한 설정. 스트림은 그 데이터를 내줄 길이 없으므로 만들지 않는다.
    let mut early = ServerConfig::clone(&config);
    early.max_early_data_size = 1024;
    let error = TlsStream::server(socket, Arc::new(early), &[]).unwrap_err();
    assert_eq!(error.error().kind(), ErrorKind::InvalidInput);
    assert!(common::tls_error(error.error()).is_none());
    // 소켓이 필요 없으면 io::Error로 바꿔 올린다.
    assert_eq!(io::Error::from(error).kind(), ErrorKind::InvalidInput);
}
