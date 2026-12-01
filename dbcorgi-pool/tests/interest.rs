//! 등록한 소스가 받을 소식의 종류를 바꾼다(reregister). 번호는 그대로이고, 바꾼 종류의 소식만 온다.

use dbcorgi_pool::mio::net::TcpStream;
use dbcorgi_pool::mio::Interest;
use dbcorgi_pool::{Builder, Context, Handler, Id, Ready};
use std::io::{ErrorKind, Read, Write};
use std::net::SocketAddr;

// "ping"을 읽으면 쓰기 소식만 받도록 바꾸고, 쓰기 소식이 오면 "pong"을 쓴 뒤 읽기 소식만 받도록 되돌리는 핸들러.
#[derive(Default)]
struct Flip {
    conn: Option<(Id, TcpStream)>,
    // 지금 쓰기 소식을 기다리는 중인가.
    writing: bool,
    problems: Vec<&'static str>,
}

impl Handler for Flip {
    type Message = ();

    fn accepted(
        &mut self,
        cx: &mut Context<'_, ()>,
        _listener: usize,
        mut stream: TcpStream,
        _peer: SocketAddr,
    ) {
        let id = cx.register(&mut stream, Interest::READABLE).unwrap();
        self.conn = Some((id, stream));
    }

    fn ready(&mut self, cx: &mut Context<'_, ()>, id: Id, ready: Ready) {
        let (conn_id, stream) = self.conn.as_mut().unwrap();
        assert_eq!(
            id, *conn_id,
            "the id does not change when the interest does"
        );

        if self.writing {
            if ready.is_readable() || !ready.is_writable() {
                self.problems.push("expected a writable-only event");
            }
            let report = if self.problems.is_empty() {
                "pong".to_string()
            } else {
                self.problems.join("; ")
            };
            assert_eq!(stream.write(report.as_bytes()).unwrap(), report.len());
            cx.reregister(id, stream, Interest::READABLE).unwrap();
            self.writing = false;
            return;
        }

        if !ready.is_readable() || ready.is_writable() {
            self.problems.push("expected a readable-only event");
        }
        let mut ping = [0; 4];
        match stream.read(&mut ping) {
            Ok(4) => {
                // 소켓에는 쓸 자리가 있으므로 바꾸자마자 쓰기 소식이 온다.
                cx.reregister(id, stream, Interest::WRITABLE).unwrap();
                self.writing = true;
            }
            // 클라이언트가 닫았다.
            Ok(0) => {
                let (id, mut stream) = self.conn.take().unwrap();
                cx.deregister(id, &mut stream).unwrap();
            }
            Ok(n) => panic!("read {n} bytes"),
            Err(e) if e.kind() == ErrorKind::WouldBlock => {}
            Err(e) => panic!("read: {e}"),
        }
    }
}

#[test]
fn reregister_switches_between_read_and_write_events() {
    let runtime = Builder::new()
        .threads(1)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(|_cx| Flip::default())
        .unwrap();
    let mut client = std::net::TcpStream::connect(runtime.local_addrs()[0]).unwrap();

    // 두 번 왕복해, 읽기 → 쓰기 → 읽기로 바꾼 뒤에도 소식이 제대로 오는지 본다.
    for _ in 0..2 {
        client.write_all(b"ping").unwrap();
        let mut reply = [0; 4];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"pong");
    }
    drop(client);

    runtime.stop();
    runtime.join().unwrap();
}
