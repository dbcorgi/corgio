//! 평문으로 시작한 연결을 TLS로 넘기기(이미 읽어 버린 TLS 바이트를 `prefix`로 넘긴다)와, TLS 스트림을
//! 소켓과 세션으로 나누기.
//!
//! 서버는 연결을 수락하면 평문으로 `HELLO\n`을 보낸다. 클라이언트가 `STARTTLS\n`을 보내면 그 뒤로는
//! TLS다. 클라이언트는 `STARTTLS\n`과 TLS의 첫 메시지를 한 번의 쓰기로 보내므로, 서버는 둘을 한 번에
//! 읽는다.

use crate::common::{self, Pki, Running, NAME, TIMEOUT};
use corgio::mio::net::TcpStream;
use corgio::mio::Interest;
use corgio::tls::rustls::{ClientConnection, ServerConfig, StreamOwned};
use corgio::tls::TlsStream;
use corgio::{Builder, Context, Handler, Id, Ready};
use std::collections::HashMap;
use std::io::{ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{mpsc, Arc};

const GREETING: &[u8] = b"HELLO\n";
const START: &[u8] = b"STARTTLS\n";

// 스트림을 나눈 서버가 알리는 것.
struct Split {
    // 스트림의 read로 읽은 첫 바이트.
    first: u8,
    // 나누기 직전에 스트림이 알려 준, 세션에 남은 평문의 양.
    buffered: usize,
    // 나눈 뒤에 세션에서 직접 읽은 나머지 평문.
    rest: Vec<u8>,
}

enum Conn {
    // 평문으로 주고받는 중. 줄이 끝날 때까지 읽은 바이트를 모은다.
    Plain {
        stream: TcpStream,
        line: Vec<u8>,
    },
    // TLS로 넘어갔다. 스트림은 평문 소켓보다 훨씬 커서(1 KiB 남짓) 따로 둔다.
    Tls {
        tls: Box<TlsStream>,
        established: bool,
    },
}

// 연결을 한 걸음 나아가게 한 결과.
enum Step {
    // 소켓의 다음 이벤트를 기다린다.
    Keep(Conn),
    // 끝났다. 소켓의 등록을 해제하고 버린다.
    Close(TcpStream),
}

struct Starter {
    config: Arc<ServerConfig>,
    // 마지막으로 TLS로 넘어간 연결이 평문과 함께 읽어 버린 TLS 바이트의 수.
    prefix: Arc<AtomicUsize>,
    // 있으면 TLS로 받은 것을 돌려보내지 않고, 한 바이트만 읽은 뒤 스트림을 나눠 그 결과를 알린다.
    split: Option<mpsc::Sender<Split>>,
    conns: HashMap<Id, Conn>,
}

impl Starter {
    fn advance(&self, conn: Conn) -> Step {
        let (mut tls, established) = match conn {
            Conn::Tls { tls, established } => (tls, established),
            Conn::Plain {
                mut stream,
                mut line,
            } => {
                let mut buf = [0; 4096];
                loop {
                    match stream.read(&mut buf) {
                        Ok(0) => return Step::Close(stream),
                        Ok(n) => line.extend_from_slice(&buf[..n]),
                        Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                        Err(_) => return Step::Close(stream),
                    }
                }
                let Some(end) = line.iter().position(|&byte| byte == b'\n') else {
                    return Step::Keep(Conn::Plain { stream, line });
                };
                assert_eq!(&line[..=end], START);
                // 줄 뒤에 딸려 온 바이트는 이미 TLS다. 소켓에서는 사라졌으니 세션에 직접 넘긴다.
                let prefix = &line[end + 1..];
                self.prefix.store(prefix.len(), Relaxed);
                match TlsStream::server(stream, Arc::clone(&self.config), prefix) {
                    Ok(tls) => (Box::new(tls), false),
                    Err(error) => return Step::Close(error.into_socket()),
                }
            }
        };
        if !established {
            // TLS로 넘어간 바로 그 호출에서도 여기로 온다. 첫 메시지를 prefix로 다 받았다면 그 답을
            // 보내야 하는데, 소켓에는 새 이벤트가 오지 않는다.
            match tls.handshake() {
                Ok(true) => {}
                Ok(false) => {
                    let established = false;
                    return Step::Keep(Conn::Tls { tls, established });
                }
                Err(_) => return Step::Close(tls.into_parts().0),
            }
        }
        if let Some(report) = &self.split {
            let mut first = [0];
            match tls.read(&mut first) {
                Ok(1) => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    let established = true;
                    return Step::Keep(Conn::Tls { tls, established });
                }
                other => panic!("unexpected read result: {other:?}"),
            }
            let buffered = tls.buffered_plaintext();
            let (stream, mut session) = tls.into_parts();
            // 세션에 남은 평문을 끝까지 읽는다. 더 없으면 세션의 읽기는 WouldBlock으로 끝난다.
            let mut rest = Vec::new();
            let end = session.reader().read_to_end(&mut rest).unwrap_err();
            assert_eq!(end.kind(), ErrorKind::WouldBlock);
            let split = Split {
                first: first[0],
                buffered,
                rest,
            };
            report.send(split).unwrap();
            return Step::Close(stream);
        }
        let mut buf = [0; 4096];
        loop {
            match tls.read(&mut buf) {
                Ok(0) => {
                    let _ = tls.close_write();
                    return Step::Close(tls.into_parts().0);
                }
                // 테스트의 메시지는 작아서 한 번에 다 받아진다.
                Ok(n) => assert_eq!(tls.write(&buf[..n]).unwrap(), n),
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    let established = true;
                    return Step::Keep(Conn::Tls { tls, established });
                }
                Err(_) => return Step::Close(tls.into_parts().0),
            }
        }
    }

    fn pump(&mut self, cx: &mut Context<'_, ()>, id: Id) {
        let Some(conn) = self.conns.remove(&id) else {
            return;
        };
        match self.advance(conn) {
            Step::Keep(conn) => {
                self.conns.insert(id, conn);
            }
            Step::Close(mut stream) => cx.deregister(id, &mut stream).unwrap(),
        }
    }
}

impl Handler for Starter {
    type Message = ();

    fn accepted(
        &mut self,
        cx: &mut Context<'_, ()>,
        _listener: usize,
        mut stream: TcpStream,
        _peer: SocketAddr,
    ) {
        // 소켓은 평문일 때 등록하고, TLS로 넘어간 뒤에도 그 등록을 그대로 쓴다. 이 테스트가 주고받는 것은
        // 작아서 쓰기가 막히지 않으므로 읽기 이벤트만 받는다. 그래서 이벤트가 올 때마다 읽어 봐도 된다.
        let id = cx.register(&mut stream, Interest::READABLE).unwrap();
        assert_eq!(stream.write(GREETING).unwrap(), GREETING.len());
        let line = Vec::new();
        self.conns.insert(id, Conn::Plain { stream, line });
    }

    fn ready(&mut self, cx: &mut Context<'_, ()>, id: Id, ready: Ready) {
        if let Some(Conn::Tls { tls, .. }) = self.conns.get_mut(&id) {
            tls.ready(ready);
        }
        self.pump(cx, id);
    }
}

fn start(
    config: Arc<ServerConfig>,
    split: Option<mpsc::Sender<Split>>,
) -> (Running<()>, SocketAddr, Arc<AtomicUsize>) {
    let prefix = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&prefix);
    let runtime = Builder::new()
        .threads(1)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| Starter {
            config: Arc::clone(&config),
            prefix: Arc::clone(&counter),
            split: split.clone(),
            conns: HashMap::new(),
        })
        .unwrap();
    let addr = runtime.local_addrs()[0];
    (Running::new(runtime), addr, prefix)
}

// 평문 인사를 받고, `STARTTLS\n`과 TLS의 첫 메시지를 한 번의 쓰기로 보낸다. 돌려주는 수는 그 쓰기에
// 든 TLS 바이트의 수다.
fn start_tls(addr: SocketAddr, session: ClientConnection) -> (common::BlockingClient, usize) {
    let mut client = StreamOwned::new(session, common::connect(addr));
    let mut greeting = [0; GREETING.len()];
    client.sock.read_exact(&mut greeting).unwrap();
    assert_eq!(greeting, GREETING);
    let mut first = START.to_vec();
    client.conn.write_tls(&mut first).unwrap();
    client.sock.write_all(&first).unwrap();
    (client, first.len() - START.len())
}

#[test]
fn tls_bytes_read_with_the_last_plaintext_are_not_lost() {
    let pki = Pki::new(0);
    for versions in common::versions() {
        let (runtime, addr, prefix) = start(pki.server_config(versions, &[]), None);
        let name = common::server_name(NAME);
        let session = ClientConnection::new(pki.client_config(versions, &[]), name).unwrap();
        let (mut client, hello) = start_tls(addr, session);

        // 서버가 첫 메시지를 잃었다면 핸드셰이크가 끝나지 않고, 이 읽기는 제한 시간에 걸린다.
        client.write_all(b"ping").unwrap();
        let mut reply = [0; 4];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"ping");
        assert_eq!(client.conn.protocol_version(), Some(versions[0].version));
        // 서버는 TLS의 첫 메시지 전체를 평문과 함께 읽었고, 그것을 prefix로 넘겼다.
        assert_eq!(prefix.load(Relaxed), hello);

        drop(client);
        runtime.stop();
    }
}

#[test]
fn into_parts_keeps_the_plaintext_that_was_not_read() {
    let pki = Pki::new(0);
    let versions = common::versions()[0];
    let (report, reports) = mpsc::channel();
    let (runtime, addr, _prefix) = start(pki.server_config(versions, &[]), Some(report));
    let name = common::server_name(NAME);
    let session = ClientConnection::new(pki.client_config(versions, &[]), name).unwrap();
    let (mut client, _hello) = start_tls(addr, session);
    // 레코드 하나로 간다. 서버는 한 바이트만 읽고 스트림을 나눈다.
    client.write_all(b"abcdef").unwrap();

    let split = reports.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(split.first, b'a');
    assert_eq!(split.buffered, 5);
    assert_eq!(split.rest, b"bcdef");

    drop(client);
    runtime.stop();
}
