//! 등록을 푼 뒤의 번호(죽은 번호)는 어디에 쓰여도 안전하게 무시된다.

use dbcorgi_pool::mio::net::TcpStream;
use dbcorgi_pool::mio::Interest;
use dbcorgi_pool::{Builder, Context, Handler, Id, Ready, Runtime};
use std::io::{ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::thread;
use std::time::Duration;

// 연결 하나로 죽은 번호를 여러 방식으로 써 보고, 본 것을 그 연결에 적어 보내는 핸들러.
#[derive(Default)]
struct Reuse {
    stream: Option<TcpStream>,
    // 처음 등록한 번호와, 그것을 푼 뒤 같은 소켓을 다시 등록해 얻은 번호.
    first: Option<Id>,
    second: Option<Id>,
    // 차례가 돌아온 번호들.
    turns: Vec<Id>,
    problems: Vec<&'static str>,
}

impl Reuse {
    fn check(&mut self, ok: bool, problem: &'static str) {
        if !ok {
            self.problems.push(problem);
        }
    }
}

impl Handler for Reuse {
    type Message = ();

    fn accepted(
        &mut self,
        cx: &mut Context<'_, ()>,
        _listener: usize,
        mut stream: TcpStream,
        _peer: SocketAddr,
    ) {
        self.first = Some(cx.register(&mut stream, Interest::READABLE).unwrap());
        self.stream = Some(stream);
    }

    fn ready(&mut self, cx: &mut Context<'_, ()>, id: Id, _ready: Ready) {
        if self.second.is_some() {
            // 다시 등록한 번호의 쓰기 소식. 답은 차례에서 보낸다.
            self.check(
                Some(id) == self.second,
                "event for an id other than the live one",
            );
            return;
        }
        let first = self.first.unwrap();
        self.check(id == first, "event for an unknown id");
        let mut stream = self.stream.take().unwrap();
        let mut byte = [0];
        assert_eq!(stream.read(&mut byte).unwrap(), 1);

        // 살아 있을 때 차례를 청해 놓고, 그 차례가 오기 전에 등록을 푼다.
        cx.request_turn(first);
        cx.deregister(first, &mut stream).unwrap();

        // 죽은 번호로 하는 일은 모두 아무 효과가 없어야 한다.
        cx.request_turn(first);
        let again = cx
            .reregister(first, &mut stream, Interest::READABLE)
            .map_err(|e| e.kind());
        self.check(
            again == Err(ErrorKind::NotFound),
            "reregister accepted a stale id",
        );
        let again = cx.deregister(first, &mut stream).map_err(|e| e.kind());
        self.check(
            again == Err(ErrorKind::NotFound),
            "deregister accepted a stale id",
        );

        // 같은 자리가 다시 쓰이지만 번호는 다르다.
        let second = cx.register(&mut stream, Interest::WRITABLE).unwrap();
        self.check(
            second.slot() == first.slot(),
            "the freed slot was not reused",
        );
        self.check(second != first, "a reused slot produced the same id");
        // 죽은 번호로 한 등록 해제가 새 등록을 건드리지 않았어야 한다.
        let live = cx.reregister(second, &mut stream, Interest::WRITABLE);
        self.check(live.is_ok(), "the live id stopped working");

        cx.request_turn(second);
        self.second = Some(second);
        self.stream = Some(stream);
    }

    fn turn(&mut self, cx: &mut Context<'_, ()>, id: Id) {
        self.turns.push(id);
        if Some(id) != self.second {
            return;
        }
        // 큐에는 죽은 번호의 차례가 먼저 들어 있었다. 그것은 오지 않았어야 한다.
        self.check(self.turns == [id], "a turn was delivered for a stale id");
        let mut stream = self.stream.take().unwrap();
        let report = if self.problems.is_empty() {
            "ok".to_string()
        } else {
            self.problems.join("; ")
        };
        assert_eq!(stream.write(report.as_bytes()).unwrap(), report.len());
        cx.deregister(id, &mut stream).unwrap();
    }
}

fn read_report(mut client: std::net::TcpStream) -> String {
    let mut report = String::new();
    client.read_to_string(&mut report).unwrap();
    report
}

fn stop(runtime: Runtime<impl Send + 'static>) {
    runtime.stop();
    runtime.join().unwrap();
}

#[test]
fn stale_id_is_ignored_by_every_operation() {
    let runtime = Builder::new()
        .threads(1)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(|_cx| Reuse::default())
        .unwrap();
    let mut client = std::net::TcpStream::connect(runtime.local_addrs()[0]).unwrap();
    client.write_all(b"x").unwrap();
    assert_eq!(read_report(client), "ok");
    stop(runtime);
}

// 연결 둘을 받아 두고, 한쪽의 소식을 처리하면서 다른 쪽을 닫는 핸들러. 두 소식이 같은 묶음에 들어
// 있었다면 닫힌 쪽의 소식은 이미 받아 둔 것이지만 핸들러에 오면 안 된다.
#[derive(Default)]
struct CloseOther {
    conns: Vec<(Id, TcpStream)>,
    closed: Option<Id>,
    // 닫은 번호의 소식이 왔는가.
    violated: bool,
}

impl Handler for CloseOther {
    type Message = Duration;

    fn accepted(
        &mut self,
        cx: &mut Context<'_, Duration>,
        _listener: usize,
        mut stream: TcpStream,
        _peer: SocketAddr,
    ) {
        let id = cx.register(&mut stream, Interest::READABLE).unwrap();
        self.conns.push((id, stream));
    }

    // 스레드를 붙들어 둔다. 그동안 두 연결에 모두 데이터가 와서, 다음 poll이 두 소식을 한 묶음으로 받는다.
    fn message(&mut self, _cx: &mut Context<'_, Duration>, hold: Duration) {
        thread::sleep(hold);
    }

    fn ready(&mut self, cx: &mut Context<'_, Duration>, id: Id, _ready: Ready) {
        if self.closed.is_some() {
            // 살아남은 쪽에 소식이 또 올 수는 있다. 닫은 쪽의 소식이면 문제다.
            self.violated |= Some(id) == self.closed;
            return;
        }
        // 소식이 먼저 온 쪽이 살아남고, 다른 쪽은 등록을 풀고 닫는다.
        let at = self
            .conns
            .iter()
            .position(|(other, _)| *other != id)
            .unwrap();
        let (other, mut stream) = self.conns.remove(at);
        cx.deregister(other, &mut stream).unwrap();
        drop(stream);
        self.closed = Some(other);
        // 이 묶음의 남은 소식이 지나간 뒤에 답하도록 차례를 청한다.
        cx.request_turn(id);
    }

    fn turn(&mut self, cx: &mut Context<'_, Duration>, id: Id) {
        let (survivor, mut stream) = self.conns.remove(0);
        assert_eq!(survivor, id);
        // 받은 바이트를 읽고 나서 닫아야 한다. 읽지 않은 데이터가 있는 채로 닫으면 RST가 나가 답이 버려질 수 있다.
        assert_eq!(stream.read(&mut [0]).unwrap(), 1);
        let report: &[u8] = if self.violated {
            b"event for the closed id"
        } else {
            b"ok"
        };
        assert_eq!(stream.write(report).unwrap(), report.len());
        cx.deregister(id, &mut stream).unwrap();
    }
}

#[test]
fn event_already_fetched_for_a_closed_id_is_dropped() {
    let runtime = Builder::new()
        .threads(1)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(|_cx| CloseOther::default())
        .unwrap();
    let addr = runtime.local_addrs()[0];
    let mut clients = [
        std::net::TcpStream::connect(addr).unwrap(),
        std::net::TcpStream::connect(addr).unwrap(),
    ];

    // 스레드가 붙들려 있는 동안 두 연결에 데이터를 넣는다.
    runtime
        .handle()
        .send(0, Duration::from_millis(300))
        .unwrap();
    thread::sleep(Duration::from_millis(100));
    for client in &mut clients {
        client.write_all(b"x").unwrap();
    }

    // 한쪽은 "ok"를 받고, 닫힌 쪽은 아무것도 받지 못한 채 끝난다(읽지 않은 데이터가 있어 RST일 수 있다).
    let mut reports = Vec::new();
    for mut client in clients {
        let mut report = String::new();
        match client.read_to_string(&mut report) {
            Ok(_) => reports.push(report),
            Err(e) if e.kind() == ErrorKind::ConnectionReset => reports.push(String::new()),
            Err(e) => panic!("read: {e}"),
        }
    }
    reports.sort();
    assert_eq!(reports, ["", "ok"]);
    stop(runtime);
}
