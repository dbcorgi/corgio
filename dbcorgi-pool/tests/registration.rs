//! 번호와 소스의 짝. 같은 소스를 두 번 등록하거나 번호와 맞지 않는 소스를 주면 오류가 나고,
//! 이미 있는 등록은 그대로다.

use dbcorgi_pool::mio::net::UdpSocket;
use dbcorgi_pool::mio::Interest;
use dbcorgi_pool::{Builder, Context, Handler, Id, Ready};
use std::io::ErrorKind;
use std::sync::mpsc;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(10);

// 소켓 둘(a, b)을 등록해 두고, 소식이 온 번호의 소켓에서 데이터그램을 받아 그 소켓의 이름을 돌려보내는 핸들러.
struct Pair {
    sockets: [(Id, UdpSocket, u8); 2],
}

impl Handler for Pair {
    type Message = ();

    fn ready(&mut self, _cx: &mut Context<'_, ()>, id: Id, _ready: Ready) {
        let (_, socket, name) = self
            .sockets
            .iter()
            .find(|(own, ..)| *own == id)
            .expect("event for an id that was never issued");
        let mut buf = [0; 16];
        loop {
            match socket.recv_from(&mut buf) {
                Ok((_, from)) => assert_eq!(socket.send_to(&[*name], from).unwrap(), 1),
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) => panic!("recv_from: {e}"),
            }
        }
    }
}

// 등록된 두 소켓과 그 번호를 받아 잘못된 호출을 해 보는 함수.
type Misuse = fn(&mut Context<'_, ()>, &mut UdpSocket, &mut UdpSocket, Id, Id);

// 두 소켓을 등록하고 `misuse`를 부른 뒤에도, 두 등록이 저마다 제 번호로 소식을 받는지 본다.
fn registrations_survive(misuse: Misuse) {
    let (report, reports) = mpsc::channel();
    let runtime = Builder::new()
        .threads(1)
        .start(move |cx| {
            let any = "127.0.0.1:0".parse().unwrap();
            let mut a = UdpSocket::bind(any).unwrap();
            let mut b = UdpSocket::bind(any).unwrap();
            let id_a = cx.register(&mut a, Interest::READABLE).unwrap();
            let id_b = cx.register(&mut b, Interest::READABLE).unwrap();
            misuse(cx, &mut a, &mut b, id_a, id_b);
            let addrs = [a.local_addr().unwrap(), b.local_addr().unwrap()];
            report.send(addrs).unwrap();
            Pair {
                sockets: [(id_a, a, b'a'), (id_b, b, b'b')],
            }
        })
        .unwrap();
    let Ok(addrs) = reports.recv_timeout(TIMEOUT) else {
        // 핸들러를 만드는 함수 안의 단언이 실패했다. join이 그 패닉을 다시 일으킨다.
        runtime.stop();
        runtime.join().unwrap();
        panic!("the factory did not report its sockets");
    };

    let client = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    client.set_read_timeout(Some(TIMEOUT)).unwrap();
    client.set_write_timeout(Some(TIMEOUT)).unwrap();
    for (addr, name) in addrs.into_iter().zip(*b"ab") {
        client.send_to(b"?", addr).unwrap();
        let mut reply = [0; 16];
        let (len, from) = client.recv_from(&mut reply).unwrap();
        assert_eq!((&reply[..len], from), (&[name][..], addr));
    }

    runtime.stop();
    runtime.join().unwrap();
}

#[test]
fn registering_a_registered_source_is_rejected() {
    registrations_survive(|cx, a, _b, _id_a, _id_b| {
        let again = cx.register(a, Interest::WRITABLE).map_err(|e| e.kind());
        assert_eq!(again, Err(ErrorKind::AlreadyExists));
    });
}

#[test]
fn reregistering_with_another_source_is_rejected() {
    registrations_survive(|cx, _a, b, id_a, _id_b| {
        // 통했다면 b의 토큰이 a의 번호로 바뀌고 b는 읽기 소식을 더 받지 못한다.
        let mixed = cx
            .reregister(id_a, b, Interest::WRITABLE)
            .map_err(|e| e.kind());
        assert_eq!(mixed, Err(ErrorKind::InvalidInput));
    });
}

#[test]
fn deregistering_with_another_source_is_rejected() {
    registrations_survive(|cx, _a, b, id_a, _id_b| {
        // 통했다면 a의 번호가 죽고 b의 등록이 풀린다.
        let mixed = cx.deregister(id_a, b).map_err(|e| e.kind());
        assert_eq!(mixed, Err(ErrorKind::InvalidInput));
    });
}
