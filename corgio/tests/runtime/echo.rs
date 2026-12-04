//! 받은 것을 돌려보내는 핸들러. 여러 연결이 버퍼보다 큰 데이터를 빠짐없이 차례대로 돌려받고, 모든 스레드에서
//! 작은 메시지가 오가고, 보내기만 닫은 클라이언트도 나머지를 받고, 이벤트 버퍼보다 많은 이벤트도 잃지 않는다.
//! 뒤의 셋은 옛 준비 방식 테스트(`tests/echo.rs`)에서 옮겼다.

use crate::common::{builder, connect, TIMEOUT};
use corgio::Runtime;
use corgio::{Buf, Completion, Context, Handler, Sock};
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::thread;

// 연결마다 보내는 바이트 수. 한 번 읽기(`read_size`)보다 커서 여러 번 받고 여러 번 보낸다.
const LEN: usize = 1024 * 1024;
const CLIENTS: usize = 4;

struct Conn {
    sock: Sock,
    // 돌려보내는 중인 버퍼.
    sending: Option<Buf>,
}

// 연결마다 한 번 받기를 걸고, 받은 버퍼를 다 돌려보낸 뒤에 다음 받기를 건다. 토큰은 연결 번호 × 2에 받기면
// 0, 보내기면 1을 더한 것이다.
struct Echo {
    conns: Vec<Option<Conn>>,
}

impl Handler for Echo {
    type Message = ();

    fn accepted(&mut self, cx: &mut Context<'_, ()>, _listener: usize, sock: Sock) {
        let key = self.conns.len() as u64;
        self.conns.push(Some(Conn {
            sock,
            sending: None,
        }));
        cx.recv_once(sock, key * 2);
    }

    fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
        let key = (token / 2) as usize;
        let Some(conn) = self.conns[key].as_mut() else {
            return;
        };
        match completion {
            Completion::Recv(Ok(Some(buf)), more) => {
                assert!(!more, "a single receive ends with its buffer");
                cx.send(conn.sock, &buf, token | 1);
                conn.sending = Some(buf);
            }
            Completion::Sent(Ok(n)) => {
                let mut buf = conn.sending.take().unwrap();
                buf.advance(n);
                if buf.is_empty() {
                    cx.release(buf);
                    cx.recv_once(conn.sock, key as u64 * 2);
                } else {
                    cx.send(conn.sock, &buf, token);
                    conn.sending = Some(buf);
                }
            }
            Completion::Done(_) => {}
            // EOF나 오류. 닫는다.
            _ => {
                if let Some(buf) = conn.sending.take() {
                    cx.release(buf);
                }
                cx.close(conn.sock, key as u64 * 2);
                self.conns[key] = None;
            }
        }
    }
}

#[test]
fn echoes_large_payloads_on_many_connections() {
    let runtime = builder()
        .threads(2)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(|_cx| Echo { conns: Vec::new() })
        .unwrap();
    let addr = runtime.local_addrs()[0];
    let clients: Vec<_> = (0..CLIENTS)
        .map(|seed| {
            thread::spawn(move || {
                let payload: Vec<u8> = (0..LEN).map(|i| ((i + seed) % 251) as u8).collect();
                let mut stream = connect(addr);
                let mut reader = stream.try_clone().unwrap();
                let expected = payload.clone();
                let reading = thread::spawn(move || {
                    let mut echoed = vec![0; LEN];
                    reader.read_exact(&mut echoed).unwrap();
                    echoed
                });
                stream.write_all(&payload).unwrap();
                let echoed = reading.join().unwrap();
                assert!(echoed == expected, "echo differs");
                // 닫으면 핸들러가 EOF를 받아 닫는다. 그 뒤 읽기는 0이다.
                stream.shutdown(std::net::Shutdown::Write).unwrap();
                stream.set_read_timeout(Some(TIMEOUT)).unwrap();
                assert_eq!(stream.read(&mut [0; 1]).unwrap(), 0);
            })
        })
        .collect();
    for client in clients {
        client.join().unwrap();
    }
    runtime.stop();
    runtime.join().unwrap();
}

/// B-8. 잡는 결함: 버퍼 크기가 기본값이 아닐 때 받은 바이트의 범위나 보낼 범위가 버퍼 크기와 어긋나 바이트를 잃거나
/// 바꾼다. 16 KiB·64 KiB·256 KiB 버퍼에서 1 MiB를 돌려받는다(`read_size`는 정하지 않아 `max(64 KiB, buffer_size)`).
#[test]
fn echoes_one_mebibyte_at_every_buffer_size() {
    for size in [16 << 10, 64 << 10, 256 << 10] {
        let runtime = builder()
            .threads(1)
            .buffer_size(size)
            .listen("127.0.0.1:0".parse().unwrap())
            .start(|_cx| Echo { conns: Vec::new() })
            .unwrap();
        let payload = payload(LEN);
        let mut stream = connect(runtime.local_addrs()[0]);
        let mut reader = stream.try_clone().unwrap();
        let reading = thread::spawn(move || {
            let mut echoed = vec![0; LEN];
            reader.read_exact(&mut echoed).unwrap();
            echoed
        });
        stream.write_all(&payload).unwrap();
        let echoed = reading.join().unwrap();
        assert!(echoed == payload, "echo differs at buffer size {size}");
        drop(stream);
        runtime.stop();
        runtime.join().unwrap();
    }
}

// 옮긴 테스트의 스레드 수.
const THREADS: usize = 3;

fn start(event_capacity: usize) -> (Runtime<()>, SocketAddr) {
    let runtime = builder()
        .threads(THREADS)
        .event_capacity(event_capacity)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(|_cx| Echo { conns: Vec::new() })
        .unwrap();
    let addr = runtime.local_addrs()[0];
    (runtime, addr)
}

// 테스트마다 같은 내용이 나오는 의사 난수 바이트(xorshift).
fn payload(len: usize) -> Vec<u8> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

#[test]
fn small_messages_round_trip_on_every_thread() {
    let (runtime, addr) = start(1024);
    // 연결은 스레드에 돌아가며 맡겨지므로 스레드 수의 두 배면 모든 스레드를 두 번씩 거친다.
    let mut clients: Vec<_> = (0..2 * THREADS).map(|_| connect(addr)).collect();
    for round in 0..3 {
        for (i, client) in clients.iter_mut().enumerate() {
            let message = format!("round {round} client {i}");
            client.write_all(message.as_bytes()).unwrap();
            let mut reply = vec![0; message.len()];
            client.read_exact(&mut reply).unwrap();
            assert_eq!(reply, message.as_bytes());
        }
    }
    drop(clients);
    runtime.stop();
    runtime.join().unwrap();
}

#[test]
fn half_closed_client_still_receives_the_rest() {
    const LEN: usize = 1024 * 1024;
    let (runtime, addr) = start(1024);
    let sent = payload(LEN);

    // 소켓 하나를 두 스레드가 함께 쓴다. 복제(`try_clone`)해서 나눠 쓰지 않는다. Windows에서는 연결을 맺은
    // 직후에 복제한 소켓이 아직 맺어지지 않은 소켓으로 다뤄져, 그 소켓으로 보내기를 닫으면
    // 오류(WSAENOTCONN)가 나는 일이 있다.
    let client = connect(addr);
    let received = thread::scope(|scope| {
        scope.spawn(|| {
            (&client).write_all(&sent).unwrap();
            // 보내기만 끝낸다. 받는 쪽은 열려 있다.
            client.shutdown(Shutdown::Write).unwrap();
        });
        // 서버는 받은 것을 모두 돌려보낸 뒤에야 닫으므로, 끝(EOF)까지 읽으면 보낸 것 전부여야 한다.
        let mut received = Vec::new();
        (&client).read_to_end(&mut received).unwrap();
        received
    });

    assert_eq!(received.len(), sent.len());
    assert!(
        received == sent,
        "echoed payload differs from what was sent"
    );
    runtime.stop();
    runtime.join().unwrap();
}

#[test]
fn events_beyond_the_buffer_capacity_are_not_lost() {
    // 이벤트 버퍼가 하나뿐이면 한 바퀴에 이벤트 하나만 받는다. 나머지는 다음 바퀴에 받아야 한다.
    let (runtime, addr) = start(1);
    let mut clients: Vec<_> = (0..4 * THREADS).map(|_| connect(addr)).collect();
    // 모든 연결에 먼저 써서 이벤트가 한꺼번에 쌓이게 한 뒤에 답을 읽는다.
    for (i, client) in clients.iter_mut().enumerate() {
        client
            .write_all(format!("client {i:02}").as_bytes())
            .unwrap();
    }
    for (i, client) in clients.iter_mut().enumerate() {
        let mut reply = [0; 9];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(reply, format!("client {i:02}").as_bytes());
    }
    drop(clients);
    runtime.stop();
    runtime.join().unwrap();
}
