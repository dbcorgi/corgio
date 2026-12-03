//! 받은 것을 돌려보내는 완료 방식 핸들러. 여러 연결이 버퍼보다 큰 데이터를 빠짐없이 차례대로 돌려받는다.

use crate::common::{connect, TIMEOUT};
use corgio::completion::{Buf, Completion, Context, Handler, Sock};
use corgio::Builder;
use std::io::{Read, Write};
use std::thread;

// 연결마다 보내는 바이트 수. 버퍼(64 KiB)보다 커서 여러 번 받고 여러 번 보낸다.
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
    let runtime = Builder::new()
        .threads(2)
        .listen("127.0.0.1:0".parse().unwrap())
        .start_completion(|_cx| Echo { conns: Vec::new() })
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
