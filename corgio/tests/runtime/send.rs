//! Sending: a send request writes at most a round's byte budget in a round even while the socket stays writable.

use crate::common::*;
use corgio::Builder;
use std::io::Read;
use std::thread;

// The buffer size and the bytes read (and sent) in one round. One round's send budget is one read's worth.
const BUFFER: usize = 16 * 1024;
const ROUND: usize = 64 * 1024;

// A server with these sizes, so that a round's send budget is `ROUND` bytes.
fn server() -> Server {
    Server::with(
        Builder::new()
            .threads(1)
            .buffer_size(BUFFER)
            .read_size(ROUND)
            .listen("127.0.0.1:0".parse().unwrap()),
    )
}

/// Catches a send that writes a whole large request in one round while the peer keeps reading. No request may
/// write more than a round's bytes (one read's worth); it ends with a partial `Sent` as after a blocked write, and
/// the rest must arrive whole and in order when the handler sends it in new requests. How much the OS takes in
/// one write is up to the OS, so only the upper bound is checked per request, and that some request stopped
/// exactly at it.
#[test]
fn a_send_ends_after_a_rounds_bytes_while_the_socket_stays_writable() {
    static DATA: [u8; 4 << 20] = [0x5a; 4 << 20];
    let server = server();
    let (mut client, sock) = server.accept();
    // Room for a whole round in the socket, so a round's bytes are written while it stays writable.
    server.call(0, move |_t, cx| {
        let socket = cx.socket(sock).unwrap();
        socket2::SockRef::from(&socket)
            .set_send_buffer_size(ROUND * 8)
            .unwrap();
    });
    // The peer reads while the runtime sends, so the socket stays writable.
    let reader = thread::spawn(move || {
        let mut got = 0;
        let mut chunk = vec![0; ROUND];
        while got < DATA.len() {
            let n = client.read(&mut chunk).unwrap();
            assert!(n > 0, "the peer closed after {got} bytes");
            assert!(
                chunk[..n].iter().all(|&byte| byte == 0x5a),
                "the bytes differ"
            );
            got += n;
        }
        got
    });

    let mut sent = 0;
    let mut at_budget = 0;
    while sent < DATA.len() {
        let offset = sent;
        server.post(0, move |_t, cx| cx.send_static(sock, &DATA[offset..], 1));
        match server.next() {
            Seen::Sent(1, Ok(n)) => {
                assert!(n > 0, "a send wrote nothing while the socket was writable");
                assert!(n <= ROUND, "a send wrote {n} bytes in one round");
                at_budget += usize::from(n == ROUND);
                sent += n;
            }
            other => panic!("after {sent} bytes: {other:?}"),
        }
    }
    assert_eq!(reader.join().unwrap(), DATA.len());
    assert!(at_budget > 0, "no send stopped at a round's budget");
    server.runtime.stop();
    server.runtime.join().unwrap();
}
