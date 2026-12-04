//! 설정: 기본값, 잘못된 값, 핸들러를 만드는 함수가 불리는 방식. 옛 준비 방식 테스트(`tests/builder.rs`)에서
//! 옮겼다.

use crate::common::{builder, connect, TIMEOUT};
use corgio::{Buf, Builder, Completion, Context, Handler, Sock};
use std::collections::HashSet;
use std::io::{ErrorKind, Read, Write};
use std::net::TcpListener;
use std::sync::{mpsc, Mutex};
use std::thread::{self, ThreadId};

struct Idle;

impl Handler for Idle {
    type Message = ();

    fn accepted(&mut self, _cx: &mut Context<'_, ()>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, _cx: &mut Context<'_, ()>, _token: u64, _completion: Completion) {}
}

#[test]
fn zero_values_are_rejected() {
    for builder in [builder().threads(0), builder().threads(1).event_capacity(0)] {
        let error = builder.start(|_cx| Idle).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
    }
}

/// B-7. 잡는 결함: 버퍼 크기·한 번 읽기·버퍼 메모리의 규칙을 검사하지 않거나 경계값을 거절한다.
#[test]
fn buffer_settings_are_checked_at_start() {
    const KIB: usize = 1024;
    let base = || builder().threads(1);
    let rejected = [
        // 버퍼 크기: 범위 밖, 2의 거듭제곱 아님.
        ("buffer_size", base().buffer_size(8 * KIB)),
        (
            "buffer_size",
            base().buffer_size(1024 * KIB).read_size(1024 * KIB),
        ),
        (
            "buffer_size",
            base().buffer_size(48 * KIB).read_size(96 * KIB),
        ),
        // 한 번 읽기: 버퍼보다 작음, 배수 아님, 512 KiB 넘음.
        ("read_size", base().read_size(8 * KIB)),
        ("read_size", base().read_size(40 * KIB)),
        ("read_size", base().read_size(1024 * KIB)),
        // 버퍼 수: 64개 미만, 65536개 넘음.
        ("buffer_memory", base().buffer_memory(63 * 16 * KIB)),
        ("buffer_memory", base().buffer_memory(65537 * 16 * KIB)),
    ];
    for (rule, builder) in rejected {
        let error = builder.start(|_cx| Idle).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput, "{rule}: {error}");
        assert!(error.to_string().contains(rule), "{rule}: {error}");
    }
    let accepted = [
        base().buffer_size(16 * KIB).read_size(16 * KIB),
        base()
            .buffer_size(512 * KIB)
            .read_size(512 * KIB)
            .buffer_memory(64 * 512 * KIB),
        // `read_size`를 정하지 않으면 `max(64 KiB, buffer_size)`라 큰 버퍼만 정해도 된다.
        base().buffer_size(128 * KIB),
        base().buffer_memory(64 * 16 * KIB),
        base().buffer_memory(65536 * 16 * KIB),
    ];
    for builder in accepted {
        let runtime = builder.start(|_cx| Idle).unwrap();
        runtime.stop();
        runtime.join().unwrap();
    }
}

#[test]
fn bind_failure_is_returned_from_start() {
    // 이미 쓰이고 있는 주소에는 묶을 수 없다. 오류를 돌려줄 때 스레드는 남아 있지 않다.
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let result = builder()
        .threads(2)
        .listen(taken.local_addr().unwrap())
        .start(|_cx| Idle);
    assert_eq!(result.unwrap_err().kind(), ErrorKind::AddrInUse);
}

#[test]
fn defaults_and_factory_calls() {
    // 함수가 불린 스레드, 그때의 스레드 번호·스레드 수.
    let (seen, reports) = mpsc::channel::<(ThreadId, usize, usize)>();
    let runtime = Builder::default()
        .start(move |cx| {
            seen.send((thread::current().id(), cx.thread(), cx.threads()))
                .unwrap();
            Idle
        })
        .unwrap();

    let threads = thread::available_parallelism().unwrap().get();
    assert_eq!(runtime.handle().threads(), threads);
    assert!(runtime.local_addrs().is_empty());

    let mut calls: Vec<_> = (0..threads)
        .map(|_| reports.recv_timeout(TIMEOUT).unwrap())
        .collect();
    calls.sort_unstable_by_key(|call| call.1);
    for (index, (_, thread, total)) in calls.iter().enumerate() {
        assert_eq!((*thread, *total), (index, threads));
    }
    // 스레드마다 한 번씩, 저마다 다른 스레드에서, 시작한 스레드가 아닌 곳에서 불렸다.
    let ids: HashSet<ThreadId> = calls.iter().map(|call| call.0).collect();
    assert!(!ids.contains(&thread::current().id()));
    assert_eq!(ids.len(), threads);

    runtime.stop();
    runtime.join().unwrap();
    assert!(
        reports.try_recv().is_err(),
        "the factory was called more than once per thread"
    );
}

// 맺은 연결의 결과와 받기 완료 토큰.
const DIALED: u64 = 0;
const ATTACHED: u64 = 1;
// 보내기 토큰은 받기 토큰에 이 값을 더한 것이다.
const SEND: u64 = 2;

// 받은 바이트를 같은 소켓으로 돌려보내는 핸들러. 소켓 둘은 핸들러를 만드는 함수가 맺고(`connect`) 붙이고
// (`attach`) 그 함수가 만든 그룹에 넣은 것이다.
struct Echo {
    socks: [Sock; 2],
    sending: [Option<Buf>; 2],
}

impl Handler for Echo {
    type Message = ();

    fn accepted(&mut self, _cx: &mut Context<'_, ()>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
        match completion {
            // 맺어졌다. 받기를 건다.
            Completion::Done(result) => {
                assert_eq!(token, DIALED);
                result.unwrap();
                cx.recv(self.socks[0], DIALED);
            }
            Completion::Recv(Ok(Some(buf)), _) => {
                let at = token as usize;
                cx.send(self.socks[at], &buf, token + SEND);
                self.sending[at] = Some(buf);
            }
            Completion::Sent(result) => {
                let at = (token - SEND) as usize;
                let buf = self.sending[at].take().unwrap();
                assert_eq!(result.unwrap(), buf.len());
                cx.release(buf);
            }
            other => panic!("unexpected completion for {token}: {other:?}"),
        }
    }
}

#[test]
fn factory_can_connect_attach_and_create_groups() {
    // 핸들러를 만드는 함수가 맺을 곳과, 붙일 연결의 상대.
    let target = TcpListener::bind("127.0.0.1:0").unwrap();
    let dial_to = target.local_addr().unwrap();
    let other = TcpListener::bind("127.0.0.1:0").unwrap();
    let to_attach = Mutex::new(Some(connect(other.local_addr().unwrap())));
    let mut attached_peer = other.accept().unwrap().0;
    attached_peer.set_read_timeout(Some(TIMEOUT)).unwrap();

    let runtime = builder()
        .threads(1)
        .start(move |cx| {
            let group = cx.create_group(200).unwrap();
            let dialed = cx.connect(dial_to, DIALED);
            let stream = to_attach.lock().unwrap().take().unwrap();
            let attached = cx.attach(stream).unwrap();
            cx.set_group(dialed, group).unwrap();
            cx.set_group(attached, group).unwrap();
            cx.recv(attached, ATTACHED);
            Echo {
                socks: [dialed, attached],
                sending: [None, None],
            }
        })
        .unwrap();

    let mut dialed_peer = target.accept().unwrap().0;
    dialed_peer.set_read_timeout(Some(TIMEOUT)).unwrap();
    for (peer, message) in [(&mut dialed_peer, b"hello"), (&mut attached_peer, b"world")] {
        peer.write_all(message).unwrap();
        let mut reply = [0; 5];
        peer.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, message);
    }

    runtime.stop();
    runtime.join().unwrap();
}
