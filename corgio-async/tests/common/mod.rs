//! 테스트가 함께 쓰는 것.

#![allow(dead_code)]

use corgio::{Builder, Runtime};
use corgio_async::{Options, PanicPolicy, ThreadInfo, Wakeup};
use std::future::{poll_fn, Future};
use std::net::{SocketAddr, TcpStream};
use std::sync::{mpsc, Arc, OnceLock};
use std::task::Poll;
use std::time::Duration;

/// 기다림의 제한 시간. 넘기면 테스트가 멈춰 서지 않고 실패한다.
pub const TIMEOUT: Duration = Duration::from_secs(10);

/// 런타임에 연결한다. 연결, 읽기, 쓰기에 모두 제한 시간이 걸려 있어, 넘기면 그 호출이 오류로 끝난다.
pub fn connect(addr: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect_timeout(&addr, TIMEOUT).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(TIMEOUT)).unwrap();
    stream
}

/// 테스트마다 같은 내용이 나오는 의사 난수 바이트(xorshift).
pub fn payload(len: usize) -> Vec<u8> {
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

/// 같은 스레드의 다른 태스크에 차례를 한 번 넘긴다.
pub async fn yield_now() {
    let mut yielded = false;
    poll_fn(|cx| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await
}

/// 런타임을 멈추고 끝나기를 기다린다. 태스크가 패닉해 멈춘 런타임이면 그 패닉을 다시 일으킨다.
pub fn stop(runtime: Runtime<Wakeup>) {
    runtime.stop();
    runtime.join().unwrap();
}

/// 태스크의 패닉이 런타임을 멈추게 하는 설정. 테스트 본문의 실패한 단언이 테스트 스레드에 닿게 한다.
pub fn stop_on_panic() -> Options {
    Options::new().panic(PanicPolicy::Stop)
}

/// 런타임을 띄워 스레드마다 `body`를 첫 태스크로 돌리고, 모든 스레드의 `body`가 끝나면 런타임을
/// 멈춘다. 태스크의 패닉(실패한 단언)은 런타임을 멈추고 테스트 스레드에서 다시 일어난다.
pub fn run<F, Fut>(threads: usize, builder: Builder, body: F)
where
    F: Fn(ThreadInfo) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + 'static,
{
    let (done, finished) = mpsc::channel();
    let runtime =
        corgio_async::start_with(builder.threads(threads), stop_on_panic(), move |info| {
            let (body, done) = (body(info), done.clone());
            async move {
                body.await;
                done.send(()).unwrap();
            }
        })
        .unwrap();
    let finished = (0..threads).all(|_| finished.recv_timeout(TIMEOUT).is_ok());
    stop(runtime);
    assert!(finished, "the test body did not finish in time");
}

/// 스레드 하나에 리슨 소켓 하나(0번)인 런타임을 띄워 `body`를 첫 태스크로 돌리고, 끝나면 런타임을
/// 멈춘다. `body`는 그 리슨 소켓의 주소를 받는다. 그 밖에는 [`run`]과 같다.
pub fn serve<F, Fut>(builder: Builder, body: F)
where
    F: Fn(SocketAddr) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + 'static,
{
    // 주소는 런타임이 뜬 뒤에야 알 수 있으므로, 첫 태스크가 그때까지 기다린다.
    let addr = Arc::new(OnceLock::new());
    let (known, body) = (Arc::clone(&addr), Arc::new(body));
    let builder = builder.listen("127.0.0.1:0".parse().unwrap());
    let (done, finished) = mpsc::channel();
    let runtime = corgio_async::start_with(builder.threads(1), stop_on_panic(), move |_| {
        let (known, body, done) = (Arc::clone(&known), Arc::clone(&body), done.clone());
        async move {
            let addr = loop {
                match known.get() {
                    Some(addr) => break *addr,
                    None => corgio_async::sleep(Duration::from_millis(1)).await,
                }
            };
            body(addr).await;
            done.send(()).unwrap();
        }
    })
    .unwrap();
    addr.set(runtime.local_addrs()[0]).unwrap();
    let finished = finished.recv_timeout(TIMEOUT).is_ok();
    stop(runtime);
    assert!(finished, "the test body did not finish in time");
}
