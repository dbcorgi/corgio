//! 실행기의 안쪽을 들여다봐야 하는 테스트: 한가한 연결이 스레드를 깨우지 않는지, 차례 하나가 얼마나
//! 도는지, 미룬 작업이 뒤를 남기지 않는지. 밖에서 보이는 동작은 `tests/`의 테스트가 본다.

use crate::rt::executor::{self, LARGEST_BATCH, POLLS, READY_CALLS};
use crate::rt::{
    accept, create_group, sleep, spawn, spawn_in, timeout, Group, Options, PanicPolicy, TcpStream,
};
use crate::Builder;
use std::future::{pending, poll_fn, Future};
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::sync::mpsc;
use std::sync::{Arc, OnceLock};
use std::task::Poll;
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(10);

// 스레드 하나에 리슨 소켓 하나인 런타임을 띄워 `body`를 첫 태스크로 돌리고, `body`가 낸 값을 돌려준다.
// 태스크의 패닉(실패한 단언)은 런타임을 멈추고 여기서 다시 일어난다.
fn serve<T, F, Fut>(body: F) -> T
where
    T: Send + 'static,
    F: Fn(SocketAddr) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = T> + 'static,
{
    let addr = Arc::new(OnceLock::new());
    let (known, body) = (Arc::clone(&addr), Arc::new(body));
    let builder = Builder::new()
        .threads(1)
        .listen("127.0.0.1:0".parse().unwrap());
    let (result, results) = mpsc::channel();
    let options = Options::new().panic(PanicPolicy::Stop);
    let runtime = crate::rt::start_with(builder, options, move |_| {
        let (known, body, result) = (Arc::clone(&known), Arc::clone(&body), result.clone());
        async move {
            let addr = loop {
                match known.get() {
                    Some(addr) => break *addr,
                    None => sleep(Duration::from_millis(1)).await,
                }
            };
            result.send(body(addr).await).unwrap();
        }
    })
    .unwrap();
    addr.set(runtime.local_addrs()[0]).unwrap();
    let value = results.recv_timeout(TIMEOUT);
    runtime.stop();
    runtime.join().unwrap();
    value.expect("the test body did not finish in time")
}

fn connect(addr: SocketAddr) -> std::net::TcpStream {
    let stream = std::net::TcpStream::connect_timeout(&addr, TIMEOUT).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(TIMEOUT)).unwrap();
    stream
}

// 같은 스레드의 다른 태스크에 차례를 한 번 넘긴다.
async fn yield_now() {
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

// 받은 것을 그대로 돌려보낸다.
async fn echo(stream: TcpStream) {
    let mut buf = [0; 64];
    loop {
        match stream.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => stream.write_all(&buf[..n]).await.unwrap(),
        }
    }
}

// 한가한 연결은 스레드를 깨우지 않는다. 세 OS에서 모두 돈다.
//
// Windows에서는 읽기가 `WouldBlock`을 받으면 `mio`가 쓰기 방향도 다시 켜고, 보낼 자리가 있는 소켓은
// 곧바로 쓰기 이벤트를 낸다. 그 이벤트에 읽어 보면 다시 `WouldBlock`이라 끝없이 돈다. 이 층은 이벤트가
// 알려 준 방향의 표시만 켜고 그 방향을 기다리던 태스크만 깨우므로, 덧붙는 쓰기 이벤트는 많아야 한 번
// 받고 아무 태스크도 깨우지 않는다.
#[test]
fn idle_connection_does_not_wake_the_thread() {
    // 연결이 한가한 채로 두는 시간과, 그동안 받아도 되는 준비 이벤트와 해도 되는 poll의 상한. 헛도는
    // 실행기는 이 시간에 수천 번을 돈다.
    const IDLE: Duration = Duration::from_millis(500);
    const IDLE_EVENTS: usize = 4;
    // 재는 태스크 자신이 타이머에 깨워져 한 번 poll된다.
    const IDLE_POLLS: usize = 4 + 1;

    let (events, polls) = serve(|addr| async move {
        let mut client = connect(addr);
        let (stream, _peer) = accept(0).await.unwrap();
        spawn(echo(stream));

        // 한 번 왕복해, 연결 태스크가 읽기를 기다리며(소켓이 등록된 채로) 멈추게 한다. 클라이언트의
        // 블로킹 읽기가 이 스레드를 멈춰 세우지 않도록, 답이 올 시간을 준 뒤에 읽는다.
        client.write_all(b"ping").unwrap();
        sleep(Duration::from_millis(100)).await;
        let mut reply = [0; 4];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"ping");

        let before = (READY_CALLS.get(), POLLS.get());
        sleep(IDLE).await;
        let idle = (READY_CALLS.get() - before.0, POLLS.get() - before.1);

        // 그 뒤에도 이벤트가 제대로 온다.
        client.write_all(b"pong").unwrap();
        sleep(Duration::from_millis(100)).await;
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"pong");
        idle
    });
    assert!(events <= IDLE_EVENTS, "{events} events while idle");
    assert!(polls <= IDLE_POLLS, "{polls} polls while idle");
}

// 정해진 시간만큼 스레드를 붙들고 차례를 넘기기를 되풀이하는 태스크.
async fn busy(work: Duration) {
    loop {
        let started = Instant::now();
        while started.elapsed() < work {
            std::hint::spin_loop();
        }
        yield_now().await;
    }
}

// 일이 끊이지 않는 태스크 마흔 개를 한 그룹에 넣고, 잠시 뒤에 한 번의 차례에 poll된 태스크 수의
// 최댓값을 돌려준다. `grouped`이면 새로 만든 그룹에, 아니면 기본 그룹에 넣는다.
fn largest_batch(grouped: bool) -> usize {
    const TASKS: usize = 40;
    const WORK: Duration = Duration::from_micros(200);
    serve(move |_addr| async move {
        let group = match grouped {
            true => create_group(100).unwrap(),
            false => Group::default(),
        };
        let handles: Vec<_> = (0..TASKS).map(|_| spawn_in(group, busy(WORK))).collect();
        sleep(Duration::from_millis(100)).await;
        LARGEST_BATCH.set(0);
        sleep(Duration::from_millis(100)).await;
        let largest = LARGEST_BATCH.get();
        handles.iter().for_each(|handle| handle.abort());
        largest
    })
}

#[test]
fn turn_runs_every_queued_task_when_the_thread_has_no_groups() {
    // 그룹이 없으면 차례 하나에서 큐에 들어 있던 태스크를 모두 한 번씩 돌린다. 시계는 읽지 않는다.
    assert!(largest_batch(false) >= 40);
}

#[test]
fn turn_gives_the_thread_back_after_a_slice_when_the_thread_has_groups() {
    // 그룹을 만든 스레드에서는 차례 하나가 0.5밀리초에서 끊긴다. 태스크 하나가 0.2밀리초를 붙드므로 세
    // 번째 태스크가 끝날 때 시간이 다 된다. 끊기지 않으면 마흔 개(8밀리초)를 다 돌리고, 그동안 다른
    // 그룹과 타이머, 메시지가 기다린다.
    let largest = largest_batch(true);
    assert!((1..=3).contains(&largest), "a turn ran {largest} tasks");
}

#[test]
fn cancelled_and_fired_timers_leave_nothing_behind() {
    let left = serve(|_addr| async {
        // 울린 타이머, 걸렸다가 취소된 타이머, 걸리기도 전에 버려진 타이머.
        sleep(Duration::from_millis(5)).await;
        assert!(timeout(Duration::from_millis(5), pending::<()>())
            .await
            .is_err());
        assert!(timeout(Duration::from_secs(3600), yield_now())
            .await
            .is_ok());
        drop(sleep(Duration::from_secs(3600)));
        // 취소는 그 poll이 돌아간 뒤에 처리된다.
        yield_now().await;
        executor::current().live_timers()
    });
    assert_eq!(left, 0);
}

#[test]
fn dropped_stream_is_deregistered() {
    let (while_open, after_drop) = serve(|addr| async move {
        let mut client = connect(addr);
        let (stream, _peer) = accept(0).await.unwrap();
        // 읽을 것이 없어 기다리는 동안 소켓이 등록된다.
        let mut buf = [0; 4];
        assert!(timeout(Duration::from_millis(20), stream.read(&mut buf))
            .await
            .is_err());
        let while_open = executor::current().registered_sockets();
        client.write_all(b"data").unwrap();
        assert_eq!(stream.read(&mut buf).await.unwrap(), 4);

        drop(stream);
        yield_now().await;
        let after_drop = executor::current().registered_sockets();
        // 등록이 해제되고 닫혔으므로 상대는 끝을 본다.
        assert_eq!(client.read(&mut buf).unwrap(), 0);
        (while_open, after_drop)
    });
    assert_eq!((while_open, after_drop), (1, 0));
}

// 연결을 맺을 때 이유 없는 쓰기 이벤트를 받으면, 쓰기 이벤트를 다시 받게 해 두고 기다린다
// (`TcpStream::connect`). 그 "다시 받게 하는 일"이 세 OS에서 모두 이벤트를 다시 부르는지 본다.
// Windows에서는 이벤트로 알린 방향이 꺼져 있어서, 다시 켜지 않으면 영영 오지 않는다.
#[test]
fn rearmed_socket_reports_writable_again() {
    serve(|addr| async move {
        let _client = connect(addr);
        let (stream, _peer) = accept(0).await.unwrap();
        // 읽을 것이 없어 기다리는 동안 소켓이 등록되고, 쓸 수 있다는 이벤트는 이때 한 번 지나간다.
        let mut buf = [0; 4];
        assert!(timeout(Duration::from_millis(100), stream.read(&mut buf))
            .await
            .is_err());
        for _ in 0..3 {
            timeout(TIMEOUT, stream.writable_after_rearm())
                .await
                .expect("no writable event after the socket was rearmed")
                .unwrap();
        }
    });
}

#[test]
fn registration_failure_reaches_the_waiters_with_the_original_error() {
    use std::io::{Error, ErrorKind};
    serve(|addr| async move {
        let _client = connect(addr);
        let (stream, _peer) = accept(0).await.unwrap();
        stream.fail_registration(Error::new(ErrorKind::OutOfMemory, "the poll is full"));
        // 기다려야 하는 연산이 등록에 실패한 이유를 그대로 받는다. 여러 번 물어도 같다.
        let mut buf = [0; 4];
        for _ in 0..2 {
            let error = stream.read(&mut buf).await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::OutOfMemory);
            assert_eq!(error.to_string(), "the poll is full");
        }
    });
}

/// TLS 층의 안쪽을 보는 테스트.
#[cfg(feature = "tls")]
mod tls {
    use super::{connect, serve};
    use crate::rt::executor::{POLLS, READY_CALLS};
    use crate::rt::tls::TlsStream;
    use crate::rt::{accept, sleep, spawn, TcpStream};
    use crate::tls::rustls::pki_types::pem::PemObject;
    use crate::tls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
    use crate::tls::rustls::{ClientConfig, RootCertStore, ServerConfig};
    use std::rc::Rc;
    use std::sync::Arc;
    use std::time::Duration;

    // `tests/rt/certs`의 자체 서명 인증서로 만든 서버 설정과, 그 인증서를 믿는 클라이언트 설정.
    fn configs() -> (Arc<ServerConfig>, Arc<ClientConfig>) {
        let pem = include_bytes!("../../tests/rt/certs/localhost.pem");
        let certificate = CertificateDer::from_pem_slice(pem).unwrap();
        let key = include_bytes!("../../tests/rt/certs/localhost.key");
        let key = PrivateKeyDer::from_pem_slice(key).unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(certificate.clone()).unwrap();
        let server = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![certificate], key)
            .unwrap();
        let client = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        (Arc::new(server), Arc::new(client))
    }

    // TLS로 넘어간 소켓은 한 번도 기다리지 않았어도 등록을 요청해 둔다. 그래야 핸드셰이크가 기다리지
    // 않고 끝난 스트림도 쓰기 이벤트를 받아 세션에 남은 암호문을 내보낸다.
    #[test]
    fn starting_tls_requests_registration() {
        let (server, client) = configs();
        serve(move |addr| {
            let (server, client) = (Arc::clone(&server), Arc::clone(&client));
            async move {
                let _plain = connect(addr);
                let (stream, _peer) = accept(0).await.unwrap();
                let io = Rc::clone(stream.io());
                assert!(!io.registration_requested());
                io.start_tls(|socket| crate::tls::TlsStream::server(socket, server.clone(), &[]))
                    .unwrap();
                assert!(io.registration_requested());

                // 서버와 클라이언트가 돌려준 스트림도 등록을 요청해 두었다.
                let accepted = spawn(async move {
                    let (stream, _peer) = accept(0).await.unwrap();
                    let tls = TlsStream::server(stream, server, &[]).await.unwrap();
                    assert!(tls.io().registration_requested());
                });
                let stream = TcpStream::connect(addr).await.unwrap();
                let name = ServerName::try_from("localhost").unwrap();
                let tls = TlsStream::client(stream, client, name, &[]).await.unwrap();
                assert!(tls.io().registration_requested());
                accepted.await.unwrap();
            }
        });
    }

    // 한가한 TLS 연결은 스레드를 깨우지 않는다(`idle_connection_does_not_wake_the_thread`와 같은 꼴).
    // 서버와 클라이언트가 모두 이 스레드에 있으므로 소켓이 둘이고, 상한도 그만큼 잡는다.
    #[test]
    fn idle_tls_connection_does_not_wake_the_thread() {
        const IDLE: Duration = Duration::from_millis(500);
        const IDLE_EVENTS: usize = 8;
        const IDLE_POLLS: usize = 8 + 1;
        let (server, client) = configs();
        let (events, polls) = serve(move |addr| {
            let (server, client) = (Arc::clone(&server), Arc::clone(&client));
            async move {
                spawn(async move {
                    let (stream, _peer) = accept(0).await.unwrap();
                    let tls = TlsStream::server(stream, server, &[]).await.unwrap();
                    let mut buf = [0; 64];
                    loop {
                        match tls.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => tls.write_all(&buf[..n]).await.unwrap(),
                        }
                    }
                });
                let stream = TcpStream::connect(addr).await.unwrap();
                let name = ServerName::try_from("localhost").unwrap();
                let tls = TlsStream::client(stream, client, name, &[]).await.unwrap();
                let exchange = |message: &'static [u8; 4]| {
                    let tls = &tls;
                    async move {
                        tls.write_all(message).await.unwrap();
                        let mut reply = [0; 4];
                        let mut filled = 0;
                        while filled < 4 {
                            filled += tls.read(&mut reply[filled..]).await.unwrap();
                        }
                        assert_eq!(&reply, message);
                    }
                };
                exchange(b"ping").await;
                // 왕복에 딸린 이벤트가 다 전해질 시간을 준다.
                sleep(Duration::from_millis(100)).await;
                let before = (READY_CALLS.get(), POLLS.get());
                sleep(IDLE).await;
                let idle = (READY_CALLS.get() - before.0, POLLS.get() - before.1);
                // 그 뒤에도 이벤트가 제대로 온다.
                exchange(b"pong").await;
                idle
            }
        });
        assert!(events <= IDLE_EVENTS, "{events} events while idle");
        assert!(polls <= IDLE_POLLS, "{polls} polls while idle");
    }
}
