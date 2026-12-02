//! TLS: `tls::TlsStream`. 서버 쪽과 클라이언트 쪽 모두 이 층의 스트림이고, 같은 런타임의 한 스레드에서
//! 돈다. `tls`나 `tls-ring` 기능을 켜야 돈다.

#![cfg(any(feature = "tls", feature = "tls-ring"))]

mod common;

use common::{payload, serve, TIMEOUT};
use corgio::Builder;
use corgio_async::sync::local;
use corgio_async::tls::rustls::pki_types::pem::PemObject;
use corgio_async::tls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use corgio_async::tls::rustls::{self, ClientConfig, Connection, RootCertStore, ServerConfig};
use corgio_async::tls::TlsStream;
use corgio_async::{accept, spawn, timeout, TcpStream};
use std::cell::Cell;
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

const NAME: &str = "localhost";

// 스스로 서명한 `localhost`의 인증서(2126년까지 유효, `certs/`)로 만든 서버 설정과, 그 인증서를 믿는
// 클라이언트 설정. 인증서를 테스트할 때 만들지 않는 까닭은, 만드는 크레이트가 이 크레이트의 테스트를
// `tls` 기능 없이 빌드할 때에도 암호화 백엔드를 빌드하게 하기 때문이다.
fn configs() -> (Arc<ServerConfig>, Arc<ClientConfig>) {
    let certificate =
        CertificateDer::from_pem_slice(include_bytes!("certs/localhost.pem")).unwrap();
    let key = PrivateKeyDer::from_pem_slice(include_bytes!("certs/localhost.key")).unwrap();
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

fn name() -> ServerName<'static> {
    ServerName::try_from(NAME).unwrap()
}

// 받은 평문을 그대로 돌려보내고, 상대가 보내기를 끝내면 이쪽도 끝낸다.
async fn echo(stream: TcpStream, config: Arc<ServerConfig>) -> io::Result<()> {
    let tls = TlsStream::server(stream, config, &[]).await?;
    let mut buf = vec![0; 16 * 1024];
    loop {
        let n = tls.read(&mut buf).await?;
        if n == 0 {
            return tls.close_write().await;
        }
        tls.write_all(&buf[..n]).await?;
    }
}

// 0번 리슨 소켓에서 받는 연결마다 `echo`를 돌리는 태스크를 띄운다.
fn spawn_echo_server(config: Arc<ServerConfig>) {
    spawn(async move {
        loop {
            let (stream, _peer) = accept(0).await.unwrap();
            spawn(echo(stream, Arc::clone(&config)));
        }
    });
}

// 연결해 `sent`를 보내고 보내기를 끝낸 뒤, 상대가 끝낼 때까지 받은 평문을 돌려준다. 보내기는 따로 띄운
// 태스크가 하고 받기는 이 태스크가 한다. `progress`에는 받은 바이트 수를 적는다.
async fn exchange(
    addr: SocketAddr,
    config: Arc<ClientConfig>,
    sent: Rc<Vec<u8>>,
    progress: Rc<Cell<usize>>,
) -> io::Result<Vec<u8>> {
    let stream = TcpStream::connect(addr).await?;
    let tls = Rc::new(TlsStream::client(stream, config, name(), &[]).await?);
    let writer = {
        let tls = Rc::clone(&tls);
        spawn(async move {
            tls.write_all(&sent).await?;
            tls.close_write().await
        })
    };
    let mut received = Vec::new();
    let mut buf = vec![0; 16 * 1024];
    loop {
        let n = tls.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        received.extend_from_slice(&buf[..n]);
        progress.set(received.len());
    }
    writer.await.unwrap()?;
    Ok(received)
}

#[test]
fn echo_over_tls_between_two_async_streams() {
    let (server, client) = configs();
    serve(Builder::new(), move |addr| {
        let (server, client) = (Arc::clone(&server), Arc::clone(&client));
        async move {
            spawn_echo_server(server);
            let stream = TcpStream::connect(addr).await.unwrap();
            let tls = TlsStream::client(stream, client, name(), &[])
                .await
                .unwrap();
            for message in [&b"hello"[..], b"over", b"tls"] {
                tls.write_all(message).await.unwrap();
                let mut reply = vec![0; message.len()];
                let mut filled = 0;
                while filled < reply.len() {
                    let n = tls.read(&mut reply[filled..]).await.unwrap();
                    assert!(n > 0, "the server ended early");
                    filled += n;
                }
                assert_eq!(reply, message);
            }
            tls.close_write().await.unwrap();
            let mut end = [0; 1];
            assert_eq!(tls.read(&mut end).await.unwrap(), 0);
        }
    });
}

#[test]
fn large_transfer_over_tls_is_intact() {
    const LEN: usize = 4 * 1024 * 1024;
    let (server, client) = configs();
    serve(Builder::new(), move |addr| {
        let (server, client) = (Arc::clone(&server), Arc::clone(&client));
        async move {
            spawn_echo_server(server);
            let sent = Rc::new(payload(LEN));
            let progress = Rc::new(Cell::new(0));
            let received = timeout(TIMEOUT, exchange(addr, client, Rc::clone(&sent), progress))
                .await
                .expect("the transfer did not finish in time")
                .unwrap();
            assert_eq!(received.len(), LEN);
            assert!(
                received == *sent,
                "echoed payload differs from what was sent"
            );
        }
    });
}

#[test]
fn handshake_failure_is_an_error_on_both_sides() {
    let (server, _) = configs();
    // 서버의 인증서를 모르는 클라이언트. 아무 인증서도 믿지 않는다.
    let stranger = Arc::new(
        ClientConfig::builder()
            .with_root_certificates(RootCertStore::empty())
            .with_no_client_auth(),
    );
    serve(Builder::new(), move |addr| {
        let (server, stranger) = (Arc::clone(&server), Arc::clone(&stranger));
        async move {
            let accepted = spawn(async move {
                let (stream, _peer) = accept(0).await.unwrap();
                TlsStream::server(stream, server, &[]).await.map(drop)
            });
            let stream = TcpStream::connect(addr).await.unwrap();
            let error = TlsStream::client(stream, stranger, name(), &[])
                .await
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidData);
            let cause = error
                .get_ref()
                .and_then(|e| e.downcast_ref::<rustls::Error>());
            assert!(
                matches!(cause, Some(rustls::Error::InvalidCertificate(_))),
                "{error:?}"
            );
            // 서버는 클라이언트가 보낸 경보를 받는다.
            let error = timeout(TIMEOUT, accepted)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidData);
        }
    });
}

// 큰 전송이 도는 동안 같은 스레드의 다른 TLS 연결이 제때 답을 받는다. 전송하는 태스크들은 poll마다
// 차례 예산만큼만 옮기고 차례를 넘기므로, 다른 연결의 왕복은 전송이 끝나기를 기다리지 않는다.
#[test]
fn second_connection_stays_responsive_during_a_large_transfer() {
    const LEN: usize = 16 * 1024 * 1024;
    const PINGS: usize = 20;
    // 느린 CI를 감안한 왕복 시간의 상한. 전송이 끝나기를 기다리는 왕복은 이보다 훨씬 오래 걸린다.
    const SLOW: Duration = Duration::from_millis(500);
    let (server, client) = configs();
    serve(Builder::new(), move |addr| {
        let (server, client) = (Arc::clone(&server), Arc::clone(&client));
        async move {
            spawn_echo_server(server);
            let sent = Rc::new(payload(LEN));
            let progress = Rc::new(Cell::new(0));
            let bulk = spawn(exchange(
                addr,
                Arc::clone(&client),
                Rc::clone(&sent),
                Rc::clone(&progress),
            ));

            let stream = TcpStream::connect(addr).await.unwrap();
            let tls = TlsStream::client(stream, client, name(), &[])
                .await
                .unwrap();
            // 전송이 돌기 시작한 뒤에 왕복을 잰다.
            while progress.get() == 0 {
                corgio_async::sleep(Duration::from_millis(1)).await;
            }
            let mut slowest = Duration::ZERO;
            for ping in 0..PINGS {
                let started = Instant::now();
                tls.write_all(b"ping").await.unwrap();
                let mut reply = [0; 4];
                let mut filled = 0;
                while filled < reply.len() {
                    filled += tls.read(&mut reply[filled..]).await.unwrap();
                }
                assert_eq!(&reply, b"ping");
                slowest = slowest.max(started.elapsed());
                if ping == 0 {
                    // 첫 왕복이 끝났을 때 전송은 아직 돌고 있다.
                    assert!(
                        progress.get() < LEN,
                        "the transfer ended before the first ping"
                    );
                }
            }
            assert!(slowest < SLOW, "the slowest ping took {slowest:?}");

            let received = timeout(TIMEOUT, bulk).await.unwrap().unwrap().unwrap();
            assert!(
                received == *sent,
                "echoed payload differs from what was sent"
            );
        }
    });
}

// 핸드셰이크의 결과(SNI, ALPN, 버전)와 양쪽 주소를 스트림에서 읽는다.
#[test]
fn handshake_results_and_addresses_are_readable() {
    let (server, client) = configs();
    let mut server = ServerConfig::clone(&server);
    server.alpn_protocols = vec![b"redis".to_vec()];
    let mut client = ClientConfig::clone(&client);
    client.alpn_protocols = vec![b"http/1.1".to_vec(), b"redis".to_vec()];
    let (server, client) = (Arc::new(server), Arc::new(client));
    serve(Builder::new(), move |addr| {
        let (server, client) = (Arc::clone(&server), Arc::clone(&client));
        async move {
            let accepted = spawn(async move {
                let (stream, _peer) = accept(0).await.unwrap();
                let tls = TlsStream::server(stream, server, &[]).await.unwrap();
                let seen = tls.with_connection(|connection| {
                    let Connection::Server(session) = connection else {
                        panic!("made with TlsStream::server");
                    };
                    let sni = session.server_name().map(str::to_string);
                    (sni, session.alpn_protocol().map(<[u8]>::to_vec))
                });
                (seen, tls.local_addr().unwrap(), tls.peer_addr().unwrap())
            });
            let stream = TcpStream::connect(addr).await.unwrap();
            let tls = TlsStream::client(stream, client, name(), &[])
                .await
                .unwrap();
            let (alpn, version) = tls.with_connection(|connection| {
                let alpn = connection.alpn_protocol().map(<[u8]>::to_vec);
                (alpn, connection.protocol_version())
            });
            assert_eq!(alpn.as_deref(), Some(&b"redis"[..]));
            assert!(version.is_some());
            assert_eq!(tls.peer_addr().unwrap(), addr);

            let ((sni, server_alpn), server_local, server_peer) =
                timeout(TIMEOUT, accepted).await.unwrap().unwrap();
            // 클라이언트가 보낸 SNI와, 서버가 고른 ALPN이 클라이언트가 본 것과 같다.
            assert_eq!(sni.as_deref(), Some(NAME));
            assert_eq!(server_alpn, alpn);
            assert_eq!(server_local, addr);
            assert_eq!(server_peer, tls.local_addr().unwrap());
        }
    });
}

// 평문으로 시작해 TLS로 넘어가는 연결. 클라이언트는 평문 한 줄을 보내고 곧바로 핸드셰이크를 시작한다.
// 서버는 그 줄과 함께 ClientHello의 앞부분까지 한꺼번에 읽어 버리고, 읽은 TLS 바이트를 `prefix`로 넘긴다.
#[test]
fn tls_bytes_read_in_the_plaintext_phase_are_handed_over_as_a_prefix() {
    const LINE: &[u8] = b"STARTTLS\n";
    // 줄 뒤에 함께 읽어 버리는 TLS 바이트 수. ClientHello는 이보다 길다.
    const EXTRA: usize = 20;
    let (server, client) = configs();
    serve(Builder::new(), move |addr| {
        let (server, client) = (Arc::clone(&server), Arc::clone(&client));
        async move {
            let accepted = spawn(async move {
                let (stream, _peer) = accept(0).await.unwrap();
                let mut read = vec![0; LINE.len() + EXTRA];
                let mut filled = 0;
                while filled < read.len() {
                    let n = stream.read(&mut read[filled..]).await.unwrap();
                    assert!(n > 0, "the client ended early");
                    filled += n;
                }
                assert_eq!(&read[..LINE.len()], LINE);
                let prefix = &read[LINE.len()..];
                let tls = TlsStream::server(stream, server, prefix).await.unwrap();
                let mut buf = [0; 5];
                let mut filled = 0;
                while filled < buf.len() {
                    filled += tls.read(&mut buf[filled..]).await.unwrap();
                }
                assert_eq!(&buf, b"hello");
                tls.write_all(b"world").await.unwrap();
            });

            let stream = TcpStream::connect(addr).await.unwrap();
            stream.write_all(LINE).await.unwrap();
            let tls = TlsStream::client(stream, client, name(), &[])
                .await
                .unwrap();
            tls.write_all(b"hello").await.unwrap();
            let mut reply = [0; 5];
            let mut filled = 0;
            while filled < reply.len() {
                filled += tls.read(&mut reply[filled..]).await.unwrap();
            }
            assert_eq!(&reply, b"world");
            timeout(TIMEOUT, accepted).await.unwrap().unwrap();
        }
    });
}

// 쓰는 태스크가 없어도 실행기가 쓰기 이벤트에 세션에 남은 암호문을 내보낸다. 서버는 클라이언트가 읽지
// 않는 동안 소켓과 세션이 더 받지 않을 때까지 쓴 뒤 읽기만 기다린다. 클라이언트가 그 뒤에 읽기 시작하면
// 세션에 남은 암호문까지 모두 받아야 한다. 실행기가 내보내지 않으면 클라이언트는 소켓에 들어 있던
// 것만 받고 멈춘다.
#[test]
fn executor_flushes_pending_ciphertext_without_a_writing_task() {
    const CHUNK: usize = 16 * 1024;
    let (server, client) = configs();
    serve(Builder::new(), move |addr| {
        let (server, client) = (Arc::clone(&server), Arc::clone(&client));
        async move {
            let (filled, written) = local::oneshot();
            let accepted = spawn(async move {
                let (stream, _peer) = accept(0).await.unwrap();
                let tls = TlsStream::server(stream, server, &[]).await.unwrap();
                let chunk = payload(CHUNK);
                let (mut offset, mut total) = (0, 0);
                // 200밀리초 동안 한 바이트도 받지 않으면 소켓과 세션이 가득 찬 것이다.
                while let Ok(n) =
                    timeout(Duration::from_millis(200), tls.write(&chunk[offset..])).await
                {
                    let n = n.unwrap();
                    offset = (offset + n) % CHUNK;
                    total += n;
                }
                // 세션에 소켓이 받지 않은 암호문이 남아 있다.
                assert!(tls.with_connection(|connection| connection.wants_write()));
                filled.send(total).unwrap();
                let mut byte = [0];
                assert_eq!(tls.read(&mut byte).await.unwrap(), 1);
            });

            let stream = TcpStream::connect(addr).await.unwrap();
            let tls = TlsStream::client(stream, client, name(), &[])
                .await
                .unwrap();
            let total = written.await.unwrap();
            let chunk = payload(CHUNK);
            let mut received = 0;
            let mut buf = vec![0; 64 * 1024];
            while received < total {
                let n = timeout(TIMEOUT, tls.read(&mut buf))
                    .await
                    .expect("the pending ciphertext never arrived")
                    .unwrap();
                assert!(n > 0, "the server ended early");
                for (i, byte) in buf[..n].iter().enumerate() {
                    assert_eq!(*byte, chunk[(received + i) % CHUNK]);
                }
                received += n;
            }
            assert_eq!(received, total);
            tls.write_all(b"x").await.unwrap();
            timeout(TIMEOUT, accepted).await.unwrap().unwrap();
        }
    });
}
