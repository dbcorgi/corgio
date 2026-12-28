#![cfg(feature = "rustls")]

use corgio_http::{
    h1::Response,
    rustls::{self, ClientConfig, ClientConnection, RootCertStore, ServerConfig, StreamOwned},
    serve_inspected_tls, Action, Builder, Inspection, InspectionLimits, Limits, StatusCode,
};
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    sync::Arc,
    time::Duration,
};

fn configs() -> (ServerConfig, Arc<ClientConfig>) {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut roots = RootCertStore::empty();
    roots.add(cert.cert.der().clone()).unwrap();
    let client = ClientConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der());
    let server = ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.cert.der().clone()], key.into())
        .unwrap();
    (server, Arc::new(client))
}
fn listen(server: ServerConfig) -> std::io::Result<corgio_http::Runtime<()>> {
    serve_inspected_tls(
        Builder::new()
            .listen("127.0.0.1:0".parse().unwrap())
            .threads(1)
            .buffer_memory(64 * 16384),
        Limits::default(),
        None,
        InspectionLimits::default(),
        Arc::new(server),
        || {
            |req, body| {
                let bytes = if req.target.path() == "/large" {
                    vec![42; 32768]
                } else {
                    body.to_vec()
                };
                Inspection::Ready(Action::Respond(Response::new(StatusCode::OK, bytes)))
            }
        },
    )
}
fn socket(a: SocketAddr) -> TcpStream {
    let s = TcpStream::connect(a).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(4))).unwrap();
    s.set_write_timeout(Some(Duration::from_secs(4))).unwrap();
    s
}
#[test]
fn reject_incompatible_protocols_before_start() {
    let (mut cfg, _) = configs();
    cfg.max_early_data_size = 1;
    assert!(listen(cfg.clone()).is_err());
    cfg.max_early_data_size = 0;
    cfg.alpn_protocols = vec![b"h2".to_vec()];
    assert!(listen(cfg).is_err());
}
#[test]
fn failed_handshakes_then_pipeline_and_clean_close() {
    let (server, config) = configs();
    let rt = listen(server).unwrap();
    let addr = rt.local_addrs()[0];
    for _ in 0..16 {
        let mut s = socket(addr);
        s.write_all(b"GET / HTTP/1.1\r\nHost: bad\r\n\r\n").unwrap();
    }
    let connect = |name: &'static str| {
        StreamOwned::new(
            ClientConnection::new(config.clone(), name.try_into().unwrap()).unwrap(),
            socket(addr),
        )
    };
    let mut wrong = connect("other.test");
    assert!(wrong.write_all(b"hello").is_err());
    drop(wrong);
    let mut s = connect("localhost");
    let head = b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\n\r\n";
    s.write_all(head).unwrap();
    s.write_all(b"bodyGET /large HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut data = Vec::new();
    s.read_to_end(&mut data).unwrap();
    let mut expected = Response::new(StatusCode::OK, b"body")
        .encode(false)
        .unwrap();
    expected.extend(
        Response::new(StatusCode::OK, vec![42; 32768])
            .encode(true)
            .unwrap(),
    );
    assert_eq!(data.len(), expected.len());
    assert!(data == expected);
    rt.stop();
    rt.join().unwrap();
}

#[test]
fn streaming_tls_forwards_before_the_upload_finishes() {
    use corgio_http::{serve_tls, Origin};
    let (mut server, config) = configs();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let origin = Origin::new(listener.local_addr().unwrap(), "origin.test").unwrap();
    let start = |cfg| {
        serve_tls(
            Builder::new()
                .listen("127.0.0.1:0".parse().unwrap())
                .threads(1),
            Limits::default(),
            Some(origin.clone()),
            Arc::new(cfg),
            || |_| Action::Forward,
        )
    };
    server.max_early_data_size = 1;
    assert!(start(server.clone()).is_err());
    server.max_early_data_size = 0;
    server.alpn_protocols = vec![b"h2".to_vec()];
    assert!(start(server.clone()).is_err());
    server.alpn_protocols = vec![b"http/1.1".to_vec()];
    let rt = start(server).unwrap();
    let mut s = StreamOwned::new(
        ClientConnection::new(config, "localhost".try_into().unwrap()).unwrap(),
        socket(rt.local_addrs()[0]),
    );
    s.write_all(b"POST /stream HTTP/1.1\r\nHost: localhost\r\nContent-Length: 65537\r\nConnection: close\r\n\r\nx").unwrap();
    s.flush().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(4);
    let mut up = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    && std::time::Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(1))
            }
            Err(e) => panic!("{e}"),
        }
    };
    up.set_nonblocking(false).unwrap();
    up.set_read_timeout(Some(Duration::from_secs(4))).unwrap();
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut b = [0];
        up.read_exact(&mut b).unwrap();
        head.push(b[0]);
        assert!(head.len() < 1024);
    }
    assert!(head.starts_with(b"POST /stream HTTP/1.1\r\n"));
    let mut first = [0];
    up.read_exact(&mut first).unwrap();
    assert_eq!(first, [b'x']);
    let rest = vec![7; 65536];
    s.write_all(&rest).unwrap();
    s.flush().unwrap();
    let mut buf = vec![0; rest.len()];
    up.read_exact(&mut buf).unwrap();
    assert!(buf == rest);
    up.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
        .unwrap();
    let mut reply = Vec::new();
    s.read_to_end(&mut reply).unwrap();
    assert!(reply.starts_with(b"HTTP/1.1 200 "));
    assert!(reply.ends_with(b"\r\n\r\nok"));
    rt.stop();
    rt.join().unwrap();
}
