use corgio_http::{get, h1::Response, serve, Action, Builder, Limits, Origin, Runtime, StatusCode};
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::mpsc,
    thread,
    time::Duration,
};
const TIME: Duration = Duration::from_secs(3);
const OK: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nweb\n";
fn socket(addr: SocketAddr) -> TcpStream {
    let s = TcpStream::connect_timeout(&addr, TIME).unwrap();
    s.set_read_timeout(Some(TIME)).unwrap();
    s.set_write_timeout(Some(TIME)).unwrap();
    s
}
fn read_head(s: &mut TcpStream) -> String {
    let mut buf = vec![];
    while !buf.ends_with(b"\r\n\r\n") {
        let mut b = [0];
        s.read_exact(&mut b).unwrap();
        buf.push(b[0]);
        assert!(buf.len() < 32768)
    }
    String::from_utf8(buf).unwrap()
}
fn request(s: &mut TcpStream, path: &str) {
    write!(s,"GET {path} HTTP/1.1\r\nHost: client.test\r\nConnection: X-Ignore\r\nX-Ignore: drop\r\nX-Keep: keep\r\n\r\n").unwrap();
}
fn expect_ok(s: &mut TcpStream) {
    assert!(read_head(s).starts_with("HTTP/1.1 200 "));
    let mut buf = [0; 4];
    s.read_exact(&mut buf).unwrap();
    assert_eq!(&buf, b"web\n");
}
fn builder() -> Builder {
    Builder::new()
        .threads(1)
        .buffer_memory(64 * 16384)
        .read_size(16384)
        .listen("127.0.0.1:0".parse().unwrap())
}
fn proxy(limits: Limits) -> (Runtime<()>, TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let origin = Origin::new(listener.local_addr().unwrap(), "origin.test").unwrap();
    let rt = serve(builder(), limits, Some(origin), || {
        |r| {
            if r.target.path() == "/deny" {
                Action::Respond(Response::new(StatusCode::FORBIDDEN, vec![]))
            } else {
                Action::Forward
            }
        }
    })
    .unwrap();
    let addr = rt.local_addrs()[0];
    (rt, listener, addr)
}
fn accept(l: &TcpListener) -> TcpStream {
    let start = std::time::Instant::now();
    loop {
        match l.accept() {
            Ok((s, _)) => {
                s.set_nonblocking(false).unwrap();
                s.set_read_timeout(Some(TIME)).unwrap();
                return s;
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock && start.elapsed() < TIME => {
                thread::sleep(Duration::from_millis(1))
            }
            Err(e) => panic!("accept: {e}"),
        }
    }
}
fn done(rt: Runtime<()>) {
    rt.stop();
    rt.join_timeout(TIME).unwrap()
}
#[test]
fn client_server_and_pipelined_get() {
    let rt = serve(builder(), Limits::default(), None, || {
        |_| Action::Respond(Response::new(StatusCode::OK, b"web\n"))
    })
    .unwrap();
    let a = rt.local_addrs()[0];
    let r = get(Origin::new(a, "a.test").unwrap(), "/", Limits::default()).unwrap();
    assert_eq!(r.body, b"web\n");
    let mut s = socket(a);
    request(&mut s, "/1");
    request(&mut s, "/2");
    expect_ok(&mut s);
    expect_ok(&mut s);
    done(rt);
}
#[test]
fn reuse_across_clients_and_local_rejection() {
    let (rt, l, a) = proxy(Limits::default());
    let mut d = socket(a);
    request(&mut d, "/deny");
    assert!(read_head(&mut d).starts_with("HTTP/1.1 403 "));
    assert!(l.accept().is_err());
    request(&mut d, "/one");
    let mut o = accept(&l);
    let h = read_head(&mut o).to_ascii_lowercase();
    assert!(
        h.contains("host: origin.test\r\n")
            && h.contains("x-keep: keep")
            && !h.contains("x-ignore")
    );
    o.write_all(OK).unwrap();
    expect_ok(&mut d);
    drop(d);
    let mut second = socket(a);
    request(&mut second, "/two");
    assert!(read_head(&mut o).starts_with("GET /two "));
    o.write_all(OK).unwrap();
    expect_ok(&mut second);
    assert!(l.accept().is_err());
    done(rt)
}
#[test]
fn queued_request_and_overload() {
    let (rt, l, a) = proxy(Limits {
        active: 1,
        waiters: 1,
        ..Limits::default()
    });
    let mut x = socket(a);
    request(&mut x, "/x");
    let mut o = accept(&l);
    read_head(&mut o);
    let mut y = socket(a);
    request(&mut y, "/y");
    let mut z = socket(a);
    request(&mut z, "/z");
    // Either can acquire the single queue slot.
    let (tx, rx) = mpsc::channel();
    let mut joins = vec![];
    for mut s in [y, z] {
        let tx = tx.clone();
        joins.push(thread::spawn(move || tx.send(read_head(&mut s)).unwrap()))
    }
    assert!(rx.recv_timeout(TIME).unwrap().contains("503"));
    o.write_all(OK).unwrap();
    expect_ok(&mut x);
    read_head(&mut o);
    o.write_all(OK).unwrap();
    assert!(rx.recv_timeout(TIME).unwrap().contains("200"));
    for j in joins {
        j.join().unwrap()
    }
    done(rt)
}
#[test]
fn cancel_timeout_and_partial_origin() {
    let (rt, l, a) = proxy(Limits {
        exchange_timeout: Duration::from_millis(350),
        ..Limits::default()
    });
    let mut d = socket(a);
    request(&mut d, "/1");
    let mut o = accept(&l);
    read_head(&mut o);
    drop(d);
    assert_eq!(o.read(&mut [0]).unwrap(), 0);
    let mut d = socket(a);
    request(&mut d, "/2");
    let mut o = accept(&l);
    read_head(&mut o);
    o.write_all(&OK[..OK.len() - 1]).unwrap();
    // The status was already committed. A truncated body must end the socket
    // without appending a second HTTP status or returning this origin to the pool.
    assert!(read_head(&mut d).contains("200"));
    drop(o);
    let mut tail = vec![];
    d.read_to_end(&mut tail).unwrap();
    assert_eq!(tail, b"web");
    let mut d = socket(a);
    request(&mut d, "/3");
    let mut o = accept(&l);
    read_head(&mut o);
    assert!(read_head(&mut d).contains("504"));
    assert_eq!(o.read(&mut [0]).unwrap(), 0);
    assert!(l.accept().is_err());
    done(rt)
}
#[test]
fn origin_close_and_idle_expiry() {
    let (rt, l, a) = proxy(Limits {
        idle_timeout: Duration::from_millis(100),
        ..Limits::default()
    });
    let mut d = socket(a);
    for i in 0..3 {
        request(&mut d, "/");
        let mut o = accept(&l);
        read_head(&mut o);
        if i == 0 {
            o.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 4\r\n\r\nweb\n")
                .unwrap()
        } else {
            o.write_all(OK).unwrap()
        }
        expect_ok(&mut d);
        if i == 1 {
            o.write_all(b"extra").unwrap()
        }
        assert_eq!(o.read(&mut [0]).unwrap(), 0);
    }
    done(rt);
}
#[test]
fn multi_buffer_writes_with_minimum_pool() {
    let rt = serve(builder(), Limits::default(), None, || {
        |_| Action::Respond(Response::new(StatusCode::OK, vec![77; 32768]))
    })
    .unwrap();
    let mut s = socket(rt.local_addrs()[0]);
    for _ in 0..100 {
        request(&mut s, "/multi");
        assert!(read_head(&mut s).contains("32768"));
        let mut b = [0; 32768];
        s.read_exact(&mut b).unwrap();
        assert!(b.iter().all(|v| *v == 77))
    }
    done(rt)
}

#[test]
fn empty_pool_and_invalid_frames_never_reuse() {
    let (rt, l, a) = proxy(Limits {
        idle: 0,
        ..Limits::default()
    });
    let mut d = socket(a);
    for _ in 0..2 {
        request(&mut d, "/");
        let mut o = accept(&l);
        read_head(&mut o);
        o.write_all(OK).unwrap();
        expect_ok(&mut d);
        assert_eq!(o.read(&mut [0]).unwrap(), 0);
    }
    d.write_all(b"GET / HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\n\r\nx")
        .unwrap();
    assert!(read_head(&mut d).contains("400"));
    assert!(l.accept().is_err());
    done(rt)
}

#[test]
fn expired_header_and_cancelled_waiter_do_not_reach_origin() {
    let (rt, l, a) = proxy(Limits {
        active: 1,
        waiters: 1,
        header_timeout: Duration::from_millis(150),
        ..Limits::default()
    });
    let mut slow = socket(a);
    slow.write_all(b"GET / HTTP/1.1\r\n").unwrap();
    assert!(read_head(&mut slow).contains("408"));
    assert!(l.accept().is_err());
    let mut first = socket(a);
    request(&mut first, "/first");
    let mut o = accept(&l);
    read_head(&mut o);
    let mut cancelled = socket(a);
    request(&mut cancelled, "/cancel");
    drop(cancelled);
    // A completed local response on this worker allows the pending EOF to be observed.
    for _ in 0..5 {
        let mut barrier = socket(a);
        request(&mut barrier, "/deny");
        assert!(read_head(&mut barrier).contains("403"));
    }
    o.write_all(OK).unwrap();
    expect_ok(&mut first);
    request(&mut first, "/next");
    assert!(read_head(&mut o).starts_with("GET /next "));
    o.write_all(OK).unwrap();
    expect_ok(&mut first);
    done(rt)
}

#[test]
fn standalone_reports_errors_and_validates_configuration() {
    let (rt, l, a) = proxy(Limits::default());
    let mut d = socket(a);
    request(&mut d, "/bad");
    let mut o = accept(&l);
    read_head(&mut o);
    o.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\n\r\n")
        .unwrap();
    assert!(read_head(&mut d).contains("502"));
    assert_eq!(o.read(&mut [0]).unwrap(), 0);
    let closed = l.local_addr().unwrap();
    drop(l);
    let origin = Origin::new(closed, "example.test").unwrap();
    let err = get(
        origin.clone(),
        "/",
        Limits {
            active: 0,
            ..Limits::default()
        },
    )
    .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    assert!(get(origin, "/", Limits::default()).is_err());
    done(rt)
}

#[test]
fn stream_both_directions_and_keep_unrelated_clients_live() {
    let (rt, l, a) = proxy(Limits::default());
    let mut d = socket(a);
    let n = 2 * 1024 * 1024;
    write!(
        d,
        "POST /upload HTTP/1.1\r\nHost: test\r\nContent-Length: {n}\r\n\r\n"
    )
    .unwrap();
    let mut o = accept(&l);
    assert!(read_head(&mut o).contains("Content-Length: 2097152"));
    d.write_all(b"first").unwrap();
    let mut prefix = [0; 5];
    o.read_exact(&mut prefix).unwrap();
    assert_eq!(&prefix, b"first");
    let sender = thread::spawn(move || {
        d.write_all(&vec![77; n - 5]).unwrap();
        d
    });
    let mut other = socket(a);
    request(&mut other, "/deny");
    assert!(read_head(&mut other).contains("403"));
    let mut payload = vec![0; n - 5];
    o.read_exact(&mut payload).unwrap();
    assert!(payload.iter().all(|b| *b == 77));
    let mut d = sender.join().unwrap();
    write!(o, "HTTP/1.1 200 OK\r\nContent-Length: {n}\r\n\r\nfirst").unwrap();
    assert!(read_head(&mut d).contains("200"));
    d.read_exact(&mut prefix).unwrap();
    assert_eq!(&prefix, b"first");
    let sender = thread::spawn(move || {
        o.write_all(&vec![33; n - 5]).unwrap();
        o
    });
    request(&mut other, "/deny");
    assert!(read_head(&mut other).contains("403"));
    d.read_exact(&mut payload).unwrap();
    assert!(payload.iter().all(|b| *b == 33));
    let mut o = sender.join().unwrap();
    request(&mut d, "/next");
    assert!(read_head(&mut o).contains("/next"));
    o.write_all(OK).unwrap();
    expect_ok(&mut d);
    done(rt)
}
fn read_chunked(s: &mut TcpStream) -> Vec<u8> {
    use corgio_http::h1::Responses;
    let mut m = Responses::default();
    m.feed(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
        .unwrap();
    loop {
        let mut b = [0; 1];
        s.read_exact(&mut b).unwrap();
        if let Some(resp) = m.feed(&b).unwrap() {
            assert_eq!(resp.trailers[0].1, "ok");
            return resp.body;
        }
    }
}
#[test]
fn chunked_expect_interim_and_pipeline() {
    let (rt, l, a) = proxy(Limits::default());
    let mut d = socket(a);
    d.write_all(b"POST / HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\n\r\n").unwrap();
    assert!(read_head(&mut d).starts_with("HTTP/1.1 100 "));
    let mut o = accept(&l);
    let head = read_head(&mut o);
    assert!(head.contains("Transfer-Encoding: chunked") && !head.contains("Expect"));
    let body = b"3\r\nabc\r\n2\r\nde\r\n0\r\nX-Checksum: ok\r\n\r\n";
    d.write_all(body).unwrap();
    request(&mut d, "/next");
    assert_eq!(read_chunked(&mut o), b"abcde");
    o.write_all(b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n").unwrap();
    o.write_all(body).unwrap();
    assert!(read_head(&mut d).contains("103"));
    assert!(read_head(&mut d).contains("200"));
    assert_eq!(read_chunked(&mut d), b"abcde");
    assert!(read_head(&mut o).contains("/next"));
    o.write_all(OK).unwrap();
    expect_ok(&mut d);
    done(rt)
}
#[test]
fn early_rejection_and_eof_delimited_never_reused() {
    let (rt, l, a) = proxy(Limits::default());
    let mut d = socket(a);
    d.write_all(b"POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 1234567\r\n\r\n")
        .unwrap();
    let mut o = accept(&l);
    read_head(&mut o);
    o.write_all(b"HTTP/1.1 413 Too Large\r\nContent-Length: 0\r\n\r\n")
        .unwrap();
    let h = read_head(&mut d);
    assert!(h.contains("413") && h.contains("Connection: close"));
    assert_eq!(o.read(&mut [0]).unwrap(), 0);
    let mut d = socket(a);
    request(&mut d, "/");
    let mut o = accept(&l);
    read_head(&mut o);
    o.write_all(b"HTTP/1.1 200 OK\r\n\r\nhello").unwrap();
    drop(o);
    assert!(read_head(&mut d).contains("Connection: close"));
    let mut data = vec![];
    d.read_to_end(&mut data).unwrap();
    assert_eq!(data, b"hello");
    done(rt)
}
#[test]
fn head_204_and_304_preserve_boundaries() {
    let (rt, l, a) = proxy(Limits::default());
    let mut d = socket(a);
    d.write_all(b"HEAD / HTTP/1.1\r\nHost: test\r\n\r\n")
        .unwrap();
    let mut o = accept(&l);
    assert!(read_head(&mut o).starts_with("HEAD "));
    o.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 123\r\n\r\n")
        .unwrap();
    assert!(read_head(&mut d).contains("Length: 123"));
    for status in ["204 No Content", "304 Not Modified\r\nContent-Length: 999"] {
        request(&mut d, "/");
        read_head(&mut o);
        write!(o, "HTTP/1.1 {status}\r\n\r\n").unwrap();
        assert!(read_head(&mut d).starts_with(&format!("HTTP/1.1 {}", &status[..3])));
    }
    done(rt)
}

#[test]
fn minimum_pool_resumes_a_burst_of_large_writes() {
    let rt = serve(builder(), Limits::default(), None, || {
        |_| Action::Respond(Response::new(StatusCode::OK, vec![42; 32768]))
    })
    .unwrap();
    let a = rt.local_addrs()[0];
    let mut clients: Vec<_> = (0..64).map(|_| socket(a)).collect();
    for s in &mut clients {
        request(s, "/")
    }
    for s in &mut clients {
        assert!(read_head(s).contains("32768"));
        let mut b = [0u8; 32768];
        s.read_exact(&mut b).unwrap();
        assert!(b.iter().all(|&v| v == 42));
    }
    done(rt)
}

#[test]
fn expect_only_after_admission() {
    let (rt, l, a) = proxy(Limits {
        active: 1,
        waiters: 0,
        ..Limits::default()
    });
    let mut first = socket(a);
    request(&mut first, "/");
    let mut o = accept(&l);
    read_head(&mut o);
    for (path, status, expect) in [
        ("/deny", 403, "100-continue"),
        ("/upload", 503, "100-continue"),
        ("/upload", 417, "something-else"),
    ] {
        let mut d = socket(a);
        write!(
            d,
            "POST {path} HTTP/1.1\r\nHost: test\r\nContent-Length: 32\r\nExpect: {expect}\r\n\r\n"
        )
        .unwrap();
        assert!(read_head(&mut d).starts_with(&format!("HTTP/1.1 {status} ")));
    }
    assert!(l.accept().is_err());
    o.write_all(OK).unwrap();
    expect_ok(&mut first);
    done(rt)
}

#[test]
fn bad_upload_closes_both_legs_and_next_request_uses_a_new_origin() {
    let (rt, l, a) = proxy(Limits::default());
    let mut d = socket(a);
    d.write_all(b"POST / HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\n\r\n")
        .unwrap();
    let mut o = accept(&l);
    read_head(&mut o);
    d.write_all(b"0\r\nContent-Length: 1\r\n\r\n").unwrap();
    assert!(read_head(&mut d).contains("400"));
    assert_eq!(o.read(&mut [0]).unwrap(), 0);
    let mut d = socket(a);
    request(&mut d, "/next");
    let mut o = accept(&l);
    assert!(read_head(&mut o).contains("/next"));
    o.write_all(OK).unwrap();
    expect_ok(&mut d);
    done(rt);
}

use corgio_http::{
    serve_inspected, CompletionError, Deferred, Inspection, InspectionLimits, Verdict,
};
type Check = (Vec<u8>, Deferred);
fn checked(
    limits: InspectionLimits,
) -> (Runtime<()>, TcpListener, SocketAddr, mpsc::Receiver<Check>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let origin = Origin::new(listener.local_addr().unwrap(), "origin.test").unwrap();
    let (tx, rx) = mpsc::channel();
    let rt = serve_inspected(
        builder(),
        Limits::default(),
        Some(origin),
        limits,
        move || {
            let tx = tx.clone();
            move |req, body| {
                if req.target.path() == "/local" {
                    return Inspection::Ready(Action::Respond(Response::new(
                        StatusCode::OK,
                        b"web\n",
                    )));
                }
                let tx = tx.clone();
                let bytes = body.to_vec();
                Inspection::Park(Box::new(move |ticket| tx.send((bytes, ticket)).unwrap()))
            }
        },
    )
    .unwrap();
    let addr = rt.local_addrs()[0];
    (rt, listener, addr, rx)
}
fn no_origin(listener: &TcpListener) {
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}
#[test]
fn parked_request_isolated_then_replayed_once() {
    let (rt, l, a, rx) = checked(InspectionLimits::default());
    let mut s = socket(a);
    s.write_all(b"POST / HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\n\r\n").unwrap();
    assert!(read_head(&mut s).starts_with("HTTP/1.1 100 "));
    s.write_all(b"3\r\nabc\r\n2\r\nd").unwrap();
    s.write_all(b"e\r\n0\r\n\r\nGET /local HTTP/1.1\r\nHost: test\r\n\r\n")
        .unwrap();
    let (body, permit) = rx.recv_timeout(TIME).unwrap();
    assert_eq!(body, b"abcde");
    let mut other = socket(a);
    request(&mut other, "/local");
    expect_ok(&mut other);
    no_origin(&l);
    permit.complete(Verdict::Forward).unwrap();
    let mut up = accept(&l);
    let h = read_head(&mut up).to_ascii_lowercase();
    assert!(
        h.contains("content-length: 5\r\n")
            && !h.contains("transfer-encoding")
            && !h.contains("expect:")
    );
    let mut buf = [0; 5];
    up.read_exact(&mut buf).unwrap();
    assert_eq!(&buf, b"abcde");
    up.write_all(OK).unwrap();
    expect_ok(&mut s);
    expect_ok(&mut s);
    no_origin(&l);
    done(rt)
}
#[test]
fn parked_capacity_timeout_late_result_and_abandon() {
    let (rt, l, a, rx) = checked(InspectionLimits {
        slots: 1,
        timeout: Duration::from_millis(300),
        ..Default::default()
    });
    let mut s = socket(a);
    request(&mut s, "/wait");
    let (_, p) = rx.recv_timeout(TIME).unwrap();
    let mut busy = socket(a);
    request(&mut busy, "/busy");
    assert!(read_head(&mut busy).starts_with("HTTP/1.1 503 "));
    assert!(read_head(&mut s).starts_with("HTTP/1.1 504 "));
    assert!(p.is_cancelled());
    let mut next = socket(a);
    request(&mut next, "/next");
    let (_, p2) = rx.recv_timeout(TIME).unwrap();
    assert_eq!(p.complete(Verdict::Forward), Err(CompletionError::Stale));
    drop(p2);
    assert!(read_head(&mut next).starts_with("HTTP/1.1 503 "));
    no_origin(&l);
    done(rt)
}
#[test]
fn parked_disconnect_revokes_permit_and_frees_slot() {
    let (rt, l, a, rx) = checked(InspectionLimits {
        slots: 1,
        ..Default::default()
    });
    let mut s = socket(a);
    request(&mut s, "/wait");
    let (_, ticket) = rx.recv_timeout(TIME).unwrap();
    drop(s);
    let until = std::time::Instant::now() + Duration::from_secs(1);
    while !ticket.is_cancelled() {
        assert!(std::time::Instant::now() < until);
        thread::sleep(Duration::from_millis(1))
    }
    assert_eq!(
        ticket.complete(Verdict::Forward),
        Err(CompletionError::Stale)
    );
    let mut next = socket(a);
    request(&mut next, "/local");
    expect_ok(&mut next);
    no_origin(&l);
    done(rt)
}
#[test]
fn inspection_rejects_excess_and_trailers_before_dispatch() {
    let (rt, l, a, rx) = checked(InspectionLimits {
        body_bytes: 4,
        ..Default::default()
    });
    for (data, code) in [
        ("Content-Length: 5\r\nExpect: 100-continue\r\n\r\n", "413"),
        (
            "Transfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n",
            "413",
        ),
        (
            "Transfer-Encoding: chunked\r\n\r\n0\r\nX-Trace: hello\r\n\r\n",
            "400",
        ),
    ] {
        let mut s = socket(a);
        write!(s, "POST / HTTP/1.1\r\nHost: test\r\n{data}").unwrap();
        assert!(read_head(&mut s).starts_with(&format!("HTTP/1.1 {code} ")));
    }
    assert!(rx.try_recv().is_err());
    no_origin(&l);
    done(rt)
}
#[test]
fn bounded_turn_drains_batch_and_shutdown_invalidates_remaining() {
    let (rt, l, a, rx) = checked(InspectionLimits {
        resumes_per_turn: 1,
        ..Default::default()
    });
    let mut all = Vec::new();
    for _ in 0..18 {
        let mut s = socket(a);
        request(&mut s, "/hold");
        all.push((s, rx.recv_timeout(TIME).unwrap().1));
    }
    let (_client, stale) = all.pop().unwrap();
    let mut readers = Vec::new();
    for (s, t) in all {
        t.complete(Verdict::Reject(StatusCode::FORBIDDEN)).unwrap();
        readers.push(s)
    }
    for mut s in readers {
        assert!(read_head(&mut s).starts_with("HTTP/1.1 403 "))
    }
    no_origin(&l);
    done(rt);
    assert_eq!(
        stale.complete(Verdict::Forward),
        Err(CompletionError::Stale)
    );
}

#[test]
fn inspection_uses_one_deadline_for_slow_upload_and_returns_capacity() {
    let (rt, l, a, rx) = checked(InspectionLimits {
        slots: 1,
        timeout: Duration::from_millis(200),
        ..Default::default()
    });
    let mut s = socket(a);
    s.write_all(
        b"POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\n",
    )
    .unwrap();
    assert!(read_head(&mut s).starts_with("HTTP/1.1 100 "));
    s.write_all(b"abc").unwrap();
    assert!(read_head(&mut s).starts_with("HTTP/1.1 408 "));
    let mut next = socket(a);
    request(&mut next, "/local");
    expect_ok(&mut next);
    assert!(rx.try_recv().is_err());
    no_origin(&l);
    done(rt)
}
#[test]
fn queued_result_cannot_outlive_the_worker_deadline() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.set_nonblocking(true).unwrap();
    let origin = Origin::new(l.local_addr().unwrap(), "origin.test").unwrap();
    let rt = serve_inspected(
        builder(),
        Limits::default(),
        Some(origin),
        InspectionLimits {
            timeout: Duration::from_millis(100),
            ..Default::default()
        },
        || {
            |_, _| {
                Inspection::Park(Box::new(|ticket| {
                    ticket.complete(Verdict::Forward).unwrap();
                    // Deliberately stall the test driver between submission and dispatch.
                    thread::sleep(Duration::from_millis(150));
                }))
            }
        },
    )
    .unwrap();
    let mut client = socket(rt.local_addrs()[0]);
    request(&mut client, "/race");
    assert!(read_head(&mut client).starts_with("HTTP/1.1 504 "));
    let mut rest = Vec::new();
    client.read_to_end(&mut rest).unwrap();
    assert!(rest.is_empty());
    no_origin(&l);
    done(rt)
}
#[test]
fn invalid_inspection_settings_fail_before_start() {
    for opts in [
        InspectionLimits {
            slots: 0,
            ..Default::default()
        },
        InspectionLimits {
            timeout: Duration::ZERO,
            ..Default::default()
        },
        InspectionLimits {
            body_bytes: 65537,
            ..Default::default()
        },
        InspectionLimits {
            resumes_per_turn: 0,
            ..Default::default()
        },
    ] {
        assert!(
            serve_inspected(builder(), Limits::default(), None, opts, || {
                |_, _| Inspection::Ready(Action::Forward)
            })
            .is_err_and(|e| e.kind() == std::io::ErrorKind::InvalidInput)
        );
    }
}

#[test]
fn fixed_upload_preserves_the_next_request_and_partial_reads() {
    let (rt, listener, addr) = proxy(Limits::default());
    let mut client = socket(addr);
    client
        .write_all(b"POST /one HTTP/1.1\r\nHost: a\r\nContent-Length: 4\r\n\r\nab")
        .unwrap();
    let mut up = accept(&listener);
    assert!(read_head(&mut up).starts_with("POST /one "));
    let mut prefix = [0; 2];
    up.read_exact(&mut prefix).unwrap();
    assert_eq!(&prefix, b"ab");
    client.write_all(b"cdPOST /two HTTP/1.1\r\nHost: a\r\nContent-Length: 4\r\n\r\nefghGET /three HTTP/1.1\r\nHost: a\r\n\r\n").unwrap();
    up.read_exact(&mut prefix).unwrap();
    assert_eq!(&prefix, b"cd");
    up.write_all(OK).unwrap();
    expect_ok(&mut client);
    assert!(read_head(&mut up).starts_with("POST /two "));
    let mut second = [0; 4];
    up.read_exact(&mut second).unwrap();
    assert_eq!(&second, b"efgh");
    up.write_all(OK).unwrap();
    expect_ok(&mut client);
    assert!(read_head(&mut up).starts_with("GET /three "));
    up.write_all(OK).unwrap();
    expect_ok(&mut client);
    done(rt);
}

#[test]
fn serial_client_reuses_only_complete_persistent_connections() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.set_nonblocking(true).unwrap();
    let origin = Origin::new(l.local_addr().unwrap(), "origin.test").unwrap();
    let t = thread::spawn(move || {
        let mut a = accept(&l);
        assert!(read_head(&mut a).starts_with("GET /one "));
        a.write_all(OK).unwrap();
        assert!(read_head(&mut a).starts_with("GET /two "));
        a.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .unwrap();
        let mut b = accept(&l);
        assert!(read_head(&mut b).starts_with("GET /bad "));
        b.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nx")
            .unwrap();
        drop(b);
        let mut c = accept(&l);
        assert!(read_head(&mut c).starts_with("GET /again "));
        c.write_all(OK).unwrap();
    });
    let mut client = corgio_http::Client::new(origin, Limits::default()).unwrap();
    assert!(client.get("invalid").is_err());
    assert_eq!(client.get("/one").unwrap().body, b"web\n");
    assert!(client.get("/two").unwrap().close);
    assert!(client.get("/bad").is_err());
    assert_eq!(client.get("/again").unwrap().body, b"web\n");
    drop(client);
    t.join().unwrap();
}

#[test]
fn client_without_idle_pool_recovers_after_timeout() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.set_nonblocking(true).unwrap();
    let origin = Origin::new(l.local_addr().unwrap(), "origin.test").unwrap();
    let t = thread::spawn(move || {
        let mut stalled = accept(&l);
        assert!(read_head(&mut stalled).starts_with("GET /stall "));
        for _ in 0..2 {
            let mut s = accept(&l);
            assert!(read_head(&mut s).starts_with("GET /ok "));
            s.write_all(OK).unwrap();
            assert_eq!(s.read(&mut [0]).unwrap(), 0);
        }
    });
    let mut c = corgio_http::Client::new(
        origin,
        Limits {
            idle: 0,
            exchange_timeout: Duration::from_millis(300),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        c.get("/stall").unwrap_err().kind(),
        std::io::ErrorKind::TimedOut
    );
    for _ in 0..2 {
        assert_eq!(c.get("/ok").unwrap().body, b"web\n");
    }
    t.join().unwrap();
}

#[test]
fn large_fixed_body_followed_by_pipeline_survives_short_final_batch() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.set_nonblocking(true).unwrap();
    let origin = Origin::new(l.local_addr().unwrap(), "origin.test").unwrap();
    let rt = serve(
        builder().read_size(65536),
        Limits::default(),
        Some(origin),
        || |_| Action::Forward,
    )
    .unwrap();
    let mut down = socket(rt.local_addrs()[0]);
    let data: Vec<_> = (0..148001).map(|i| (i % 211) as u8).collect();
    write!(
        down,
        "POST /bulk HTTP/1.1\r\nHost: a\r\nContent-Length: {}\r\n\r\n",
        data.len()
    )
    .unwrap();
    let mut up = accept(&l);
    assert!(read_head(&mut up).starts_with("POST /bulk "));
    let mut body = data.clone();
    body.extend_from_slice(b"GET /tail HTTP/1.1\r\nHost: a\r\n\r\n");
    down.write_all(&body).unwrap();
    let mut actual = vec![0; data.len()];
    up.read_exact(&mut actual).unwrap();
    assert!(actual == data);
    write!(
        up,
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
        data.len()
    )
    .unwrap();
    assert!(read_head(&mut down).starts_with("HTTP/1.1 200 "));
    up.write_all(&data).unwrap();
    actual.fill(0);
    down.read_exact(&mut actual).unwrap();
    assert!(actual == data);
    assert!(read_head(&mut up).starts_with("GET /tail "));
    up.write_all(OK).unwrap();
    expect_ok(&mut down);
    done(rt);
}
