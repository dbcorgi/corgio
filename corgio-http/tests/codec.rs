use corgio_http::h1::*;
#[test]
fn splits_and_pipeline() {
    let raw=b"GET /x?q=y HTTP/1.1\r\nHost: a.test:80\r\nX-Test: ok\r\nX-Drop: 1\r\nConnection: X-Drop, close\r\n\r\n";
    for i in 0..raw.len() {
        let mut d = Requests::default();
        d.push(&raw[..i]).unwrap();
        assert!(d.take().unwrap().is_none());
        d.push(&raw[i..]).unwrap();
        d.push(raw).unwrap();
        for _ in 0..2 {
            let r = d.take().unwrap().unwrap();
            assert!(r.close);
            assert_eq!(
                r.forward(&"b.test".parse().unwrap()).unwrap(),
                b"GET /x?q=y HTTP/1.1\r\nHost: b.test\r\nx-test: ok\r\n\r\n"
            );
        }
        assert_eq!(d.buffered(), 0);
    }
}
#[test]
fn strict_requests() {
    for line in [
        "Host: b",
        "Content-Length: 2",
        "Content-Length: 0\r\nContent-Length: 0",
        "Transfer-Encoding: chunked",
        "Upgrade: websocket",
        "Connection: Host",
        "Bad : field",
        " bad",
        "Expect: 100-continue",
    ] {
        let mut d = Requests::default();
        d.push(format!("GET / HTTP/1.1\r\nHost: a\r\n{line}\r\n\r\n").as_bytes())
            .unwrap();
        assert!(d.take().is_err(), "{line}");
    }
    for bytes in [
        "GET / HTTP/1.1\r\n\r\n",
        "GET / HTTP/1.1\nHost: a\n\n",
        "POST / HTTP/1.1\r\nHost: a\r\n\r\n",
    ] {
        let mut d = Requests::default();
        d.push(bytes.as_bytes()).unwrap();
        assert!(d.take().is_err());
    }
    let mut d = Requests::default();
    d.push(&vec![b'x'; MAX_HEAD]).unwrap();
    assert_eq!(d.take().unwrap_err(), Error::TooLarge);
}
#[test]
fn fixed_response_boundaries() {
    let wire =
        b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nSet-Cookie: a\r\nSet-Cookie: b\r\n\r\nbody";
    for i in 0..wire.len() {
        let mut d = Responses::default();
        assert!(d.feed(&wire[..i]).unwrap().is_none());
        let r = d.feed(&wire[i..]).unwrap().unwrap();
        assert_eq!(r.fields.len(), 2);
        assert_eq!(r.body, b"body");
    }
    let mut d = Responses::default();
    for byte in &wire[..wire.len() - 1] {
        assert!(d.feed(&[*byte]).unwrap().is_none())
    }
    assert!(d.feed(b"yx").is_err());
    for h in [
        "Transfer-Encoding: gzip",
        "Content-Length: 99999999",
        "Content-Length: 2\r\nContent-Length: 2",
        "Content-Length: +4",
    ] {
        assert!(Responses::default()
            .feed(format!("HTTP/1.1 200 OK\r\n{h}\r\n\r\n").as_bytes())
            .is_err());
    }
}
#[test]
fn exact_caps_and_binary_body() {
    let head = b"GET / HTTP/1.1\r\nHost: test\r\nX-Pad: ";
    for n in [MAX_HEAD - 1, MAX_HEAD, MAX_HEAD + 1] {
        let mut d = Requests::default();
        d.push(head).unwrap();
        d.push(&vec![b'a'; n - head.len() - 4]).unwrap();
        d.push(b"\r\n\r\n").unwrap();
        assert_eq!(d.take().is_ok(), n <= MAX_HEAD);
    }
    let mut body = vec![0; MAX_BODY];
    body[5] = 255;
    let encoded = Response::new(corgio_http::StatusCode::OK, body.clone())
        .encode(false)
        .unwrap();
    let mut d = Responses::default();
    let mut got = None;
    for chunk in encoded.chunks(31) {
        got = d.feed(chunk).unwrap()
    }
    assert_eq!(got.unwrap().body, body);
    assert!(
        Response::new(corgio_http::StatusCode::OK, vec![0; MAX_BODY + 1])
            .encode(false)
            .is_err()
    );
}

#[test]
fn chunked_split_at_every_byte_and_next_request() {
    let raw=b"POST /x HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\nTrailer: X-Checksum\r\n\r\n3;foo=bar\r\nab\0\r\n2\r\ncd\r\n0\r\nX-Checksum: ok\r\n\r\nGET /next HTTP/1.1\r\nHost: a\r\n\r\n";
    for split in 0..=raw.len() {
        let mut d = Requests::default();
        let mut wire = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
        let mut start = false;
        for part in [&raw[..split], &raw[split..]] {
            d.push(part).unwrap();
            if !start {
                start = d.take_head().unwrap().is_some()
            }
            while let Some(piece) = d.body_frame().unwrap() {
                wire.extend(piece)
            }
        }
        assert!(d.body_done());
        assert_eq!(d.take().unwrap().unwrap().target.path(), "/next");
        let mut r = Responses::default();
        let mut output = None;
        for c in wire {
            if let Some(msg) = r.feed(&[c]).unwrap() {
                output = Some(msg)
            }
        }
        let r = output.unwrap();
        assert_eq!(r.body, b"ab\0cd");
        assert_eq!(r.trailers[0].1, "ok");
    }
}
#[test]
fn invalid_framing_limits_and_incomplete_messages() {
    for data in [
        "Transfer-Encoding: chunked\r\nContent-Length: 0",
        "Transfer-Encoding: chunked\r\nTransfer-Encoding: chunked",
        "Content-Length: 8388609",
        "Transfer-Encoding: chunked\r\nTrailer: Content-Length",
    ] {
        let mut r = Requests::default();
        r.push(format!("POST / HTTP/1.1\r\nHost: a\r\n{data}\r\n\r\n").as_bytes())
            .unwrap();
        assert!(r.take_head().is_err());
    }
    for b in [
        "1\r\naXX",
        "q\r\n",
        "0\r\nHost: x\r\n\r\n",
        "0\r\nContent-Length: 1\r\n\r\n",
        "0\r\nX-Checksum: x\n\n",
        "1\na\n",
        "ffffffffffffffff\r\n",
    ] {
        let mut r = Responses::default();
        assert!(
            r.feed(format!("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{b}").as_bytes())
                .is_err(),
            "{b}"
        );
    }
    for b in ["1\r\na", "0\r\n", "1\r", "0\r\nX-Checksum:"] {
        let mut r = Responses::default();
        assert!(r
            .feed(format!("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{b}").as_bytes())
            .unwrap()
            .is_none());
        assert!(r.eof().is_err());
    }
    let mut r = Responses::default();
    r.feed(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
        .unwrap();
    assert!(r.feed(&vec![b'1'; 1024]).is_err());
    let mut r = Responses::default();
    r.feed(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX-Checksum: ")
        .unwrap();
    assert!(r.feed(&vec![b'a'; 8192]).is_err());
}
#[test]
fn no_body_status_and_interim_limits() {
    for raw in [
        "HTTP/1.1 204 No Content\r\nContent-Length: 1\r\n\r\n",
        "HTTP/1.1 101 Switching Protocols\r\n\r\n",
        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\nx",
    ] {
        let mut r = ReplyStream::default();
        r.push(raw.as_bytes()).unwrap();
        assert!(r.next_frame(false, false, false, false).is_err())
    }
    let mut r = Responses::default();
    assert!(r.feed(&b"HTTP/1.1 100 Continue\r\n\r\n".repeat(9)).is_err());
}

#[test]
fn repeated_polls_and_fragmented_interim_responses() {
    let wire=b"HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\n0\r\n\r\n";
    for split in 0..=wire.len() {
        let mut stream = ReplyStream::default();
        let mut got = Vec::new();
        let mut ends = 0;
        for b in [&wire[..split], &wire[split..]] {
            if !b.is_empty() {
                stream.push(b).unwrap()
            }
            while let Some(frame) = stream.next_frame(false, false, false, false).unwrap() {
                got.extend_from_slice(&frame.bytes);
                if frame.complete {
                    ends += 1;
                    assert!(frame.reusable);
                    break;
                }
            }
        }
        assert_eq!(ends, 1);
        assert!(stream
            .next_frame(false, false, false, false)
            .unwrap()
            .is_none());
        assert!(stream.push(b"extra").is_err());
        assert_eq!(Responses::default().feed(&got).unwrap().unwrap().body, b"a")
    }
}

#[test]
fn inspected_payload_crosses_reads_without_consuming_pipeline() {
    for chunked in [true, false] {
        let mut input = Requests::default();
        let framing = if chunked {
            "Transfer-Encoding: chunked"
        } else {
            "Content-Length: 65536"
        };
        input
            .push(format!("POST / HTTP/1.1\r\nHost: test\r\n{framing}\r\n\r\n").as_bytes())
            .unwrap();
        input.take_head().unwrap().unwrap();
        let mut body = Vec::new();
        for i in 0..4 {
            if chunked {
                input.push(b"4000\r\n").unwrap()
            }
            input.push(&vec![i; 16384]).unwrap();
            if chunked {
                input.push(b"\r\n").unwrap()
            }
            if i == 3 {
                if chunked {
                    input.push(b"0\r\n\r\n").unwrap()
                }
                input
                    .push(b"GET /next HTTP/1.1\r\nHost: test\r\n\r\n")
                    .unwrap();
            }
            assert_eq!(input.collect_payload(&mut body, 65536).unwrap(), i == 3);
            assert_eq!(body.len(), (i as usize + 1) * 16384);
            assert!(body[i as usize * 16384..].iter().all(|byte| *byte == i));
        }
        assert_eq!(input.take().unwrap().unwrap().target.as_str(), "/next");
    }
}

#[test]
fn relay_many_chunks_across_frame_and_part_limits() {
    let mut input = Requests::default();
    input
        .push(b"POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n")
        .unwrap();
    input.take_head().unwrap().unwrap();
    let mut raw = b"1\r\nx\r\n".repeat(257);
    raw.extend_from_slice(b"4000\r\n");
    raw.extend_from_slice(&[42; 16384]);
    raw.extend_from_slice(b"\r\n0\r\nDigest: final\r\n\r\nGET /tail HTTP/1.1\r\nHost: a\r\n\r\n");
    input.push(&raw).unwrap();
    let mut output = Responses::default();
    output
        .feed(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
        .unwrap();
    let mut frames = 0;
    let reply = loop {
        let bytes = input.body_frame().unwrap().unwrap();
        frames += 1;
        if let Some(r) = output.feed(&bytes).unwrap() {
            break r;
        }
    };
    assert_eq!(frames, 3);
    assert_eq!(reply.body[..257], [b'x'; 257]);
    assert_eq!(reply.body[257..], [42; 16384]);
    assert_eq!(reply.trailers[0].1, "final");
    assert_eq!(input.take().unwrap().unwrap().target.as_str(), "/tail");
}

#[test]
fn forwarding_checks_typed_authority_and_target() {
    let mut r = Request::get("/", "origin.test").unwrap();
    let userinfo = "user@example.test".parse().unwrap();
    assert_eq!(r.forward(&userinfo), Err(Error::Invalid));
    r.target = "*".parse().unwrap();
    assert_eq!(r.forward(&r.host), Err(Error::Invalid));
    r.target = format!("/{}", "a".repeat(8192)).parse().unwrap();
    assert_eq!(r.forward(&r.host), Err(Error::TooLarge));
}
