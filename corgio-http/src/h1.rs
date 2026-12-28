//! Strict, bounded subset shared by both transports. No implicit body framing.
use http::{
    header::{HeaderName, HeaderValue},
    uri::{Authority, PathAndQuery},
    StatusCode,
};
use std::io::Write;
mod body;
use body::Body;
pub use body::{Framing, DOWNLOAD_LIMIT, UPLOAD_LIMIT};
pub use http::Method;

pub const MAX_HEAD: usize = 32 * 1024;
pub const MAX_BODY: usize = 32 * 1024;
pub const MAX_WIRE: usize = MAX_HEAD + MAX_BODY;
const FIELDS: usize = 100;
pub type Fields = Vec<(HeaderName, HeaderValue)>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Invalid,
    TooLarge,
    Unsupported,
    BodyLimit,
    Expectation,
}

#[derive(Debug)]
pub struct Request {
    pub method: Method,
    pub framing: Framing,
    pub expect_continue: bool,
    pub target: PathAndQuery,
    pub host: Authority,
    pub fields: Fields,
    pub close: bool,
}
#[derive(Debug)]
pub struct Response {
    pub trailers: Fields,
    pub status: StatusCode,
    pub fields: Fields,
    pub body: Vec<u8>,
    pub close: bool,
}

fn authority(value: &str) -> Result<Authority, Error> {
    let a: Authority = value.parse().map_err(|_| Error::Invalid)?;
    check_authority(&a)?;
    Ok(a)
}

fn check_authority(a: &Authority) -> Result<(), Error> {
    let value = a.as_str();
    if a.host().is_empty()
        || value.contains('@')
        || value.ends_with(':')
        || (a.host().len() != value.len() && a.port_u16().is_none())
    {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn target(s: &str) -> Result<PathAndQuery, Error> {
    check_target(s)?;
    s.parse().map_err(|_| Error::Invalid)
}

fn check_target(s: &str) -> Result<(), Error> {
    if s.len() > 8192 {
        return Err(Error::TooLarge);
    }
    if !s.starts_with('/') || s.contains('#') || s.contains('\\') {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn hop(name: &str) -> bool {
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-connection"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "content-length"
            | "host"
    )
}

struct Metadata {
    close: bool,
    host: Option<Authority>,
    len: Option<usize>,
    chunked: bool,
    expect: bool,
    trailers: bool,
    fields: Fields,
}

fn metadata(headers: &[httparse::Header<'_>]) -> Result<Metadata, Error> {
    let mut meta = Metadata {
        close: false,
        host: None,
        len: None,
        chunked: false,
        expect: false,
        trailers: false,
        fields: Vec::new(),
    };
    let mut removed = Vec::new();
    for h in headers {
        let name = HeaderName::from_bytes(h.name.as_bytes()).map_err(|_| Error::Invalid)?;
        let ascii = || std::str::from_utf8(h.value).map_err(|_| Error::Invalid);
        match name.as_str() {
            "host" => {
                if meta.host.is_some() {
                    return Err(Error::Invalid);
                }
                meta.host = Some(authority(ascii()?)?);
            }
            "transfer-encoding" => {
                if meta.chunked || !h.value.eq_ignore_ascii_case(b"chunked") {
                    return Err(Error::Unsupported);
                }
                meta.chunked = true;
            }
            "trailer" => {
                for token in ascii()?.split(',') {
                    let name = HeaderName::from_bytes(token.trim().as_bytes())
                        .map_err(|_| Error::Invalid)?;
                    if !body::permitted(&name) {
                        return Err(Error::Invalid);
                    }
                }
                meta.trailers = true;
            }
            "expect" => {
                if meta.expect || !h.value.eq_ignore_ascii_case(b"100-continue") {
                    return Err(Error::Expectation);
                }
                meta.expect = true;
            }
            "upgrade" => return Err(Error::Unsupported),
            "content-length" => {
                if meta.len.is_some() || !h.value.iter().all(u8::is_ascii_digit) {
                    return Err(Error::Invalid);
                }
                meta.len = Some(ascii()?.parse().map_err(|_| Error::Invalid)?);
            }
            "connection" => {
                for s in ascii()?.split(',') {
                    let n = HeaderName::from_bytes(s.trim_matches([' ', '\t']).as_bytes())
                        .map_err(|_| Error::Invalid)?;
                    match n.as_str() {
                        "close" => meta.close = true,
                        "keep-alive" => (),
                        "host" | "content-length" | "transfer-encoding" => {
                            return Err(Error::Invalid)
                        }
                        _ => {
                            if removed.len() >= FIELDS {
                                return Err(Error::TooLarge);
                            }
                            removed.push(n)
                        }
                    }
                }
            }
            n if hop(n) => (),
            _ => meta.fields.push((
                name,
                HeaderValue::from_bytes(h.value).map_err(|_| Error::Invalid)?,
            )),
        }
    }
    if meta.chunked && meta.len.is_some() || meta.trailers && !meta.chunked {
        return Err(Error::Invalid);
    }
    if meta.chunked && removed.iter().any(body::permitted) {
        return Err(Error::Invalid);
    }
    meta.fields.retain(|(n, _)| !removed.contains(n));
    Ok(meta)
}

#[derive(Default)]
struct Head {
    bytes: Vec<u8>,
    scanned: usize,
}
impl Head {
    fn push(&mut self, b: &[u8]) -> Result<(), Error> {
        if b.len() > MAX_WIRE - self.bytes.len() {
            return Err(Error::TooLarge);
        }
        let needed = self.bytes.len() + b.len();
        if needed > self.bytes.capacity() {
            self.bytes
                .reserve_exact(needed.next_power_of_two().max(8) - self.bytes.len());
        }
        self.bytes.extend_from_slice(b);
        Ok(())
    }
    fn end(&mut self) -> Result<Option<usize>, Error> {
        let b = &self.bytes;
        for i in self.scanned..b.len().min(MAX_HEAD) {
            if (b[i] == b'\n' && (i == 0 || b[i - 1] != b'\r'))
                || (i > 0 && b[i - 1] == b'\r' && b[i] != b'\n')
                || (i == 0 && b[i] == b'\r')
            {
                return Err(Error::Invalid);
            }
            if b[i] == b'\n' && i >= 3 && &b[i - 3..=i] == b"\r\n\r\n" {
                return Ok(Some(i + 1));
            }
        }
        self.scanned = b.len();
        if b.len() >= MAX_HEAD {
            return Err(Error::TooLarge);
        }
        Ok(None)
    }
}

#[derive(Default)]
pub struct Requests(Head, Body);
impl Requests {
    pub(crate) fn capacity(&self) -> usize {
        self.0.bytes.capacity()
    }
    pub fn push(&mut self, bytes: &[u8]) -> Result<(), Error> {
        self.0.push(bytes)
    }
    pub fn buffered(&self) -> usize {
        self.0.bytes.len()
    }
    /// Original bodyless GET interface. Use take_head and body_frame for streaming.
    pub fn take(&mut self) -> Result<Option<Request>, Error> {
        let r = self.take_head()?;
        if r.as_ref().is_some_and(|r| r.method != Method::GET) {
            return Err(Error::Unsupported);
        }
        Ok(r)
    }
    pub(crate) fn read_bound(&self) -> usize {
        if self.buffered() == 0 {
            self.1.read_bound()
        } else {
            0
        }
    }
    pub(crate) fn direct(&mut self, n: usize) -> bool {
        self.buffered() == 0 && self.1.direct(n)
    }
    // The caller checks framing and reserves credit before consuming input.
    pub(crate) fn append_fixed(&mut self, out: &mut Vec<u8>) {
        let n = self.buffered();
        if self.1.direct(n) {
            out.extend_from_slice(&self.0.bytes);
            self.0.bytes.clear();
        }
    }
    pub fn body_done(&self) -> bool {
        self.1.done()
    }
    /// Drain one bounded piece. None means the next read is needed or the body is done.
    pub fn body_frame(&mut self) -> Result<Option<Vec<u8>>, Error> {
        if self.body_done() {
            return Ok(None);
        }
        let mut out = Vec::new();
        self.1
            .pump(&mut self.0.bytes, false, true, &mut out, &mut Vec::new())?;
        Ok((!out.is_empty()).then_some(out))
    }
    /// Append decoded payload for a bounded inspection. Reject trailers rather
    /// than folding their fields into the initial headers.
    pub fn collect_payload(&mut self, out: &mut Vec<u8>, limit: usize) -> Result<bool, Error> {
        if limit > MAX_WIRE || out.len() > limit {
            return Err(Error::BodyLimit);
        }
        while !self.body_done() {
            let before = self.buffered();
            let mut tail = Vec::new();
            self.1.cap(limit - out.len());
            self.1
                .pump(&mut self.0.bytes, false, false, out, &mut tail)?;
            if !tail.is_empty() {
                return Err(Error::Unsupported);
            }
            if self.buffered() == before {
                return Ok(false);
            }
        }
        Ok(true)
    }
    pub fn take_head(&mut self) -> Result<Option<Request>, Error> {
        if !self.body_done() {
            return Err(Error::Invalid);
        }
        let Some(end) = self.0.end()? else {
            return Ok(None);
        };
        let mut storage = [std::mem::MaybeUninit::uninit(); FIELDS];
        let mut req = httparse::Request::new(&mut []);
        let parsed = req
            .parse_with_uninit_headers(&self.0.bytes[..end], &mut storage)
            .map_err(parse_error)?;
        if parsed != httparse::Status::Complete(end) || req.version != Some(1) {
            return Err(Error::Invalid);
        }
        let method = match req.method {
            Some("GET") => Method::GET,
            Some("HEAD") => Method::HEAD,
            Some("POST") => Method::POST,
            Some("PUT") => Method::PUT,
            Some("PATCH") => Method::PATCH,
            _ => return Err(Error::Unsupported),
        };
        let meta = metadata(req.headers)?;
        let framing = if meta.chunked {
            Framing::Chunked
        } else {
            Framing::Fixed(meta.len.unwrap_or(0))
        };
        if matches!(method, Method::GET | Method::HEAD) && framing != Framing::Fixed(0) {
            return Err(Error::Unsupported);
        }
        if meta.expect && framing == Framing::Fixed(0) {
            return Err(Error::Expectation);
        }
        self.1 = Body::new(framing, UPLOAD_LIMIT)?;
        let request = Request {
            method,
            framing,
            expect_continue: meta.expect,
            target: target(req.path.ok_or(Error::Invalid)?)?,
            host: meta.host.ok_or(Error::Invalid)?,
            fields: meta.fields,
            close: meta.close,
        };
        self.0.bytes.drain(..end);
        self.0.scanned = 0;
        if self.0.bytes.is_empty() && self.0.bytes.capacity() > 4096 {
            self.0.bytes = Vec::new()
        }
        Ok(Some(request))
    }
}
fn parse_error(e: httparse::Error) -> Error {
    if e == httparse::Error::TooManyHeaders {
        Error::TooLarge
    } else {
        Error::Invalid
    }
}

mod response;
pub use response::{Frame, ReplyStream, Responses};

fn fields(out: &mut Vec<u8>, headers: &Fields, close: bool) -> Result<(), Error> {
    for (name, value) in headers {
        if hop(name.as_str()) {
            return Err(Error::Invalid);
        }
        if out.len() + name.as_str().len() + value.len() + 4 > MAX_HEAD {
            return Err(Error::TooLarge);
        }
        out.extend_from_slice(name.as_str().as_bytes());
        out.extend_from_slice(b": ");
        out.extend_from_slice(value.as_bytes());
        out.extend_from_slice(b"\r\n")
    }
    if close {
        out.extend_from_slice(b"Connection: close\r\n")
    }
    out.extend_from_slice(b"\r\n");
    if out.len() > MAX_HEAD {
        return Err(Error::TooLarge);
    }
    Ok(())
}
impl Request {
    pub fn get(path: &str, host: &str) -> Result<Self, Error> {
        Ok(Self {
            method: Method::GET,
            framing: Framing::Fixed(0),
            expect_continue: false,
            target: target(path)?,
            host: authority(host)?,
            fields: Vec::new(),
            close: false,
        })
    }
    /// Reconstruct the upstream hop independently of downstream persistence.
    pub fn forward(&self, host: &Authority) -> Result<Vec<u8>, Error> {
        // Both types have already passed the HTTP syntax parser.
        check_authority(host)?;
        check_target(self.target.as_str())?;
        let mut out = Vec::with_capacity(256);
        write!(
            out,
            "{} {} HTTP/1.1\r\nHost: {}\r\n",
            self.method, self.target, host
        )
        .unwrap();
        match self.framing {
            Framing::Fixed(0) if matches!(self.method, Method::GET | Method::HEAD) => (),
            Framing::Fixed(n) => write!(out, "Content-Length: {n}\r\n").unwrap(),
            Framing::Chunked => out.extend_from_slice(b"Transfer-Encoding: chunked\r\n"),
            Framing::UntilEof => return Err(Error::Invalid),
        }
        fields(&mut out, &self.fields, false)?;
        Ok(out)
    }
}
impl Response {
    pub fn new(status: StatusCode, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            trailers: vec![],
            body: body.into(),
            fields: vec![],
            close: false,
        }
    }
    pub fn encode(&self, close: bool) -> Result<Vec<u8>, Error> {
        self.encode_for(close, false)
    }
    pub fn encode_for(&self, close: bool, head: bool) -> Result<Vec<u8>, Error> {
        if self.body.len() > MAX_BODY {
            return Err(Error::TooLarge);
        }
        if self.status.is_informational()
            || (matches!(self.status.as_u16(), 204 | 304) && !self.body.is_empty())
            || !self.trailers.is_empty()
            || self.status.as_u16() > 599
            || (self.status.as_u16() == 205 && !self.body.is_empty())
        {
            return Err(Error::Unsupported);
        }
        let mut out = Vec::with_capacity(256 + self.body.len());
        write!(
            out,
            "HTTP/1.1 {} {}\r\n",
            self.status.as_u16(),
            self.status.canonical_reason().unwrap_or("Unknown"),
        )
        .unwrap();
        if !matches!(self.status.as_u16(), 204 | 304) {
            write!(out, "Content-Length: {}\r\n", self.body.len()).unwrap()
        }
        fields(&mut out, &self.fields, close)?;
        if !head {
            out.extend_from_slice(&self.body)
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fixed_prefix_and_large_direct_receive_account_for_every_byte() {
        let mut d = Requests::default();
        d.push(b"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 32771\r\n\r\nabc")
            .unwrap();
        let req = d.take_head().unwrap().unwrap();
        let mut head = req.forward(&req.host).unwrap();
        d.append_fixed(&mut head);
        assert!(head.ends_with(b"\r\n\r\nabc"));
        assert!(d.buffered() == 0 && !d.body_done());
        assert!(!d.direct(32769));
        assert!(d.direct(32768));
        assert!(d.body_done());
    }

    #[test]
    fn direct_paths_advance_only_an_unmixed_fixed_body() {
        let mut d = Requests::default();
        d.push(b"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 12\r\n\r\nab")
            .unwrap();
        d.take_head().unwrap().unwrap();
        assert!(!d.direct(2));
        assert_eq!(d.body_frame().unwrap().unwrap(), b"ab");
        assert!(!d.direct(11));
        assert!(d.direct(9));
        assert!(!d.body_done());
        d.push(b"xGET / HTTP/1.1\r\nHost: a\r\n\r\n").unwrap();
        assert_eq!(d.body_frame().unwrap().unwrap(), b"x");
        assert!(d.body_done());
        assert!(d.take().unwrap().is_some());
        let mut r = ReplyStream::default();
        r.push(b"HTTP/1.1 200 OK\r\nContent-Length: 20\r\n\r\n")
            .unwrap();
        assert!(
            !r.next_frame(false, false, false, false)
                .unwrap()
                .unwrap()
                .complete
        );
        assert_eq!(r.direct(21), None);
        assert_eq!(r.direct(13), Some(false));
        assert_eq!(r.direct(7), Some(true));
        assert!(r.reusable());
        let mut r = ReplyStream::default();
        r.push(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\n")
            .unwrap();
        r.next_frame(false, false, false, false).unwrap();
        assert_eq!(r.direct(4), None);
    }
}
