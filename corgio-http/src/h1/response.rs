use super::*;

struct Parsed {
    status: StatusCode,
    meta: Metadata,
}
fn parse(head: &mut Head) -> Result<Option<Parsed>, Error> {
    let Some(end) = head.end()? else {
        return Ok(None);
    };
    let mut storage = [std::mem::MaybeUninit::uninit(); FIELDS];
    let mut res = httparse::Response::new(&mut []);
    if httparse::ParserConfig::default()
        .parse_response_with_uninit_headers(&mut res, &head.bytes[..end], &mut storage)
        .map_err(parse_error)?
        != httparse::Status::Complete(end)
        || res.version != Some(1)
    {
        return Err(Error::Invalid);
    }
    let status =
        StatusCode::from_u16(res.code.ok_or(Error::Invalid)?).map_err(|_| Error::Invalid)?;
    if status.as_u16() == 101 || status.as_u16() > 599 {
        return Err(Error::Unsupported);
    }
    let meta = metadata(res.headers)?;
    if meta.expect
        || ((status.is_informational() || status.as_u16() == 204)
            && (meta.len.is_some() || meta.chunked))
        || (status.as_u16() == 205 && (meta.chunked || meta.len != Some(0)))
    {
        return Err(Error::Invalid);
    }
    head.bytes.drain(..end);
    head.scanned = 0;
    Ok(Some(Parsed { status, meta }))
}
impl Parsed {
    fn framing(&self, head: bool) -> Framing {
        if head || self.status.is_informational() || matches!(self.status.as_u16(), 204 | 304) {
            Framing::Fixed(0)
        } else if self.meta.chunked {
            Framing::Chunked
        } else if let Some(n) = self.meta.len {
            Framing::Fixed(n)
        } else {
            Framing::UntilEof
        }
    }
    fn encode(&self, close: bool) -> Result<Vec<u8>, Error> {
        let mut out = Vec::with_capacity(256);
        write!(
            out,
            "HTTP/1.1 {} {}\r\n",
            self.status.as_u16(),
            self.status.canonical_reason().unwrap_or("Unknown")
        )
        .unwrap();
        if let Some(n) = self.meta.len {
            write!(out, "Content-Length: {n}\r\n").unwrap()
        }
        if self.meta.chunked {
            out.extend_from_slice(b"Transfer-Encoding: chunked\r\n")
        }
        fields(&mut out, &self.meta.fields, close)?;
        Ok(out)
    }
}

/// Bounded output. Call next_frame again only after the previous write drains.
#[derive(Debug)]
pub struct Frame {
    pub bytes: Vec<u8>,
    pub final_started: bool,
    pub complete: bool,
    pub reusable: bool,
    pub close: bool,
}
#[derive(Default)]
pub struct ReplyStream {
    head: Head,
    body: Body,
    started: bool,
    finished: bool,
    interim: u8,
    retire: bool,
    close: bool,
}
impl ReplyStream {
    pub fn buffered(&self) -> usize {
        self.head.bytes.len()
    }
    pub(crate) fn read_bound(&self) -> usize {
        if self.buffered() == 0 {
            self.body.read_bound()
        } else {
            0
        }
    }
    pub(crate) fn direct(&mut self, n: usize) -> Option<bool> {
        if self.started && self.buffered() == 0 && self.body.direct(n) {
            self.finished = self.body.done();
            Some(self.finished)
        } else {
            None
        }
    }
    pub(crate) fn reusable(&self) -> bool {
        self.finished && !self.retire
    }
    pub fn started(&self) -> bool {
        self.started
    }
    pub fn push(&mut self, bytes: &[u8]) -> Result<(), Error> {
        if self.finished {
            return Err(Error::Invalid);
        }
        self.head.push(bytes)
    }
    /// The proxy owns 100 Continue. Relay other interim heads separately.
    pub fn next_frame(
        &mut self,
        head_request: bool,
        close: bool,
        upload_pending: bool,
        eof: bool,
    ) -> Result<Option<Frame>, Error> {
        if self.finished {
            return Ok(None);
        }
        let mut bytes = Vec::new();
        while !self.started {
            let Some(parsed) = parse(&mut self.head)? else {
                return if eof { Err(Error::Invalid) } else { Ok(None) };
            };
            self.retire |= parsed.meta.close;
            if parsed.status.is_informational() {
                self.interim += 1;
                if self.interim > 8 {
                    return Err(Error::TooLarge);
                }
                if parsed.status.as_u16() == 100 {
                    continue;
                }
                return Ok(Some(Frame {
                    bytes: parsed.encode(false)?,
                    final_started: false,
                    complete: false,
                    reusable: false,
                    close: false,
                }));
            }
            let framing = parsed.framing(head_request);
            self.body = Body::new(framing, DOWNLOAD_LIMIT)?;
            self.close = close || upload_pending || framing == Framing::UntilEof;
            self.retire |= upload_pending || framing == Framing::UntilEof;
            bytes = parsed.encode(self.close)?;
            self.started = true;
        }
        if !self.body.done() {
            self.body
                .pump(&mut self.head.bytes, eof, true, &mut bytes, &mut Vec::new())?
        }
        let complete = self.body.done();
        if complete && !self.head.bytes.is_empty() {
            return Err(Error::Invalid);
        }
        if !complete && bytes.is_empty() {
            return Ok(None);
        }
        self.finished = complete;
        Ok(Some(Frame {
            bytes,
            final_started: true,
            complete,
            reusable: complete && !self.retire && !eof,
            close: self.close,
        }))
    }
}

/// Bounded collector for standalone GET callers. Proxies use ReplyStream instead.
#[derive(Default)]
pub struct Responses {
    head: Head,
    pending: Option<Response>,
    retire: bool,
    body: Body,
    interim: u8,
}
impl Responses {
    pub fn buffered(&self) -> usize {
        self.head.bytes.len()
    }
    pub fn feed(&mut self, b: &[u8]) -> Result<Option<Response>, Error> {
        self.read(b, false)
    }
    pub fn eof(&mut self) -> Result<Option<Response>, Error> {
        self.read(&[], true)
    }
    fn read(&mut self, b: &[u8], eof: bool) -> Result<Option<Response>, Error> {
        self.head.push(b)?;
        while self.pending.is_none() {
            let Some(p) = parse(&mut self.head)? else {
                return if eof { Err(Error::Invalid) } else { Ok(None) };
            };
            self.retire |= p.meta.close;
            if p.status.is_informational() {
                self.interim += 1;
                if self.interim > 8 {
                    return Err(Error::TooLarge);
                }
                continue;
            }
            let f = p.framing(false);
            self.body = Body::new(f, MAX_BODY)?;
            self.pending = Some(Response {
                status: p.status,
                fields: p.meta.fields,
                body: Vec::new(),
                trailers: vec![],
                close: self.retire || f == Framing::UntilEof,
            });
        }
        let r = self.pending.as_mut().unwrap();
        while !self.body.done() {
            let n = self.head.bytes.len();
            self.body.pump(
                &mut self.head.bytes,
                eof,
                false,
                &mut r.body,
                &mut r.trailers,
            )?;
            if self.head.bytes.len() == n && !self.body.done() {
                return Ok(None);
            }
        }
        if !self.head.bytes.is_empty() {
            return Err(Error::Invalid);
        }
        self.interim = 0;
        self.retire = false;
        Ok(self.pending.take())
    }
}
