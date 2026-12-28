//! Consume only complete framing metadata. A payload can span any number of reads.
use super::{Error, Fields, HeaderName, HeaderValue};
use std::io::Write;

pub const UPLOAD_LIMIT: usize = 8 << 20;
pub const DOWNLOAD_LIMIT: usize = 64 << 20;
const PIECE: usize = 16 * 1024;
const MAX_LINE: usize = 1024;
const MAX_TRAILERS: usize = 8192;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Framing {
    Fixed(usize),
    Chunked,
    UntilEof,
}
#[derive(Clone, Copy, Debug)]
enum Phase {
    Data(usize),
    Size,
    Delimiter,
    Trailer,
    Eof,
    Done,
}

#[derive(Debug)]
pub(super) struct Body {
    phase: Phase,
    remaining: usize,
    chunked: bool,
}
impl Default for Body {
    fn default() -> Self {
        Self {
            phase: Phase::Done,
            remaining: 0,
            chunked: false,
        }
    }
}

/// Trailer values never enter the main header map. Allow only metadata that
/// this implementation explicitly understands as independent of framing.
pub(super) fn permitted(n: &HeaderName) -> bool {
    matches!(
        n.as_str(),
        "digest" | "content-digest" | "repr-digest" | "server-timing" | "x-checksum" | "x-trace"
    )
}

fn trailers(bytes: &[u8]) -> Result<Option<(usize, Fields)>, Error> {
    let mut headers = [httparse::EMPTY_HEADER; 32];
    let bounded = &bytes[..bytes.len().min(MAX_TRAILERS)];
    match httparse::parse_headers(bounded, &mut headers).map_err(super::parse_error)? {
        httparse::Status::Partial if bytes.len() >= MAX_TRAILERS => Err(Error::TooLarge),
        httparse::Status::Partial => Ok(None),
        httparse::Status::Complete((n, items)) => {
            if bounded[..n]
                .iter()
                .enumerate()
                .any(|(i, &c)| c == b'\n' && (i == 0 || bytes[i - 1] != b'\r'))
            {
                return Err(Error::Invalid);
            }
            let mut fields = Vec::new();
            for h in items {
                let name = HeaderName::from_bytes(h.name.as_bytes()).map_err(|_| Error::Invalid)?;
                if !permitted(&name) {
                    return Err(Error::Invalid);
                }
                fields.push((
                    name,
                    HeaderValue::from_bytes(h.value).map_err(|_| Error::Invalid)?,
                ))
            }
            Ok(Some((n, fields)))
        }
    }
}

impl Body {
    pub fn new(kind: Framing, limit: usize) -> Result<Self, Error> {
        let phase = match kind {
            Framing::Fixed(0) => Phase::Done,
            Framing::Fixed(n) if n > limit => return Err(Error::BodyLimit),
            Framing::Fixed(n) => Phase::Data(n),
            Framing::Chunked => Phase::Size,
            Framing::UntilEof => Phase::Eof,
        };
        Ok(Self {
            phase,
            remaining: limit,
            chunked: kind == Framing::Chunked,
        })
    }
    pub fn cap(&mut self, n: usize) {
        self.remaining = self.remaining.min(n)
    }
    pub fn done(&self) -> bool {
        matches!(self.phase, Phase::Done)
    }
    // Chunk framing passes through the parser, leaving room for trailers and
    // pipelined bytes. Only fixed-length input can bypass it.
    pub fn read_bound(&self) -> usize {
        match self.phase {
            Phase::Data(n) if !self.chunked => n.min(super::MAX_WIRE),
            _ if self.chunked && !self.done() => super::MAX_BODY,
            _ => 0,
        }
    }
    // Advance only when the entire receive belongs to this fixed-size body.
    // Mixed input must pass through the ordinary parser to preserve the suffix.
    pub fn direct(&mut self, n: usize) -> bool {
        let Phase::Data(left) = self.phase else {
            return false;
        };
        if self.chunked || n == 0 || n > left || n > super::MAX_WIRE {
            return false;
        }
        self.remaining -= n;
        self.phase = if n == left {
            Phase::Done
        } else {
            Phase::Data(left - n)
        };
        true
    }
    // Aggregate small chunks within one read. Never wait for a full chunk before forwarding.
    pub fn pump(
        &mut self,
        input: &mut Vec<u8>,
        eof: bool,
        relay: bool,
        out: &mut Vec<u8>,
        tail: &mut Fields,
    ) -> Result<(), Error> {
        let mut pos = 0;
        // Keep ranges into the input until validation succeeds. Most reads
        // contain a single payload span and need no temporary allocation.
        let mut first = None;
        let mut rest = Vec::new();
        let mut payload_len = 0;
        // Aggregate a full batch in one output. Keep the usual per-frame
        // budget on partial reads and when a response head shares the frame.
        let piece = if self.chunked && relay && out.is_empty() && input.len() >= super::MAX_BODY {
            super::MAX_BODY
        } else {
            PIECE
        };
        let mut parts = 0;
        while pos < input.len() && payload_len < piece && parts < 256 {
            let bytes = &input[pos..];
            match self.phase {
                Phase::Done => break,
                Phase::Size => {
                    let line = &bytes[..bytes.len().min(MAX_LINE)];
                    let Some(end) = line.iter().position(|&b| b == b'\n') else {
                        if bytes.len() >= MAX_LINE {
                            return Err(Error::TooLarge);
                        }
                        break;
                    };
                    if end == 0
                        || !line[0].is_ascii_hexdigit()
                        || line[end - 1] != b'\r'
                        || line[..end - 1]
                            .iter()
                            .any(|&c| c < 32 && c != 9 || c == 127)
                    {
                        return Err(Error::Invalid);
                    }
                    let httparse::Status::Complete((used, n)) =
                        httparse::parse_chunk_size(&line[..=end]).map_err(|_| Error::Invalid)?
                    else {
                        return Err(Error::Invalid);
                    };
                    if used != end + 1 {
                        return Err(Error::Invalid);
                    }
                    let n = usize::try_from(n).map_err(|_| Error::BodyLimit)?;
                    if n > self.remaining {
                        return Err(Error::BodyLimit);
                    }
                    self.phase = if n == 0 {
                        Phase::Trailer
                    } else {
                        Phase::Data(n)
                    };
                    pos += used;
                }
                Phase::Delimiter => {
                    if bytes[0] != b'\r' {
                        return Err(Error::Invalid);
                    }
                    if bytes.len() < 2 {
                        break;
                    }
                    if bytes[1] != b'\n' {
                        return Err(Error::Invalid);
                    }
                    pos += 2;
                    self.phase = Phase::Size;
                }
                Phase::Trailer => {
                    let Some((n, items)) = trailers(bytes)? else {
                        break;
                    };
                    pos += n;
                    *tail = items;
                    self.phase = Phase::Done;
                }
                Phase::Data(_) | Phase::Eof => {
                    let remaining = match self.phase {
                        Phase::Data(n) => n,
                        _ => usize::MAX,
                    };
                    let n = remaining.min(bytes.len()).min(piece - payload_len);
                    self.remaining = self.remaining.checked_sub(n).ok_or(Error::BodyLimit)?;
                    if self.chunked && relay {
                        let span = pos..pos + n;
                        if first.is_none() {
                            first = Some(span);
                        } else {
                            rest.push(span);
                        }
                        payload_len += n;
                    } else {
                        out.extend_from_slice(&bytes[..n])
                    }
                    pos += n;
                    if remaining != usize::MAX {
                        self.phase = if n < remaining {
                            Phase::Data(remaining - n)
                        } else if self.chunked {
                            Phase::Delimiter
                        } else {
                            Phase::Done
                        }
                    }
                    parts += 1;
                    if !self.chunked {
                        break;
                    }
                }
            }
        }
        if eof && pos == input.len() {
            match self.phase {
                Phase::Eof => self.phase = Phase::Done,
                Phase::Done => (),
                _ => return Err(Error::Invalid),
            }
        } else if eof && pos == 0 && !self.done() {
            return Err(Error::Invalid);
        }
        if self.chunked && relay {
            if let Some(span) = first {
                out.reserve(payload_len + 8 + if self.done() { 5 } else { 0 });
                write!(out, "{:x}\r\n", payload_len).unwrap();
                out.extend_from_slice(&input[span]);
                for span in rest {
                    out.extend_from_slice(&input[span]);
                }
                out.extend_from_slice(b"\r\n");
            }
            if self.done() {
                out.extend_from_slice(b"0\r\n");
                for (name, value) in tail {
                    out.extend_from_slice(name.as_str().as_bytes());
                    out.extend_from_slice(b": ");
                    out.extend_from_slice(value.as_bytes());
                    out.extend_from_slice(b"\r\n")
                }
                out.extend_from_slice(b"\r\n")
            }
        }
        input.drain(..pos);
        Ok(())
    }
}
