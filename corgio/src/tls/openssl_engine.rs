//! The OpenSSL engine: an [`SslStream`] over memory ([`Memory`]) instead of a socket, [`OpensslSession`].
//!
//! OpenSSL reads and writes through the `Read` and `Write` of [`Memory`]. Reading serves the ciphertext the
//! stream took in and, when it is used up, gives `WouldBlock` (OpenSSL's `WANT_READ`); `Ok(0)` only after the
//! TCP stream ended. Writing collects the ciphertext to send and never blocks. The calls that return
//! [`ssl::Error`](crate::tls::openssl::ssl::Error) (`do_handshake`, `ssl_read`, `ssl_write`) keep `WANT_READ`
//! apart from the TLS errors.

use crate::tls::engine::{State, Take};
use crate::tls::openssl::ssl::{Error, ErrorCode, Ssl, SslRef, SslStream};
use crate::tls::DEFAULT_BUFFER_LIMIT;
use std::fmt;
use std::io::{self, ErrorKind, Read, Write};

// The plaintext the session holds before it takes no more ciphertext. The same size as rustls's plaintext queue.
const PLAINTEXT_LIMIT: usize = 16 * 1024;
// The most ciphertext taken at a time. It bounds what decrypting one piece adds over `PLAINTEXT_LIMIT`.
const TAKE_LIMIT: usize = 16 * 1024;
// The room kept for one `ssl_read`: the largest plaintext of one record. It is made once and reused, so it is
// the extra the session holds, not the zeroing cost of every read.
const RECORD_PLAINTEXT: usize = 16 * 1024;

/// The session of a stream that ran on OpenSSL, taken out by
/// [`TlsStream::into_parts`](super::TlsStream::into_parts) inside [`Session`](super::Session).
pub struct OpensslSession {
    stream: SslStream<Memory>,
    // Plaintext room: the bytes between `read_at` and `plaintext_len` were decrypted and not read. The bytes from
    // `plaintext_len` on are the room for the next `ssl_read`, which an earlier read initialized once; keeping it
    // means a read that only finds `WANT_READ` does not zero-fill and throw away 16 KiB first.
    plaintext: Vec<u8>,
    read_at: usize,
    plaintext_len: usize,
    // The handshake finished.
    established: bool,
    // The peer's close_notify was received.
    peer_closed: bool,
    // The limit on ciphertext waiting to be sent, past which `write` takes no plaintext.
    limit: usize,
    // Plaintext `write` took while OpenSSL could not encrypt it: a renegotiation the peer started was not done.
    // `process` encrypts it once the renegotiation is done. It counts against `limit` with the ciphertext.
    kept: Vec<u8>,
    // `close_write` came while plaintext was kept or a renegotiation was in progress. close_notify goes out after
    // the kept plaintext.
    close_kept: bool,
}

impl OpensslSession {
    /// Puts `ssl` on memory as the server side (`server`) or the client side.
    pub(super) fn new(mut ssl: Ssl, server: bool) -> io::Result<OpensslSession> {
        if server {
            ssl.set_accept_state();
        } else {
            ssl.set_connect_state();
        }
        let stream = SslStream::new(ssl, Memory::default())
            .map_err(|error| io::Error::new(ErrorKind::InvalidData, error))?;
        Ok(OpensslSession {
            stream,
            plaintext: Vec::new(),
            read_at: 0,
            plaintext_len: 0,
            established: false,
            peer_closed: false,
            limit: DEFAULT_BUFFER_LIMIT,
            kept: Vec::new(),
            close_kept: false,
        })
    }

    /// The OpenSSL session. Read the results of the handshake here.
    pub fn ssl(&self) -> &SslRef {
        self.stream.ssl()
    }

    /// Plaintext the session decrypted and the handler did not read.
    pub fn plaintext(&self) -> &[u8] {
        &self.plaintext[self.read_at..self.plaintext_len]
    }

    /// Ciphertext the session produced and the stream did not send.
    pub fn ciphertext(&self) -> &[u8] {
        let memory = self.stream.get_ref();
        &memory.tx[memory.tx_at..]
    }

    pub(super) fn take(&mut self, bytes: &[u8]) -> Take {
        if self.peer_closed {
            return Take::Closed;
        }
        if self.plaintext().len() >= PLAINTEXT_LIMIT {
            return Take::Full;
        }
        let taken = bytes.len().min(TAKE_LIMIT);
        let memory = self.stream.get_mut();
        memory.rx.extend_from_slice(&bytes[..taken]);
        Take::Took(taken)
    }

    // Advances the handshake, then decrypts every whole record taken in. Like rustls, it decrypts everything it
    // has, so only a partial record stays undecrypted.
    pub(super) fn process(&mut self) -> io::Result<State> {
        if !self.established {
            match self.stream.do_handshake() {
                Ok(()) => self.established = true,
                Err(error) if wants_more(&error) => return Ok(self.state()),
                Err(error) => return Err(tls_error(error)),
            }
        }
        // The plaintext room is kept and reused, so the bytes still unread are moved to its front.
        if self.read_at > 0 {
            self.plaintext
                .copy_within(self.read_at..self.plaintext_len, 0);
            self.plaintext_len -= self.read_at;
            self.read_at = 0;
        }
        while !self.peer_closed {
            // Grow only for room that was never filled. `resize` zero-fills the new tail alone, not the room an
            // earlier read already filled.
            if self.plaintext.len() - self.plaintext_len < RECORD_PLAINTEXT {
                self.plaintext
                    .resize(self.plaintext_len + RECORD_PLAINTEXT, 0);
            }
            let room = self.plaintext.len();
            let read = self
                .stream
                .ssl_read(&mut self.plaintext[self.plaintext_len..room]);
            match read {
                Ok(n) => self.plaintext_len += n,
                Err(error) if error.code() == ErrorCode::ZERO_RETURN => self.peer_closed = true,
                Err(error) if wants_more(&error) => break,
                Err(error) => return Err(tls_error(error)),
            }
        }
        self.write_kept()?;
        Ok(self.state())
    }

    // Encrypts the kept plaintext once OpenSSL can (the renegotiation is done), then the deferred close_notify.
    // While the renegotiation goes on, it keeps everything.
    fn write_kept(&mut self) -> io::Result<()> {
        while !self.kept.is_empty() {
            match self.stream.ssl_write(&self.kept) {
                Ok(n) => drop(self.kept.drain(..n)),
                Err(error) if wants_more(&error) => return Ok(()),
                Err(error) => return Err(tls_error(error)),
            }
        }
        if self.close_kept && self.stream.ssl().is_init_finished() {
            self.close_kept = false;
            self.close_notify()?;
        }
        Ok(())
    }

    fn state(&self) -> State {
        State {
            plaintext: self.plaintext().len(),
            peer_closed: self.peer_closed,
        }
    }

    pub(super) fn end_of_stream(&mut self) {
        self.stream.get_mut().eof = true;
    }

    pub(super) fn is_handshaking(&self) -> bool {
        !self.established
    }

    pub(super) fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let plaintext = self.plaintext();
        if !plaintext.is_empty() || buf.is_empty() {
            let n = plaintext.len().min(buf.len());
            buf[..n].copy_from_slice(&plaintext[..n]);
            self.read_at += n;
            if self.read_at == self.plaintext_len {
                self.read_at = 0;
                self.plaintext_len = 0;
            }
            return Ok(n);
        }
        if self.peer_closed {
            Ok(0)
        } else if self.stream.get_ref().eof {
            Err(io::Error::new(
                ErrorKind::UnexpectedEof,
                "peer closed connection without sending TLS close_notify",
            ))
        } else {
            Err(ErrorKind::WouldBlock.into())
        }
    }

    // Takes as much plaintext as fits under the limit on what waits to be sent (ciphertext and kept plaintext).
    // While a renegotiation the peer started is not done, OpenSSL cannot encrypt (`WANT_READ`); the plaintext is
    // then kept, in order, and `process` encrypts it when the renegotiation is done. So `write` behaves as with
    // rustls: it takes what fits and says `WouldBlock` only at the limit.
    pub(super) fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let waiting = self.ciphertext().len() + self.kept.len();
        if waiting >= self.limit {
            return Ok(0);
        }
        let taken = &buf[..buf.len().min(self.limit - waiting)];
        if !self.kept.is_empty() {
            self.kept.extend_from_slice(taken);
            return Ok(taken.len());
        }
        match self.stream.ssl_write(taken) {
            Ok(n) => Ok(n),
            Err(error) if wants_more(&error) => {
                self.kept.extend_from_slice(taken);
                Ok(taken.len())
            }
            Err(error) => Err(tls_error(error)),
        }
    }

    pub(super) fn wants_write(&self) -> bool {
        !self.ciphertext().is_empty()
    }

    // Whether plaintext or close_notify waits to be encrypted (see `kept`).
    pub(super) fn holds_unsent(&self) -> bool {
        !self.kept.is_empty() || self.close_kept
    }

    pub(super) fn write_tls(&mut self, into: &mut [u8]) -> usize {
        let memory = self.stream.get_mut();
        let waiting = &memory.tx[memory.tx_at..];
        let n = waiting.len().min(into.len());
        into[..n].copy_from_slice(&waiting[..n]);
        memory.tx_at += n;
        if memory.tx_at == memory.tx.len() {
            memory.tx.clear();
            memory.tx_at = 0;
        }
        n
    }

    // Queues close_notify, or defers it behind kept plaintext or an unfinished renegotiation.
    pub(super) fn send_close_notify(&mut self) -> io::Result<()> {
        if !self.kept.is_empty() || !self.stream.ssl().is_init_finished() {
            self.close_kept = true;
            return Ok(());
        }
        self.close_notify()
    }

    fn close_notify(&mut self) -> io::Result<()> {
        self.stream.shutdown().map(drop).map_err(tls_error)
    }

    pub(super) fn wants_read(&self) -> bool {
        self.plaintext().is_empty()
            && !self.peer_closed
            && (self.established || !self.wants_write())
    }

    pub(super) fn set_buffer_limit(&mut self, limit: usize) {
        self.limit = limit;
    }
}

impl fmt::Debug for OpensslSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpensslSession")
            .field("ssl", self.ssl())
            .field("plaintext", &self.plaintext().len())
            .field("ciphertext", &self.ciphertext().len())
            .field("established", &self.established)
            .field("peer_closed", &self.peer_closed)
            .finish()
    }
}

// Whether OpenSSL stopped only because it needs more received ciphertext. Writing never blocks, so WANT_WRITE
// does not occur; it would mean the same thing.
fn wants_more(error: &Error) -> bool {
    matches!(error.code(), ErrorCode::WANT_READ | ErrorCode::WANT_WRITE)
}

// Wraps a TLS error in an io::Error of the same kind as the rustls engine's (InvalidData).
fn tls_error(error: Error) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, error)
}

/// The "socket" OpenSSL reads and writes: received ciphertext in, ciphertext to send out.
#[derive(Default)]
struct Memory {
    // Received ciphertext; the bytes before `rx_at` were already read by OpenSSL.
    rx: Vec<u8>,
    rx_at: usize,
    // The TCP stream ended.
    eof: bool,
    // Ciphertext to send; the bytes before `tx_at` were already moved into runtime buffers.
    tx: Vec<u8>,
    tx_at: usize,
}

impl Read for Memory {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let waiting = &self.rx[self.rx_at..];
        if waiting.is_empty() {
            // Ok(0) is the end of the stream to OpenSSL, so it is given only after the TCP stream ended.
            return match self.eof {
                true => Ok(0),
                false => Err(ErrorKind::WouldBlock.into()),
            };
        }
        let n = waiting.len().min(buf.len());
        buf[..n].copy_from_slice(&waiting[..n]);
        self.rx_at += n;
        if self.rx_at == self.rx.len() {
            self.rx.clear();
            self.rx_at = 0;
        }
        Ok(n)
    }
}

impl Write for Memory {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        // Drops the ciphertext already moved out once it is at least as long as what still waits, so a queue that
        // never empties does not keep every byte it sent. The bytes moved forward are never more than the bytes
        // dropped, so the cost per byte sent stays constant.
        if self.tx_at >= self.tx.len() - self.tx_at {
            self.tx.drain(..self.tx_at);
            self.tx_at = 0;
        }
        self.tx.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tls::openssl::pkey::PKey;
    use crate::tls::openssl::ssl::{SslContext, SslMethod};
    use crate::tls::openssl::x509::X509;

    // A server and a client session that finished their handshake with each other in memory. The client verifies
    // nothing: these tests are about buffers, not trust.
    fn pair() -> (OpensslSession, OpensslSession) {
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let mut server = SslContext::builder(SslMethod::tls_server()).unwrap();
        server
            .set_certificate(&X509::from_der(certified.cert.der()).unwrap())
            .unwrap();
        let key = certified.signing_key.serialize_der();
        server
            .set_private_key(&PKey::private_key_from_pkcs8(&key).unwrap())
            .unwrap();
        let server = server.build();
        let client = SslContext::builder(SslMethod::tls_client())
            .unwrap()
            .build();
        let mut server = OpensslSession::new(Ssl::new(&server).unwrap(), true).unwrap();
        let mut client = OpensslSession::new(Ssl::new(&client).unwrap(), false).unwrap();
        client.process().unwrap();
        for _ in 0..10 {
            carry(&mut client, &mut server);
            carry(&mut server, &mut client);
        }
        assert!(!client.is_handshaking() && !server.is_handshaking());
        (server, client)
    }

    // Moves every waiting ciphertext byte of `from` into `to` and processes it.
    fn carry(from: &mut OpensslSession, to: &mut OpensslSession) {
        let mut buf = vec![0; 64 * 1024];
        loop {
            let n = from.write_tls(&mut buf);
            if n == 0 {
                return;
            }
            let mut rest = &buf[..n];
            while !rest.is_empty() {
                match to.take(rest) {
                    Take::Took(taken) => rest = &rest[taken..],
                    _ => panic!("the session took no more"),
                }
                to.process().unwrap();
            }
        }
    }

    // Defect this test catches: ciphertext already moved out stays at the front of `tx` as long as some waits
    // behind it, so a stream that keeps the queue near its limit (a handler writing again on every `on_sent`)
    // grows by every byte it sends. The queue is filled to the limit, then 64 MiB go through it 16 KiB at a time.
    #[test]
    fn sent_ciphertext_does_not_pile_up() {
        let (_server, mut client) = pair();
        let chunk = vec![7; 16 * 1024];
        while client.write(&chunk).unwrap() > 0 {}
        let mut out = vec![0; 16 * 1024];
        for _ in 0..4096 {
            assert_eq!(client.write_tls(&mut out), out.len());
            client.write(&chunk).unwrap();
        }
        let kept = client.stream.get_ref().tx.len();
        assert!(
            kept <= 4 * DEFAULT_BUFFER_LIMIT,
            "{kept} bytes kept for a limit of {DEFAULT_BUFFER_LIMIT}"
        );
    }

    // Defect this test catches: received ciphertext piling up in `rx` when receives keep ending inside a record.
    // `rx` stays bounded because `process` reads until OpenSSL asks for more (`WANT_READ`), which happens only
    // after `Memory::read` found `rx` used up and cleared it; OpenSSL keeps the partial record in its own buffer.
    // A change that stops `process` earlier, or reads `rx` without clearing it, makes this grow. The server sends
    // 4096 records of 1000 bytes; every receive the client gets stops 10 bytes short of the last record, and the
    // client reads all plaintext after each one.
    #[test]
    fn read_ciphertext_does_not_pile_up() {
        let (mut server, mut client) = pair();
        let message = vec![7; 1000];
        let mut wire = Vec::new();
        let mut out = vec![0; 64 * 1024];
        let mut plain = vec![0; 64 * 1024];
        let mut got = 0;
        for _ in 0..4096 {
            assert_eq!(server.write(&message).unwrap(), message.len());
            let n = server.write_tls(&mut out);
            wire.extend_from_slice(&out[..n]);
            let fed = wire.len() - 10;
            match client.take(&wire[..fed]) {
                Take::Took(taken) => assert_eq!(taken, fed),
                _ => panic!("the session took nothing"),
            }
            client.process().unwrap();
            wire.drain(..fed);
            while let Ok(n) = client.read(&mut plain) {
                got += n;
            }
        }
        assert!(
            got > 4000 * message.len(),
            "only {got} bytes of plaintext came"
        );
        let kept = client.stream.get_ref().rx.len();
        assert!(
            kept <= 64 * 1024,
            "{kept} bytes of received ciphertext kept"
        );
    }

    // Defect this test catches: every `ssl_read` grew the plaintext vector to `len + 16 KiB` and shrank it back,
    // so each call zero-filled 16 KiB, including the call that only found `WANT_READ`. Now the room is
    // initialized once and the valid plaintext is tracked apart from it. A call that only needs more ciphertext
    // must leave the room's bytes as they were; reading part of each record before the next arrives makes the
    // session move the unread tail to the front of that room, so a wrong valid length loses or duplicates bytes.
    #[test]
    fn a_read_that_only_needs_more_keeps_the_plaintext_room() {
        let (mut server, mut client) = pair();
        let mut got = Vec::new();
        let mut buf = [0; 64];
        // Reads every record out, so no tail is left and a `WANT_READ` read may touch only the room.
        for round in 0..64u8 {
            let message = vec![round; 1000];
            assert_eq!(server.write(&message).unwrap(), message.len());
            carry(&mut server, &mut client);
            while !client.plaintext().is_empty() {
                let n = client.plaintext().len().min(buf.len());
                assert_eq!(client.read(&mut buf[..n]).unwrap(), n);
                got.extend_from_slice(&buf[..n]);
            }
            // No zero-fill produces this byte, so it shows whether the read below filled the room again.
            // Every plaintext byte was read, so what follows `read_at` is room alone, in both versions.
            let room = client.plaintext.len() - client.read_at;
            assert!(
                room >= RECORD_PLAINTEXT,
                "only {room} bytes of plaintext room left"
            );
            client.plaintext[client.read_at..].fill(0xAA);
            // Nothing new arrived: this read ends with `WANT_READ`.
            client.process().unwrap();
            assert!(
                client.plaintext[client.read_at..]
                    .iter()
                    .all(|&byte| byte == 0xAA),
                "a read that only needed more ciphertext zero-filled the plaintext room"
            );
        }
        // Leaves a three-byte tail unread each round, so the next `process` moves it to the front of the room.
        for round in 0..64u8 {
            let message = vec![100 + round; 1000];
            assert_eq!(server.write(&message).unwrap(), message.len());
            carry(&mut server, &mut client);
            while client.plaintext().len() > 3 {
                let n = (client.plaintext().len() - 3).min(buf.len());
                assert_eq!(client.read(&mut buf[..n]).unwrap(), n);
                got.extend_from_slice(&buf[..n]);
            }
        }
        while !client.plaintext().is_empty() {
            let n = client.plaintext().len().min(buf.len());
            assert_eq!(client.read(&mut buf[..n]).unwrap(), n);
            got.extend_from_slice(&buf[..n]);
        }
        let expected: Vec<u8> = (0..64u8)
            .flat_map(|round| std::iter::repeat_n(round, 1000))
            .chain((0..64u8).flat_map(|round| std::iter::repeat_n(100 + round, 1000)))
            .collect();
        assert_eq!(got, expected);
    }
}
