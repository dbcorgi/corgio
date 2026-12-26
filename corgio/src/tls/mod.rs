//! The TLS stream handlers use (a rustls or OpenSSL engine feature).
//!
//! [`TlsStream`] binds the number of one runtime-owned socket ([`Sock`](crate::Sock)) to one TLS session of one
//! of two engines: rustls (`TlsStream::server`, `TlsStream::client`) or OpenSSL
//! (`TlsStream::openssl_server`, `TlsStream::openssl_client`). The server side (accepting a client's TLS) and
//! the client side (connecting to a peer server over TLS) on either engine are the same type, and everything
//! below applies to both. The handler picks the engine for each connection by the constructor it calls, so one
//! program can serve current clients with rustls and old ones with OpenSSL ("Engines" below).
//! The stream does not read or write the socket directly. It feeds received [`Buf`](crate::Buf)s to the session,
//! and puts the ciphertext the session produces into a `Buf` and sends it with
//! [`Context::send`](crate::Context::send). The stream puts in the socket's receive, send, and write shutdown
//! ([`shutdown_write`](crate::Context::shutdown_write)) requests, all carrying the token given at creation. The
//! stream puts in requests and handles buffers through the public API of [`Context`](crate::Context), except for
//! its receive: that one ends after one read, which fills one buffer or as many as a read of
//! [`recv_vectored`](crate::Context::recv_vectored) does, and only the stream arms it.
//!
//! # What the handler must uphold
//!
//! 1. **Start, and pass completions on.** After creating the stream, call [`start`](TlsStream::start) once. Pass
//!    completions that come with the stream token on by kind: `Recv` (its result and its `more`) to
//!    [`on_recv`](TlsStream::on_recv), `Sent` to [`on_sent`](TlsStream::on_sent), `Done` to
//!    [`on_done`](TlsStream::on_done). The handshake makes progress
//!    inside them. The handler sets the timeout with a timer. If `server` or
//!    `client` fails, take the `Sock` out of the [`StartError`] and
//!    [`close`](crate::Context::close) it (propagating it with `?` leaves the socket open).
//! 2. **Read and write right when established.** On [`Progress::established_now`], call
//!    [`read`](TlsStream::read) and any deferred [`write`](TlsStream::write) right there. Plaintext that came with
//!    the last handshake message may already be in the session.
//! 3. **Read until `WouldBlock`, then `resume`.** On [`Progress::readable`], read into a nonempty buffer.
//!    Stop on EOF or an error. On [`WouldBlock`](std::io::ErrorKind::WouldBlock), call
//!    [`resume`](TlsStream::resume). The next read waits until the session's plaintext is empty and the stream
//!    holds no ciphertext. Keep passing on the rest of the current read's `Recv` completions even if the handler
//!    stops reading plaintext for its own budget. In that case call [`request_turn`](crate::Context::request_turn),
//!    finish reading in [`after_completions`](crate::Handler::after_completions), then call `resume`.
//! 4. **`resume` after buffers come back.** Receives wait for buffers by themselves, but sends take theirs with
//!    [`alloc`](crate::Context::alloc). On [`Progress::needs_buffers`] (a send of handshake messages, alerts, or
//!    ciphertext was deferred) or when `write`, `flush`, or `close_write` returns `ENOBUFS`, call `resume`
//!    after buffers come back (for example, in `after_completions` when
//!    [`free_buffers`](crate::Context::free_buffers)` > 0`). Retrying right away with `request_turn` only spins.
//!
//! To shut down, the handler `close`s the socket with a token other than the stream token, keeps passing on the
//! completions that come with the stream token, and waits for both the close's `Done` and
//! [`in_flight`](TlsStream::in_flight) to reach 0 before returning all the buffers from
//! [`into_parts`](TlsStream::into_parts). A completion can cause another request even after the close.
//!
//! # Example
//!
//! Below is a server that counts and discards the bytes it receives over TLS. Reading certificates to build a
//! `rustls::ServerConfig` is up to the user (`examples/redis_relay.rs` has an example that reads PEM files).
//!
//! ```
//! # #[cfg(feature = "rustls")]
//! # mod example {
//! use corgio::tls::rustls::ServerConfig;
//! use corgio::tls::{Progress, TlsStream};
//! use corgio::{Builder, Completion, Context, Handler, Runtime, Sock};
//! use std::collections::HashMap;
//! use std::io::{self, ErrorKind};
//! use std::net::SocketAddr;
//! use std::sync::Arc;
//!
//! // The bit added to the token of a close request. It does not overlap stream tokens (connection numbers).
//! const CLOSE: u64 = 1 << 40;
//!
//! enum State { Open, Closing, Closed }
//!
//! struct Conn {
//!     tls: TlsStream,
//!     received: usize,
//!     // A send was deferred for lack of buffers (rule 4).
//!     starved: bool,
//!     state: State,
//! }
//!
//! impl Conn {
//!     // Reads according to the progress. Returns `true` if the peer has finished.
//!     fn apply(&mut self, cx: &mut Context<'_, ()>, progress: Progress) -> io::Result<bool> {
//!         self.starved |= progress.needs_buffers;
//!         if !(progress.established_now || progress.readable) {
//!             return Ok(false);
//!         }
//!         // Rules 2 and 3: read until `WouldBlock`, then `resume`.
//!         let mut buf = [0; 4096];
//!         loop {
//!             match self.tls.read(&mut buf) {
//!                 // The peer finished sending with close_notify.
//!                 Ok(0) => return Ok(true),
//!                 Ok(n) => self.received += n,
//!                 Err(e) if e.kind() == ErrorKind::WouldBlock => {
//!                     let progress = self.tls.resume(cx)?;
//!                     self.starved |= progress.needs_buffers;
//!                     if !progress.readable {
//!                         return Ok(false);
//!                     }
//!                 }
//!                 Err(e) => return Err(e),
//!             }
//!         }
//!     }
//! }
//!
//! /// A handler that counts and discards the bytes it receives over TLS.
//! struct Discard {
//!     config: Arc<ServerConfig>,
//!     next: u64,
//!     conns: HashMap<u64, Conn>,
//! }
//!
//! impl Discard {
//!     // Passes the progress to the connection. Closes the socket if the peer has finished or an error occurs.
//!     fn step(&mut self, cx: &mut Context<'_, ()>, id: u64, progress: io::Result<Progress>) {
//!         let Some(conn) = self.conns.get_mut(&id) else { return };
//!         if !matches!(conn.state, State::Open) {
//!             return;
//!         }
//!         if !matches!(progress.and_then(|p| conn.apply(cx, p)), Ok(false)) {
//!             conn.state = State::Closing;
//!             cx.close(conn.tls.sock(), id | CLOSE);
//!         }
//!     }
//! }
//!
//! impl Handler for Discard {
//!     type Message = ();
//!
//!     fn accepted(&mut self, cx: &mut Context<'_, ()>, _listener: usize, sock: Sock) {
//!         self.next += 1;
//!         let id = self.next;
//!         // No bytes were received beforehand, so the prefix is empty. The connection number serves as the
//!         // stream token.
//!         match TlsStream::server(sock, Arc::clone(&self.config), &[], id) {
//!             Ok(mut tls) => {
//!                 // Rule 1: start once after creating.
//!                 let progress = tls.start(cx);
//!                 let conn = Conn { tls, received: 0, starved: false, state: State::Open };
//!                 self.conns.insert(id, conn);
//!                 self.step(cx, id, progress);
//!             }
//!             // If it cannot start, close the socket that came back.
//!             Err(error) => cx.close(error.into_sock(), CLOSE),
//!         }
//!     }
//!
//!     fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
//!         let id = token & !CLOSE;
//!         let Some(conn) = self.conns.get_mut(&id) else { return };
//!         if token & CLOSE != 0 {
//!             conn.state = State::Closed;
//!         } else {
//!             // Keep passing on completions while closing, including any that come after the close's Done.
//!             let progress = match completion {
//!                 Completion::Recv(result, more) => conn.tls.on_recv(cx, result, more),
//!                 Completion::Sent(result, None) => Ok(conn.tls.on_sent(cx, result)),
//!                 Completion::Done(result) => conn.tls.on_done(cx, result).map(|()| Progress::default()),
//!                 _ => return,
//!             };
//!             if matches!(conn.state, State::Open) {
//!                 return self.step(cx, id, progress);
//!             }
//!         }
//!         if matches!(conn.state, State::Closed) && conn.tls.in_flight() == 0 {
//!             let conn = self.conns.remove(&id).unwrap();
//!             for buf in conn.tls.into_parts().2 {
//!                 cx.release(buf);
//!             }
//!         }
//!     }
//!
//!     fn after_completions(&mut self, cx: &mut Context<'_, ()>) {
//!         // Rule 4: once buffers are back, finish the deferred sends with `resume`.
//!         let starved: Vec<u64> = self
//!             .conns
//!             .iter()
//!             .filter(|(_, conn)| conn.starved && matches!(conn.state, State::Open))
//!             .map(|(id, _)| *id)
//!             .collect();
//!         for id in starved {
//!             if cx.free_buffers() == 0 {
//!                 break;
//!             }
//!             let conn = self.conns.get_mut(&id).expect("listed above");
//!             conn.starved = false;
//!             let progress = conn.tls.resume(cx);
//!             self.step(cx, id, progress);
//!         }
//!     }
//! }
//!
//! fn serve(config: Arc<ServerConfig>, addr: SocketAddr) -> io::Result<Runtime<()>> {
//!     Builder::new().listen(addr).start(move |_cx| Discard {
//!         config: Arc::clone(&config),
//!         next: 0,
//!         conns: HashMap::new(),
//!     })
//! }
//! # }
//! # fn main() {}
//! ```
//!
//! # Engines
//!
//! The features are off by default and can be enabled together. This module exists when at least one engine is
//! enabled.
//!
//! - `rustls`: the rustls engine without a crypto backend. Usually enabled through `aws-lc-rs` or `ring`.
//! - `aws-lc-rs`, `ring`: the rustls engine and its crypto backend (below).
//! - `openssl`: the OpenSSL engine, linked to the OpenSSL installed on the system.
//! - `openssl-vendored`: the OpenSSL engine with OpenSSL built from source, including algorithms old peers may
//!   need (SEED, Camellia, IDEA, weak ciphers, SSLv3, the legacy provider). Building them in does not enable
//!   them.
//! - `logging`: `rustls` logs through the `log` crate. This feature alone does not enable this module.
//!
//! [`connection`](TlsStream::connection) and [`into_parts`](TlsStream::into_parts) return the session as
//! [`SessionRef`] and [`Session`], with one variant per enabled engine.
//!
//! # rustls and crypto backends
//!
//! The `rustls` that `corgio` uses is re-exported as `rustls`. Configs (`rustls::ServerConfig`,
//! `rustls::ClientConfig`), names (`rustls::pki_types::ServerName`), and sessions (`rustls::Connection`)
//! must come from this version. These types are part of the public API, so a breaking version change of
//! `rustls` is a breaking change for `corgio` too.
//!
//! The backend feature names follow those of `rustls`.
//!
//! - `aws-lc-rs`: uses aws-lc-rs as the crypto backend. Building needs a C compiler. On Windows (x86-64)
//!   aws-lc-rs also uses the NASM assembler, but it builds without it. This `rustls` feature turns on
//!   aws-lc-rs's `prebuilt-nasm`, so without NASM the prebuilt object files shipped in the crate are used.
//!   Like the `rustls` default, it also turns on `prefer-post-quantum`, so TLS 1.3 key exchange picks the
//!   post-quantum hybrid group `X25519MLKEM768` first.
//! - `ring`: uses ring as the crypto backend. Building needs a C compiler.
//!   ring has no ML-KEM, so it does no post-quantum key exchange.
//!
//! `ServerConfig::builder()` and `ClientConfig::builder()` use the process's default crypto backend. If only
//! one crypto backend feature is enabled, that is the default crypto backend. If both or neither are enabled,
//! the program must set one with `rustls::crypto::CryptoProvider::install_default`; otherwise `builder()`
//! panics.
//!
//! # OpenSSL
//!
//! The `openssl` crate `corgio` uses is re-exported as `openssl`; `Ssl` and `SslContext` must come from it.
//! The application builds its own `SslContext` and gives each stream an `Ssl` made from it. `corgio` sets no
//! protocol versions, cipher suites, or security level.
//!
//! For old peers (TLS 1.0 and 1.1, RSA key exchange, CBC suites), build the context with
//! `SslContext::builder(SslMethod::tls())` (or `tls_server()` / `tls_client()`), call
//! `set_min_proto_version(Some(SslVersion::TLS1))` and `set_security_level(0)` (or put `@SECLEVEL=0` in the
//! cipher list; OpenSSL 3.1 and later refuse TLS 1.0 and 1.1 above level 0, and 3.0 does in most cases), and
//! give a cipher list that includes them: `"ALL:!aNULL:!eNULL:@SECLEVEL=0"` has every suite the library has
//! except anonymous and unencrypted ones.
//! A list that starts from `DEFAULT` cannot add 3DES or SEED back, because `DEFAULT` removes them with `!`. Use
//! such contexts only on the listeners and backends meant for old peers: a server context with minimum TLS 1.0
//! and level 0 accepts any client at TLS 1.0.
//!
//! The `openssl` crate's presets do not fit old peers. `SslConnector::builder` drops 3DES, DES, RC4, IDEA, and
//! SEED from its cipher list; `SslAcceptor::mozilla_intermediate_v5` and `mozilla_modern_v5` turn off TLS 1.0
//! and 1.1 and keep only forward-secret suites; none of them lowers the security level, so TLS 1.0 and 1.1 still
//! fail on OpenSSL 3.1 and later (above level 0).
//!
//! `SslContext::builder` verifies nothing by default: a client context made with it accepts any server
//! certificate. A client context needs `set_verify(SslVerifyMode::PEER)` and trust roots
//! (`set_default_verify_paths()`, `set_ca_file`, or `cert_store_mut().add_cert`); the name set on the `Ssl` with
//! `param_mut().set_host` is checked only then.
//!
//! With `openssl`, the algorithms available are those the system's OpenSSL was built with, and its
//! `openssl.cnf` (distribution crypto policies included) is read when a context is made; values the application
//! sets afterwards win. RHEL's OpenSSL also blocks SHA-1 signatures in the library, beyond what the context can
//! change. `openssl-vendored` does not read the distribution's `openssl.cnf` (it looks in `/usr/local/ssl`, and
//! at `OPENSSL_CONF` if that is set). SEED, IDEA, and RC4 live in OpenSSL's legacy provider: load it with
//! `Provider::try_load(None, "legacy", true)` before `SslContext::builder` creates the context (the context
//! looks up its ciphers in the providers loaded at that moment), and keep the provider alive.

#![forbid(unsafe_code)]

mod engine;
mod error;
#[cfg(feature = "openssl")]
mod openssl_engine;
mod stream;

pub use engine::{Session, SessionRef};
pub use error::{DetachError, StartError};
#[cfg(feature = "openssl")]
pub use openssl_engine::OpensslSession;
pub use stream::{DetachedTls, Progress, TlsStream};

/// The buffer limit a new TLS session starts with (64 KiB). Change it with [`TlsStream::set_buffer_limit`]. A
/// stream made with [`TlsStream::from_parts`] keeps the limit its session had.
pub const DEFAULT_BUFFER_LIMIT: usize = 64 * 1024;

/// The `rustls` that `corgio` uses. Config and session types must come from this version.
#[cfg(feature = "rustls")]
pub use rustls;

/// The `openssl` that `corgio` uses. `Ssl` and `SslContext` must come from this version.
#[cfg(feature = "openssl")]
pub use openssl;
