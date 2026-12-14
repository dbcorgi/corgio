//! Integration tests for the TLS stream (`corgio::tls`). The handler [`common::Host`] runs the stream on the
//! runtime side, and the peer is a blocking socket outside the runtime with `rustls::StreamOwned`. Each file
//! covers one thing: exchange (`exchange`), receive flow and buffers (`flow`), one read that fills several
//! buffers (`reads`), ending and errors (`ending`), start (`start`), and moving a stream to another thread
//! (`migrate`, and `detach` for an idle stream).
//!
//! The tests moved from the old readiness-based TLS tests are run by the handler [`peer::Peer`]: the handshake
//! (`handshake`), between the handshake and after establishment (`midstream`), and the runtime on both sides
//! (`pair`).
//!
//! The runtime side runs on each enabled engine. `legacy` checks the OpenSSL engine against old peers (TLS 1.0,
//! RSA key exchange) and that the rustls engine cannot talk to them.

mod common;
mod peer;

mod detach;
mod ending;
mod exchange;
mod flow;
mod handshake;
mod legacy;
mod midstream;
mod migrate;
mod pair;
mod reads;
mod start;
