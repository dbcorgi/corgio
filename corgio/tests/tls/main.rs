//! Integration tests for the TLS stream (`corgio::tls`). The handler [`common::Host`] runs the stream on the
//! runtime side, and the peer is a blocking socket outside the runtime with `rustls::StreamOwned`. Each file
//! covers one thing: exchange (`exchange`), receive flow and buffers (`flow`), ending and errors (`ending`),
//! and start (`start`).
//!
//! The tests moved from the old readiness-based TLS tests are run by the handler [`peer::Peer`]: the handshake
//! (`handshake`), between the handshake and after establishment (`midstream`), and the runtime on both sides
//! (`pair`).

mod common;
mod peer;

mod ending;
mod exchange;
mod flow;
mod handshake;
mod midstream;
mod pair;
mod start;
