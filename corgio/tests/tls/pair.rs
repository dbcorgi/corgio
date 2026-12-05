//! A TLS client on the runtime and a TLS server on the runtime. Both sides are this crate's stream. Moved from
//! the old readiness-based TLS tests (`pair`). Each side runs on each enabled engine, so with both engines on,
//! rustls meets OpenSSL in both roles.

use crate::common::{engines, payload, versions, NAME};
use crate::peer::{Certs, Mode, Peer, PeerRuntime};
use corgio::tls::rustls::ProtocolVersion;

#[test]
fn multi_megabyte_payload_is_intact_in_both_directions() {
    const LEN: usize = 4 * 1024 * 1024;
    let pki = Certs::new(0);
    let sent = payload(LEN);
    let client = PeerRuntime::start(None);
    for client_engine in engines() {
        for server_engine in engines() {
            for versions in versions() {
                let case = format!(
                    "{client_engine:?} to {server_engine:?}, {:?}",
                    versions[0].version
                );
                let accept = pki.accept(server_engine, versions, &[]);
                let server = PeerRuntime::start(Some((accept, Mode::Echo)));
                let config = pki.connect(client_engine, versions, &[]);
                let addr = server.addr();
                let data = sent.clone();
                // Once it has written everything, the client ends with close_notify. The server sends back
                // everything it received, then ends with close_notify.
                let id = client.call(move |peer, cx| {
                    let id = peer.dial(cx, addr, config, NAME, Mode::Collect);
                    let link = peer.link(id);
                    link.out = data;
                    link.close_when_drained = true;
                    id
                });
                client.wait("the server's close_notify", move |peer| {
                    peer.link(id).end.is_some()
                });
                let (received, clean, version) = client.call(move |peer, _cx| {
                    let version = negotiated(peer, id);
                    let link = peer.link(id);
                    let clean = link.end.as_ref().unwrap().is_ok();
                    (std::mem::take(&mut link.got), clean, version)
                });

                // The client received everything up to the server's close_notify.
                assert!(
                    clean,
                    "the client's read did not end with close_notify ({case})"
                );
                assert_eq!(received.len(), sent.len(), "{case}");
                assert!(
                    received == sent,
                    "echoed payload differs from what was sent ({case})"
                );
                assert_eq!(version, versions[0].version, "{case}");
                // The server received the client's close_notify, and sent its own close_notify followed by a
                // FIN, and both sides agree on the version.
                let served = server.first_link();
                server.wait("the server's FIN", move |peer| {
                    peer.link(served).done.is_some()
                });
                let (server_clean, fin, server_version) = server.call(move |peer, _cx| {
                    let version = negotiated(peer, served);
                    let link = peer.link(served);
                    (
                        link.end.as_ref().unwrap().is_ok(),
                        link.done.as_ref().unwrap().is_ok(),
                        version,
                    )
                });
                assert!(
                    server_clean,
                    "the server's read did not end with close_notify ({case})"
                );
                assert!(
                    fin,
                    "the server's write side did not close cleanly ({case})"
                );
                assert_eq!(server_version, versions[0].version, "{case}");
                server.stop();
            }
        }
    }
    client.stop();
}

// The protocol version the connection's session settled on, read through `TlsStream::connection`.
fn negotiated(peer: &mut Peer, id: u64) -> ProtocolVersion {
    let session = peer.link(id).tls().connection();
    if let Some(session) = session.rustls() {
        return session.protocol_version().unwrap();
    }
    #[cfg(feature = "openssl")]
    if let Some(ssl) = session.openssl() {
        return match ssl.version_str() {
            "TLSv1.3" => ProtocolVersion::TLSv1_3,
            "TLSv1.2" => ProtocolVersion::TLSv1_2,
            other => panic!("unexpected version {other}"),
        };
    }
    unreachable!("only the enabled engines make sessions")
}
