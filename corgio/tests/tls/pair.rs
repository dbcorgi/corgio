//! A TLS client on the runtime and a TLS server on the runtime. Both sides are this crate's stream. Moved from
//! the old readiness-based TLS tests (`pair`).

use crate::common::{payload, versions, NAME};
use crate::peer::{Certs, Mode, PeerRuntime};

#[test]
fn multi_megabyte_payload_is_intact_in_both_directions() {
    const LEN: usize = 4 * 1024 * 1024;
    let pki = Certs::new(0);
    let sent = payload(LEN);
    let client = PeerRuntime::start(None);
    for versions in versions() {
        let server = PeerRuntime::start(Some((pki.server_config(versions, &[]), Mode::Echo)));
        let config = pki.client_config(versions, &[]);
        let addr = server.addr();
        let data = sent.clone();
        // Once it has written everything, the client ends with close_notify. The server sends back everything it
        // received, then ends with close_notify.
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
            let link = peer.link(id);
            let clean = link.end.as_ref().unwrap().is_ok();
            let version = link.tls().connection().protocol_version();
            (std::mem::take(&mut link.got), clean, version)
        });

        // The client received everything up to the server's close_notify.
        assert!(clean, "the client's read did not end with close_notify");
        assert_eq!(received.len(), sent.len());
        assert!(
            received == sent,
            "echoed payload differs from what was sent"
        );
        assert_eq!(version, Some(versions[0].version));
        // The server received the client's close_notify, and sent its own close_notify followed by a FIN.
        let served = server.first_link();
        server.wait("the server's FIN", move |peer| {
            peer.link(served).done.is_some()
        });
        let (server_clean, fin) = server.call(move |peer, _cx| {
            let link = peer.link(served);
            (
                link.end.as_ref().unwrap().is_ok(),
                link.done.as_ref().unwrap().is_ok(),
            )
        });
        assert!(
            server_clean,
            "the server's read did not end with close_notify"
        );
        assert!(fin, "the server's write side did not close cleanly");
        server.stop();
    }
    client.stop();
}
