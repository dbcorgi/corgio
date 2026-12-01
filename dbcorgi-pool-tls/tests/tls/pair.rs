//! 런타임의 TLS 클라이언트와 런타임의 TLS 서버. 양쪽 모두 이 크레이트의 스트림이다.

use crate::common::{self, Pki, NAME, TIMEOUT};
use crate::dial::{self, Client};
use crate::echo::{End, Options, Server};
use std::sync::atomic::Ordering::Relaxed;

#[test]
fn multi_megabyte_payload_is_intact_in_both_directions() {
    const LEN: usize = 4 * 1024 * 1024;
    let pki = Pki::new(0);
    let sent = common::payload(LEN);
    let client = Client::start();
    for versions in common::versions() {
        let server = Server::start(Options::new(pki.server_config(versions, &[])));
        let config = pki.client_config(versions, &[]);
        let dialed = client.dial(server.addr, config, NAME, sent.clone(), TIMEOUT);
        let outcome = dial::outcome(&dialed);

        // 클라이언트는 서버의 close_notify까지 받았고, 서버는 FIN까지 보냈다.
        outcome.end.unwrap();
        assert!(matches!(server.end(), End::Clean(_)));
        assert_eq!(outcome.received.len(), sent.len());
        assert!(
            outcome.received == sent,
            "echoed payload differs from what was sent"
        );
        assert_eq!(
            outcome.negotiated.unwrap().version,
            Some(versions[0].version)
        );
        assert!(server.stats.yields.load(Relaxed) > 0);
        assert!(server.stats.blocked_writes.load(Relaxed) > 0);
        server.stop();
    }
    assert!(client.yields.load(Relaxed) > 0);
    assert!(client.blocked_writes.load(Relaxed) > 0);
    client.stop();
}
