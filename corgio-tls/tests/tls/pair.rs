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
        // Linux와 macOS에서는 줄인 보내는 버퍼(4 KiB)가 4 MiB를 한 번에 받지 못하므로 소켓이 암호문을
        // 받지 않는 때가 생긴다. 그 뒤 쓰기 이벤트가 오기 전에 불린 쓰는 호출(`write`가 세션을 다 채웠을
        // 때, `flush`, `close_write`)은 소켓을 건드리지 않고 `WouldBlock`을 돌려준다. 그 가운데 어느
        // 호출이 먼저 불릴지는 이벤트의 때에 달렸으므로 셈은 셋을 모두 센다.
        //
        // 쓰기가 막혔는지는 Windows에서 보지 않는다. 이 테스트는 소켓의 보내는 버퍼를 줄여 쓰기가 막히게
        // 하는데, Windows의 논블로킹 쓰기는 줄인 버퍼보다 훨씬 많이 받아 준다(읽지 않는 상대에게도 버퍼의
        // 열 배를 한 번에 받는다). 그래서 서로 쉬지 않고 읽는 두 런타임 사이에서는 쓰기가 한 번도 막히지
        // 않고 끝날 때가 있다. Windows에서 쓰기가 막히는 경우는 읽지 않는 상대와 주고받는 `server`와
        // `client`의 같은 이름 테스트, 그리고 `direct`가 본다.
        #[cfg(not(windows))]
        assert!(server.stats.blocked_writes.load(Relaxed) > 0);
        server.stop();
    }
    assert!(client.yields.load(Relaxed) > 0);
    #[cfg(not(windows))]
    assert!(client.blocked_writes.load(Relaxed) > 0);
    client.stop();
}
