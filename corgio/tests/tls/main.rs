//! TLS 스트림(`corgio::tls`) 통합 테스트. 런타임 쪽 스트림은 핸들러 [`common::Host`]가 돌리고, 상대는 런타임
//! 밖의 블로킹 소켓과 `rustls::StreamOwned`다. 파일 하나가 한 가지를 본다: 주고받기(`exchange`), 받기 흐름과
//! 버퍼(`flow`), 끝과 오류(`ending`), 시작(`start`).
//!
//! 옛 준비 방식 TLS 테스트에서 옮긴 것은 핸들러 [`peer::Peer`]가 돌린다: 핸드셰이크(`handshake`), 핸드셰이크와
//! 맺어진 뒤 사이(`midstream`), 양쪽 모두 런타임(`pair`).

mod common;
mod peer;

mod ending;
mod exchange;
mod flow;
mod handshake;
mod midstream;
mod pair;
mod start;
