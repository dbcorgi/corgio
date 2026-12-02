//! `corgio::rt`의 통합 테스트. 테스트 파일 하나가 한 가지를 본다: 태스크의 그룹과 몫(`group`), 채널
//! (`sync`), 태스크(`task`), TCP(`tcp`), 시간(`time`), TLS(`tls`). `tls`는 `tls` 기능을 켜야 돈다.

mod common;

mod group;
mod sync;
mod task;
mod tcp;
mod time;
#[cfg(feature = "tls")]
mod tls;
