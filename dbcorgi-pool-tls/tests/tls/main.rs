//! `dbcorgi-pool-tls`의 통합 시험. 시험 파일 하나가 한 가지 짝을 본다: 런타임의 서버와 블로킹
//! 클라이언트(`server`), 런타임의 클라이언트와 블로킹 서버(`client`), 런타임끼리(`pair`), 평문에서
//! TLS로 넘어가기와 TLS에서 빠져나오기(`midstream`), 소식이 다시 오지 않는 경우들(`interest`). `direct`는
//! 런타임 없이 스트림을 직접 불러, 소켓이 막히거나 닫혔을 때 스트림이 돌려주는 값을 본다.
//!
//! 인증서는 시험할 때마다 새로 만든다. 블로킹 상대의 소켓에는 제한 시간이 걸려 있고 런타임의 결과는
//! 제한 시간을 두고 기다리므로, 런타임이 답하지 않으면 시험은 멈춰 서지 않고 실패한다.

mod common;
mod dial;
mod echo;

mod client;
mod direct;
mod interest;
mod midstream;
mod pair;
mod server;
