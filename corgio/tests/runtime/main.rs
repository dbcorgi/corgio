//! 런타임 통합 테스트. 파일 하나가 한 가지를 본다: 끝에서 끝까지 돌려보내기(`echo`), 버퍼와 보내기의
//! 규칙(`buffers`), 닫기와 죽은 번호(`close`), 받기(`recv`), 연결 맺기(`connect`), 타이머·메시지·멈춤·차례·떼어
//! 내기(`runtime`), 그룹과 몫(`groups`), 설정(`builder`), 연결 분배(`distribution`, `balance`), CPU
//! 고정(`placement`), 메시지(`message`), 멈추기(`stop`), 타이머(`timer`).
//!
//! 프로세스 전체를 건드리는 테스트(파일 디스크립터 한도를 낮추는 `tests/accept_retry.rs`, 신호 처리기를 다는
//! `tests/signal.rs`)는 다른 테스트에 번지지 않도록 저마다 따로인 바이너리다.

mod common;

mod balance;
mod buffers;
mod builder;
mod close;
mod connect;
mod distribution;
mod echo;
mod groups;
mod message;
mod placement;
mod recv;
mod runtime;
mod stop;
mod timer;
