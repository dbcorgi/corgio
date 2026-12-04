//! poll 길: epoll·kqueue·IOCP(`mio`) 위에서 런타임이 소켓을 대신 읽고 쓰고, 그 결과를 완료로 넘긴다.
//!
//! - `pool`: 버퍼 묶음(버퍼 `Sizes::count`개의 메모리와 빈 버퍼 스택)
//! - `socks`: 소켓 표와 소켓마다 걸린 요청, 핸들러에 전할 완료 줄
//! - `run`: 스레드 하나의 루프(수락 분배, 타이머, 메시지, 멈춤)
//! - `wait`: 스레드 하나의 자리(Poll, waker, 메시지 큐)와 Poll에서 기다리기

pub(crate) mod pool;
pub(crate) mod run;
pub(crate) mod socks;
pub(crate) mod wait;
