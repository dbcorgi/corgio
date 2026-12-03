//! 완료 방식(`corgio::completion`) 통합 테스트. 파일 하나가 한 가지를 본다: 끝에서 끝까지 돌려보내기
//! (`echo`), 버퍼와 보내기의 규칙(`buffers`), 닫기와 죽은 번호(`close`), 받기(`recv`), 연결 맺기(`connect`),
//! 타이머·메시지·멈춤·차례·떼어 내기(`runtime`), 그룹과 몫(`groups`).

mod common;

mod buffers;
mod close;
mod connect;
mod echo;
mod groups;
mod recv;
mod runtime;
