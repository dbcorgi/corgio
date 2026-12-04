//! io_uring 길(`uring` 기능, Linux 6.1 이상 가운데 multishot 받기의 깨움 버그가 고쳐진 판): 요청을 링에 넣고,
//! 완료 큐에서 결과를 거둬 핸들러에 넘긴다.
//!
//! - `kernel`: 커널 판 보기. multishot 받기의 깨움을 잃는 커널을 가려낸다.
//! - `probe`: 길 고르기. 시험 링으로 io_uring을 쓸 수 있는지 보고(`check`), 고른 길과 남길 한 줄을 정한다
//!   (`resolve`).
//! - `ring`: 스레드 하나의 링. 요청 넣기, `io_uring_enter` 한 번으로 제출하고 기다리기, 완료 거두기, 버릴 때 걸린
//!   요청을 모두 취소하고 기다리기.
//! - `pool`: 공용 버퍼 풀(`mem::BufMem`의 mmap 하나, 빈 줄, 버퍼마다의 자리). 받기와 `alloc`이 함께 쓴다.
//! - `rings`: 그룹마다의 받기 묶음(bgid, 항목 배열 한 페이지). 바퀴 끝에 공용 풀에서 쓸 만큼만 채운다.
//! - `socks`: 소켓 표와 요청 표(`user_data`가 요청 표의 번호다), 런타임이 그 자리에서 끝내는 완료와 `NOP`,
//!   받기(multishot, 한 번 받기)와 바퀴 끝의 채우기(단일·몫), 닫기 기록.
//! - `listen`: 스레드마다 여는 SO_REUSEPORT 리슨 소켓과 multishot accept.
//! - `run`: 스레드 하나의 준비(eventfd, 메시지 큐, 링과 묶음)와 루프.
//!
//! **커널 요구.** 링은 `SINGLE_ISSUER|DEFER_TASKRUN`(6.1)으로 만들고, 기다리기에 시간 제한을 주는 EXT_ARG(5.11),
//! 받기 버퍼 묶음(5.19), multishot accept(5.19)와 multishot recv(6.0), 소켓의 요청을 모두 취소하는
//! `AsyncCancel2`(5.19)를 쓴다. 6.1 요구는 링을 만들 때 `DEFER_TASKRUN`이 지킨다. multishot recv는 같은 연산
//! 번호의 플래그라 Probe로 가릴 수 없다. multishot recv가 깨움을 잃는 커널 버그는 판 번호로 가린다(`kernel`).
//!
//! **poll 길과 다른 것.** 연결은 스레드마다 SO_REUSEPORT로 커널이 나눈다(`Balance`를 쓰지 않는다). 연속 받기는
//! multishot, 한 번 받기는 `Recv` 하나이고, 둘 다 그룹 묶음에서 버퍼를 받으므로 받는 양은 그 묶음에 채우는 버퍼
//! 수로 정한다. 몫을 나눌 때는 채운 버퍼 하나마다 버퍼 크기를 매긴다. 수락 재시도는 두 길 모두 0.5초다.
//!
//! **unsafe.** 이 모듈은 `unsafe`를 연다: 받기 묶음의 항목 배열 mmap과 항목 고리 쓰기, 메모리를 가리키는 요청의
//! 제출, 커널이 준 fd 받기, eventfd 읽고 쓰기. 버퍼 메모리의 mmap은 두 길이 함께 쓰는 `mem`에 있다.

pub(crate) mod kernel;
pub(crate) mod listen;
pub(crate) mod pool;
pub(crate) mod probe;
pub(crate) mod ring;
pub(crate) mod rings;
pub(crate) mod run;
pub(crate) mod socks;

use std::io;
use std::os::fd::{AsRawFd, OwnedFd};

/// 링을 쓸 수 없는 이유에 어느 단계의 것인지 붙인다. 오류의 종류는 원인의 것 그대로다.
pub(crate) fn unavailable(stage: &str, error: io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        format!("io_uring unavailable: {stage}: {error}"),
    )
}

/// 그 스레드의 eventfd에 1을 써서 깨운다. 그 스레드는 eventfd에 `Read`를 걸어 두었다가 완료를 받으면 메시지
/// 큐를 본다. `EAGAIN`(셈이 넘칠 만큼 쌓였다)이면 이미 깰 것이므로 성공으로 본다.
pub(crate) fn wake(fd: &OwnedFd) -> io::Result<()> {
    let one: u64 = 1;
    // SAFETY: 8바이트짜리 지역 값을 가리키고 길이도 8이다. write는 그 범위만 읽는다. fd는 살아 있는 OwnedFd다.
    let written = unsafe {
        libc::write(
            fd.as_raw_fd(),
            (&one as *const u64).cast(),
            std::mem::size_of::<u64>(),
        )
    };
    if written >= 0 {
        return Ok(());
    }
    match io::Error::last_os_error() {
        error if error.raw_os_error() == Some(libc::EAGAIN) => Ok(()),
        error => Err(error),
    }
}
