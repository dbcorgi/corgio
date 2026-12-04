//! 길 고르기: 시험 링으로 io_uring을 쓸 수 있는지 보고, 고른 길과 표준 오류에 남길 한 줄을 정한다.
//!
//! 링을 만드는 법(`new_ring`)은 시험 링과 스레드의 링이 같다. 그래서 시험 링이 되는 커널에서는 스레드의 링도
//! 된다. 그래도 스레드 안에서 링이나 묶음을 만들지 못하면 시작 전체가 실패한다(같은 설정이 스레드마다 다른
//! 길로 도는 일을 막는다).

use super::unavailable;
use crate::builder::Io;
use io_uring::{opcode, IoUring, Probe};
use std::io;
use std::ptr;

// 제출 큐 길이. 한 바퀴에 넣는 요청이 이보다 많으면 넣는 도중에 한 번 더 제출한다.
const SQ_ENTRIES: u32 = 256;
// 완료 큐 길이. multishot 요청은 요청 하나에 완료가 여럿이라 제출 큐보다 넉넉히 둔다. 넘치면 커널이 따로 쥐고
// 있다가(IORING_FEAT_NODROP) 다음 enter에서 넣어 준다.
const CQ_ENTRIES: u32 = 4096;

// 링 만들기 단계의 이름. 실패 문구에 들어간다.
const SETUP: &str = "io_uring_setup(SINGLE_ISSUER|DEFER_TASKRUN, Linux 6.1+)";

/// 링 하나를 만든다(SQ 256, CQ 4096, `SINGLE_ISSUER|DEFER_TASKRUN`). 링은 만든 스레드에서만 제출할 수 있다.
///
/// seccomp 등이 막으면 `EPERM`, 커널에 없으면 `ENOSYS`, `DEFER_TASKRUN`을 모르는 커널(6.1 미만)이면 `EINVAL`이고,
/// 문구는 `io_uring unavailable: io_uring_setup(...): <이유>`다.
pub(crate) fn new_ring() -> io::Result<IoUring> {
    IoUring::builder()
        .setup_cqsize(CQ_ENTRIES)
        .setup_single_issuer()
        .setup_defer_taskrun()
        .build(SQ_ENTRIES)
        .map_err(|e| unavailable(SETUP, e))
}

/// io_uring 길을 쓸 수 있는지 본다. 단계마다 실패하면 `io_uring unavailable: <단계>: <이유>`다.
///
/// 0. `kernel`: multishot 받기의 깨움을 잃는 커널이 아니어야 한다([`kernel::check`](super::kernel::check)).
///    시험 링을 만들기 전에 본다.
/// 1. 링 만들기([`new_ring`]).
/// 2. `probe`: 쓰는 연산 번호가 모두 있어야 한다. 빠진 것은 `<이름> not supported`다.
/// 3. `ext_arg`: 기다리기에 시간 제한을 주는 `IORING_FEAT_EXT_ARG`.
/// 4. `register_buf_ring`: 항목 하나짜리 버퍼 묶음(한 페이지)을 등록했다가 푼다.
///
/// 시험 링은 잠깐 쓰고 버리는 스레드에서 만든다. 링을 만든 스레드에는 커널이 링을 치울 때 task work를
/// `TWA_SIGNAL`로 보내는데(`io_ring_exit_work`), 그러면 그 스레드의 다음 블로킹 시스템 콜이 끊긴다. 제한
/// 시간을 건 소켓 읽기는 다시 시작되지 않고 `EINTR`로 끝난다. `Builder::start`를 부른 스레드가 그것을 겪지
/// 않게 한다(Linux 6.12에서 테스트의 `read`가 `EINTR`로 끝나는 것을 보고 옮겼다).
pub(crate) fn check() -> io::Result<()> {
    super::kernel::check()?;
    let probe = std::thread::Builder::new()
        .name("corgio-probe".to_string())
        .spawn(check_here)?;
    probe
        .join()
        .unwrap_or_else(|_| Err(io::Error::other("the io_uring check panicked")))
}

// 이 스레드에서 시험 링을 만들어 본다([`check`]).
fn check_here() -> io::Result<()> {
    let ring = new_ring()?;
    let mut probe = Probe::new();
    ring.submitter()
        .register_probe(&mut probe)
        .map_err(|e| unavailable("probe", e))?;
    for (code, name) in [
        (opcode::AcceptMulti::CODE, "ACCEPT"),
        (opcode::Connect::CODE, "CONNECT"),
        (opcode::RecvMulti::CODE, "RECV"),
        (opcode::Send::CODE, "SEND"),
        (opcode::Shutdown::CODE, "SHUTDOWN"),
        (opcode::Close::CODE, "CLOSE"),
        (opcode::AsyncCancel::CODE, "ASYNC_CANCEL"),
        (opcode::Read::CODE, "READ"),
        (opcode::Nop::CODE, "NOP"),
    ] {
        if !probe.is_supported(code) {
            return Err(unavailable(
                "probe",
                io::Error::new(io::ErrorKind::Unsupported, format!("{name} not supported")),
            ));
        }
    }
    if !ring.params().is_feature_ext_arg() {
        return Err(unavailable(
            "ext_arg",
            io::Error::new(
                io::ErrorKind::Unsupported,
                "IORING_FEAT_EXT_ARG not supported",
            ),
        ));
    }
    register_one(&ring, 0).map_err(|e| unavailable("register_buf_ring", e))
}

/// 이 링에서 받기 묶음을 `IOU_PBUF_RING_INC`(Linux 6.12)로 등록할 수 있는지 본다. 시험 묶음을 그 플래그로
/// 등록했다가 바로 푼다(Netty `Native.isRegisterBufferRingSupported`와 같은 방식). 커널이 그 플래그를 모르면
/// `EINVAL`(커널 v6.12 `io_uring/kbuf.c` 694행)이고 `false`다. 그 밖의 실패는 그 오류다. 스레드마다 처음 한 번
/// 부른다(그 스레드의 묶음이 하나도 없을 때. 시험 묶음은 bgid 0을 잠깐 쓴다).
pub(crate) fn incremental(ring: &IoUring) -> io::Result<bool> {
    match register_one(ring, io_uring::types::IOU_PBUF_RING_INC as u16) {
        Ok(()) => Ok(true),
        Err(error) if error.raw_os_error() == Some(libc::EINVAL) => Ok(false),
        Err(error) => Err(error),
    }
}

// 항목 하나짜리 버퍼 묶음을 `flags`로 등록했다가 풀고, 그 메모리를 돌려준다.
fn register_one(ring: &IoUring, flags: u16) -> io::Result<()> {
    const LEN: usize = 4096;
    // SAFETY: 주소를 주지 않은 익명 매핑이라 기존 메모리를 건드리지 않는다. 실패는 MAP_FAILED로 본다.
    let addr = unsafe {
        libc::mmap(
            ptr::null_mut(),
            LEN,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };
    if addr == libc::MAP_FAILED {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: 방금 만든 페이지 경계의 매핑이고 항목 하나(16바이트)보다 크다. 꼬리는 0이라 커널이 꺼낼 버퍼가
    // 없으므로 이 메모리를 버퍼로 쓰지 않는다. 아래에서 등록을 푼 뒤에만 매핑을 푼다.
    let registered = unsafe {
        ring.submitter()
            .register_buf_ring_with_flags(addr as u64, 1, 0, flags)
    };
    if registered.is_ok() {
        // 등록은 됐는데 풀지 못하면, 커널이 이 메모리를 아직 가리킬 수 있으므로 한 페이지를 일부러 남긴다.
        ring.submitter().unregister_buf_ring(0)?;
    }
    // SAFETY: 위에서 만든 매핑이고, 등록하지 못했거나 등록을 풀었으므로 커널이 이 메모리를 가리키지 않는다.
    unsafe { libc::munmap(addr, LEN) };
    registered
}

/// 고를 길과 표준 오류에 남길 한 줄을 정한다. `check`는 시험 링이다([`check`]). 순수 함수라 테스트가 가짜
/// `check`로 부른다.
///
/// - [`Io::Poll`]: poll 길. 시험 링을 만들지 않고 아무것도 남기지 않는다.
/// - [`Io::Uring`]: `check`가 되면 io_uring 길과 `corgio: io: io_uring`, 안 되면 그 오류.
/// - [`Io::Auto`]: `check`가 되면 io_uring 길과 `corgio: io: io_uring`, 안 되면 poll 길과
///   `corgio: io: poll (<오류>)`.
pub(crate) fn resolve(
    io: Io,
    check: impl FnOnce() -> io::Result<()>,
) -> io::Result<(Io, Option<String>)> {
    const URING: &str = "corgio: io: io_uring";
    match io {
        Io::Poll => Ok((Io::Poll, None)),
        Io::Uring => {
            check()?;
            Ok((Io::Uring, Some(URING.to_string())))
        }
        Io::Auto => match check() {
            Ok(()) => Ok((Io::Uring, Some(URING.to_string()))),
            Err(error) => Ok((Io::Poll, Some(format!("corgio: io: poll ({error})")))),
        },
    }
}
