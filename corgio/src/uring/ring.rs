//! 스레드 하나의 링: 요청 넣기, 제출과 기다리기를 `io_uring_enter` 한 번으로, 완료 거두기, 버릴 때 걸린 요청을
//! 모두 취소하고 기다리기.
//!
//! 「요청이 가리키는 메모리」 규칙: 링에 넣는 요청이 가리키는 메모리는 그 요청의 마지막 완료가 올 때까지 산다.
//! 받기와 보내기는 버퍼 묶음(`Pool`, 링이 `Rc`로 쥔다)을, eventfd 읽기는 링이 쥔 8바이트를, connect는 요청 표가
//! 쥔 주소(`Box`)를 가리킨다. 링은 소켓 표의 첫 필드라 요청 표보다 먼저 버려지고, 버려질 때 걸린 요청을 모두
//! 끝낸다. 나머지 요청은 메모리를 가리키지 않는다.

use super::pool::Pool;
use super::rings::Rings;
use crate::shares::Group;
use io_uring::types::{CancelBuilder, SubmitArgs, Timespec};
use io_uring::{cqueue, opcode, squeue, EnterFlags, IoUring};
use std::io;
use std::rc::Rc;
use std::time::Duration;

// Drop이 넣는 취소 요청의 `user_data`. 요청 표의 번호는 자리 번호 부분이 u32::MAX일 수 없어 겹치지 않는다
// (`slab::Slab::insert`).
const DROP_CANCEL: u64 = u64::MAX;

pub(crate) struct Ring {
    ring: IoUring,
    // 링에 등록한 버퍼 묶음. Drop에서 걸린 요청이 다 끝나고 등록을 푼 뒤에 이 참조를 버린다.
    pool: Rc<Pool>,
    // 완료가 다 오지 않은 요청 수. 완료가 `IORING_CQE_F_MORE` 없이 오면 그 요청은 끝났다.
    inflight: usize,
    // `io_uring_enter`를 부른 횟수.
    enters: u64,
    // eventfd 읽기가 쓰는 8바이트. Drop이 걸린 요청을 끝내지 못하면 일부러 남긴다.
    wake_buf: Option<Box<u64>>,
    /// 그룹마다의 받기 묶음. Drop에서 걸린 요청이 다 끝난 뒤에 모두 해제한다.
    pub(crate) rings: Rings,
}

impl Ring {
    /// `inc`이면 받기 묶음을 모두 `IOU_PBUF_RING_INC`로 등록한다([`Rings::new`]).
    pub(crate) fn new(ring: IoUring, pool: Rc<Pool>, inc: bool) -> Ring {
        Ring {
            ring,
            pool,
            inflight: 0,
            enters: 0,
            wake_buf: Some(Box::new(0)),
            rings: Rings::new(inc),
        }
    }

    pub(crate) fn enters(&self) -> u64 {
        self.enters
    }

    /// eventfd 읽기가 쓸 8바이트의 주소. 링이 버려질 때까지 산다.
    pub(crate) fn wake_buf(&mut self) -> *mut u8 {
        let buf = self.wake_buf.as_mut().expect("the ring is alive");
        (&mut **buf as *mut u64).cast()
    }

    /// 요청을 제출 큐에 넣는다. 큐가 차 있으면 먼저 제출한다(그 enter도 센다). 그 제출이 실패하면 패닉한다.
    ///
    /// 넣는 요청은 모두 모듈 문서의 「요청이 가리키는 메모리」 규칙을 지킨다.
    pub(crate) fn push(&mut self, entry: squeue::Entry) {
        loop {
            // SAFETY: 모듈 문서의 「요청이 가리키는 메모리」 규칙: 요청이 가리키는 메모리는 그 요청의 마지막
            // 완료가 올 때까지 산다. 호출하는 곳(`socks`)이 그 규칙대로 요청을 만든다.
            if unsafe { self.ring.submission().push(&entry) }.is_ok() {
                self.inflight += 1;
                return;
            }
            self.enters += 1;
            match self.ring.submit() {
                Ok(_) => {}
                Err(e) if e.raw_os_error() == Some(libc::EINTR) => {}
                Err(e) => panic!("io_uring_enter: {e}"),
            }
        }
    }

    /// 링크로 묶은 요청들을 한꺼번에 제출 큐에 넣는다. 자리가 모자라면 아무것도 넣지 않고 먼저 제출한 뒤 다시
    /// 넣는다. 그래서 묶은 요청이 서로 다른 제출로 갈라지지 않는다(갈라지면 제출 끝에 남은 링크 머리가 io-wq로
    /// 넘어가 뒤 요청보다 늦게 돌 수 있다). `IO_LINK`·`IO_HARDLINK`로 잇는 요청은 모두 이것으로 넣는다.
    pub(crate) fn push_linked(&mut self, entries: &[squeue::Entry]) {
        loop {
            // SAFETY: `push`와 같다. 모듈 문서의 「요청이 가리키는 메모리」 규칙대로 만든 요청이다.
            if unsafe { self.ring.submission().push_multiple(entries) }.is_ok() {
                self.inflight += entries.len();
                return;
            }
            self.enters += 1;
            match self.ring.submit() {
                Ok(_) => {}
                Err(e) if e.raw_os_error() == Some(libc::EINTR) => {}
                Err(e) => panic!("io_uring_enter: {e}"),
            }
        }
    }

    /// 제출 큐에 쌓여 아직 제출하지 않은 요청 수(시험 빌드).
    #[cfg(test)]
    pub(crate) fn sq_len(&mut self) -> usize {
        self.ring.submission().len()
    }

    /// 쌓인 요청을 제출하고 기다린다. 어느 경우든 `io_uring_enter`는 한 번이다.
    ///
    /// - `None`: 완료가 하나 올 때까지 기한 없이 기다린다(`submit_and_wait(1)`).
    /// - `Some(0)`(할 일이 남았다): 기다리지 않는다. `GETEVENTS`를 붙여야 `DEFER_TASKRUN`의 task work가 돌아
    ///   새 완료가 큐에 들어오므로, `submit()`(`GETEVENTS` 없음) 대신 `enter`를 직접 부른다.
    /// - `Some(d)`: 완료가 하나 오거나 `d`가 지날 때까지 기다린다(EXT_ARG). 시간이 다 되면 `ETIME`이다.
    ///
    /// `ETIME`, `EINTR`, `EBUSY`·`EAGAIN`(완료 큐가 넘쳐 커널이 더 받지 못함)은 실패가 아니다. 거둘 수 있는
    /// 완료를 거둔 뒤 다시 기다린다. 그 밖의 오류는 돌려준다.
    pub(crate) fn enter(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        self.enters += 1;
        let result = match timeout {
            None => self.ring.submit_and_wait(1),
            Some(wait) if wait.is_zero() => {
                let pending = self.ring.submission().len() as u32;
                let getevents = EnterFlags::GETEVENTS.bits();
                // SAFETY: 제출 큐에 든 요청은 모두 「요청이 가리키는 메모리」 규칙을 지킨다(`push`). 인자
                // 구조체는 넘기지 않는다.
                unsafe {
                    self.ring
                        .submitter()
                        .enter::<libc::sigset_t>(pending, 0, getevents, None)
                }
            }
            Some(wait) => {
                let timespec = Timespec::from(wait);
                let args = SubmitArgs::new().timespec(&timespec);
                self.ring.submitter().submit_with_args(1, &args)
            }
        };
        match result {
            Ok(_) => Ok(()),
            Err(e)
                if matches!(
                    e.raw_os_error(),
                    Some(libc::ETIME | libc::EINTR | libc::EBUSY | libc::EAGAIN)
                ) =>
            {
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// 완료 큐에서 완료 하나를 꺼낸다. 요청이 끝났는지(`more` 없음)는 여기서 센다: 핸들러가 묶음 중간에
    /// 패닉해도 거둔 완료가 모두 세어져 있어야 Drop이 이미 온 완료를 기다리며 멈추지 않는다.
    pub(crate) fn next(&mut self) -> Option<cqueue::Entry> {
        let entry = self.ring.completion().next()?;
        if !cqueue::more(entry.flags()) {
            self.inflight -= 1;
        }
        Some(entry)
    }
}

impl Drop for Ring {
    // 걸린 요청이 버퍼 묶음과 eventfd 읽기의 8바이트, connect의 주소를 가리킬 수 있으므로, 모두 취소하고 완료가
    // 다 온 뒤에 묶음의 등록을 푼다. 기다리거나 풀다 실패하면 그 메모리를 일부러 남긴다(풀면 커널이 그 메모리에
    // 쓸 수 있다). 스레드가 끝날 때(멈춤, 오류, 핸들러 패닉으로 풀릴 때) 여기에 온다.
    fn drop(&mut self) {
        if self.inflight > 0 {
            let cancel = opcode::AsyncCancel2::new(CancelBuilder::any())
                .build()
                .user_data(DROP_CANCEL);
            // SAFETY: 메모리를 가리키지 않는 요청이다.
            if unsafe { self.ring.submission().push(&cancel) }.is_err() {
                // 제출 큐가 찼으면 먼저 제출하고 한 번 더 넣어 본다.
                let pushed = self.ring.submit().is_ok()
                    // SAFETY: 위와 같다.
                    && unsafe { self.ring.submission().push(&cancel) }.is_ok();
                if !pushed {
                    return self.leak();
                }
            }
            self.inflight += 1;
            while self.inflight > 0 {
                match self.ring.submit_and_wait(1) {
                    Ok(_) => {}
                    Err(e) if e.raw_os_error() == Some(libc::EINTR) => {}
                    Err(_) => return self.leak(),
                }
                while self.next().is_some() {}
            }
        }
        if !self.rings.release_all(&self.ring) {
            self.leak();
        }
    }
}

impl Ring {
    /// 그룹 `group`의 받기 묶음을 만들어 등록하고 그 bgid를 돌려준다([`Rings::add`]).
    pub(crate) fn add_group(&mut self, group: Group) -> io::Result<u16> {
        self.rings.add(&self.ring, group)
    }

    /// 그룹이 없어졌다([`Rings::remove_group`]). 곧바로 해제했으면 `true`다.
    pub(crate) fn remove_group(&mut self, group: Group) -> bool {
        self.rings.remove_group(&self.ring, &self.pool, group)
    }

    /// 없어진 그룹의 묶음을 마지막 받기가 끝난 뒤 해제한다([`Rings::retire`]).
    pub(crate) fn retire(&mut self, bgid: u16) {
        self.rings.retire(&self.ring, &self.pool, bgid);
    }

    /// 묶음 `bgid`에 빈 버퍼 하나를 넣는다([`Rings::publish`]).
    pub(crate) fn publish(&mut self, bgid: u16) -> bool {
        self.rings.publish(&self.pool, bgid)
    }

    /// 걸린 받기가 없는 묶음의 버퍼를 빈 줄로 거둔다([`Rings::withdraw`]).
    pub(crate) fn withdraw(&mut self, bgid: u16) -> io::Result<()> {
        self.rings.withdraw(&self.ring, &self.pool, bgid)
    }
}

impl Ring {
    // 걸린 요청을 끝내지 못했거나 묶음의 등록을 풀지 못했다. 커널이 쓸 수 있는 메모리를 남긴다.
    fn leak(&mut self) {
        self.pool.leak();
        if let Some(buf) = self.wake_buf.take() {
            Box::leak(buf);
        }
    }
}
