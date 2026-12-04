//! 쓰지 않는 버퍼 메모리를 OS에 돌려주기. 두 길의 풀이 함께 쓰는 빈 버퍼 스택([`FreeBufs`])과 그 상수.
//!
//! 언제: 한가한지와 상관없이 시간으로 정한다. 최근 [`KEEP_WINDOW`] 동안의 최대 사용량에 10%를 더한 만큼(적어도
//! [`KEEP_MIN`] 바이트)을 남기고, 나머지를 [`RELEASE_TICK`]마다 [`RELEASE_SLICE`]까지만 돌려준다(스레드 시간의
//! 1%). 가장 오래 안 쓴 빈 버퍼부터 돌려준다. 빈 버퍼 스택은 마지막에 돌아온 것을 먼저 꺼내므로 바닥이 가장 오래
//! 안 쓴 것이다.
//!
//! 돌려주는 방법은 풀이 정한다: Linux는 버퍼 범위에 `MADV_DONTNEED`, macOS는 `MADV_FREE_REUSABLE`(`mem`. 메모리가
//! 없는 버퍼를 다시 꺼낼 때 `MADV_FREE_REUSE`), Windows는 버퍼의 `Box`를 버린다. 페이지가 버퍼보다 큰 스레드는
//! 돌려주지 않는다(`madvise`는 페이지 경계가 아닌 시작 주소를 받지 않는다).
//!
//! 창과 돌려줄 시각이 모두 없으면 풀은 시계를 원하지 않는다. 그때 루프는 지금과 똑같이 시계를 읽지 않고 잔다.
//!
//! 돌려주기가 한 번이라도 실패하면 그 스레드는 더 돌려주지 않는다(Go 런타임 `runtime/mem_linux.go`의
//! `sysUnusedOS`처럼 실패를 기억한다). 같은 버퍼로 되풀이하면 한가한 스레드가 10 ms마다 끝없이 깬다(예: Linux에서
//! `mlockall`로 잠긴 매핑의 `MADV_DONTNEED`는 늘 `EINVAL`이다).

use crate::buf::Sizes;
use std::io;
use std::time::{Duration, Instant};

/// 적어도 남기는 버퍼 메모리(바이트).
pub(crate) const KEEP_MIN: usize = 4 << 20;

/// 최대 사용량을 재는 창. 이 동안 쓴 만큼은 남긴다.
#[cfg(not(test))]
pub(crate) const KEEP_WINDOW: Duration = Duration::from_secs(10);
/// 최대 사용량을 재는 창(시험 빌드).
#[cfg(test)]
pub(crate) const KEEP_WINDOW: Duration = Duration::from_millis(200);

/// 돌려줄 것이 남았을 때 다음에 돌려주는 간격.
pub(crate) const RELEASE_TICK: Duration = Duration::from_millis(10);

/// 한 번에 돌려주는 데 쓰는 시간의 상한. `RELEASE_TICK`의 1%다.
pub(crate) const RELEASE_SLICE: Duration = Duration::from_micros(100);

/// 창의 최대 사용량이 `peak`개일 때 남길 버퍼 수: `peak`에 10%를 더한 수, 적어도 `keep_min`개, 많아야 `count`개.
pub(crate) fn keep_bufs(peak: usize, count: usize, keep_min: usize) -> usize {
    count.min(keep_min.max(peak + peak.div_ceil(10)))
}

/// 두 시각 가운데 이른 것. 없는 쪽은 빼고 본다.
pub(crate) fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// 빈 버퍼 스택과 돌려주기 상태. 끝에서 꺼내고 끝에 넣는다.
///
/// 불변식: 스택의 바닥 `cold`개는 메모리가 없고, 그 위는 메모리가 붙어 있다.
pub(crate) struct FreeBufs {
    stack: Vec<u16>,
    // 스레드의 버퍼 수.
    count: usize,
    // 적어도 남기는 버퍼 수.
    keep_min: usize,
    // 이 스레드가 돌려주기를 하는가(페이지가 버퍼보다 크면 하지 않고, 돌려주기가 실패하면 그 뒤로 하지 않는다).
    releases: bool,
    // 스택의 바닥에서부터 메모리가 없는 버퍼 수.
    cold: usize,
    // 이번 창이 시작된 뒤 빈 버퍼 수의 최솟값.
    min_free: usize,
    // `cold`를 여기까지 올리는 것이 목표다.
    release_to: usize,
    // 창이 끝나는 시각. `None`이면 창이 꺼져 있다.
    window_end: Option<Instant>,
    // 다음에 돌려줄 시각. `None`이면 돌려줄 것이 없다.
    tick_at: Option<Instant>,
}

impl FreeBufs {
    /// 버퍼가 모두 빈 스택. 0번이 꼭대기라 먼저 나간다. 아무 버퍼도 건드리지 않았으므로 모두 메모리가 없다.
    pub(crate) fn new(sizes: Sizes, releases: bool) -> FreeBufs {
        FreeBufs {
            stack: sizes.bids().rev().collect(),
            count: sizes.count,
            keep_min: (KEEP_MIN / sizes.buffer).max(1),
            releases,
            cold: sizes.count,
            min_free: sizes.count,
            release_to: 0,
            window_end: None,
            tick_at: None,
        }
    }

    /// 빈 버퍼 수.
    pub(crate) fn len(&self) -> usize {
        self.stack.len()
    }

    // 메모리가 붙은 버퍼 수(쓰는 중인 것과 빈 것).
    fn warm(&self) -> usize {
        self.count - self.cold
    }

    /// 꼭대기의 빈 버퍼를 꺼낸다. 비었으면 `None`이다. 둘째 값은 그 버퍼에 메모리가 없었는가다(스택 바닥 `cold`개
    /// 안에 들었다. 한 번도 쓰지 않은 버퍼도 든다). 메모리가 붙은 버퍼가 `keep_min`개를 넘었고 창이 꺼져 있으면
    /// 여기서 시계를 한 번 읽어 창을 켠다.
    pub(crate) fn pop(&mut self) -> Option<(u16, bool)> {
        let cold = self.stack.len() <= self.cold;
        let bid = self.stack.pop()?;
        let free = self.stack.len();
        if free < self.cold {
            self.cold = free;
        }
        self.min_free = self.min_free.min(free);
        if self.releases && self.window_end.is_none() && self.warm() > self.keep_min {
            self.window_end = Some(crate::timers::now() + KEEP_WINDOW);
            self.min_free = free;
        }
        Some((bid, cold))
    }

    /// 돌아온 버퍼를 꼭대기에 넣는다.
    pub(crate) fn push(&mut self, bid: u16) {
        self.stack.push(bid);
    }

    /// 루프가 시계를 읽어 [`due`](FreeBufs::due)를 불러야 하는 가장 이른 시각. `None`이면 시계가 필요 없다.
    pub(crate) fn deadline(&self) -> Option<Instant> {
        earliest(self.window_end, self.tick_at)
    }

    /// 지금이 `now`일 때 창이 끝났으면 남길 양을 다시 정하고, 돌려줄 시각이 됐으면 돌려준다. `release`는 버퍼
    /// 하나의 메모리를 돌려주고, 실패하면 그 오류다. 실패하면 이 스레드의 돌려주기를 끄고(다시 켜지 않는다) 그
    /// 오류를 돌려준다.
    pub(crate) fn due(
        &mut self,
        now: Instant,
        mut release: impl FnMut(u16) -> io::Result<()>,
    ) -> io::Result<()> {
        if self.window_end.is_some_and(|end| now >= end) {
            let peak = self.count - self.min_free;
            let keep = keep_bufs(peak, self.count, self.keep_min);
            self.release_to = self.count - keep;
            self.min_free = self.stack.len();
            if self.cold < self.release_to && self.tick_at.is_none() {
                self.tick_at = Some(now);
            }
            self.window_end = (self.warm() > self.keep_min).then(|| now + KEEP_WINDOW);
        }
        if self.tick_at.is_some_and(|at| now >= at) {
            let start = now;
            loop {
                if self.cold >= self.release_to || self.cold >= self.stack.len() {
                    break;
                }
                // 메모리가 붙은 것 가운데 가장 오래된 것이다.
                if let Err(error) = release(self.stack[self.cold]) {
                    self.releases = false;
                    self.window_end = None;
                    self.tick_at = None;
                    return Err(error);
                }
                self.cold += 1;
                if crate::timers::now() - start >= RELEASE_SLICE {
                    break;
                }
            }
            self.tick_at = (self.cold < self.release_to && self.cold < self.stack.len())
                .then(|| start + RELEASE_TICK);
        }
        Ok(())
    }

    /// 메모리가 붙은 버퍼 수(시험 빌드).
    #[cfg(test)]
    pub(crate) fn warm_bufs(&self) -> usize {
        self.warm()
    }

    /// 적어도 남기는 버퍼 수(시험 빌드).
    #[cfg(test)]
    pub(crate) fn keep_min_bufs(&self) -> usize {
        self.keep_min
    }

    /// 이 스레드가 돌려주기를 하는가(시험 빌드).
    #[cfg(test)]
    pub(crate) fn releases(&self) -> bool {
        self.releases
    }
}

/// 돌려주기가 실패해 스레드 `thread`의 돌려주기가 꺼졌으면, `logging` 기능이 켜져 있을 때 표준 오류에 한 줄을
/// 남긴다(고정 실패 알림 `runtime::report_failures`와 같은 방식).
pub(crate) fn report(thread: usize, released: io::Result<()>) {
    #[cfg(feature = "logging")]
    if let Err(error) = released {
        eprintln!(
            "corgio: thread {thread} stops returning buffer memory to the OS: release failed ({error})"
        );
    }
    #[cfg(not(feature = "logging"))]
    let _ = (thread, released);
}

#[cfg(test)]
mod tests;
