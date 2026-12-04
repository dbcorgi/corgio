//! poll 길의 버퍼 묶음: 버퍼 `Sizes::count`개의 메모리와 빈 버퍼 스택(마지막에 돌아온 버퍼를 먼저 다시 쓴다).
//!
//! 메모리는 OS마다 다르다. Linux·macOS는 io_uring 길과 같은 `mem::BufMem`(익명 mmap 하나, 실제 메모리는 쓸 때
//! 붙는다)이다. Windows는 버퍼마다 `Box<[u8]>`이고 처음 꺼낼 때 만든다. 어느 쪽이든 한 번에 쥐는 버퍼가 적은
//! 스레드는 그만큼의 메모리만 쓴다.
//!
//! 빈 버퍼 스택은 쓰지 않는 메모리를 돌려주는 [`FreeBufs`]다. 돌려줄 때 Linux·macOS는 그 버퍼 범위를
//! `BufMem::release`로 돌려주고(메모리가 없는 버퍼를 다시 꺼내면 `BufMem::reuse`), Windows는 그 버퍼의 `Box`를
//! 버린다(다시 꺼내면 새로 만든다).
//!
//! 같은 버퍼를 겹쳐 빌릴 때만 패닉한다(`Buffers`의 「빌림」). 서로 다른 두 버퍼는 함께 빌릴 수 있다.

use crate::buf::{Buf, BufState, GroupBufs, Sizes};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use crate::mem::{self, BufMem};
use crate::release::FreeBufs;
use std::cell::{Ref, RefCell, RefMut};
use std::io;
use std::time::Instant;

pub(crate) struct Pool {
    sizes: Sizes,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    mem: BufMem,
    // 버퍼마다 `Box`. 비었으면 아직 만들지 않았거나 메모리를 돌려준 것이다.
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    bufs: Box<[RefCell<Box<[u8]>>]>,
    inner: RefCell<Inner>,
}

struct Inner {
    state: BufState,
    // 빈 버퍼. 끝에서 꺼내고 끝에 넣는다.
    free: FreeBufs,
    // 그룹마다의 받기 버퍼 장부.
    groups: GroupBufs,
}

impl Pool {
    /// 버퍼 메모리를 만든다. Linux·macOS에서 주소 공간을 잡지 못하면 그 OS 오류다. 페이지가 버퍼보다 크면 메모리를
    /// 돌려주지 않는다.
    pub(crate) fn new(sizes: Sizes) -> io::Result<Pool> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        let releases = mem::page_size() <= sizes.buffer;
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let releases = true;
        Ok(Pool {
            sizes,
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            mem: BufMem::new(sizes)?,
            #[cfg(not(any(target_os = "linux", target_os = "macos")))]
            bufs: sizes.bids().map(|_| RefCell::default()).collect(),
            inner: RefCell::new(Inner {
                state: BufState::new(sizes.count),
                free: FreeBufs::new(sizes, releases),
                groups: GroupBufs::new(sizes.count),
            }),
        })
    }

    pub(crate) fn sizes(&self) -> Sizes {
        self.sizes
    }

    /// 그룹마다의 받기 버퍼 장부. 받기로 넘긴 버퍼를 적고(`received`), 쥔 수를 보고, 미뤄진 받기를 센다.
    pub(crate) fn groups(&self) -> RefMut<'_, GroupBufs> {
        RefMut::map(self.inner.borrow_mut(), |inner| &mut inner.groups)
    }

    /// 남은 버퍼 하나를 꺼낸다. 없으면 `None`이다.
    pub(crate) fn take(&self) -> Option<u16> {
        let (bid, cold) = {
            let mut inner = self.inner.borrow_mut();
            let (bid, cold) = inner.free.pop()?;
            inner.state.take(bid);
            (bid, cold)
        };
        self.attach(bid, cold);
        Some(bid)
    }

    /// 버퍼를 빈 스택에 돌려준다. 받기로 넘긴 버퍼면 그 그룹의 쥔 수를 줄인다.
    pub(crate) fn give(&self, bid: u16) {
        // io_uring 길과 같게, 빌림을 쥔 채 돌려주면 그 자리에서 패닉한다.
        assert!(self.unborrowed(bid), "buffer {bid} released while borrowed");
        let mut inner = self.inner.borrow_mut();
        inner.state.give(bid);
        inner.groups.released(bid);
        inner.free.push(bid);
    }

    pub(crate) fn free(&self) -> usize {
        self.inner.borrow().free.len()
    }

    /// 루프가 시계를 읽어 [`release_due`](Pool::release_due)를 불러야 하는 가장 이른 시각. `None`이면 시계가
    /// 필요 없다.
    pub(crate) fn release_deadline(&self) -> Option<Instant> {
        self.inner.borrow().free.deadline()
    }

    /// 쓰지 않는 버퍼 메모리를 돌려줄 때가 됐으면 돌려준다(`release::FreeBufs::due`).
    /// 돌려주기가 실패해 이 스레드의 돌려주기를 껐으면 그 오류다.
    pub(crate) fn release_due(&self, now: Instant) -> io::Result<()> {
        self.inner
            .borrow_mut()
            .free
            .due(now, |bid| self.release(bid))
    }

    /// 빈 버퍼 스택(시험 빌드).
    #[cfg(test)]
    pub(crate) fn free_bufs(&self) -> Ref<'_, FreeBufs> {
        Ref::map(self.inner.borrow(), |inner| &inner.free)
    }

    pub(crate) fn start_send(&self, bid: u16) {
        self.inner.borrow_mut().state.start_send(bid);
    }

    pub(crate) fn end_send(&self, bid: u16) {
        self.inner.borrow_mut().state.end_send(bid);
    }

    pub(crate) fn bytes(&self, buf: &Buf) -> Ref<'_, [u8]> {
        self.inner.borrow().state.check(buf.bid);
        let (start, end) = (buf.start as usize, buf.end as usize);
        Ref::map(self.whole(buf.bid), |bytes| &bytes[start..end])
    }

    pub(crate) fn spare(&self, buf: &mut Buf) -> RefMut<'_, [u8]> {
        self.inner.borrow().state.check(buf.bid);
        let (end, cap) = (buf.end as usize, buf.cap());
        RefMut::map(self.whole_mut(buf.bid), |bytes| &mut bytes[end..cap])
    }
}

// Linux·macOS: 메모리는 `BufMem`이다.
#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Pool {
    // 꺼낸 버퍼에 메모리를 붙인다. mmap은 쓸 때 붙으므로, 메모리가 없던 버퍼(`cold`)만 `reuse`로 커널의 셈을
    // 맞춘다(macOS).
    fn attach(&self, bid: u16, cold: bool) {
        if cold {
            self.mem.reuse(bid);
        }
    }

    // 버퍼 하나의 메모리를 돌려준다(`BufMem::release`).
    fn release(&self, bid: u16) -> io::Result<()> {
        self.mem.release(bid)
    }

    // 버퍼 `bid`가 빌려져 있지 않은가.
    fn unborrowed(&self, bid: u16) -> bool {
        self.mem.unborrowed(bid)
    }

    /// 버퍼 하나 전체를 읽으려고 빌린다. 런타임이 보낼 때 쓴다.
    pub(crate) fn whole(&self, bid: u16) -> Ref<'_, [u8]> {
        self.mem.get(bid, 0, self.sizes.buffer)
    }

    /// 버퍼 하나 전체를 쓰려고 빌린다. 런타임이 읽어 들일 때 쓴다.
    pub(crate) fn whole_mut(&self, bid: u16) -> RefMut<'_, [u8]> {
        self.mem.get_mut(bid, 0, self.sizes.buffer)
    }

    /// 실제 메모리가 붙은 버퍼 메모리의 바이트(Linux 시험 빌드).
    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn resident(&self) -> usize {
        self.mem.resident()
    }
}

// Windows: 버퍼마다 `Box`다.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
impl Pool {
    // 꺼낸 버퍼의 `Box`가 없으면(처음이거나 돌려준 뒤) 만든다.
    fn attach(&self, bid: u16, _cold: bool) {
        let mut storage = self.bufs[bid as usize].borrow_mut();
        if storage.is_empty() {
            *storage = vec![0; self.sizes.buffer].into_boxed_slice();
        }
    }

    // 버퍼 하나의 `Box`를 버린다.
    fn release(&self, bid: u16) -> io::Result<()> {
        *self.bufs[bid as usize].borrow_mut() = Box::default();
        Ok(())
    }

    // 버퍼 `bid`가 빌려져 있지 않은가.
    fn unborrowed(&self, bid: u16) -> bool {
        self.bufs[bid as usize].try_borrow_mut().is_ok()
    }

    /// 버퍼 하나 전체를 읽으려고 빌린다. 런타임이 보낼 때 쓴다.
    pub(crate) fn whole(&self, bid: u16) -> Ref<'_, [u8]> {
        Ref::map(self.bufs[bid as usize].borrow(), |storage| {
            debug_assert!(!storage.is_empty(), "buffer {bid} used without memory");
            &storage[..]
        })
    }

    /// 버퍼 하나 전체를 쓰려고 빌린다. 런타임이 읽어 들일 때 쓴다.
    pub(crate) fn whole_mut(&self, bid: u16) -> RefMut<'_, [u8]> {
        RefMut::map(self.bufs[bid as usize].borrow_mut(), |storage| {
            debug_assert!(!storage.is_empty(), "buffer {bid} used without memory");
            &mut storage[..]
        })
    }
}
