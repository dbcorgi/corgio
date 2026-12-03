//! poll 길의 버퍼 묶음: 버퍼마다 `Box<[u8]>` 하나와, 남은 번호 줄(스택이라 마지막에 돌아온 버퍼를 먼저 다시
//! 쓴다).
//!
//! 버퍼는 처음 꺼낼 때 만든다. 남은 번호 줄이 마지막에 돌아온 것부터 내주므로, 한 번에 쥐는 버퍼가 적은
//! 스레드는 그만큼의 버퍼만 만든다. 스레드마다 128 MiB를 처음부터 잡지 않는다.
//!
//! 버퍼 자리마다 `RefCell`을 따로 둔다. 그래서 서로 다른 두 버퍼는 함께 빌릴 수 있고, 같은 버퍼를 겹쳐
//! 빌릴 때만 패닉한다(`Buffers`의 「빌림」).

use crate::completion::buf::{Buf, BufState, BUF_COUNT, BUF_SIZE};
use std::cell::{Ref, RefCell, RefMut};

pub(crate) struct Pool {
    bufs: Box<[RefCell<Box<[u8]>>]>,
    inner: RefCell<Inner>,
}

struct Inner {
    state: BufState,
    // 남은 버퍼 번호. 끝에서 꺼내고 끝에 넣는다.
    free: Vec<u16>,
}

impl Pool {
    pub(crate) fn new() -> Pool {
        Pool {
            bufs: (0..BUF_COUNT).map(|_| RefCell::default()).collect(),
            inner: RefCell::new(Inner {
                state: BufState::new(),
                // 0번이 맨 끝이라 먼저 나간다.
                free: (0..BUF_COUNT).rev().collect(),
            }),
        }
    }

    /// 남은 버퍼 하나를 꺼낸다. 없으면 `None`이다.
    pub(crate) fn take(&self) -> Option<u16> {
        let bid = {
            let mut inner = self.inner.borrow_mut();
            let bid = inner.free.pop()?;
            inner.state.take(bid);
            bid
        };
        let mut storage = self.bufs[bid as usize].borrow_mut();
        if storage.is_empty() {
            *storage = vec![0; BUF_SIZE].into_boxed_slice();
        }
        Some(bid)
    }

    /// 버퍼를 남은 번호 줄에 돌려준다.
    pub(crate) fn give(&self, bid: u16) {
        let mut inner = self.inner.borrow_mut();
        inner.state.give(bid);
        inner.free.push(bid);
    }

    pub(crate) fn free(&self) -> usize {
        self.inner.borrow().state.free()
    }

    pub(crate) fn start_send(&self, bid: u16) {
        self.inner.borrow_mut().state.start_send(bid);
    }

    pub(crate) fn end_send(&self, bid: u16) {
        self.inner.borrow_mut().state.end_send(bid);
    }

    /// 버퍼 자리 하나의 저장소. 런타임이 읽고 쓸 때 쓴다.
    pub(crate) fn storage(&self, bid: u16) -> &RefCell<Box<[u8]>> {
        &self.bufs[bid as usize]
    }

    pub(crate) fn bytes(&self, buf: &Buf) -> Ref<'_, [u8]> {
        self.inner.borrow().state.check(buf.bid);
        let (start, end) = (buf.start as usize, buf.end as usize);
        Ref::map(self.bufs[buf.bid as usize].borrow(), |storage| {
            &storage[start..end]
        })
    }

    pub(crate) fn spare(&self, buf: &mut Buf) -> RefMut<'_, [u8]> {
        self.inner.borrow().state.check(buf.bid);
        let end = buf.end as usize;
        RefMut::map(self.bufs[buf.bid as usize].borrow_mut(), |storage| {
            &mut storage[end..]
        })
    }
}
