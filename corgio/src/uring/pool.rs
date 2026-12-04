//! io_uring 길의 공용 버퍼 풀: 버퍼 `Sizes::count`개의 메모리(`mem::BufMem`, 익명 mmap 하나)와 빈 버퍼 줄, 버퍼마다의
//! 자리.
//!
//! 받기와 보낼 버퍼(`alloc`)가 같은 풀을 쓴다. 그룹마다의 받기 묶음(`rings`)은 이 풀의 버퍼를 돌려 쓴다. 바퀴
//! 끝에 묶음에 쓸 만큼만 빈 줄에서 꺼내 넣고, 받기 완료가 실어 온 버퍼는 호출자 몫이 되었다가 돌려받으면 빈
//! 줄로 돌아온다. 공용 풀은 커널에 등록하지 않는다(등록하는 것은 묶음의 항목 배열뿐이다).
//!
//! 버퍼 하나는 늘 한 자리에만 있다([`Loc`]): 빈 줄, 호출자 몫(핸들러가 쥐었거나 보내는 중), 또는 한 묶음.
//! 커널은 이것을 검사하지 않으므로, 옮길 때마다 앞 자리를 디버그 단언으로 본다. 빈 줄은 LIFO라(끝에서 꺼내고
//! 끝에 넣는다) 최근에 쓴 버퍼를 다시 쓴다.
//!
//! 버퍼를 꺼냈는지, 보내는 중인지는 poll 길과 같은 `BufState`가 본다. 그래서 검사와 패닉 문구가 두 길에서
//! 같다. 같은 버퍼를 겹쳐 빌리면 `BufMem`의 셀이 패닉한다(`Buffers`의 「빌림」).
//!
//! 빈 줄은 쓰지 않는 메모리를 돌려주는 [`FreeBufs`]다. 묶음에 넣어 둔 버퍼는 빈 줄에 없으므로 돌려주지 않는다.
//!
//! **INC**(`IOU_PBUF_RING_INC`): 커널이 버퍼 하나를 여러 받기에 이어 쓰면 받기 완료마다 그 버퍼의 조각
//! `[start, end)`를 넘긴다. 버퍼마다 커널이 쓴 누적 바이트를 세고, 그 버퍼는 두 조건(쥔 조각이 없다, 커널이 다
//! 썼다)이 모두 맞을 때만 빈 줄로 돌아간다. 커널이 다 썼다는 것은 완료에 `IORING_CQE_F_BUF_MORE`가 없거나, 누적이
//! 버퍼 크기에 닿았거나(liburing discussion #1566, issue #1433: 플래그만 믿지 않는다), 묶음의 등록을 풀었을 때다.
//! 부분 사용 중이거나 조각이 쥐어진 버퍼는 빈 줄에 들어가지 않으므로 메모리 돌려주기의 대상이 아니다.

use crate::buf::{Buf, BufState, GroupBufs, Sizes};
use crate::mem::{self, BufMem};
use crate::release::FreeBufs;
use crate::shares::Group;
use std::cell::{Ref, RefCell, RefMut};
use std::io;
use std::time::Instant;

/// 버퍼 하나가 있는 자리.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Loc {
    /// 빈 줄.
    Free,
    /// 호출자 몫: 핸들러가 쥐었거나 보내는 중이다.
    Held,
    /// 이 번호(bgid)의 받기 묶음. 아직 조각을 하나도 넘기지 않았다.
    Ring(u16),
    /// 이 번호(bgid)의 받기 묶음에 있고 커널이 아직 이어 쓴다. 앞 조각을 받기로 넘겼다(INC).
    Partial(u16),
}

/// 받기 완료 하나가 넘긴 조각.
pub(crate) struct Piece {
    /// 그 버퍼에서 조각이 시작하는 곳(커널이 앞서 쓴 누적 바이트).
    pub(crate) start: usize,
    /// 그 버퍼의 첫 조각이다.
    pub(crate) first: bool,
    /// 커널이 그 버퍼를 다 썼다.
    pub(crate) done: bool,
}

pub(crate) struct Pool {
    sizes: Sizes,
    mem: BufMem,
    inner: RefCell<Inner>,
}

struct Inner {
    state: BufState,
    // 빈 버퍼. 끝에서 꺼내고 끝에 넣는다.
    free: FreeBufs,
    loc: Box<[Loc]>,
    // 버퍼마다 커널이 쓴 누적 바이트. 묶음에 넣을 때 0이 된다.
    written: Box<[u32]>,
    // 묶음들에 넣어 두었고 아직 조각을 하나도 넘기지 않은 버퍼 수.
    ringed: usize,
    // bgid마다 그 묶음에 있는 버퍼(`Loc::Ring`, `Loc::Partial`). 거둘 때 이것만 훑는다.
    in_ring: Vec<Vec<u16>>,
    // 묶음에 있는 버퍼마다 `in_ring` 목록 안의 자리.
    ring_at: Box<[u16]>,
    // 그룹마다의 받기 버퍼 장부. 돌려받을 때 그 그룹의 쥔 수를 줄인다.
    groups: GroupBufs,
    // 한 번이라도 꺼낸 버퍼(시험 빌드).
    #[cfg(test)]
    touched: Box<[bool]>,
}

impl Pool {
    /// 버퍼 메모리를 만든다. 버퍼는 모두 빈 줄에 있다. 페이지가 버퍼보다 크면 메모리를 돌려주지 않는다.
    pub(crate) fn new(sizes: Sizes) -> io::Result<Pool> {
        Ok(Pool {
            sizes,
            mem: BufMem::new(sizes)?,
            inner: RefCell::new(Inner {
                state: BufState::new(sizes.count),
                free: FreeBufs::new(sizes, mem::page_size() <= sizes.buffer),
                loc: vec![Loc::Free; sizes.count].into_boxed_slice(),
                written: vec![0; sizes.count].into_boxed_slice(),
                ringed: 0,
                in_ring: Vec::new(),
                ring_at: vec![0; sizes.count].into_boxed_slice(),
                groups: GroupBufs::new(sizes.count),
                #[cfg(test)]
                touched: vec![false; sizes.count].into_boxed_slice(),
            }),
        })
    }

    pub(crate) fn sizes(&self) -> Sizes {
        self.sizes
    }

    /// 그룹마다의 받기 버퍼 장부.
    pub(crate) fn groups(&self) -> RefMut<'_, GroupBufs> {
        RefMut::map(self.inner.borrow_mut(), |inner| &mut inner.groups)
    }

    /// 묶음들에 넣어 두었고 아직 조각을 하나도 넘기지 않은 버퍼 수.
    pub(crate) fn ringed(&self) -> usize {
        self.inner.borrow().ringed
    }

    /// 버퍼 `bid`의 시작 주소. 묶음의 항목에 적는다.
    pub(crate) fn buffer(&self, bid: u16) -> *mut u8 {
        self.mem.ptr(bid)
    }

    /// 보낼 빈 버퍼를 꺼낸다. 빈 줄이 비었으면 `None`이다.
    pub(crate) fn take(&self) -> Option<u16> {
        let mut inner = self.inner.borrow_mut();
        let (bid, cold) = inner.free.pop()?;
        if cold {
            self.mem.reuse(bid);
        }
        debug_assert_eq!(inner.loc[bid as usize], Loc::Free);
        inner.state.take(bid);
        inner.loc[bid as usize] = Loc::Held;
        #[cfg(test)]
        {
            inner.touched[bid as usize] = true;
        }
        Some(bid)
    }

    /// 묶음 `bgid`에 넣을 빈 버퍼를 꺼낸다. 빈 줄이 비었으면 `None`이다.
    ///
    /// 커널 묶음에 넣는 버퍼는 빌림이 없어야 한다(넣은 뒤 커널이 쓴다). 그래서 셀이 비었는지 다시 본다.
    pub(crate) fn take_for_ring(&self, bgid: u16) -> Option<u16> {
        let mut inner = self.inner.borrow_mut();
        let (bid, cold) = inner.free.pop()?;
        if cold {
            self.mem.reuse(bid);
        }
        debug_assert_eq!(inner.loc[bid as usize], Loc::Free);
        assert!(
            self.mem.unborrowed(bid),
            "buffer {bid} released while borrowed"
        );
        inner.loc[bid as usize] = Loc::Ring(bgid);
        inner.written[bid as usize] = 0;
        inner.ringed += 1;
        let at = bgid as usize;
        if inner.in_ring.len() <= at {
            inner.in_ring.resize_with(at + 1, Vec::new);
        }
        inner.ring_at[bid as usize] = inner.in_ring[at].len() as u16;
        inner.in_ring[at].push(bid);
        #[cfg(test)]
        {
            inner.touched[bid as usize] = true;
        }
        Some(bid)
    }

    /// 묶음 `bgid`의 받기 완료가 실어 온 버퍼 `bid`의 `len`바이트 조각을 그룹 `group`의 호출자 몫으로 넘긴다.
    /// `more`는 완료의 `IORING_CQE_F_BUF_MORE`다. 첫 조각에서 그 버퍼가 그룹의 쥔 수에 든다.
    pub(crate) fn received(
        &self,
        bid: u16,
        bgid: u16,
        group: Group,
        len: usize,
        more: bool,
    ) -> Piece {
        let mut inner = self.inner.borrow_mut();
        let at = bid as usize;
        let first = inner.loc[at] == Loc::Ring(bgid);
        debug_assert!(first || inner.loc[at] == Loc::Partial(bgid), "buffer {bid}");
        if first {
            inner.state.take(bid);
            inner.ringed -= 1;
            inner.groups.received(bid, group);
        } else {
            inner.state.take_piece(bid);
        }
        let start = inner.written[at] as usize;
        let end = start + len;
        inner.written[at] = end as u32;
        let done = !more || end >= self.sizes.buffer;
        if done {
            let inner = &mut *inner;
            inner.loc[at] = Loc::Held;
            // 묶음 목록에서 뺀다. 끝의 것을 그 자리로 옮긴다.
            let list = &mut inner.in_ring[bgid as usize];
            let index = inner.ring_at[at] as usize;
            list.swap_remove(index);
            if let Some(&moved) = list.get(index) {
                inner.ring_at[moved as usize] = index as u16;
            }
        } else {
            inner.loc[at] = Loc::Partial(bgid);
        }
        Piece { start, first, done }
    }

    /// 버퍼(조각)를 돌려받는다. 그 버퍼에 쥔 조각이 더 없고 커널이 다 썼으면 빈 줄 끝에 넣고, 받기로 넘어간
    /// 버퍼면 그 그룹의 쥔 수를 줄인다. 보내는 중이면 패닉한다(돌려준 버퍼를 커널이 다른 받기에 다시 쓰면
    /// 보내기가 다른 연결의 바이트를 내보낸다). 빈 줄로 갈 때 빌림([`bytes`](Pool::bytes),
    /// [`spare`](Pool::spare))이 살아 있어도 패닉한다(그 버퍼를 커널이 받기에 쓰면 살아 있는 빌림과 커널의 쓰기가
    /// 겹친다).
    pub(crate) fn give(&self, bid: u16) {
        let mut inner = self.inner.borrow_mut();
        if !inner.state.give(bid) {
            return;
        }
        match inner.loc[bid as usize] {
            Loc::Held => {
                assert!(
                    self.mem.unborrowed(bid),
                    "buffer {bid} released while borrowed"
                );
                to_free(&mut inner, bid);
            }
            // 커널이 아직 이어 쓴다. 다 쓴 조각이 오거나 묶음의 등록을 풀 때 돌아간다.
            Loc::Partial(_) => {}
            loc => unreachable!("buffer {bid} given back from {loc:?}"),
        }
    }

    /// 묶음 `bgid`의 등록을 푼 뒤 그 안에 남은 버퍼를 거둔다. 조각을 넘기지 않은 버퍼는 빈 줄로 돌아간다. 부분
    /// 사용 중인 버퍼는 커널이 다 쓴 것으로 치고, 쥔 조각이 없으면 빈 줄로, 있으면 마지막 조각이 돌아올 때 간다.
    pub(crate) fn reclaim(&self, bgid: u16) {
        let mut inner = self.inner.borrow_mut();
        let Some(list) = inner.in_ring.get_mut(bgid as usize) else {
            return;
        };
        let mut list = std::mem::take(list);
        for &bid in &list {
            let loc = inner.loc[bid as usize];
            if loc == Loc::Ring(bgid) {
                inner.ringed -= 1;
                to_free(&mut inner, bid);
            } else {
                debug_assert_eq!(loc, Loc::Partial(bgid), "buffer {bid}");
                inner.loc[bid as usize] = Loc::Held;
                if !inner.state.taken(bid) {
                    to_free(&mut inner, bid);
                }
            }
        }
        // 목록의 할당은 그 bgid의 다음 묶음이 다시 쓴다.
        list.clear();
        inner.in_ring[bgid as usize] = list;
    }

    /// 빈 줄의 버퍼 수(받기와 `alloc`에 쓸 수 있는 수). 묶음에 넣어 둔 버퍼는 세지 않는다.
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
        let mut inner = self.inner.borrow_mut();
        inner.free.due(now, |bid| self.mem.release(bid))
    }

    /// 실제 메모리가 붙은 버퍼 메모리의 바이트(시험 빌드).
    #[cfg(test)]
    pub(crate) fn resident(&self) -> usize {
        self.mem.resident()
    }

    /// 빈 버퍼 스택(시험 빌드).
    #[cfg(test)]
    pub(crate) fn free_bufs(&self) -> Ref<'_, FreeBufs> {
        Ref::map(self.inner.borrow(), |inner| &inner.free)
    }

    /// 한 번이라도 꺼낸 버퍼 수(시험 빌드).
    #[cfg(test)]
    pub(crate) fn touched(&self) -> usize {
        self.inner.borrow().touched.iter().filter(|&&t| t).count()
    }

    /// 받기로 넘어간 버퍼의 그룹(시험 빌드). 그 버퍼를 실어 온 묶음의 그룹이다.
    #[cfg(test)]
    pub(crate) fn owner(&self, bid: u16) -> Option<Group> {
        self.inner.borrow().groups.owner(bid)
    }

    /// 버퍼가 있는 자리(시험 빌드).
    #[cfg(test)]
    pub(crate) fn loc(&self, bid: u16) -> Loc {
        self.inner.borrow().loc[bid as usize]
    }

    /// 보내기를 시작하고 `buf`의 쓰는 범위의 시작 주소를 준다. 보내기 요청에 넣는다.
    pub(crate) fn start_send(&self, buf: &Buf) -> *const u8 {
        self.inner.borrow_mut().state.start_send(buf.bid);
        assert!(
            buf.end as usize <= self.sizes.buffer,
            "range out of the buffer"
        );
        // SAFETY: start <= end <= 버퍼 크기라 그 버퍼 안이다.
        unsafe { self.buffer(buf.bid).add(buf.start as usize) }
    }

    /// 보내기가 끝났다. `Sent` 완료를 전하기 바로 앞에서 부른다.
    pub(crate) fn end_send(&self, bid: u16) {
        self.inner.borrow_mut().state.end_send(bid);
    }

    /// 버퍼의 쓰는 범위.
    pub(crate) fn bytes(&self, buf: &Buf) -> Ref<'_, [u8]> {
        self.inner.borrow().state.check(buf.bid);
        // `check`가 호출자 몫임을 보았으므로 커널은 이 범위에 쓰지 않는다: 묶음 밖이거나, INC 묶음에서 커널이 이미
        // 쓴 조각이다(커널은 조각 뒤에만 이어 쓴다. 커널 6.12 `io_uring/kbuf.h` 141-155의 `io_kbuf_commit`이 항목
        // 주소를 받은 만큼 앞으로 옮긴다). 빌림은 이 범위만 준다. 빌림이 사는 동안에도 이 버퍼는 빈 줄로 가지 않는다:
        // 빈 줄로 보내는 `give`와 묶음에 넣기(`take_for_ring`)가 셀이 비었는지 보고 아니면 패닉한다.
        self.mem.get(buf.bid, buf.start as usize, buf.end as usize)
    }

    /// 버퍼 뒤쪽 빈 곳(쓰는 범위의 끝부터 [`Buf::fill`]이 채울 수 있는 끝까지. INC 조각은 0바이트다).
    pub(crate) fn spare(&self, buf: &mut Buf) -> RefMut<'_, [u8]> {
        self.inner.borrow().state.check(buf.bid);
        // `check`가 호출자 몫임을 보았다. INC 조각은 빈 곳이 0바이트라 커널이 이어 쓰는 곳을 빌리지 않는다. 빌림이
        // 사는 동안에도 이 버퍼는 빈 줄로 가지 않는다(`give`와 `take_for_ring`이 셀을 본다).
        self.mem.get_mut(buf.bid, buf.end as usize, buf.cap())
    }

    /// 링의 Drop이 묶음 등록을 풀지 못했다. 커널이 이 메모리에 쓸 수 있으므로 매핑을 일부러 남긴다.
    pub(crate) fn leak(&self) {
        self.mem.leak();
    }
}

// 쥔 조각이 없고 커널이 쓰지 않는 버퍼를 빈 줄로 보낸다. 받기로 넘어간 버퍼면 그 그룹의 쥔 수를 줄인다.
fn to_free(inner: &mut Inner, bid: u16) {
    debug_assert!(!inner.state.taken(bid), "buffer {bid} has pieces held");
    debug_assert!(
        matches!(inner.loc[bid as usize], Loc::Held | Loc::Ring(_)),
        "buffer {bid} is still written by the kernel: {:?}",
        inner.loc[bid as usize]
    );
    inner.loc[bid as usize] = Loc::Free;
    inner.free.push(bid);
    inner.groups.released(bid);
}
