//! 런타임 버퍼 [`Buf`]와, 버퍼마다 지키는 상태 [`BufState`], 콜백 밖에서 쓰는 손잡이 [`Buffers`].
//!
//! 버퍼의 저장소는 길마다 다르다(poll 길은 `poll::pool`). 버퍼를 꺼냈는지, 보내는 중인지, 몇 개가 남았는지는
//! 길과 상관없이 [`BufState`] 하나가 본다.

use crate::completion::poll::pool::Pool;
use std::cell::{Ref, RefMut};
use std::fmt;
use std::marker::PhantomData;
use std::rc::Rc;

/// 버퍼 하나의 크기. 받기 완료 하나가 많아야 이만큼을 싣는다.
pub(crate) const BUF_SIZE: usize = 64 * 1024;

/// 스레드 하나의 버퍼 수. 스레드당 128 MiB다. 모자라면 받기가 `ENOBUFS`로 끝나고 [`Context::alloc`]이
/// `None`을 돌려줄 뿐, 틀리지는 않는다.
///
/// [`Context::alloc`]: crate::completion::Context::alloc
pub(crate) const BUF_COUNT: u16 = 2048;

const WORDS: usize = BUF_COUNT as usize / 64;

/// 런타임 버퍼 하나의 쓰는 범위 `[start, end)`.
///
/// 받기 완료가 받은 바이트를 담아 주거나([`Completion::Recv`]), [`Context::alloc`]이 빈 버퍼로 준다. 다 쓰면
/// [`Context::release`]로 돌려준다. 값으로만 돌려주므로 두 번 돌려줄 수 없다. 돌려주지 않고 버리면 그 스레드의
/// 버퍼가 그만큼 줄어든다.
///
/// 복제할 수 없고 그 스레드 밖으로 보낼 수 없다(`!Send`, `!Sync`). 버퍼 번호는 그 스레드의 버퍼 묶음에서만
/// 뜻이 있다.
///
/// [`Completion::Recv`]: crate::completion::Completion::Recv
/// [`Context::alloc`]: crate::completion::Context::alloc
/// [`Context::release`]: crate::completion::Context::release
#[derive(Debug)]
pub struct Buf {
    pub(crate) bid: u16,
    pub(crate) start: u32,
    pub(crate) end: u32,
    // 크기 0. `Buf`를 `!Send`·`!Sync`로 만든다.
    _thread: PhantomData<*const ()>,
}

impl Buf {
    pub(crate) fn new(bid: u16, end: usize) -> Buf {
        Buf {
            bid,
            start: 0,
            end: end as u32,
            _thread: PhantomData,
        }
    }

    /// 쓰는 범위의 바이트 수.
    pub fn len(&self) -> usize {
        (self.end - self.start) as usize
    }

    /// 쓰는 범위가 비었는가.
    pub fn is_empty(&self) -> bool {
        self.start == self.end
    }

    /// 앞의 `n`바이트를 쓴 것으로 친다. 덜 보낸 보내기 뒤에 나머지를 보낼 때 쓴다.
    ///
    /// # Panics
    ///
    /// `n`이 [`len`](Buf::len)보다 크면 패닉한다.
    pub fn advance(&mut self, n: usize) {
        assert!(n <= self.len(), "advance past the end of the buffer");
        self.start += n as u32;
    }

    /// 버퍼 뒤쪽 빈 곳([`Context::spare`](crate::completion::Context::spare))의 앞 `n`바이트를 쓰는 범위에
    /// 넣는다. 빈 곳에 바이트를 쓴 뒤에 부른다.
    ///
    /// # Panics
    ///
    /// `n`이 빈 곳보다 크면 패닉한다.
    pub fn fill(&mut self, n: usize) {
        assert!(
            n <= BUF_SIZE - self.end as usize,
            "fill past the end of the buffer"
        );
        self.end += n as u32;
    }
}

/// 버퍼마다의 상태: 꺼냈는가(호출자 몫인가), 보내는 중인가. 그리고 남은 버퍼 수.
///
/// 보내기가 끝나기 전에 버퍼를 돌려주면 다른 받기가 그 버퍼에 써서 다른 연결의 바이트가 섞여 나갈 수 있다
/// (io_uring 길). 그래서 운영 빌드에서도 [`give`](BufState::give)가 패닉한다.
pub(crate) struct BufState {
    taken: [u64; WORDS],
    sending: [u64; WORDS],
    free: usize,
}

fn bit(bits: &[u64; WORDS], bid: u16) -> bool {
    bits[bid as usize / 64] & 1 << (bid % 64) != 0
}

fn set(bits: &mut [u64; WORDS], bid: u16, on: bool) {
    let word = &mut bits[bid as usize / 64];
    if on {
        *word |= 1 << (bid % 64);
    } else {
        *word &= !(1 << (bid % 64));
    }
}

impl BufState {
    /// 버퍼가 모두 남아 있는 상태.
    pub(crate) fn new() -> BufState {
        BufState {
            taken: [0; WORDS],
            sending: [0; WORDS],
            free: BUF_COUNT as usize,
        }
    }

    /// 남은 버퍼 수.
    pub(crate) fn free(&self) -> usize {
        self.free
    }

    /// 남은 버퍼 하나를 호출자 몫으로 꺼낸다.
    pub(crate) fn take(&mut self, bid: u16) {
        assert!(!bit(&self.taken, bid), "buffer {bid} is already taken");
        set(&mut self.taken, bid, true);
        self.free -= 1;
    }

    /// 호출자 몫의 버퍼를 돌려받는다.
    pub(crate) fn give(&mut self, bid: u16) {
        assert!(
            !bit(&self.sending, bid),
            "buffer {bid} released while being sent"
        );
        assert!(bit(&self.taken, bid), "buffer {bid} is not taken");
        set(&mut self.taken, bid, false);
        self.free += 1;
    }

    /// 호출자 몫의 버퍼인지 본다.
    pub(crate) fn check(&self, bid: u16) {
        assert!(bit(&self.taken, bid), "buffer {bid} is not taken");
    }

    /// 보내기를 시작한다. 이미 보내는 중이면 패닉한다(완료 하나가 비트를 끄므로, 겹친 보내기가 있으면 앞
    /// 완료 뒤에 돌려줄 수 있게 된다).
    pub(crate) fn start_send(&mut self, bid: u16) {
        self.check(bid);
        assert!(
            !bit(&self.sending, bid),
            "buffer {bid} is already being sent"
        );
        set(&mut self.sending, bid, true);
    }

    /// 보내기가 끝났다. `Sent` 완료를 전하기 바로 앞에서 부른다.
    pub(crate) fn end_send(&mut self, bid: u16) {
        set(&mut self.sending, bid, false);
    }
}

/// 이 스레드의 버퍼를 핸들러 콜백 밖에서 다루는 손잡이. [`Context::buffers`]가 준다.
///
/// [`Context`]를 쥘 수 없는 곳에서 버퍼를 꺼내고, 읽고, 쓰고, 돌려준다. 복제하면 같은
/// 버퍼 묶음을 가리킨다. 그 스레드 밖으로 보낼 수 없다(`!Send`).
///
/// # 빌림
///
/// [`bytes`](Buffers::bytes)와 [`spare`](Buffers::spare)는 버퍼 자리마다 따로 빌린다. 서로 다른 두 버퍼는
/// 함께 빌릴 수 있다(받은 버퍼의 `bytes`를 쥔 채 새 버퍼의 `spare`에 복사하는 것). **같은 버퍼**를
/// `spare`로 빌린 채 다시 빌리거나, `bytes`로 빌린 채 `spare`로 빌리면 패닉한다. 빌림을 쥔 채 그 버퍼를
/// 돌려주고, 런타임이 그 버퍼를 다시 쓰려 해도 패닉한다.
///
/// [`Context::buffers`]: crate::completion::Context::buffers
/// [`Context`]: crate::completion::Context
#[derive(Clone)]
pub struct Buffers {
    pub(crate) pool: Rc<Pool>,
}

impl Buffers {
    /// 보낼 바이트를 담을 빈 버퍼를 꺼낸다. 남은 버퍼가 없으면 `None`이다. 그때는 다음 완료를 받은 뒤(대개
    /// `Sent`나, 받은 버퍼를 돌려준 뒤) 다시 해 본다.
    pub fn alloc(&self) -> Option<Buf> {
        self.pool.take().map(|bid| Buf::new(bid, 0))
    }

    /// 버퍼의 쓰는 범위. 같은 버퍼를 [`spare`](Buffers::spare)로 빌리고 있으면 패닉한다([빌림](Buffers#빌림)).
    pub fn bytes(&self, buf: &Buf) -> Ref<'_, [u8]> {
        self.pool.bytes(buf)
    }

    /// 버퍼 뒤쪽 빈 곳(쓰는 범위의 끝부터 버퍼 끝까지). 여기에 바이트를 쓰고 [`Buf::fill`]로 쓰는 범위에
    /// 넣는다. 같은 버퍼를 이미 빌리고 있으면 패닉한다([빌림](Buffers#빌림)).
    pub fn spare(&self, buf: &mut Buf) -> RefMut<'_, [u8]> {
        self.pool.spare(buf)
    }

    /// 버퍼를 돌려준다.
    ///
    /// # Panics
    ///
    /// 그 버퍼가 보내는 중이면(그 보내기의 `Sent` 완료를 받기 전이면) 패닉한다.
    pub fn release(&self, buf: Buf) {
        self.pool.give(buf.bid);
    }

    /// 남은 버퍼 수.
    pub fn free(&self) -> usize {
        self.pool.free()
    }
}

impl fmt::Debug for Buffers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Buffers")
            .field("free", &self.free())
            .finish()
    }
}
