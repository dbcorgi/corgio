//! 런타임 버퍼 [`Buf`]와, 버퍼마다 지키는 상태 [`BufState`], 콜백 밖에서 쓰는 손잡이 [`Buffers`].
//!
//! 버퍼의 저장소는 길마다 다르다(poll 길은 `poll::pool`, io_uring 길은 `uring::pool`). 버퍼를 꺼냈는지, 보내는
//! 중인지, 몇 개가 남았는지는 길과 상관없이 [`BufState`] 하나가 본다.

use crate::poll;
use crate::shares::Group;
use std::cell::{Ref, RefMut};
use std::fmt;
use std::io;
use std::marker::PhantomData;
use std::rc::Rc;

/// 버퍼 하나의 기본 크기([`Builder::buffer_size`](crate::Builder::buffer_size)).
pub(crate) const DEFAULT_BUFFER_SIZE: usize = 16 * 1024;

/// 한 번에 읽는 바이트의 기본값([`Builder::read_size`](crate::Builder::read_size)).
pub(crate) const DEFAULT_READ_SIZE: usize = 64 * 1024;

/// 스레드 하나의 버퍼 메모리 기본값([`Builder::buffer_memory`](crate::Builder::buffer_memory)).
pub(crate) const DEFAULT_BUFFER_MEMORY: usize = 128 * 1024 * 1024;

/// 버퍼 하나 크기의 범위. 위 끝은 몫을 나누는 바퀴 하나의 바이트(`flows::R`)다. 버퍼 하나나 한 번의 읽기가
/// 이보다 크면 바퀴의 몫을 나눌 단위가 없어진다.
pub(crate) const MIN_BUFFER_SIZE: usize = 16 * 1024;
pub(crate) const MAX_BUFFER_SIZE: usize = crate::flows::R;

/// 스레드 하나의 버퍼 수 범위. 위 끝은 버퍼 번호가 `u16`이라서다(io_uring 받기 묶음 항목의 버퍼 번호도 16비트,
/// 커널 `struct io_uring_buf`의 `bid`). 그룹 묶음의 칸 수와는 상관없다.
const MIN_BUFFER_COUNT: usize = 64;
const MAX_BUFFER_COUNT: usize = 1 << 16;

/// 스레드 하나의 버퍼 크기와 수, 한 번에 읽는 바이트. 런타임을 띄울 때 검사해 정하고([`Sizes::new`]) 스레드가
/// 도는 동안 바뀌지 않는다.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Sizes {
    /// 버퍼 하나의 바이트. 받기 완료 하나가 많아야 이만큼을 싣는다.
    pub(crate) buffer: usize,
    /// 스레드 하나의 버퍼 수. 모자라면 받기가 `ENOBUFS`로 끝나고 [`Context::alloc`]이 `None`을 돌려줄 뿐,
    /// 틀리지는 않는다.
    ///
    /// [`Context::alloc`]: crate::Context::alloc
    pub(crate) count: usize,
    /// poll 길에서 꽉 찬 읽기 다음에 한 번에 읽는 바이트(버퍼 `read / buffer`개).
    pub(crate) read: usize,
}

impl Sizes {
    /// 설정값을 검사한다. 규칙을 어기면 그 규칙을 적은 `InvalidInput`이다.
    pub(crate) fn new(buffer: usize, read: usize, memory: usize) -> io::Result<Sizes> {
        let invalid = |message: String| Err(io::Error::new(io::ErrorKind::InvalidInput, message));
        if !(MIN_BUFFER_SIZE..=MAX_BUFFER_SIZE).contains(&buffer) || !buffer.is_power_of_two() {
            return invalid(format!(
                "buffer_size is {buffer} but must be a power of two from {MIN_BUFFER_SIZE} to {MAX_BUFFER_SIZE} bytes"
            ));
        }
        if read < buffer || !read.is_multiple_of(buffer) || read > MAX_BUFFER_SIZE {
            return invalid(format!(
                "read_size is {read} but must be a multiple of buffer_size ({buffer}) up to {MAX_BUFFER_SIZE} bytes"
            ));
        }
        let count = memory / buffer;
        if !(MIN_BUFFER_COUNT..=MAX_BUFFER_COUNT).contains(&count) {
            return invalid(format!(
                "buffer_memory is {memory} bytes, {count} buffers of {buffer} bytes, but must hold {MIN_BUFFER_COUNT} to {MAX_BUFFER_COUNT} buffers"
            ));
        }
        Ok(Sizes {
            buffer,
            count,
            read,
        })
    }

    /// 버퍼 번호 `0..count`.
    pub(crate) fn bids(&self) -> impl DoubleEndedIterator<Item = u16> {
        (0..self.count).map(|bid| bid as u16)
    }
}

impl Default for Sizes {
    fn default() -> Sizes {
        Sizes::new(
            DEFAULT_BUFFER_SIZE,
            DEFAULT_READ_SIZE,
            DEFAULT_BUFFER_MEMORY,
        )
        .expect("the defaults are valid")
    }
}

/// 런타임 버퍼 하나의 쓰는 범위 `[start, end)`.
///
/// 받기 완료가 받은 바이트를 담아 주거나([`Completion::Recv`]), [`Context::alloc`]이 빈 버퍼로 준다. 다 쓰면
/// [`Context::release`]로 돌려준다. 값으로만 돌려주므로 두 번 돌려줄 수 없다. 돌려주지 않고 버리면 그 스레드의
/// 버퍼가 그만큼 줄어든다.
///
/// 복제할 수 없고 그 스레드 밖으로 보낼 수 없다(`!Send`, `!Sync`). 버퍼 번호는 그 스레드의 버퍼 묶음에서만
/// 뜻이 있다.
///
/// io_uring 길에서 커널이 버퍼 하나를 여러 받기에 이어 쓰면(`IOU_PBUF_RING_INC`, Linux 6.12 이상) 받은 `Buf`는
/// 그 버퍼의 한 조각이다. 조각의 빈 곳은 0바이트라 [`fill`](Buf::fill)로 더 채울 수 없다(뒤 조각을 덮는다).
/// 같은 버퍼의 조각끼리는 빌림 규칙에서 같은 버퍼로 친다([`Buffers`]의 「빌림」).
///
/// [`Completion::Recv`]: crate::Completion::Recv
/// [`Context::alloc`]: crate::Context::alloc
/// [`Context::release`]: crate::Context::release
#[derive(Debug)]
pub struct Buf {
    pub(crate) bid: u16,
    pub(crate) start: u32,
    pub(crate) end: u32,
    // 버퍼 하나의 크기(그 스레드의 `Sizes::buffer`).
    cap: u32,
    // 크기 0. `Buf`를 `!Send`·`!Sync`로 만든다.
    _thread: PhantomData<*const ()>,
}

impl Buf {
    pub(crate) fn new(bid: u16, end: usize, cap: usize) -> Buf {
        Buf::piece(bid, 0, end, cap)
    }

    /// 버퍼 `bid`의 `[start, end)`. `cap`은 [`fill`](Buf::fill)이 채울 수 있는 끝이다.
    pub(crate) fn piece(bid: u16, start: usize, end: usize, cap: usize) -> Buf {
        Buf {
            bid,
            start: start as u32,
            end: end as u32,
            cap: cap as u32,
            _thread: PhantomData,
        }
    }

    /// [`fill`](Buf::fill)이 채울 수 있는 끝.
    pub(crate) fn cap(&self) -> usize {
        self.cap as usize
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

    /// 버퍼 뒤쪽 빈 곳([`Context::spare`](crate::Context::spare))의 앞 `n`바이트를 쓰는 범위에
    /// 넣는다. 빈 곳에 바이트를 쓴 뒤에 부른다.
    ///
    /// # Panics
    ///
    /// `n`이 빈 곳보다 크면 패닉한다.
    pub fn fill(&mut self, n: usize) {
        assert!(
            n <= (self.cap - self.end) as usize,
            "fill past the end of the buffer"
        );
        self.end += n as u32;
    }
}

/// 버퍼마다의 상태: 호출자가 쥔 수(꺼낸 버퍼는 1, io_uring 길의 INC 조각은 조각마다 1), 보내는 중인 수.
///
/// 보내기가 끝나기 전에 버퍼를 돌려주면 다른 받기가 그 버퍼에 써서 다른 연결의 바이트가 섞여 나갈 수 있다
/// (io_uring 길). 그래서 운영 빌드에서도 [`give`](BufState::give)가 패닉한다.
pub(crate) struct BufState {
    taken: Box<[u32]>,
    sending: Box<[u32]>,
}

impl BufState {
    /// 버퍼 `count`개를 하나도 꺼내지 않은 상태.
    pub(crate) fn new(count: usize) -> BufState {
        BufState {
            taken: vec![0; count].into_boxed_slice(),
            sending: vec![0; count].into_boxed_slice(),
        }
    }

    /// 남은 버퍼 하나를 호출자 몫으로 꺼낸다.
    pub(crate) fn take(&mut self, bid: u16) {
        let taken = &mut self.taken[bid as usize];
        assert!(*taken == 0, "buffer {bid} is already taken");
        *taken = 1;
    }

    /// 받기 묶음의 버퍼 `bid`에서 조각 하나를 더 호출자 몫으로 넘긴다(io_uring 길의 INC).
    #[cfg(all(target_os = "linux", feature = "uring"))]
    pub(crate) fn take_piece(&mut self, bid: u16) {
        self.taken[bid as usize] += 1;
    }

    /// 호출자 몫의 버퍼(조각)를 하나 돌려받는다. 그 버퍼에 쥔 것이 더 없으면 `true`다. 쥔 것이 모두 보내는
    /// 중이면 패닉한다.
    pub(crate) fn give(&mut self, bid: u16) -> bool {
        let (taken, sending) = (self.taken[bid as usize], self.sending[bid as usize]);
        assert!(
            sending < taken || taken == 0,
            "buffer {bid} released while being sent"
        );
        assert!(taken > 0, "buffer {bid} is not taken");
        self.taken[bid as usize] = taken - 1;
        taken == 1
    }

    /// 호출자가 쥔 것이 있는가.
    #[cfg(all(target_os = "linux", feature = "uring"))]
    pub(crate) fn taken(&self, bid: u16) -> bool {
        self.taken[bid as usize] > 0
    }

    /// 호출자 몫의 버퍼인지 본다.
    pub(crate) fn check(&self, bid: u16) {
        assert!(self.taken[bid as usize] > 0, "buffer {bid} is not taken");
    }

    /// 보내기를 시작한다. 쥔 것보다 많이 보내면 패닉한다(완료 하나가 셈을 하나 줄이므로, 겹친 보내기가 있으면
    /// 앞 완료 뒤에 돌려줄 수 있게 된다).
    pub(crate) fn start_send(&mut self, bid: u16) {
        self.check(bid);
        let sending = &mut self.sending[bid as usize];
        assert!(
            *sending < self.taken[bid as usize],
            "buffer {bid} is already being sent"
        );
        *sending += 1;
    }

    /// 보내기가 끝났다. `Sent` 완료를 전하기 바로 앞에서 부른다.
    pub(crate) fn end_send(&mut self, bid: u16) {
        self.sending[bid as usize] -= 1;
    }
}

/// 받기 버퍼 지표: 그룹 하나 또는 스레드 전체의 받기 버퍼 수, 한도, 미뤄진 받기 수.
/// [`Context::buffer_stats`](crate::Context::buffer_stats)와
/// [`Context::buffer_stats_total`](crate::Context::buffer_stats_total)이 준다.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BufferStats {
    /// 받기로 넘겨 아직 돌려받지 않은 버퍼 수. io_uring 길은 그룹 받기 묶음에 넣어 둔(커널이 곧 받기에 쓸)
    /// 버퍼도 센다. 보낼 버퍼([`Context::alloc`](crate::Context::alloc))는 세지 않는다.
    pub held: usize,
    /// `held`의 한도. 스레드 전체는 스레드의 버퍼 수다.
    pub limit: usize,
    /// 받기가 버퍼 때문에 미뤄진 횟수: 그룹 한도에 걸려 읽지(채우지) 못했거나, 공용 풀이 바닥나 받기가
    /// `ENOBUFS`로 끝났다. 몫을 나누느라 다음 바퀴로 밀린 것은 세지 않는다.
    pub deferred: u64,
}

// 그룹 자리 하나의 받기 버퍼 셈. `group`이 그 자리를 지금 쓰는 그룹이다.
#[derive(Clone, Copy)]
struct Count {
    group: Group,
    held: usize,
    deferred: u64,
    // 한도에 걸린 받기가 있다. 버퍼가 돌아오면 `returned`에 넣는다.
    blocked: bool,
}

/// 그룹마다의 받기 버퍼 장부: 받기로 넘긴 버퍼마다 그 그룹(자리와 세대), 그룹마다 쥔 수와 미뤄진 수. 두 길의
/// 풀이 함께 쓴다.
///
/// 버퍼의 주인을 세대까지 적으므로, 그룹을 없애고 같은 자리에 새 그룹을 만든 뒤 옛 그룹의 버퍼가 돌아와도 새
/// 그룹의 쥔 수는 줄지 않는다.
pub(crate) struct GroupBufs {
    // 버퍼마다 받기로 넘어간 그룹.
    owner: Box<[Option<Group>]>,
    // 그룹 자리 번호마다의 셈.
    counts: Vec<Option<Count>>,
    // 받기로 넘겨 돌려받지 않은 버퍼의 합.
    held: usize,
    // 미뤄진 받기의 합(없어진 그룹의 것도 든다).
    deferred: u64,
    // 한도에 걸린 받기가 있었고 그 뒤 버퍼가 돌아온 그룹.
    returned: Vec<Group>,
    // 한도에 걸린 받기가 있는(`Count::blocked`) 그룹 수. 0이면 그룹 자리를 훑지 않는다.
    blocked: usize,
}

impl GroupBufs {
    pub(crate) fn new(count: usize) -> GroupBufs {
        GroupBufs {
            owner: vec![None; count].into_boxed_slice(),
            counts: Vec::new(),
            held: 0,
            deferred: 0,
            returned: Vec::new(),
            blocked: 0,
        }
    }

    // 그룹의 셈. 그 자리를 옛 그룹이 쓰던 것이면 새로 시작한다.
    fn count_mut(&mut self, group: Group) -> &mut Count {
        let slot = group.slot();
        if self.counts.len() <= slot {
            self.counts.resize(slot + 1, None);
        }
        let blocked = &mut self.blocked;
        let count = self.counts[slot].get_or_insert(Count {
            group,
            held: 0,
            deferred: 0,
            blocked: false,
        });
        if count.group != group {
            if count.blocked {
                *blocked -= 1;
            }
            *count = Count {
                group,
                held: 0,
                deferred: 0,
                blocked: false,
            };
        }
        count
    }

    fn count(&self, group: Group) -> Option<&Count> {
        self.counts
            .get(group.slot())
            .and_then(Option::as_ref)
            .filter(|count| count.group == group)
    }

    /// 버퍼 `bid`를 받기로 그룹 `group`에 넘겼다.
    pub(crate) fn received(&mut self, bid: u16, group: Group) {
        debug_assert!(self.owner[bid as usize].is_none());
        self.owner[bid as usize] = Some(group);
        self.count_mut(group).held += 1;
        self.held += 1;
    }

    /// 버퍼 `bid`가 돌아왔다. 받기로 넘긴 버퍼면 그 그룹의 쥔 수를 줄인다(그 그룹이 이미 없어졌으면 건너뛴다).
    pub(crate) fn released(&mut self, bid: u16) {
        let Some(group) = self.owner[bid as usize].take() else {
            return;
        };
        self.held -= 1;
        let Some(count) = self.counts.get_mut(group.slot()).and_then(Option::as_mut) else {
            return;
        };
        if count.group != group {
            return;
        }
        count.held -= 1;
        if std::mem::take(&mut count.blocked) {
            self.blocked -= 1;
            self.returned.push(group);
        }
    }

    /// 그룹의 받기가 버퍼 때문에 미뤄졌다(그룹 한도 또는 공용 풀 바닥). 받기가 처음 미뤄질 때만 부른다.
    pub(crate) fn defer(&mut self, group: Group) {
        self.count_mut(group).deferred += 1;
        self.deferred += 1;
    }

    /// 그룹의 받기가 그룹 한도에 걸려 기다린다. 그 그룹의 버퍼가 돌아오거나 한도가 올라가면 `returned`에 든다.
    pub(crate) fn block(&mut self, group: Group) {
        if !std::mem::replace(&mut self.count_mut(group).blocked, true) {
            self.blocked += 1;
        }
    }

    /// 한도가 올라갔다(받기가 있는 그룹들의 몫 합이 줄었다). 한도에 걸려 기다리는 그룹을 모두 `returned`에 넣어
    /// 다시 보게 한다.
    pub(crate) fn wake_blocked(&mut self) {
        if self.blocked == 0 {
            return;
        }
        for count in self.counts.iter_mut().flatten() {
            if std::mem::take(&mut count.blocked) {
                self.returned.push(count.group);
            }
        }
        self.blocked = 0;
    }

    /// 한도에 걸려 기다리는 그룹이 있는가.
    pub(crate) fn any_blocked(&self) -> bool {
        self.blocked > 0
    }

    /// 그룹이 받기로 쥔 버퍼 수.
    pub(crate) fn held(&self, group: Group) -> usize {
        self.count(group).map_or(0, |count| count.held)
    }

    /// 그룹이 미뤄진 받기 수.
    pub(crate) fn deferred(&self, group: Group) -> u64 {
        self.count(group).map_or(0, |count| count.deferred)
    }

    /// 받기로 넘겨 돌려받지 않은 버퍼의 합과 미뤄진 받기의 합.
    pub(crate) fn totals(&self) -> (usize, u64) {
        (self.held, self.deferred)
    }

    /// 한도에 걸린 뒤 버퍼가 돌아온 그룹을 꺼내 `into` 뒤에 붙인다.
    pub(crate) fn take_returned(&mut self, into: &mut Vec<Group>) {
        into.append(&mut self.returned);
    }

    /// 한도에 걸린 뒤 버퍼가 돌아온 그룹이 있는가. 있으면 루프는 기다리지 않고 다음 바퀴에 그 그룹의 받기를
    /// 잇는다.
    pub(crate) fn has_returned(&self) -> bool {
        !self.returned.is_empty()
    }

    /// 받기로 넘긴 버퍼의 그룹(io_uring 길의 시험 빌드).
    #[cfg(all(test, target_os = "linux", feature = "uring"))]
    pub(crate) fn owner(&self, bid: u16) -> Option<Group> {
        self.owner[bid as usize]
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
/// 돌려주면([`release`](Buffers::release)) 패닉한다.
///
/// [`Context::buffers`]: crate::Context::buffers
/// [`Context`]: crate::Context
#[derive(Clone)]
pub struct Buffers {
    pub(crate) store: Store,
}

/// 길마다 다른 버퍼 저장소.
#[derive(Clone)]
pub(crate) enum Store {
    /// poll 길: 버퍼마다 `Box<[u8]>`.
    Poll(Rc<poll::pool::Pool>),
    /// io_uring 길: 공용 버퍼 풀. 그룹마다의 받기 묶음이 이 풀의 버퍼를 돌려 쓴다.
    #[cfg(all(target_os = "linux", feature = "uring"))]
    Uring(Rc<crate::uring::pool::Pool>),
}

// 저장소의 같은 이름 메서드를 부른다. 두 저장소의 메서드는 이름과 모양이 같다.
macro_rules! on_store {
    ($store:expr, $pool:ident => $body:expr) => {
        match $store {
            Store::Poll($pool) => $body,
            #[cfg(all(target_os = "linux", feature = "uring"))]
            Store::Uring($pool) => $body,
        }
    };
}

impl Buffers {
    /// 보낼 바이트를 담을 빈 버퍼를 꺼낸다. 남은 버퍼가 없으면 `None`이다. 그때는 다음 완료를 받은 뒤(대개
    /// `Sent`나, 받은 버퍼를 돌려준 뒤) 다시 해 본다.
    pub fn alloc(&self) -> Option<Buf> {
        on_store!(&self.store, pool => pool.take().map(|bid| Buf::new(bid, 0, pool.sizes().buffer)))
    }

    /// 버퍼의 쓰는 범위. 같은 버퍼를 [`spare`](Buffers::spare)로 빌리고 있으면 패닉한다([빌림](Buffers#빌림)).
    pub fn bytes(&self, buf: &Buf) -> Ref<'_, [u8]> {
        on_store!(&self.store, pool => pool.bytes(buf))
    }

    /// 버퍼 뒤쪽 빈 곳(쓰는 범위의 끝부터 버퍼 끝까지). 여기에 바이트를 쓰고 [`Buf::fill`]로 쓰는 범위에
    /// 넣는다. 같은 버퍼를 이미 빌리고 있으면 패닉한다([빌림](Buffers#빌림)).
    pub fn spare(&self, buf: &mut Buf) -> RefMut<'_, [u8]> {
        on_store!(&self.store, pool => pool.spare(buf))
    }

    /// 버퍼를 돌려준다.
    ///
    /// # Panics
    ///
    /// 그 버퍼가 보내는 중이면(그 보내기의 `Sent` 완료를 받기 전이면) 패닉한다. 그 버퍼의 빌림
    /// ([`bytes`](Buffers::bytes), [`spare`](Buffers::spare))이 살아 있어도 패닉한다([빌림](Buffers#빌림)).
    pub fn release(&self, buf: Buf) {
        on_store!(&self.store, pool => pool.give(buf.bid));
    }

    /// 공용 풀의 빈 버퍼 수. 받기와 [`alloc`](Buffers::alloc)이 이 풀을 함께 쓴다. 0이면 받기가 `ENOBUFS`로
    /// 끝날 수 있다.
    ///
    /// io_uring 길은 그룹 묶음에 넣어 둔(커널이 곧 받기에 쓸) 버퍼를 빼고 센다.
    pub fn free(&self) -> usize {
        on_store!(&self.store, pool => pool.free())
    }
}

impl fmt::Debug for Buffers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Buffers")
            .field("free", &self.free())
            .finish()
    }
}
