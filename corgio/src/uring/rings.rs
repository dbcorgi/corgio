//! 그룹마다의 받기 묶음(buf ring). 그룹 하나에 묶음 하나(번호 bgid)를 두고, 그 그룹 소켓의 받기는 늘 이 묶음에서
//! 버퍼를 고른다. 묶음에는 공용 풀(`pool`)의 버퍼를 쓸 만큼만 넣는다(바퀴 끝의 채우기, `socks::fill_round`).
//!
//! 묶음 하나는 항목 배열 한 페이지([`RING_ENTRIES`]개, 익명 mmap)다. 커널에 등록하는 것은 이 페이지뿐이고 버퍼
//! 메모리는 등록하지 않는다. 커널은 묶음의 머리에서 항목을 꺼내 그 주소로 받고, 완료에 항목의 bid를 싣는다.
//!
//! bgid는 그룹의 자리 번호가 아니라 따로 나눠 준다. 없애는 중인 묶음이 아직 등록된 채로 같은 자리의 새 그룹이
//! 같은 번호를 등록하면 `EEXIST`이기 때문이다. 묶음은 그 bgid로 걸린 받기가 모두 끝난 뒤에 해제한다(취소 →
//! 마지막 완료 → 해제).
//!
//! INC(`IOU_PBUF_RING_INC`, Linux 6.12)가 되는 스레드는 모든 묶음을 그 플래그로 등록한다(`probe::incremental`).
//! 그러면 커널이 버퍼 하나를 여러 받기에 이어 쓴다. 부분 사용 중인 버퍼는 묶음 안에 있는 것으로 센다(`inring`).

use super::pool::Pool;
use crate::shares::Group;
use crate::sock::Sock;
use io_uring::types::BufRingEntry;
use io_uring::IoUring;
use std::io;
use std::mem::size_of;
use std::ptr::{self, NonNull};

/// 묶음 하나의 항목 수. 항목 배열이 한 페이지(16 B × 256 = 4 KiB)다. 한 묶음 안의 버퍼는 이보다 많을 수 없다.
pub(crate) const RING_ENTRIES: u16 = 256;

/// 단일 모드 묶음 목표의 상한.
pub(crate) const TARGET_MAX: usize = 256;

const PAGE_LEN: usize = RING_ENTRIES as usize * size_of::<BufRingEntry>();

/// 그룹 하나의 받기 묶음.
pub(crate) struct GroupRing {
    pub(crate) group: Group,
    page: NonNull<BufRingEntry>,
    // 다음에 항목을 쓸 꼬리. 커널에 알린 값과 같다.
    tail: u16,
    /// 넣었고 커널이 아직 다 쓰지 않은 버퍼 수. 커널이 썼지만 아직 거두지 않은 완료의 버퍼와, INC에서 앞 조각을
    /// 넘겼고 커널이 이어 쓰는 버퍼(`partial`)도 든다.
    pub(crate) inring: usize,
    /// `inring` 가운데 앞 조각을 받기로 넘겼고 커널이 이어 쓰는 버퍼 수(INC). 그 버퍼는 그룹의 쥔 수에도 든다.
    pub(crate) partial: usize,
    /// 이 bgid로 걸린 받기 요청 수(닫는 소켓의 것 포함).
    pub(crate) armed: usize,
    /// 지난 채우기 뒤 커널이 다 쓴 버퍼 수.
    pub(crate) used: usize,
    /// 지난 채우기 뒤 이 묶음의 받기가 버퍼가 없어(`ENOBUFS`) 끝났다.
    pub(crate) dry: bool,
    /// 몫 모드에서 바퀴 예산이 다해 다시 걸기를 기다리는 받기에 버퍼를 넣지 못했다. 버퍼를 넣으면 끈다. 이
    /// 묶음은 쓴 것이 없어도 한가한 묶음이 아니므로 대기용 버퍼(예산 밖)를 받지 않는다. 목표 셈에는 쓰지 않는다.
    pub(crate) short: bool,
    /// 한도에 걸려 기다리는 받기 가운데 `deferred`에 이미 센 소켓 수(`starved`의 앞쪽부터). 버퍼를 넣거나 받기를
    /// `ENOBUFS`로 끝내면 0이 된다(다시 볼 때 또 세지 않고, 새로 든 소켓만 센다).
    pub(crate) counted: usize,
    /// `ENOBUFS`로 끝나 다시 걸기를 기다리는 소켓. 뒤에만 붙는다.
    pub(crate) starved: Vec<Sock>,
    /// 그룹이 없어졌다. 걸린 받기가 모두 끝나면 해제한다.
    pub(crate) retiring: bool,
    // 채울 묶음 줄(`Rings::dirty`)에 들어 있다.
    queued: bool,
}

impl GroupRing {
    /// 이번 채우기의 목표: 지난 바퀴에 쓴 만큼(버퍼가 모자라 끝났으면 두 배), 1에서 [`TARGET_MAX`] 사이. 쓴 것이
    /// 없으면 대기용 1이다.
    pub(crate) fn target(&self) -> usize {
        let wanted = self.used * if self.dry { 2 } else { 1 };
        wanted.clamp(1, TARGET_MAX)
    }

    /// 묶음에 넣어 두었고 아직 조각을 하나도 받기로 넘기지 않은 버퍼 수.
    pub(crate) fn unreceived(&self) -> usize {
        self.inring - self.partial
    }
}

pub(crate) struct Rings {
    // 묶음을 등록하는 플래그: INC가 되는 스레드는 `IOU_PBUF_RING_INC`, 아니면 0.
    flags: u16,
    // bgid마다의 묶음.
    rings: Vec<Option<GroupRing>>,
    // 해제되어 다시 쓸 수 있는 bgid.
    free: Vec<u16>,
    // 그룹 자리 번호마다 그 그룹의 bgid.
    by_group: Vec<u16>,
    // 이번 바퀴에 채울 묶음.
    dirty: Vec<u16>,
}

fn unavailable_group() -> io::Error {
    io::Error::new(io::ErrorKind::OutOfMemory, "too many groups on this thread")
}

impl Rings {
    /// `inc`이면 묶음을 모두 `IOU_PBUF_RING_INC`로 등록한다.
    pub(crate) fn new(inc: bool) -> Rings {
        Rings {
            flags: if inc {
                io_uring::types::IOU_PBUF_RING_INC as u16
            } else {
                0
            },
            rings: Vec::new(),
            free: Vec::new(),
            by_group: Vec::new(),
            dirty: Vec::new(),
        }
    }

    /// 묶음을 INC로 등록하는가.
    pub(crate) fn inc(&self) -> bool {
        self.flags != 0
    }

    /// 그룹 `group`의 묶음을 만들어 `ring`에 등록하고 그 bgid를 돌려준다. bgid가 모자라면 `OutOfMemory`다.
    pub(crate) fn add(&mut self, ring: &IoUring, group: Group) -> io::Result<u16> {
        let bgid = match self.free.pop() {
            Some(bgid) => bgid,
            None if self.rings.len() <= u16::MAX as usize => self.rings.len() as u16,
            None => return Err(unavailable_group()),
        };
        // SAFETY: 주소를 주지 않은 익명 매핑이라 기존 메모리를 건드리지 않는다. 실패는 MAP_FAILED로 본다.
        let addr = unsafe {
            libc::mmap(
                ptr::null_mut(),
                PAGE_LEN,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        let registered = if addr == libc::MAP_FAILED {
            Err(io::Error::last_os_error())
        } else {
            // SAFETY: 방금 만든 페이지 경계의 매핑이고 RING_ENTRIES개 항목 크기다. 꼬리(0번 항목의 resv)는 0이라
            // 커널이 꺼낼 항목이 없다. 매핑은 해제(`retire`, `release_all`)가 등록을 푼 뒤에만 푼다.
            let result = unsafe {
                ring.submitter().register_buf_ring_with_flags(
                    addr as u64,
                    RING_ENTRIES,
                    bgid,
                    self.flags,
                )
            };
            if result.is_err() {
                // SAFETY: 위에서 만든 매핑이고 등록되지 않았다.
                unsafe { libc::munmap(addr, PAGE_LEN) };
            }
            result
        };
        if let Err(error) = registered {
            if bgid as usize != self.rings.len() {
                self.free.push(bgid);
            }
            return Err(error);
        }
        let page = NonNull::new(addr.cast::<BufRingEntry>()).expect("mmap returned null");
        let entry = GroupRing {
            group,
            page,
            tail: 0,
            inring: 0,
            partial: 0,
            armed: 0,
            used: 0,
            dry: false,
            short: false,
            counted: 0,
            starved: Vec::new(),
            retiring: false,
            queued: false,
        };
        if bgid as usize == self.rings.len() {
            self.rings.push(Some(entry));
        } else {
            self.rings[bgid as usize] = Some(entry);
        }
        let slot = group.slot();
        if self.by_group.len() <= slot {
            self.by_group.resize(slot + 1, 0);
        }
        self.by_group[slot] = bgid;
        Ok(bgid)
    }

    /// 살아 있는 그룹의 bgid.
    pub(crate) fn bgid(&self, group: Group) -> u16 {
        self.by_group[group.slot()]
    }

    /// 그룹의 묶음 번호. 그 그룹이 없어졌으면(묶음이 없거나 같은 자리의 다른 그룹 것이면) `None`이다.
    pub(crate) fn bgid_of(&self, group: Group) -> Option<u16> {
        let bgid = *self.by_group.get(group.slot())?;
        self.rings
            .get(bgid as usize)
            .and_then(Option::as_ref)
            .filter(|ring| ring.group == group && !ring.retiring)
            .map(|_| bgid)
    }

    pub(crate) fn get(&self, bgid: u16) -> &GroupRing {
        self.rings[bgid as usize].as_ref().expect("live group ring")
    }

    pub(crate) fn get_mut(&mut self, bgid: u16) -> &mut GroupRing {
        self.rings[bgid as usize].as_mut().expect("live group ring")
    }

    /// 묶음을 이번 바퀴에 채울 줄에 넣는다.
    pub(crate) fn mark(&mut self, bgid: u16) {
        let ring = self.get_mut(bgid);
        if !ring.queued && !ring.retiring {
            ring.queued = true;
            self.dirty.push(bgid);
        }
    }

    /// 채울 묶음 줄을 꺼낸다(비운다). 꺼낸 묶음의 표시도 끈다.
    pub(crate) fn take_dirty(&mut self, into: &mut Vec<u16>) {
        into.append(&mut self.dirty);
        for &bgid in into.iter() {
            if let Some(ring) = self.rings[bgid as usize].as_mut() {
                ring.queued = false;
            }
        }
    }

    /// 살아 있고 없어지는 중이 아닌 묶음인가.
    pub(crate) fn live(&self, bgid: u16) -> bool {
        self.rings
            .get(bgid as usize)
            .and_then(Option::as_ref)
            .is_some_and(|ring| !ring.retiring)
    }

    /// 다음 바퀴 끝에 채울 묶음이 있는가. 다시 걸기를 기다리는 받기가 있는 묶음은 채울 줄에 남아 있다.
    pub(crate) fn pending(&self) -> bool {
        !self.dirty.is_empty()
    }

    /// 빈 줄에서 버퍼 하나를 꺼내 묶음 `bgid`의 꼬리에 넣는다. 빈 줄이 비었으면 `false`다.
    pub(crate) fn publish(&mut self, pool: &Pool, bgid: u16) -> bool {
        let ring = self.rings[bgid as usize].as_mut().expect("live group ring");
        debug_assert!(ring.inring < RING_ENTRIES as usize);
        let Some(bid) = pool.take_for_ring(bgid) else {
            return false;
        };
        let index = ring.tail & (RING_ENTRIES - 1);
        // SAFETY: 묶음 안의 버퍼는 많아야 RING_ENTRIES - 1개(`inring` < RING_ENTRIES)이므로 꼬리 자리는 커널이 아직
        // 꺼내지 않은 항목이 아니다. 이 상한은 호출부가 지킨다(채우기의 목표가 RING_ENTRIES 이하이고, 목표에
        // 이르면 멈춘다). 위의 `debug_assert`는 그것을 확인할 뿐이다. 커널은 꼬리를 올리기 전에는 이 자리를 읽지
        // 않는다. 항목의 addr·len·bid만 쓰므로 0번 항목에 겹친 꼬리(resv)는 건드리지 않는다. 버퍼는 방금 빈 줄에서
        // 꺼내 이 묶음에만 있다.
        unsafe {
            let entry = &mut *ring.page.as_ptr().add(index as usize);
            entry.set_addr(pool.buffer(bid) as u64);
            entry.set_len(pool.sizes().buffer as u32);
            entry.set_bid(bid);
        }
        ring.tail = ring.tail.wrapping_add(1);
        // SAFETY: 등록한 묶음의 첫 항목이고, 옛 꼬리와 새 꼬리 사이의 항목은 바로 위에서 채웠다. publish_tail은
        // Release 순서로 꼬리를 써서, 커널이 새 꼬리를 보면 항목 내용도 본다.
        unsafe { BufRingEntry::publish_tail(ring.page.as_ptr(), ring.tail) };
        ring.inring += 1;
        ring.short = false;
        ring.counted = 0;
        true
    }

    /// 걸린 받기가 없는 묶음(`armed == 0`)에 남은 버퍼를 모두 빈 줄로 거둔다. 묶음 등록을 풀고(커널이 남은 항목을
    /// 버린다) 꼬리를 0으로 둔 같은 페이지를 같은 bgid로 다시 등록한다.
    ///
    /// 꼬리를 되돌려 거두지 않는다. 커널은 머리를 자기 쪽에만 두고 꼬리와의 차이로 남은 수를 세므로, 장부가
    /// 하나라도 어긋나면 커널이 엉뚱한 항목을 읽는다. 등록을 풀지 못하면 커널이 그 버퍼를 아직 쓸 수 있으므로
    /// 거두지 않고 그대로 둔다. 다시 등록하지 못하면 그 오류를 돌려준다(그 그룹은 더 받을 수 없다).
    pub(crate) fn withdraw(&mut self, ring: &IoUring, pool: &Pool, bgid: u16) -> io::Result<()> {
        let flags = self.flags;
        let entry = self.rings[bgid as usize].as_mut().expect("live group ring");
        debug_assert_eq!(entry.armed, 0);
        if ring.submitter().unregister_buf_ring(bgid).is_err() {
            return Ok(());
        }
        pool.reclaim(bgid);
        entry.inring = 0;
        entry.partial = 0;
        entry.tail = 0;
        // SAFETY: 등록을 풀었으므로 커널은 이 페이지를 읽지 않는다. 첫 항목에 겹친 꼬리를 0으로 둔다.
        unsafe { BufRingEntry::publish_tail(entry.page.as_ptr(), 0) };
        // SAFETY: add에서 만든 페이지 경계의 매핑이고 RING_ENTRIES개 항목 크기다. 꼬리가 0이라 커널이 꺼낼 항목이
        // 없다. 매핑은 해제(`retire`, `release_all`)가 등록을 푼 뒤에만 푼다.
        // 다시 등록이 실패하는 것은 커널 메모리 할당 실패뿐이라 복구 경로를 두지 않는다(그 오류로 스레드가 끝난다).
        unsafe {
            ring.submitter().register_buf_ring_with_flags(
                entry.page.as_ptr() as u64,
                RING_ENTRIES,
                bgid,
                flags,
            )
        }
    }

    /// 그룹이 없어졌다. 걸린 받기가 없으면 곧바로 해제하고 `true`를 돌려준다. 있으면 마지막 받기가 끝날 때
    /// 해제한다([`retire`](Rings::retire)).
    pub(crate) fn remove_group(&mut self, ring: &IoUring, pool: &Pool, group: Group) -> bool {
        let bgid = self.bgid(group);
        let entry = self.get_mut(bgid);
        entry.retiring = true;
        if entry.armed == 0 {
            self.retire(ring, pool, bgid);
            return true;
        }
        false
    }

    /// 없어진 그룹의 묶음을 해제한다: 등록을 풀고, 묶음 안 버퍼를 빈 줄로 돌려받고, 페이지를 풀고 bgid를
    /// 돌려준다. 등록을 풀지 못하면 커널이 그 페이지와 버퍼를 아직 읽을 수 있으므로 둘 다 일부러 남긴다.
    pub(crate) fn retire(&mut self, ring: &IoUring, pool: &Pool, bgid: u16) {
        let entry = self.rings[bgid as usize].take().expect("live group ring");
        debug_assert!(entry.retiring && entry.armed == 0);
        #[cfg(test)]
        super::run::UNREGISTERS.with(|count| count.set(count.get() + 1));
        if ring.submitter().unregister_buf_ring(bgid).is_err() {
            pool.leak();
            return;
        }
        pool.reclaim(bgid);
        // SAFETY: add에서 같은 길이로 만든 매핑이고, 등록을 풀었으므로 커널이 더 읽지 않는다.
        unsafe { libc::munmap(entry.page.as_ptr().cast(), PAGE_LEN) };
        self.free.push(bgid);
    }

    /// 링을 버릴 때(걸린 요청이 모두 끝난 뒤) 살아 있는 묶음을 모두 해제한다. 실패하면 `false`이고 그 페이지는
    /// 남긴다.
    pub(crate) fn release_all(&mut self, ring: &IoUring) -> bool {
        let mut all = true;
        for (bgid, entry) in self.rings.iter_mut().enumerate() {
            let Some(entry) = entry.take() else {
                continue;
            };
            if ring.submitter().unregister_buf_ring(bgid as u16).is_err() {
                all = false;
                continue;
            }
            // SAFETY: add에서 같은 길이로 만든 매핑이고, 등록을 풀었으므로 커널이 더 읽지 않는다.
            unsafe { libc::munmap(entry.page.as_ptr().cast(), PAGE_LEN) };
        }
        all
    }
}
