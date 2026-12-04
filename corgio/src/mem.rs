//! Linux·macOS의 버퍼 메모리: 버퍼 `Sizes::count`개를 담는 익명 mmap 한 덩어리. 두 길의 풀이 쓴다.
//!
//! 주소 공간은 처음에 모두 잡고, 실제 메모리는 버퍼에 처음 쓸 때 붙는다. 쓰지 않는 버퍼의 메모리는
//! [`release`](BufMem::release)로 OS에 돌려준다.
//!
//! - Linux: `MADV_DONTNEED`. 익명 사적 매핑이라 돌려준 버퍼를 다시 쓰면 0으로 채운 새 페이지가 붙는다.
//! - macOS: `MADV_FREE_REUSABLE`(실패하면 `MADV_DONTNEED`). 메모리가 없는 버퍼를 다시 꺼낼 때
//!   [`reuse`](BufMem::reuse)가 `MADV_FREE_REUSE`를 불러 커널의 셈을 맞춘다. 줄어드는 것은 Activity Monitor가
//!   보여 주는 메모리(phys_footprint)이고, `ps`의 RSS는 줄지 않는다. 돌려준 버퍼의 내용은 바로 지워지지 않을 수
//!   있다. Go 런타임(`runtime/mem_darwin.go`), mimalloc(`prim/unix/prim.c`), Chromium PartitionAlloc이 같은 짝을
//!   쓴다.
//!
//! 버퍼마다 빌림 셀(`RefCell<()>`)을 두어 같은 버퍼를 겹쳐 빌리면 패닉한다. 버퍼의 주소([`ptr`](BufMem::ptr))를
//! 커널에 넘기는 쪽(io_uring 길의 받기 묶음)은 그 버퍼가 커널 몫인 동안 빌리지도 돌려주지도 않는다
//! (`uring::pool`이 버퍼의 자리를 보고 지킨다).

use crate::buf::Sizes;
use std::cell::{Cell, Ref, RefCell, RefMut};
use std::io;
use std::ptr::{self, NonNull};

pub(crate) struct BufMem {
    // mmap의 시작. 버퍼 `bid`는 `bid * buffer`부터다.
    base: NonNull<u8>,
    // 버퍼 하나의 바이트.
    buffer: usize,
    // 버퍼마다 빌림 셀. `get`은 공유로, `get_mut`은 혼자 빌린다.
    cells: Box<[RefCell<()>]>,
    // 커널이 이 메모리를 아직 쓸 수 있다. 그러면 매핑을 남긴다.
    leaked: Cell<bool>,
}

/// 이 시스템의 페이지 바이트.
pub(crate) fn page_size() -> usize {
    // SAFETY: 인자만 받는 호출이다.
    let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    usize::try_from(size).expect("sysconf(_SC_PAGESIZE)")
}

impl BufMem {
    /// 버퍼 메모리의 주소 공간을 잡는다. 잡지 못하면 그 OS 오류다.
    pub(crate) fn new(sizes: Sizes) -> io::Result<BufMem> {
        // SAFETY: 주소를 주지 않은 익명 매핑이라 기존 메모리를 건드리지 않는다. 실패는 MAP_FAILED로 본다.
        let addr = unsafe {
            libc::mmap(
                ptr::null_mut(),
                sizes.count * sizes.buffer,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if addr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(BufMem {
            base: NonNull::new(addr.cast::<u8>()).expect("mmap returned null"),
            buffer: sizes.buffer,
            cells: sizes.bids().map(|_| RefCell::new(())).collect(),
            leaked: Cell::new(false),
        })
    }

    fn len(&self) -> usize {
        self.cells.len() * self.buffer
    }

    /// 버퍼 `bid`의 시작 주소.
    pub(crate) fn ptr(&self, bid: u16) -> *mut u8 {
        assert!(
            (bid as usize) < self.cells.len(),
            "buffer {bid} out of range"
        );
        // SAFETY: bid < count라 매핑 안이다.
        unsafe { self.base.as_ptr().add(bid as usize * self.buffer) }
    }

    /// 버퍼 `bid`가 빌려져 있지 않은가.
    pub(crate) fn unborrowed(&self, bid: u16) -> bool {
        self.cells[bid as usize].try_borrow_mut().is_ok()
    }

    /// 버퍼 `bid`의 `[start, end)`를 공유로 빌린다. 같은 버퍼를 `get_mut`으로 빌리고 있으면 패닉한다. 빌림은 그
    /// 범위만 준다: io_uring 길의 INC에서는 커널이 같은 버퍼의 뒤쪽에 아직 쓴다.
    pub(crate) fn get(&self, bid: u16, start: usize, end: usize) -> Ref<'_, [u8]> {
        assert!(
            start <= end && end <= self.buffer,
            "range out of the buffer"
        );
        // SAFETY: start <= 버퍼 크기라 그 버퍼 안이다.
        let (base, len) = (unsafe { self.ptr(bid).add(start) }, end - start);
        Ref::map(self.cells[bid as usize].borrow(), |_| {
            // SAFETY: 매핑 안의 버퍼 하나의 범위다. 같은 버퍼를 혼자 빌리는 일은 셀이 막는다. 커널이 쓰는 범위는
            // 이것을 부르지 않는다(모듈 문서).
            unsafe { std::slice::from_raw_parts(base, len) }
        })
    }

    /// 버퍼 `bid`의 `[start, end)`를 혼자 빌린다. 같은 버퍼를 이미 빌리고 있으면 패닉한다.
    pub(crate) fn get_mut(&self, bid: u16, start: usize, end: usize) -> RefMut<'_, [u8]> {
        assert!(
            start <= end && end <= self.buffer,
            "range out of the buffer"
        );
        // SAFETY: start <= 버퍼 크기라 그 버퍼 안이다.
        let (base, len) = (unsafe { self.ptr(bid).add(start) }, end - start);
        RefMut::map(self.cells[bid as usize].borrow_mut(), |_| {
            // SAFETY: 매핑 안의 버퍼 하나의 범위다. 같은 버퍼를 겹쳐 빌리는 일은 셀이 막는다. 커널이 쓰는 범위는
            // 이것을 부르지 않는다(모듈 문서).
            unsafe { std::slice::from_raw_parts_mut(base, len) }
        })
    }

    /// 버퍼 `bid`의 메모리를 OS에 돌려준다(Linux `MADV_DONTNEED`, macOS `MADV_FREE_REUSABLE` 또는 그것이 실패하면
    /// `MADV_DONTNEED`). 실패하면 마지막 `madvise`의 오류다. 빌림이 살아 있으면 패닉한다.
    pub(crate) fn release(&self, bid: u16) -> io::Result<()> {
        assert!(self.unborrowed(bid), "buffer {bid} released while borrowed");
        #[cfg(target_os = "linux")]
        let released = self.advise(bid, libc::MADV_DONTNEED);
        #[cfg(target_os = "macos")]
        let released =
            self.advise(bid, libc::MADV_FREE_REUSABLE) || self.advise(bid, libc::MADV_DONTNEED);
        if released {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    /// 메모리가 없는 버퍼 `bid`를 다시 쓰기 전에 부른다. macOS는 `MADV_FREE_REUSE`로 커널의 셈을 맞춘다(돌려준
    /// 적이 없는 버퍼에는 아무 일도 하지 않는다). Linux는 할 일이 없다.
    pub(crate) fn reuse(&self, bid: u16) {
        #[cfg(target_os = "macos")]
        self.advise(bid, libc::MADV_FREE_REUSE);
        #[cfg(target_os = "linux")]
        let _ = bid;
    }

    // 버퍼 `bid`의 범위에 `madvise`를 부른다. 성공하면 `true`다.
    fn advise(&self, bid: u16, advice: libc::c_int) -> bool {
        // SAFETY: 매핑 안의 버퍼 하나다. 부르는 쪽(`release`, `reuse`)은 빌림이 없고 커널 몫이 아닌 빈 버퍼에만
        // 부른다(모듈 문서). 돌려준 범위는 다음에 닿을 때 새 페이지(Linux는 0으로 채운 것)가 되거나 내용이 남으며,
        // 어느 쪽이든 매핑은 그대로라 읽고 쓰기는 안전하다.
        unsafe { libc::madvise(self.ptr(bid).cast(), self.buffer, advice) == 0 }
    }

    /// 커널이 이 메모리에 쓸 수 있으므로 매핑을 일부러 남긴다(io_uring 길의 링이 묶음 등록을 풀지 못했을 때).
    #[cfg(all(target_os = "linux", feature = "uring"))]
    pub(crate) fn leak(&self) {
        self.leaked.set(true);
    }

    /// 실제 메모리가 붙은 바이트(시험 빌드). `mincore`로 상주 페이지를 센다.
    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn resident(&self) -> usize {
        let page = page_size();
        let mut pages = vec![0u8; self.len().div_ceil(page)];
        // SAFETY: 매핑 전체이고 `pages`는 페이지마다 한 바이트다.
        let result =
            unsafe { libc::mincore(self.base.as_ptr().cast(), self.len(), pages.as_mut_ptr()) };
        assert_eq!(result, 0, "mincore: {}", io::Error::last_os_error());
        pages.iter().filter(|&&page| page & 1 != 0).count() * page
    }
}

impl Drop for BufMem {
    fn drop(&mut self) {
        if self.leaked.get() {
            return;
        }
        // SAFETY: new에서 같은 길이로 만든 매핑이다. io_uring 길에서는 링의 Drop이 걸린 요청을 다 끝내고 모든
        // 묶음의 등록을 푼 뒤에 버려지고, 풀지 못했으면 `leak`이 매핑을 남긴다. 그래서 커널은 이 메모리를 더
        // 쓰지 않는다.
        unsafe { libc::munmap(self.base.as_ptr().cast(), self.len()) };
    }
}

/// 이 프로세스의 phys_footprint(Activity Monitor가 보여 주는 메모리, 바이트). `proc_pid_rusage`의
/// `RUSAGE_INFO_V2`로 읽는다(macOS 시험 빌드).
#[cfg(all(test, target_os = "macos"))]
pub(crate) fn phys_footprint() -> u64 {
    let mut info = std::mem::MaybeUninit::<libc::rusage_info_v2>::zeroed();
    // SAFETY: `info`는 `RUSAGE_INFO_V2`가 채우는 구조체 하나만큼의 자리다.
    let result = unsafe {
        libc::proc_pid_rusage(
            libc::getpid(),
            libc::RUSAGE_INFO_V2,
            info.as_mut_ptr().cast(),
        )
    };
    assert_eq!(result, 0, "proc_pid_rusage: {}", io::Error::last_os_error());
    // SAFETY: 호출이 성공해 구조체를 채웠다.
    unsafe { info.assume_init() }.ri_phys_footprint
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use super::{phys_footprint, BufMem};
    use crate::buf::Sizes;

    // 잡는 결함: 돌려줄 때 `MADV_FREE_REUSABLE`을 쓰지 않아 phys_footprint가 줄지 않는다, 다시 쓸 때
    // `MADV_FREE_REUSE`를 부르지 않아 다시 쓴 메모리가 phys_footprint에 잡히지 않는다(커널의 셈이 틀어진다).
    #[test]
    fn released_memory_leaves_the_footprint_and_reuse_brings_it_back() {
        const MIB: u64 = 1 << 20;
        let sizes = Sizes::new(16 << 10, 64 << 10, 64 << 20).unwrap();
        let mem = BufMem::new(sizes).unwrap();
        for bid in sizes.bids() {
            mem.get_mut(bid, 0, sizes.buffer).fill(0xa5);
        }
        let written = phys_footprint();
        for bid in sizes.bids() {
            mem.release(bid)
                .unwrap_or_else(|error| panic!("buffer {bid}: {error}"));
        }
        let released = phys_footprint();
        for bid in sizes.bids().take(sizes.count / 2) {
            mem.reuse(bid);
            mem.get_mut(bid, 0, sizes.buffer).fill(0x5a);
        }
        let reused = phys_footprint();
        eprintln!(
            "phys_footprint: written {} MiB, released {} MiB, half reused {} MiB",
            written / MIB,
            released / MIB,
            reused / MIB
        );
        assert!(
            written.saturating_sub(released) >= 32 * MIB,
            "releasing 64 MiB left the footprint at {released} from {written}"
        );
        assert!(
            reused.saturating_sub(released) >= 16 * MIB,
            "reusing 32 MiB moved the footprint from {released} to {reused}"
        );
    }
}
