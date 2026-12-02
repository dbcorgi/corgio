//! 스레드를 CPU 하나에 고정한다.
//!
//! CPU 고정은 OS의 시스템 콜(Linux의 `sched_setaffinity`, Windows의 `SetThreadGroupAffinity`)로만 할 수
//! 있고, 표준 라이브러리에도 `mio`에도 그 안전한 감싸개가 없다. 그래서 이 크레이트에서 `unsafe`는 이
//! 모듈과 CPU 배치를 읽는 [`topology`](crate::topology)에만 있다. 밖으로는 안전한 함수
//! [`pin_current_thread`] 하나만 내놓는다.

#![allow(unsafe_code)]

use std::io;

/// 부른 스레드를 `cpu`번 CPU에만 돌게 고정한다. 번호를 매기는 법은
/// [`Placement`](crate::Placement)에 적혀 있다.
///
/// 번호가 이 OS가 다룰 수 있는 범위 밖이면 OS를 부르지 않고 `InvalidInput`을, 고정을 지원하지 않는
/// OS에서는 `Unsupported`를 돌려준다.
#[cfg(target_os = "linux")]
pub(crate) fn pin_current_thread(cpu: usize) -> io::Result<()> {
    use std::mem;

    let setsize = libc::CPU_SETSIZE as usize;
    if cpu >= setsize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("cpu {cpu} is not below CPU_SETSIZE ({setsize})"),
        ));
    }
    // SAFETY: cpu_set_t는 정수 배열일 뿐이라 0으로 채운 값이 올바른 빈 집합이다(CPU_ZERO와 같다).
    let mut set: libc::cpu_set_t = unsafe { mem::zeroed() };
    // SAFETY: cpu가 CPU_SETSIZE보다 작음을 위에서 확인했으므로 집합 안의 비트 하나만 켠다.
    unsafe { libc::CPU_SET(cpu, &mut set) };
    // SAFETY: set은 살아 있는 cpu_set_t이고 그 크기를 그대로 넘긴다. 커널은 읽기만 한다. pid 0은 부른
    // 스레드다.
    let result = unsafe { libc::sched_setaffinity(0, mem::size_of::<libc::cpu_set_t>(), &set) };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// 부른 스레드를 `cpu`번 CPU에만 돌게 고정한다. 번호를 매기는 법은
/// [`Placement`](crate::Placement)에 적혀 있다.
///
/// 번호가 모든 프로세서 그룹을 넘으면 OS의 고정 함수를 부르지 않고 `InvalidInput`을 돌려준다.
#[cfg(windows)]
pub(crate) fn pin_current_thread(cpu: usize) -> io::Result<()> {
    use std::ptr;
    use windows_sys::Win32::System::SystemInformation::GROUP_AFFINITY;
    use windows_sys::Win32::System::Threading::{
        GetActiveProcessorCount, GetActiveProcessorGroupCount, GetCurrentThread,
        SetThreadGroupAffinity,
    };

    // SAFETY: 인자가 없고 값만 돌려주는 함수다.
    let groups = unsafe { GetActiveProcessorGroupCount() };
    let counts = (0..groups).map(|group| {
        // SAFETY: 값만 돌려주는 함수다. 없는 그룹이면 0을 돌려준다.
        unsafe { GetActiveProcessorCount(group) as usize }
    });
    let Some((group, number)) = locate(cpu, counts) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("cpu {cpu} is beyond the active processors of all {groups} processor groups"),
        ));
    };
    let affinity = GROUP_AFFINITY {
        Mask: 1 << number,
        Group: group,
        Reserved: [0; 3],
    };
    // SAFETY: GetCurrentThread는 부른 스레드를 가리키는 의사 핸들을 돌려주고 닫을 필요가 없다. affinity는
    // 이 호출 동안 살아 있는 GROUP_AFFINITY이고, 옛 값을 받지 않으므로 마지막 인자는 null이어도 된다.
    let set = unsafe { SetThreadGroupAffinity(GetCurrentThread(), &affinity, ptr::null_mut()) };
    if set != 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// 고정을 지원하지 않는 OS. 언제나 `Unsupported`를 돌려준다.
#[cfg(not(any(target_os = "linux", windows)))]
pub(crate) fn pin_current_thread(_cpu: usize) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "CPU pinning is not supported on this OS",
    ))
}

/// 프로세서 그룹을 그룹 순서대로 이어 붙여 센 번호 `cpu`를 (그룹, 그룹 안의 번호)로 바꾼다. `counts`는
/// 그룹마다 활성 프로세서의 수다. 모든 그룹을 넘는 번호면 `None`이다.
#[cfg(any(windows, test))]
fn locate(cpu: usize, counts: impl IntoIterator<Item = usize>) -> Option<(u16, usize)> {
    let mut first = 0;
    for (group, count) in counts.into_iter().enumerate() {
        if cpu < first + count {
            return Some((u16::try_from(group).ok()?, cpu - first));
        }
        first += count;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::locate;

    #[test]
    fn locate_concatenates_groups_in_order() {
        let counts = [64, 8, 32];
        assert_eq!(locate(0, counts), Some((0, 0)));
        assert_eq!(locate(63, counts), Some((0, 63)));
        assert_eq!(locate(64, counts), Some((1, 0)));
        assert_eq!(locate(71, counts), Some((1, 7)));
        assert_eq!(locate(72, counts), Some((2, 0)));
        assert_eq!(locate(103, counts), Some((2, 31)));
        assert_eq!(locate(104, counts), None);
    }

    #[test]
    fn locate_skips_empty_groups() {
        assert_eq!(locate(2, [2, 0, 4]), Some((2, 0)));
        assert_eq!(locate(0, []), None);
    }
}
