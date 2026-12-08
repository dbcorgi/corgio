//! Pins a thread to one CPU.
//!
//! CPU pinning can be done only with OS system calls (`sched_setaffinity` on Linux, `SetThreadGroupAffinity` on
//! Windows), and neither the standard library nor `mio` has a safe wrapper for them. So this module uses `unsafe`
//! for those calls, like [`topology`](crate::topology), which reads the CPU layout, and the Linux and macOS buffer
//! memory (`mem`). It exposes only one safe function, [`pin_current_thread`].

#![allow(unsafe_code)]

use std::io;

/// Pins the calling thread to run only on CPU number `cpu`. How CPUs are numbered is described in
/// [`Placement`](crate::Placement).
///
/// Returns `InvalidInput` without calling the OS if the number is outside the range this OS can handle, and
/// `Unsupported` on an OS that does not support pinning.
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
    // SAFETY: cpu_set_t is just an array of integers, so a zero-filled value is a valid empty set (same as
    // CPU_ZERO).
    let mut set: libc::cpu_set_t = unsafe { mem::zeroed() };
    // SAFETY: cpu was checked above to be smaller than CPU_SETSIZE, so this sets only one bit inside the set.
    unsafe { libc::CPU_SET(cpu, &mut set) };
    // SAFETY: set is a live cpu_set_t and its size is passed as is. The kernel only reads it. pid 0 is the
    // calling thread.
    let result = unsafe { libc::sched_setaffinity(0, mem::size_of::<libc::cpu_set_t>(), &set) };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Pins the calling thread to run only on CPU number `cpu`. How CPUs are numbered is described in
/// [`Placement`](crate::Placement).
///
/// Returns `InvalidInput` without calling the OS's pinning function if the number is beyond all processor
/// groups.
#[cfg(windows)]
pub(crate) fn pin_current_thread(cpu: usize) -> io::Result<()> {
    use std::ptr;
    use windows_sys::Win32::System::SystemInformation::GROUP_AFFINITY;
    use windows_sys::Win32::System::Threading::{
        GetActiveProcessorCount, GetActiveProcessorGroupCount, GetCurrentThread,
        SetThreadGroupAffinity,
    };

    // SAFETY: A function with no arguments that only returns a value.
    let groups = unsafe { GetActiveProcessorGroupCount() };
    let counts = (0..groups).map(|group| {
        // SAFETY: A function that only returns a value. It returns 0 for a group that does not exist.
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
    // SAFETY: GetCurrentThread returns a pseudo handle to the calling thread that need not be closed. affinity
    // is a GROUP_AFFINITY that lives for this call, and the old value is not requested, so the last argument
    // may be null.
    let set = unsafe { SetThreadGroupAffinity(GetCurrentThread(), &affinity, ptr::null_mut()) };
    if set != 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// An OS that does not support pinning. Always returns `Unsupported`.
#[cfg(not(any(target_os = "linux", windows)))]
pub(crate) fn pin_current_thread(_cpu: usize) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "CPU pinning is not supported on this OS",
    ))
}

/// Converts `cpu`, a number counted across the processor groups joined in group order, into (group, number
/// within the group). `counts` is the number of active processors per group. `None` if the number is beyond
/// all groups.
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
