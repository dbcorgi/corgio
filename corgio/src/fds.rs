use std::io;

/// Grows the current Linux file descriptor table to at least `slots` entries.
///
/// Call once before starting any threads that share the table, including before starting the
/// first runtime. The runtime never calls this automatically. Linux can round up the allocation.
/// This does not reserve descriptors, open connections or change `RLIMIT_NOFILE`. Repeating
/// the call is safe. Zero is a no-op on all platforms.
///
/// # Errors
///
/// A nonzero request returns [`Unsupported`](io::ErrorKind::Unsupported) outside Linux.
/// On Linux a count above the soft limit or an unrepresentable descriptor number returns
/// [`InvalidInput`](io::ErrorKind::InvalidInput). Other errors, including opening `/dev/null`
/// or duplicating its descriptor, are returned to the caller.
pub fn preallocate_fds(slots: usize) -> io::Result<()> {
    let Some(last) = slots.checked_sub(1) else {
        return Ok(());
    };
    grow(last)
}

#[cfg(not(target_os = "linux"))]
fn grow(_: usize) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
fn grow(last: usize) -> io::Result<()> {
    use std::fs::File;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

    let target = RawFd::try_from(last).map_err(|_| io::ErrorKind::InvalidInput)?;
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit writes only to the supplied live, writable structure.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } < 0 {
        return Err(io::Error::last_os_error());
    }
    if last >= limit.rlim_cur as usize {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    // An occupied last slot proves capacity, including when no higher fd is available.
    // SAFETY: F_GETFD takes no additional argument and only queries the descriptor number.
    if unsafe { libc::fcntl(target, libc::F_GETFD) } >= 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() != Some(libc::EBADF) {
        return Err(error);
    }
    let file = File::open("/dev/null")?;
    if file.as_raw_fd() >= target {
        return Ok(());
    }
    // SAFETY: file remains live; F_DUPFD_CLOEXEC takes an int and never replaces an open fd.
    let fd = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_DUPFD_CLOEXEC, target) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the successful duplication returned a new descriptor owned solely by this call.
    drop(unsafe { OwnedFd::from_raw_fd(fd) });
    Ok(())
}
