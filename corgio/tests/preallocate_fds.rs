use corgio::preallocate_fds;
use std::io::ErrorKind;

#[cfg(not(target_os = "linux"))]
#[test]
fn only_zero_is_portable() {
    preallocate_fds(0).unwrap();
    assert_eq!(
        preallocate_fds(1).unwrap_err().kind(),
        ErrorKind::Unsupported
    );
}

// Separate integration test process: lowering its soft limit cannot affect other tests.
#[cfg(target_os = "linux")]
#[test]
fn grows_without_reserving_or_replacing_descriptors() {
    use std::fs::{self, File};
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    fn capacity() -> usize {
        fs::read_to_string("/proc/self/status")
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("FDSize:"))
            .unwrap()
            .trim()
            .parse()
            .unwrap()
    }
    fn count() -> usize {
        fs::read_dir("/proc/self/fd").unwrap().count()
    }
    fn limits() -> libc::rlimit {
        let mut r = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: r is writable for the duration of the call.
        assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut r) }, 0);
        r
    }
    let mut r = limits();
    r.rlim_cur = r.rlim_cur.min(65_535);
    // SAFETY: the kernel reads a valid rlimit; only this test process is affected.
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &r) }, 0);
    let n = r.rlim_cur as usize;
    let before = (capacity(), count());
    preallocate_fds(0).unwrap();
    for invalid in [n + 1, usize::MAX] {
        assert_eq!(
            preallocate_fds(invalid).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    assert_eq!((capacity(), count()), before);
    preallocate_fds(n).unwrap();
    let after = (capacity(), count());
    eprintln!("(FDSize, open including probe): {before:?} -> {after:?}, limit {n}");
    assert!(after.0 >= n);
    assert_eq!(after.1, before.1);
    preallocate_fds(n).unwrap();
    assert_eq!((capacity(), count()), after);

    let file = File::open("/dev/zero").unwrap();
    let last = (n - 1) as i32;
    // SAFETY: file is live and the returned descriptor is newly allocated.
    let raw = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_DUPFD_CLOEXEC, last) };
    assert_eq!(raw, last);
    let occupied = unsafe { OwnedFd::from_raw_fd(raw) };
    let path = format!("/proc/self/fd/{}", occupied.as_raw_fd());
    preallocate_fds(n).unwrap();
    assert_eq!(
        fs::read_link(path).unwrap(),
        std::path::Path::new("/dev/zero")
    );
    drop((occupied, file));
    assert_eq!(count(), before.1);
    let current = limits();
    assert_eq!(
        (current.rlim_cur, current.rlim_max),
        (r.rlim_cur, r.rlim_max)
    );
}
