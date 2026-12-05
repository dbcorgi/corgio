//! The setting that pins threads to CPUs (`Placement`): an invalid setting is rejected before start, a pinned
//! thread runs only on its CPUs, and a thread that could not be pinned runs unpinned. Moved from the old
//! readiness-based tests (`tests/placement.rs`).

use corgio::{Builder, Completion, Context, Handler, Numa, Placement, Sock};
use std::io;
use std::sync::mpsc;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::time::Duration;

#[cfg(any(target_os = "linux", target_os = "macos"))]
const TIMEOUT: Duration = Duration::from_secs(10);

// A handler that returns each received number out of the runtime together with its own thread number and
// pinned CPU.
struct Reply(mpsc::Sender<(usize, Option<usize>, u32)>);

impl Handler for Reply {
    type Message = u32;

    fn accepted(&mut self, _cx: &mut Context<'_, u32>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, _cx: &mut Context<'_, u32>, _token: u64, _completion: Completion) {}

    fn message(&mut self, cx: &mut Context<'_, u32>, number: u32) {
        self.0.send((cx.thread(), cx.cpu(), number)).unwrap();
    }
}

fn start(builder: Builder) -> io::Result<corgio::Runtime<u32>> {
    let (tx, _rx) = mpsc::channel();
    builder.start(move |_cx| Reply(tx.clone()))
}

#[test]
fn invalid_cpu_lists_are_rejected_before_any_thread_starts() {
    for builder in [
        Builder::new().placement(Placement::Cpus(vec![])),
        Builder::new().placement(Placement::Cpus(vec![0, 1, 0])),
        Builder::new()
            .threads(2)
            .placement(Placement::Cpus(vec![0, 1, 2])),
    ] {
        let error = start(builder).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{error}");
    }
}

#[test]
fn unpinned_threads_report_no_cpu() {
    let runtime = start(Builder::new().threads(2)).unwrap();
    assert_eq!(runtime.cpus(), [None, None]);
    runtime.stop();
    runtime.join().unwrap();
}

// A thread that could not be pinned must still run. Sends a message to see that it is processed, and also checks
// that thread's `Context::cpu`.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn assert_runs_unpinned(placement: Placement) {
    let (tx, rx) = mpsc::channel();
    let runtime = Builder::new()
        .threads(1)
        .placement(placement)
        .start(move |_cx| Reply(tx.clone()))
        .unwrap();
    assert_eq!(runtime.cpus(), [None]);
    runtime.handle().send(0, 7).unwrap();
    assert_eq!(rx.recv_timeout(TIMEOUT).unwrap(), (0, None, 7));
    runtime.stop();
    runtime.join().unwrap();
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use std::fs;

    // The `Cpus_allowed_list` value in `/proc/.../status` (for example `0-3,6`).
    fn allowed_list(status_path: &str) -> String {
        let status = fs::read_to_string(status_path).unwrap();
        status
            .lines()
            .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
            .unwrap()
            .trim()
            .to_string()
    }

    // Expands a list in the form `0-3,6` into CPU numbers.
    fn parse_list(list: &str) -> Vec<usize> {
        let mut cpus = Vec::new();
        for part in list.split(',') {
            match part.split_once('-') {
                Some((first, last)) => {
                    cpus.extend(first.parse::<usize>().unwrap()..=last.parse().unwrap())
                }
                None => cpus.push(part.parse().unwrap()),
            }
        }
        cpus
    }

    #[test]
    fn pinned_threads_run_only_on_their_cpu() {
        let allowed = parse_list(&allowed_list("/proc/self/status"));
        // On a machine with only one CPU, only one thread is pinned.
        let cpus: Vec<usize> = allowed.into_iter().take(2).collect();

        // Inside the function that creates the handler, reads the list of CPUs this thread can run on. Pinning
        // must have finished before then.
        let (seen_tx, seen_rx) = mpsc::channel();
        let (tx, rx) = mpsc::channel();
        let runtime = Builder::new()
            .placement(Placement::Cpus(cpus.clone()))
            .start(move |cx| {
                let list = allowed_list("/proc/thread-self/status");
                seen_tx.send((cx.thread(), cx.cpu(), list)).unwrap();
                Reply(tx.clone())
            })
            .unwrap();
        let expected: Vec<Option<usize>> = cpus.iter().copied().map(Some).collect();
        assert_eq!(runtime.cpus(), expected);

        let mut seen: Vec<_> = (0..cpus.len())
            .map(|_| seen_rx.recv_timeout(TIMEOUT).unwrap())
            .collect();
        seen.sort();
        for (thread, &cpu) in cpus.iter().enumerate() {
            assert_eq!(seen[thread], (thread, Some(cpu), cpu.to_string()));
            runtime.handle().send(thread, 1).unwrap();
            assert_eq!(rx.recv_timeout(TIMEOUT).unwrap(), (thread, Some(cpu), 1));
        }
        runtime.stop();
        runtime.join().unwrap();
    }

    #[test]
    fn a_cpu_that_does_not_exist_leaves_the_thread_unpinned() {
        assert_runs_unpinned(Placement::Cpus(vec![100_000]));
    }

    // Starts with `Placement::Auto(numa)` (without setting the thread count when `threads` is None) and checks
    // that the thread count is `expected`. Where the CPU layout can be read, checks that every thread is pinned to
    // a different allowed CPU and runs only on it before the handler is created; where sysfs is hidden, checks
    // that no thread is pinned.
    fn assert_auto(numa: Numa, threads: Option<usize>, expected: usize) {
        let allowed = parse_list(&allowed_list("/proc/self/status"));
        let readable = std::path::Path::new(&format!(
            "/sys/devices/system/cpu/cpu{}/topology",
            allowed[0]
        ))
        .exists();
        let (seen_tx, seen_rx) = mpsc::channel();
        let (tx, _rx) = mpsc::channel();
        let mut builder = Builder::new().placement(Placement::Auto(numa));
        if let Some(threads) = threads {
            builder = builder.threads(threads);
        }
        let runtime = builder
            .start(move |cx| {
                let list = allowed_list("/proc/thread-self/status");
                seen_tx.send((cx.thread(), cx.cpu(), list)).unwrap();
                Reply(tx.clone())
            })
            .unwrap();
        assert_eq!(runtime.cpus().len(), expected);
        let mut seen: Vec<_> = (0..expected)
            .map(|_| seen_rx.recv_timeout(TIMEOUT).unwrap())
            .collect();
        seen.sort();
        if readable {
            let cpus: Vec<usize> = runtime.cpus().iter().map(|cpu| cpu.unwrap()).collect();
            assert!(cpus.iter().all(|cpu| allowed.contains(cpu)), "{cpus:?}");
            let mut distinct = cpus.clone();
            distinct.sort_unstable();
            distinct.dedup();
            assert_eq!(distinct.len(), cpus.len(), "{cpus:?}");
            for (thread, &cpu) in cpus.iter().enumerate() {
                assert_eq!(seen[thread], (thread, Some(cpu), cpu.to_string()));
            }
        } else {
            assert!(runtime.cpus().iter().all(Option::is_none));
            assert!(seen.iter().all(|(_, cpu, _)| cpu.is_none()));
        }
        runtime.stop();
        runtime.join().unwrap();
    }

    // On a machine with only one CPU, only one thread is pinned.
    fn two_or_fewer() -> usize {
        parse_list(&allowed_list("/proc/self/status")).len().min(2)
    }

    #[test]
    fn auto_fill_pins_threads_to_allowed_cpus() {
        assert_auto(Numa::Fill, Some(two_or_fewer()), two_or_fewer());
    }

    #[test]
    fn auto_interleave_pins_threads_to_allowed_cpus() {
        assert_auto(Numa::Interleave, Some(two_or_fewer()), two_or_fewer());
    }

    #[test]
    fn auto_without_threads_uses_the_smaller_of_allowed_cpus_and_available_parallelism() {
        let allowed = parse_list(&allowed_list("/proc/self/status")).len();
        let parallelism = std::thread::available_parallelism().unwrap().get();
        assert_auto(Numa::Fill, None, allowed.min(parallelism));
    }

    #[test]
    fn auto_rejects_more_threads_than_allowed_cpus() {
        let allowed = parse_list(&allowed_list("/proc/self/status"));
        let builder = Builder::new()
            .threads(allowed.len() + 1)
            .placement(Placement::Auto(Numa::Interleave));
        let error = start(builder).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{error}");
    }
}

// Inside the function that creates the handler, reads the affinity (group and CPU mask) the OS gave this thread
// and returns (`Runtime::cpus`, (whether the read succeeded, group, mask)). Pinning must have finished before
// then.
#[cfg(windows)]
fn pinned_affinity(placement: Placement) -> (Vec<Option<usize>>, (bool, u16, usize)) {
    use windows_sys::Win32::System::SystemInformation::GROUP_AFFINITY;
    use windows_sys::Win32::System::Threading::{GetCurrentThread, GetThreadGroupAffinity};

    let (seen_tx, seen_rx) = mpsc::channel();
    let (tx, _rx) = mpsc::channel();
    let runtime = Builder::new()
        .threads(1)
        .placement(placement)
        .start(move |_cx| {
            let mut affinity = GROUP_AFFINITY::default();
            // SAFETY: GetCurrentThread takes no arguments and always returns a pseudo handle for this thread.
            let thread = unsafe { GetCurrentThread() };
            // SAFETY: thread is the current thread's handle, and affinity is a writable GROUP_AFFINITY that lives
            // for the duration of this call.
            let ok = unsafe { GetThreadGroupAffinity(thread, &mut affinity) };
            seen_tx
                .send((ok != 0, affinity.Group, affinity.Mask))
                .unwrap();
            Reply(tx.clone())
        })
        .unwrap();
    let cpus = runtime.cpus().to_vec();
    let seen = seen_rx.recv().unwrap();
    runtime.stop();
    runtime.join().unwrap();
    (cpus, seen)
}

#[cfg(windows)]
#[test]
fn a_thread_is_pinned_to_cpu_zero() {
    let (cpus, seen) = pinned_affinity(Placement::Cpus(vec![0]));
    assert_eq!(cpus, [Some(0)]);
    assert_eq!(seen, (true, 0, 1));
}

#[cfg(windows)]
#[test]
fn auto_pins_the_thread_where_the_os_says() {
    use windows_sys::Win32::System::Threading::GetActiveProcessorCount;

    let (cpus, (ok, group, mask)) = pinned_affinity(Placement::Auto(Numa::Fill));
    assert!(ok);
    assert_eq!(mask.count_ones(), 1, "{mask:#x}");
    // Converts (group, number within the group) into a `Placement` number (the active processor count of the
    // preceding groups + the number within the group).
    let first: usize = (0..group)
        // SAFETY: The function only returns a value.
        .map(|group| unsafe { GetActiveProcessorCount(group) } as usize)
        .sum();
    assert_eq!(cpus, [Some(first + mask.trailing_zeros() as usize)]);
}

#[cfg(target_os = "macos")]
#[test]
fn pinning_is_not_supported_on_macos() {
    assert_runs_unpinned(Placement::Cpus(vec![0]));
}

#[cfg(target_os = "macos")]
#[test]
fn auto_runs_unpinned_on_macos() {
    assert_runs_unpinned(Placement::Auto(Numa::Fill));
    // It starts without setting the thread count, and no thread is pinned.
    let runtime = start(Builder::new().placement(Placement::Auto(Numa::Interleave))).unwrap();
    assert!(runtime.cpus().iter().all(Option::is_none));
    runtime.stop();
    runtime.join().unwrap();
}
