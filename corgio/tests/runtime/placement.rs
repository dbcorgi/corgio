//! 스레드를 CPU에 고정하는 설정(`Placement`): 잘못된 설정은 시작 전에 거절되고, 고정한 스레드는 그 CPU에서만
//! 돌며, 고정하지 못한 스레드는 고정되지 않은 채로 돈다. 옛 준비 방식 테스트(`tests/placement.rs`)에서 옮겼다.

use corgio::{Builder, Completion, Context, Handler, Numa, Placement, Sock};
use std::io;
use std::sync::mpsc;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::time::Duration;

#[cfg(any(target_os = "linux", target_os = "macos"))]
const TIMEOUT: Duration = Duration::from_secs(10);

// 받은 수를 자기 스레드 번호, 고정된 CPU와 함께 런타임 밖으로 돌려주는 핸들러.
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

// 고정하지 못한 스레드도 돌아야 한다. 메시지를 보내 처리되는지 보고, 그 스레드의 `Context::cpu`도 본다.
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

    // `/proc/.../status`의 `Cpus_allowed_list` 값(예: `0-3,6`).
    fn allowed_list(status_path: &str) -> String {
        let status = fs::read_to_string(status_path).unwrap();
        status
            .lines()
            .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
            .unwrap()
            .trim()
            .to_string()
    }

    // `0-3,6` 꼴의 목록을 CPU 번호들로 푼다.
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
        // CPU가 하나뿐인 환경에서는 스레드 하나만 고정해 본다.
        let cpus: Vec<usize> = allowed.into_iter().take(2).collect();

        // 핸들러를 만드는 함수 안에서 이 스레드가 돌 수 있는 CPU 목록을 읽는다. 고정이 그 전에 끝났어야 한다.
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

    // `Placement::Auto(numa)`로 띄워(`threads`가 None이면 스레드 수를 정하지 않고), 스레드 수가 `expected`인지
    // 본다. CPU 배치를 읽을 수 있는 환경이면 모든 스레드가 허용된 서로 다른 CPU에 고정됐고 핸들러를 만들기
    // 전에 그 CPU에만 돌게 됐는지를, sysfs가 가려진 환경이면 어느 스레드도 고정되지 않았는지를 본다.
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

    // CPU가 하나뿐인 환경에서는 스레드 하나만 고정해 본다.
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

// 핸들러를 만드는 함수 안에서 운영체제가 이 스레드에 준 친화도(그룹과 CPU 마스크)를 읽어
// (`Runtime::cpus`, (읽기에 성공했나, 그룹, 마스크))를 돌려준다. 고정이 그 전에 끝났어야 한다.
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
            // SAFETY: GetCurrentThread는 인자가 없고 늘 이 스레드를 가리키는 가짜 핸들을 돌려준다.
            let thread = unsafe { GetCurrentThread() };
            // SAFETY: thread는 지금 스레드의 핸들이고, affinity는 이 호출 동안 살아 있는 쓸 수 있는
            // GROUP_AFFINITY다.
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
    // (그룹, 그룹 안의 번호)를 `Placement`의 번호(앞선 그룹들의 활성 프로세서 수 + 그룹 안의 번호)로 바꾼다.
    let first: usize = (0..group)
        // SAFETY: 값만 돌려주는 함수다.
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
    // 스레드 수를 정하지 않아도 시작되고, 어느 스레드도 고정되지 않는다.
    let runtime = start(Builder::new().placement(Placement::Auto(Numa::Interleave))).unwrap();
    assert!(runtime.cpus().iter().all(Option::is_none));
    runtime.stop();
    runtime.join().unwrap();
}
