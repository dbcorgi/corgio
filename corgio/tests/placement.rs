//! 스레드를 CPU에 고정하는 설정(`Placement`): 잘못된 설정은 시작 전에 거절되고, 고정한 스레드는 그 CPU에서만
//! 돌며, 고정하지 못한 스레드는 고정되지 않은 채로 돈다.

use corgio::{Builder, Context, Handler, Id, Placement, Ready};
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

    fn ready(&mut self, _cx: &mut Context<'_, u32>, _id: Id, _ready: Ready) {}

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

// 고정에 실패한 스레드도 돌아야 한다. 메시지를 보내 처리되는지 보고, 그 스레드의 `Context::cpu`도 본다.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn assert_runs_unpinned(cpu: usize) {
    let (tx, rx) = mpsc::channel();
    let runtime = Builder::new()
        .placement(Placement::Cpus(vec![cpu]))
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
        assert_runs_unpinned(100_000);
    }
}

#[cfg(windows)]
#[test]
fn a_thread_is_pinned_to_cpu_zero() {
    use windows_sys::Win32::System::SystemInformation::GROUP_AFFINITY;
    use windows_sys::Win32::System::Threading::{GetCurrentThread, GetThreadGroupAffinity};

    // 핸들러를 만드는 함수 안에서 운영체제가 이 스레드에 준 친화도(그룹과 CPU 마스크)를 읽는다.
    // 고정이 그 전에 끝났어야 한다.
    let (seen_tx, seen_rx) = mpsc::channel();
    let (tx, _rx) = mpsc::channel();
    let runtime = Builder::new()
        .placement(Placement::Cpus(vec![0]))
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
    assert_eq!(runtime.cpus(), [Some(0)]);
    assert_eq!(seen_rx.recv().unwrap(), (true, 0, 1));
    runtime.stop();
    runtime.join().unwrap();
}

#[cfg(target_os = "macos")]
#[test]
fn pinning_is_not_supported_on_macos() {
    assert_runs_unpinned(0);
}
