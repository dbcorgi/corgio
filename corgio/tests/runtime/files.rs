//! Files: opening (create, create_new, a missing file), writing at offsets, syncing a file and a directory,
//! closing, dead numbers, one request per file, fairness between files, and stopping with a write pending. On
//! Linux the file thread is found by its name in `/proc` to check its CPU pinning.
//!
//! The tests take turns: the Linux test finds the file thread by the name `corgio-0-file`, and another test's
//! file thread must not be running then. Each test cleans up its temporary directory.

use crate::common::{runtime_panic, Seen, Server, TIMEOUT};
use corgio::{Builder, Completion, Context, FileOptions, Handler, Sock};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Mutex, MutexGuard};
use std::thread;

// The file tests run one at a time, so that the Linux test sees only its own `corgio-0-file` thread.
static FILE_TESTS: Mutex<()> = Mutex::new(());

fn files_test() -> MutexGuard<'static, ()> {
    FILE_TESTS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// A temporary directory of one test, removed when it is dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> TempDir {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "corgio-file-{}-{name}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        TempDir(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

// The options that create a file and cut it to length 0.
fn create() -> FileOptions {
    FileOptions {
        create: true,
        truncate: true,
        ..FileOptions::default()
    }
}

// Opens `path` with `create` and returns the number, checking its token.
fn open(server: &Server, path: &Path, token: u64) -> corgio::FileId {
    let path = path.to_path_buf();
    server.call(0, move |_, cx| cx.open_file(path, create(), token));
    match server.next() {
        Seen::Opened(received, Ok(file)) if received == token => file,
        other => panic!("expected Opened for token {token}, got {other:?}"),
    }
}

/// Catches a write that lands at the wrong offset, a close that loses unwritten bytes, completions delivered out
/// of order or with another request's token, and a `Written` that does not hand the request's bytes back.
#[test]
fn open_write_sync_close_lands_the_bytes_at_their_offsets() {
    let _guard = files_test();
    let dir = TempDir::new("basic");
    let path = dir.path().join("file");
    let server = Server::with(Builder::new().threads(1));

    let file = open(&server, &path, 1);

    server.call(0, move |_, cx| {
        cx.write_file(file, 0, b"hello ".to_vec(), 2)
    });
    match server.next() {
        Seen::Written(2, Ok(6), bytes) => assert_eq!(bytes, b"hello "),
        other => panic!("expected Written for token 2, got {other:?}"),
    }

    server.call(0, move |_, cx| cx.write_file(file, 6, b"world".to_vec(), 3));
    match server.next() {
        Seen::Written(3, Ok(5), bytes) => assert_eq!(bytes, b"world"),
        other => panic!("expected Written for token 3, got {other:?}"),
    }

    server.call(0, move |_, cx| cx.sync_file(file, 4));
    assert!(matches!(server.next(), Seen::Synced(4, Ok(()))));

    server.call(0, move |_, cx| cx.close_file(file, 5));
    assert!(matches!(server.next(), Seen::Done(5, Ok(()))));

    server.runtime.stop();
    server.runtime.join().unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"hello world");
}

/// Catches a `create_new` that quietly opens an existing file, and a missing file opened without `create` that
/// gets a number instead of `NotFound`.
#[test]
fn create_new_refuses_an_existing_file_and_a_missing_file_without_create_is_not_found() {
    let _guard = files_test();
    let dir = TempDir::new("errors");
    let existing = dir.path().join("existing");
    let missing = dir.path().join("missing");
    fs::write(&existing, b"x").unwrap();
    let server = Server::with(Builder::new().threads(1));

    let path = existing.clone();
    server.call(0, move |_, cx| {
        cx.open_file(
            path,
            FileOptions {
                create_new: true,
                ..FileOptions::default()
            },
            1,
        )
    });
    match server.next() {
        Seen::Opened(1, Err(error)) => assert_eq!(error.kind(), io::ErrorKind::AlreadyExists),
        other => panic!("expected AlreadyExists for token 1, got {other:?}"),
    }

    let path = missing.clone();
    server.call(0, move |_, cx| {
        cx.open_file(path, FileOptions::default(), 2)
    });
    match server.next() {
        Seen::Opened(2, Err(error)) => assert_eq!(error.kind(), io::ErrorKind::NotFound),
        other => panic!("expected NotFound for token 2, got {other:?}"),
    }

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches a request on a closed file number that still reaches the file thread, a `Written` that loses the bytes
/// it was given, and a `close_file` of a dead number that does not answer `NotFound`.
#[test]
fn requests_on_a_closed_file_number_end_with_not_found() {
    let _guard = files_test();
    let dir = TempDir::new("dead");
    let path = dir.path().join("file");
    let server = Server::with(Builder::new().threads(1));
    let file = open(&server, &path, 1);

    server.call(0, move |_, cx| cx.close_file(file, 2));
    assert!(matches!(server.next(), Seen::Done(2, Ok(()))));

    server.call(0, move |_, cx| cx.write_file(file, 0, b"data".to_vec(), 3));
    match server.next() {
        Seen::Written(3, Err(error), bytes) => {
            assert_eq!(error.kind(), io::ErrorKind::NotFound);
            assert_eq!(bytes, b"data");
        }
        other => panic!("expected Written(Err(NotFound)) for token 3, got {other:?}"),
    }

    server.call(0, move |_, cx| cx.sync_file(file, 4));
    match server.next() {
        Seen::Synced(4, Err(error)) => assert_eq!(error.kind(), io::ErrorKind::NotFound),
        other => panic!("expected Synced(Err(NotFound)) for token 4, got {other:?}"),
    }

    server.call(0, move |_, cx| cx.close_file(file, 5));
    match server.next() {
        Seen::Done(5, Err(error)) => assert_eq!(error.kind(), io::ErrorKind::NotFound),
        other => panic!("expected Done(Err(NotFound)) for token 5, got {other:?}"),
    }

    server.runtime.stop();
    server.runtime.join().unwrap();
}

// What `Twice` asks of its file while the file's write is pending.
#[derive(Clone, Copy, Debug)]
enum Second {
    Write,
    Sync,
    Close,
}

// A handler that, as soon as its file's open completes, sends a write and then a second request on the file.
struct Twice(Second);

impl Handler for Twice {
    type Message = ();

    fn accepted(&mut self, _cx: &mut Context<'_, ()>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, cx: &mut Context<'_, ()>, _token: u64, completion: Completion) {
        if let Completion::Opened(Ok(file)) = completion {
            cx.write_file(file, 0, vec![1], 1);
            match self.0 {
                Second::Write => cx.write_file(file, 0, vec![2], 2),
                Second::Sync => cx.sync_file(file, 2),
                Second::Close => cx.close_file(file, 2),
            }
        }
    }
}

/// Catches a write, a sync, or a close that is accepted while a write is still pending on the file instead of
/// panicking.
#[test]
fn a_second_request_before_the_first_completion_panics() {
    let _guard = files_test();
    for (second, method) in [
        (Second::Write, "write_file"),
        (Second::Sync, "sync_file"),
        (Second::Close, "close_file"),
    ] {
        let dir = TempDir::new("pending");
        let path = dir.path().join("file");
        let runtime = Builder::new()
            .threads(1)
            .start(move |cx| {
                cx.open_file(path.clone(), create(), 0);
                Twice(second)
            })
            .unwrap();
        let message = runtime_panic(runtime);
        assert!(
            message.contains(&format!(
                "{method}: a request is already pending on this file"
            )),
            "{second:?}: {message}"
        );
    }
}

// A handler that opens two files, writes to both, and writes to the second again when the completion of the
// first file's write arrives: before the completion of the second file's write is delivered.
struct Early(Vec<corgio::FileId>);

impl Handler for Early {
    type Message = ();

    fn accepted(&mut self, _cx: &mut Context<'_, ()>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
        match completion {
            Completion::Opened(Ok(file)) => {
                self.0.push(file);
                if let [first, second] = self.0[..] {
                    cx.write_file(first, 0, vec![1], 1);
                    cx.write_file(second, 0, vec![2], 2);
                    // Gives the file thread time to finish both, so that both results are collected in the
                    // same round and the second completion waits behind the first.
                    thread::sleep(std::time::Duration::from_millis(100));
                }
            }
            Completion::Written(..) if token == 1 => cx.write_file(self.0[1], 1, vec![3], 3),
            _ => {}
        }
    }
}

/// Catches a file that takes a request again as soon as the file thread finished the one before, instead of when
/// that one's completion is delivered: the panic would then depend on timing.
#[test]
fn a_request_before_the_previous_completion_is_delivered_panics() {
    let _guard = files_test();
    let dir = TempDir::new("early");
    let (a, b) = (dir.path().join("a"), dir.path().join("b"));
    let runtime = Builder::new()
        .threads(1)
        .start(move |cx| {
            cx.open_file(a.clone(), create(), 10);
            cx.open_file(b.clone(), create(), 11);
            Early(Vec::new())
        })
        .unwrap();
    let message = runtime_panic(runtime);
    assert!(
        message.contains("write_file: a request is already pending on this file"),
        "{message}"
    );
}

// A handler that makes the next request on its file from inside the delivery of the one before: write, sync,
// close. It reports the close's result.
struct Chain {
    file: Option<corgio::FileId>,
    closed: mpsc::Sender<io::Result<()>>,
}

impl Handler for Chain {
    type Message = ();

    fn accepted(&mut self, _cx: &mut Context<'_, ()>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, cx: &mut Context<'_, ()>, _token: u64, completion: Completion) {
        match completion {
            Completion::Opened(Ok(file)) => {
                self.file = Some(file);
                cx.write_file(file, 0, b"chain".to_vec(), 1);
            }
            Completion::Written(Ok(_), _) => cx.sync_file(self.file.unwrap(), 2),
            Completion::Synced(Ok(())) => cx.close_file(self.file.unwrap(), 3),
            Completion::Done(result) => self.closed.send(result).unwrap(),
            other => panic!("unexpected completion: {other:?}"),
        }
    }
}

/// Catches a file that still counts its request as pending while that request's completion is being delivered,
/// so the handler could not make the next request from there.
#[test]
fn the_next_request_can_be_made_from_the_completion_of_the_one_before() {
    let _guard = files_test();
    let dir = TempDir::new("chain");
    let path = dir.path().join("file");
    let opened = path.clone();
    let (closed, done) = mpsc::channel();
    let runtime = Builder::new()
        .threads(1)
        .start(move |cx| {
            cx.open_file(opened.clone(), create(), 0);
            Chain {
                file: None,
                closed: closed.clone(),
            }
        })
        .unwrap();
    done.recv_timeout(TIMEOUT).unwrap().unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"chain");
    runtime.stop();
    runtime.join().unwrap();
}

// The size of the large write of the fairness test: 256 turns of the file thread, so the small write sent right
// after it arrives long before the large one ends.
const LARGE: usize = 16 * 1024 * 1024;

/// Catches a file thread that runs a large write to the end before any other file's request, instead of giving
/// each file a turn.
#[test]
fn a_small_write_to_another_file_finishes_before_a_large_write() {
    let _guard = files_test();
    let dir = TempDir::new("fairness");
    let server = Server::with(Builder::new().threads(1));
    let a = open(&server, &dir.path().join("a"), 1);
    let b = open(&server, &dir.path().join("b"), 2);

    server.call(0, move |_, cx| {
        cx.write_file(a, 0, vec![7; LARGE], 3);
        cx.write_file(b, 0, vec![9], 4);
    });

    match server.next() {
        Seen::Written(4, Ok(1), bytes) => assert_eq!(bytes, vec![9]),
        other => panic!("expected the small write first, got {other:?}"),
    }
    match server.next() {
        Seen::Written(3, Ok(n), bytes) => {
            assert_eq!(n, LARGE);
            assert_eq!(bytes.len(), n);
        }
        other => panic!("expected the large write next, got {other:?}"),
    }

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches a `sync_dir` that fails because the directory is opened or synced like a file.
#[test]
fn sync_dir_succeeds_on_a_directory() {
    let _guard = files_test();
    let dir = TempDir::new("syncdir");
    let path = dir.path().to_path_buf();
    let server = Server::with(Builder::new().threads(1));

    server.call(0, move |_, cx| cx.sync_dir(path, 1));
    assert!(matches!(server.next(), Seen::Synced(1, Ok(()))));

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches a runtime that waits forever at stop because the file thread does not end while a write is pending.
#[test]
fn stopping_with_a_write_pending_joins() {
    let _guard = files_test();
    let dir = TempDir::new("stop");
    let path = dir.path().join("big");
    let server = Server::with(Builder::new().threads(1));
    let file = open(&server, &path, 1);

    server.call(0, move |_, cx| {
        cx.write_file(file, 0, vec![3; 8 * 1024 * 1024], 2)
    });
    server.runtime.stop();
    let (joined, join) = mpsc::channel();
    thread::spawn(move || {
        let _ = joined.send(server.runtime.join());
    });
    join.recv_timeout(TIMEOUT)
        .expect("join did not return: the file thread did not end")
        .unwrap();
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use corgio::Placement;
    use std::time::Instant;

    // The CPUs this process may run on, from `/proc/self/status`.
    fn process_cpus() -> Vec<usize> {
        let status = fs::read_to_string("/proc/self/status").unwrap();
        let list = status
            .lines()
            .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
            .unwrap()
            .trim();
        parse_list(list)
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

    // The CPUs of the thread named `corgio-0-file`, if it is running.
    fn file_thread_cpus() -> Option<Vec<usize>> {
        for entry in fs::read_dir("/proc/self/task").unwrap() {
            let tid = entry.unwrap().file_name();
            let tid = tid.to_str().unwrap();
            let Ok(comm) = fs::read_to_string(format!("/proc/self/task/{tid}/comm")) else {
                continue;
            };
            if comm.trim() != "corgio-0-file" {
                continue;
            }
            let status = fs::read_to_string(format!("/proc/self/task/{tid}/status")).unwrap();
            let list = status
                .lines()
                .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
                .unwrap()
                .trim();
            return Some(parse_list(list));
        }
        None
    }

    /// Catches a file thread that runs with the process's CPUs instead of the loop thread's CPU: one started
    /// from another thread than the pinned loop thread. On Linux a thread started by the loop thread inherits
    /// its CPU, so this does not tell whether the file thread also pins itself (which Windows needs).
    #[test]
    fn the_file_thread_is_pinned_to_the_threads_cpu() {
        let _guard = files_test();
        let cpu = process_cpus()[0];
        let dir = TempDir::new("pin");
        let path = dir.path().join("file");
        let server = Server::with(
            Builder::new()
                .threads(1)
                .placement(Placement::Cpus(vec![cpu])),
        );
        server.call(0, move |_, cx| cx.open_file(path, create(), 1));
        match server.next() {
            Seen::Opened(1, Ok(_)) => {}
            other => panic!("expected Opened for token 1, got {other:?}"),
        }

        let deadline = Instant::now() + TIMEOUT;
        loop {
            if file_thread_cpus() == Some(vec![cpu]) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the file thread did not take the loop thread's CPU"
            );
        }

        server.runtime.stop();
        server.runtime.join().unwrap();
    }
}
