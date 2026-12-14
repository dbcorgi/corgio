//! Files: opening (create, create_new, a missing file, a non-blocking open), writing at offsets, reading at offsets,
//! the offset limit, syncing a file and a directory, asking the OS about an open file and about a path, closing,
//! dead numbers, one request per file, fairness between files, stopping with a write or a read pending, joining
//! while the file thread is in a call that does not return, a request made after the stop, results while
//! completions wait round after round, and a panic while the file thread is in a call.
//! On Linux the file thread is found by its name in `/proc` to check its CPU pinning.
//!
//! The tests take turns: the Linux test finds the file thread by the name `corgio-0-file`, and another test's
//! file thread must not be running then. Each test cleans up its temporary directory.

use crate::common::{Seen, Server, TIMEOUT};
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

// The options that create a file for writing and cut it to length 0.
fn create() -> FileOptions {
    FileOptions {
        write: true,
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

// Opens `path` with `options` and returns the number, checking its token.
fn open_with(server: &Server, path: &Path, options: FileOptions, token: u64) -> corgio::FileId {
    let path = path.to_path_buf();
    server.call(0, move |_, cx| cx.open_file(path, options, token));
    match server.next() {
        Seen::Opened(received, Ok(file)) if received == token => file,
        other => panic!("expected Opened for token {token}, got {other:?}"),
    }
}

// The options that open an existing file for reading only.
fn read_only() -> FileOptions {
    FileOptions {
        read: true,
        ..FileOptions::default()
    }
}

// Asks about the open file and returns what the OS reports, checking the token.
fn stat_file(server: &Server, file: corgio::FileId, token: u64) -> fs::Metadata {
    server.call(0, move |_, cx| cx.stat_file(file, token).unwrap());
    match server.next() {
        Seen::Stat(received, Ok(metadata)) if received == token => *metadata,
        other => panic!("expected Stat for token {token}, got {other:?}"),
    }
}

// Asks about the file at `path` and returns what the OS reports, checking the token.
fn stat_path(server: &Server, path: &Path, token: u64) -> fs::Metadata {
    let path = path.to_path_buf();
    server.call(0, move |_, cx| cx.stat_path(path, token));
    match server.next() {
        Seen::Stat(received, Ok(metadata)) if received == token => *metadata,
        other => panic!("expected Stat for token {token}, got {other:?}"),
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
        cx.write_file(file, 0, b"hello ".to_vec(), 2).unwrap()
    });
    match server.next() {
        Seen::Written(2, Ok(6), bytes) => assert_eq!(bytes, b"hello "),
        other => panic!("expected Written for token 2, got {other:?}"),
    }

    server.call(0, move |_, cx| {
        cx.write_file(file, 6, b"world".to_vec(), 3).unwrap()
    });
    match server.next() {
        Seen::Written(3, Ok(5), bytes) => assert_eq!(bytes, b"world"),
        other => panic!("expected Written for token 3, got {other:?}"),
    }

    server.call(0, move |_, cx| cx.sync_file(file, 4).unwrap());
    assert!(matches!(server.next(), Seen::Synced(4, Ok(()))));

    server.call(0, move |_, cx| cx.close_file(file, 5).unwrap());
    assert!(matches!(server.next(), Seen::Done(5, Ok(()))));

    server.runtime.stop();
    server.runtime.join().unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"hello world");
}

/// Catches a read that ignores the offset, returns another request's token, or does not hand the buffer back.
#[test]
fn read_file_returns_the_bytes_at_the_offset() {
    let _guard = files_test();
    let dir = TempDir::new("read-offset");
    let path = dir.path().join("file");
    fs::write(&path, b"0123456789").unwrap();
    let server = Server::with(Builder::new().threads(1));
    let file = open_with(&server, &path, read_only(), 1);

    server.call(0, move |_, cx| {
        cx.read_file(file, 3, vec![0; 4], 2).unwrap()
    });
    match server.next() {
        Seen::Read(2, Ok(4), buffer) => assert_eq!(buffer, b"3456"),
        other => panic!("expected Read for token 2, got {other:?}"),
    }

    server.call(0, move |_, cx| {
        cx.read_file(file, 0, vec![0; 10], 3).unwrap()
    });
    match server.next() {
        Seen::Read(3, Ok(10), buffer) => assert_eq!(buffer, b"0123456789"),
        other => panic!("expected Read for token 3, got {other:?}"),
    }

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches a read at the end of the file that fails, waits forever, or reports more bytes than the file has.
#[test]
fn a_read_that_reaches_the_end_of_the_file_reports_the_bytes_it_got() {
    let _guard = files_test();
    let dir = TempDir::new("read-end");
    let path = dir.path().join("file");
    fs::write(&path, b"abcdef").unwrap();
    let server = Server::with(Builder::new().threads(1));
    let file = open_with(&server, &path, read_only(), 1);

    server.call(0, move |_, cx| {
        cx.read_file(file, 4, vec![9; 8], 2).unwrap()
    });
    match server.next() {
        Seen::Read(2, Ok(2), buffer) => {
            assert_eq!(buffer.len(), 8);
            assert_eq!(&buffer[..2], b"ef");
            assert_eq!(&buffer[2..], [9; 6]);
        }
        other => panic!("expected Read for token 2, got {other:?}"),
    }

    server.call(0, move |_, cx| {
        cx.read_file(file, 6, vec![9; 8], 3).unwrap()
    });
    match server.next() {
        Seen::Read(3, Ok(0), buffer) => assert_eq!(buffer, vec![9; 8]),
        other => panic!("expected Read for token 3, got {other:?}"),
    }

    server.call(0, move |_, cx| {
        cx.read_file(file, 100, vec![9; 8], 4).unwrap()
    });
    match server.next() {
        Seen::Read(4, Ok(0), _) => {}
        other => panic!("expected Read for token 4, got {other:?}"),
    }

    server.call(0, move |_, cx| {
        cx.read_file(file, 0, Vec::new(), 5).unwrap()
    });
    match server.next() {
        Seen::Read(5, Ok(0), buffer) => assert!(buffer.is_empty()),
        other => panic!("expected Read for token 5, got {other:?}"),
    }

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches a read longer than one turn of the file thread that repeats or skips bytes where its slices meet.
#[test]
fn a_large_read_returns_every_byte_in_order() {
    let _guard = files_test();
    const SIZE: usize = 1024 * 1024 + 123;
    let dir = TempDir::new("read-large");
    let path = dir.path().join("file");
    let content: Vec<u8> = (0..SIZE).map(|i| (i % 251) as u8).collect();
    fs::write(&path, &content).unwrap();
    let server = Server::with(Builder::new().threads(1));
    let file = open_with(&server, &path, read_only(), 1);

    server.call(0, move |_, cx| {
        cx.read_file(file, 0, vec![0; SIZE], 2).unwrap()
    });
    match server.next() {
        Seen::Read(2, Ok(n), buffer) => {
            assert_eq!(n, SIZE);
            assert!(buffer == content, "the bytes differ");
        }
        other => panic!("expected Read for token 2, got {other:?}"),
    }

    server.call(0, move |_, cx| {
        cx.read_file(file, 70_000, vec![0; 100_000], 3).unwrap()
    });
    match server.next() {
        Seen::Read(3, Ok(100_000), buffer) => {
            assert!(buffer == content[70_000..170_000], "the bytes differ");
        }
        other => panic!("expected Read for token 3, got {other:?}"),
    }

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches a file opened for both that cannot do one of them, and a read that does not see a completed write.
#[test]
fn written_bytes_are_read_back_through_the_same_file() {
    let _guard = files_test();
    let dir = TempDir::new("read-back");
    let path = dir.path().join("file");
    let server = Server::with(Builder::new().threads(1));
    let file = open_with(
        &server,
        &path,
        FileOptions {
            read: true,
            write: true,
            create: true,
            truncate: true,
            ..FileOptions::default()
        },
        1,
    );

    server.call(0, move |_, cx| {
        cx.write_file(file, 0, b"hello world".to_vec(), 2).unwrap()
    });
    match server.next() {
        Seen::Written(2, Ok(11), _) => {}
        other => panic!("expected Written for token 2, got {other:?}"),
    }

    server.call(0, move |_, cx| {
        cx.read_file(file, 6, vec![0; 5], 3).unwrap()
    });
    match server.next() {
        Seen::Read(3, Ok(5), buffer) => assert_eq!(buffer, b"world"),
        other => panic!("expected Read for token 3, got {other:?}"),
    }

    server.call(0, move |_, cx| cx.close_file(file, 4).unwrap());
    assert!(matches!(server.next(), Seen::Done(4, Ok(()))));

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches a request on a file not opened for it that panics, hangs, or succeeds instead of ending with an
/// error and handing its buffer back.
#[test]
fn reading_a_write_only_file_and_writing_a_read_only_file_fail() {
    let _guard = files_test();
    let dir = TempDir::new("wrong-mode");
    let path = dir.path().join("file");
    fs::write(&path, b"data").unwrap();
    let server = Server::with(Builder::new().threads(1));
    let a = open_with(
        &server,
        &path,
        FileOptions {
            write: true,
            ..FileOptions::default()
        },
        1,
    );

    server.call(0, move |_, cx| cx.read_file(a, 0, vec![7; 4], 2).unwrap());
    match server.next() {
        Seen::Read(2, Err(_), buffer) => assert_eq!(buffer.len(), 4),
        other => panic!("expected Read(Err) for token 2, got {other:?}"),
    }

    let b = open_with(&server, &path, read_only(), 3);
    server.call(0, move |_, cx| {
        cx.write_file(b, 0, b"x".to_vec(), 4).unwrap()
    });
    match server.next() {
        Seen::Written(4, Err(_), bytes) => assert_eq!(bytes, b"x"),
        other => panic!("expected Written(Err) for token 4, got {other:?}"),
    }

    server.runtime.stop();
    server.runtime.join().unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"data");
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
                write: true,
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
        cx.open_file(
            path,
            FileOptions {
                write: true,
                ..FileOptions::default()
            },
            2,
        )
    });
    match server.next() {
        Seen::Opened(2, Err(error)) => assert_eq!(error.kind(), io::ErrorKind::NotFound),
        other => panic!("expected NotFound for token 2, got {other:?}"),
    }

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches options that the documentation calls invalid but that open the file anyway.
#[test]
fn open_without_read_or_write_is_invalid_input() {
    let _guard = files_test();
    let dir = TempDir::new("options");
    let path = dir.path().join("file");
    fs::write(&path, b"x").unwrap();
    let server = Server::with(Builder::new().threads(1));

    let first = path.clone();
    server.call(0, move |_, cx| {
        cx.open_file(first, FileOptions::default(), 1)
    });
    match server.next() {
        Seen::Opened(1, Err(error)) => assert_eq!(error.kind(), io::ErrorKind::InvalidInput),
        other => panic!("expected InvalidInput for token 1, got {other:?}"),
    }

    let second = path.clone();
    server.call(0, move |_, cx| {
        cx.open_file(
            second,
            FileOptions {
                read: true,
                create: true,
                ..FileOptions::default()
            },
            2,
        )
    });
    match server.next() {
        Seen::Opened(2, Err(error)) => assert_eq!(error.kind(), io::ErrorKind::InvalidInput),
        other => panic!("expected InvalidInput for token 2, got {other:?}"),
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

    server.call(0, move |_, cx| cx.close_file(file, 2).unwrap());
    assert!(matches!(server.next(), Seen::Done(2, Ok(()))));

    server.call(0, move |_, cx| {
        cx.write_file(file, 0, b"data".to_vec(), 3).unwrap()
    });
    match server.next() {
        Seen::Written(3, Err(error), bytes) => {
            assert_eq!(error.kind(), io::ErrorKind::NotFound);
            assert_eq!(bytes, b"data");
        }
        other => panic!("expected Written(Err(NotFound)) for token 3, got {other:?}"),
    }

    server.call(0, move |_, cx| {
        cx.read_file(file, 0, vec![5; 3], 6).unwrap()
    });
    match server.next() {
        Seen::Read(6, Err(error), buffer) => {
            assert_eq!(error.kind(), io::ErrorKind::NotFound);
            assert_eq!(buffer, vec![5; 3]);
        }
        other => panic!("expected Read(Err(NotFound)) for token 6, got {other:?}"),
    }

    server.call(0, move |_, cx| cx.sync_file(file, 4).unwrap());
    match server.next() {
        Seen::Synced(4, Err(error)) => assert_eq!(error.kind(), io::ErrorKind::NotFound),
        other => panic!("expected Synced(Err(NotFound)) for token 4, got {other:?}"),
    }

    server.call(0, move |_, cx| cx.stat_file(file, 7).unwrap());
    match server.next() {
        Seen::Stat(7, Err(error)) => assert_eq!(error.kind(), io::ErrorKind::NotFound),
        other => panic!("expected Stat(Err(NotFound)) for token 7, got {other:?}"),
    }

    server.call(0, move |_, cx| cx.close_file(file, 5).unwrap());
    match server.next() {
        Seen::Done(5, Err(error)) => assert_eq!(error.kind(), io::ErrorKind::NotFound),
        other => panic!("expected Done(Err(NotFound)) for token 5, got {other:?}"),
    }

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches a write or a read that would end past the largest file offset (`i64::MAX`) and is given to the OS,
/// loses its buffer, or leaves the file unavailable for the next request, and a limit that also ends a request ending
/// exactly at it with `InvalidInput`.
#[test]
fn a_write_or_a_read_past_the_largest_offset_is_invalid_input() {
    let _guard = files_test();
    let dir = TempDir::new("offset-limit");
    let path = dir.path().join("file");
    let server = Server::with(Builder::new().threads(1));
    let file = open_with(
        &server,
        &path,
        FileOptions {
            read: true,
            write: true,
            create: true,
            truncate: true,
            ..FileOptions::default()
        },
        1,
    );
    const LIMIT: u64 = i64::MAX as u64;

    // Three bytes from each of these offsets end past the limit; from the last one by a single byte.
    for (at, offset) in [u64::MAX, u64::MAX - 2, LIMIT + 1, LIMIT, LIMIT - 2]
        .into_iter()
        .enumerate()
    {
        let token = 10 + 2 * at as u64;
        server.call(0, move |_, cx| {
            cx.write_file(file, offset, b"abc".to_vec(), token).unwrap()
        });
        match server.next() {
            Seen::Written(received, Err(error), bytes) if received == token => {
                assert_eq!(
                    error.kind(),
                    io::ErrorKind::InvalidInput,
                    "write at {offset}"
                );
                assert_eq!(bytes, b"abc");
            }
            other => panic!("expected Written(Err(InvalidInput)) at {offset}, got {other:?}"),
        }

        let token = token + 1;
        server.call(0, move |_, cx| {
            cx.read_file(file, offset, vec![5; 3], token).unwrap()
        });
        match server.next() {
            Seen::Read(received, Err(error), buffer) if received == token => {
                assert_eq!(
                    error.kind(),
                    io::ErrorKind::InvalidInput,
                    "read at {offset}"
                );
                assert_eq!(buffer, vec![5; 3]);
            }
            other => panic!("expected Read(Err(InvalidInput)) at {offset}, got {other:?}"),
        }
    }

    // A request that ends exactly at the limit is within it. It is empty, so it ends without a call to the OS.
    server.call(0, move |_, cx| {
        cx.read_file(file, LIMIT, Vec::new(), 2).unwrap()
    });
    assert!(matches!(server.next(), Seen::Read(2, Ok(0), _)));
    server.call(0, move |_, cx| {
        cx.write_file(file, LIMIT, Vec::new(), 3).unwrap()
    });
    assert!(matches!(server.next(), Seen::Written(3, Ok(0), _)));

    // The requests that ended for their offset left no request pending: the file takes a write and a read.
    server.call(0, move |_, cx| {
        cx.write_file(file, 0, b"ok".to_vec(), 4).unwrap()
    });
    assert!(matches!(server.next(), Seen::Written(4, Ok(2), _)));
    server.call(0, move |_, cx| {
        cx.read_file(file, 0, vec![0; 2], 5).unwrap()
    });
    match server.next() {
        Seen::Read(5, Ok(2), buffer) => assert_eq!(buffer, b"ok"),
        other => panic!("expected Read for token 5, got {other:?}"),
    }

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches a write longer than one turn of the file thread that puts a later slice at the wrong offset.
#[test]
fn a_large_write_lands_every_byte_in_order() {
    let _guard = files_test();
    const SIZE: usize = 200_000;
    let dir = TempDir::new("large-write");
    let path = dir.path().join("file");
    let content: Vec<u8> = (0..SIZE).map(|i| (i % 251) as u8).collect();
    let server = Server::with(Builder::new().threads(1));
    let file = open(&server, &path, 1);

    let bytes = content.clone();
    server.call(0, move |_, cx| cx.write_file(file, 5, bytes, 2).unwrap());
    match server.next() {
        Seen::Written(2, Ok(SIZE), _) => {}
        other => panic!("expected the whole write, got {other:?}"),
    }

    server.runtime.stop();
    server.runtime.join().unwrap();
    let on_disk = fs::read(&path).unwrap();
    assert_eq!(on_disk.len(), SIZE + 5);
    assert!(on_disk[5..] == content[..], "the bytes differ");
}

/// Catches `create` that cuts an existing file, and `truncate` that leaves its content.
#[test]
fn create_keeps_the_content_and_truncate_cuts_it() {
    let _guard = files_test();
    let dir = TempDir::new("options");
    let path = dir.path().join("file");
    fs::write(&path, b"content").unwrap();
    let server = Server::with(Builder::new().threads(1));

    let kept = FileOptions {
        write: true,
        create: true,
        ..FileOptions::default()
    };
    open_with(&server, &path, kept, 1);
    assert_eq!(fs::read(&path).unwrap(), b"content");

    let cut = FileOptions {
        write: true,
        truncate: true,
        ..FileOptions::default()
    };
    open_with(&server, &path, cut, 2);
    assert_eq!(fs::read(&path).unwrap(), b"");

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches a created file whose permissions are not the ones `FileOptions::mode` names.
#[cfg(unix)]
#[test]
fn a_created_file_has_the_mode_of_the_options() {
    use std::os::unix::fs::PermissionsExt;

    let _guard = files_test();
    let dir = TempDir::new("mode");
    let path = dir.path().join("file");
    let server = Server::with(Builder::new().threads(1));

    let options = FileOptions {
        write: true,
        create: true,
        mode: Some(0o600),
        ..FileOptions::default()
    };
    open_with(&server, &path, options, 1);
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );

    // The mode is kept when the open is also non-blocking.
    let other = dir.path().join("nonblocking");
    let options = FileOptions {
        nonblocking: true,
        ..options
    };
    open_with(&server, &other, options, 2);
    assert_eq!(
        fs::metadata(&other).unwrap().permissions().mode() & 0o777,
        0o600
    );

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches a `FileId` that still takes requests after `close_file` was called, before the close's completion.
#[test]
fn a_closed_number_is_dead_at_once() {
    let _guard = files_test();
    let dir = TempDir::new("dead-at-once");
    let path = dir.path().join("file");
    let server = Server::with(Builder::new().threads(1));
    let file = open(&server, &path, 1);

    server.call(0, move |_, cx| {
        cx.close_file(file, 2).unwrap();
        cx.write_file(file, 0, b"late".to_vec(), 3).unwrap();
    });
    // The write ends on the spot, so its completion comes before the close's.
    match server.next() {
        Seen::Written(3, Err(error), bytes) => {
            assert_eq!(error.kind(), io::ErrorKind::NotFound);
            assert_eq!(bytes, b"late");
        }
        other => panic!("expected the write's NotFound first, got {other:?}"),
    }
    assert!(matches!(server.next(), Seen::Done(2, Ok(()))));

    server.runtime.stop();
    server.runtime.join().unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"");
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
                cx.write_file(file, 0, b"chain".to_vec(), 1).unwrap();
            }
            Completion::Written(Ok(_), _) => cx.sync_file(self.file.unwrap(), 2).unwrap(),
            Completion::Synced(Ok(())) => cx.close_file(self.file.unwrap(), 3).unwrap(),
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

// What `Overlap` asks of its file first, with token 1.
#[derive(Clone, Copy, Debug)]
enum First {
    Write,
    Read,
    Sync,
    // A write and a read that end on the spot for their offset, but hold the file until their completion is
    // delivered.
    WritePastTheLimit,
    ReadPastTheLimit,
}

// What `Overlap` asks of its file, with token 2, while the first request is pending.
#[derive(Clone, Copy, Debug)]
enum Second {
    Write,
    Read,
    Sync,
    Close,
    // A write and a read past the offset limit: the pending request is looked at before the offset.
    WritePastTheLimit,
    ReadPastTheLimit,
}

// What `Overlap` saw.
#[derive(Debug, PartialEq)]
enum Overlapped {
    // A request made while the first was pending was refused, with what it handed back.
    Refused(Option<Vec<u8>>),
    // A request made while the first was pending was accepted.
    Accepted,
    // A completion other than the close's arrived for this token.
    Completed(u64),
    // A close's completion arrived for this token, with this error.
    Closed(u64, Option<io::ErrorKind>),
}

// A handler that, as soon as its file's open completes, makes a first request on the file, then a second and a
// sync while the first is pending, and closes the file when the first request's completion arrives.
struct Overlap {
    first: First,
    second: Second,
    file: Option<corgio::FileId>,
    seen: mpsc::Sender<Overlapped>,
}

impl Handler for Overlap {
    type Message = ();

    fn accepted(&mut self, _cx: &mut Context<'_, ()>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
        match completion {
            Completion::Opened(Ok(file)) => {
                self.file = Some(file);
                match self.first {
                    First::Write => cx.write_file(file, 0, vec![1], 1).unwrap(),
                    First::Read => cx.read_file(file, 0, vec![0; 1], 1).unwrap(),
                    First::Sync => cx.sync_file(file, 1).unwrap(),
                    First::WritePastTheLimit => cx.write_file(file, u64::MAX, vec![1], 1).unwrap(),
                    First::ReadPastTheLimit => cx.read_file(file, u64::MAX, vec![0; 1], 1).unwrap(),
                }
                let refused = match self.second {
                    Second::Write => cx
                        .write_file(file, 0, vec![2, 2], 2)
                        .map_err(|error| Some(error.0)),
                    Second::Read => cx
                        .read_file(file, 0, vec![3; 3], 2)
                        .map_err(|error| Some(error.0)),
                    Second::Sync => cx.sync_file(file, 2).map_err(|_| None),
                    Second::Close => cx.close_file(file, 2).map_err(|_| None),
                    Second::WritePastTheLimit => cx
                        .write_file(file, u64::MAX, vec![2, 2], 2)
                        .map_err(|error| Some(error.0)),
                    Second::ReadPastTheLimit => cx
                        .read_file(file, u64::MAX, vec![3; 3], 2)
                        .map_err(|error| Some(error.0)),
                };
                // The sync shows that the refusal left the first request pending.
                for refused in [refused, cx.sync_file(file, 4).map_err(|_| None)] {
                    let seen = match refused {
                        Ok(()) => Overlapped::Accepted,
                        Err(back) => Overlapped::Refused(back),
                    };
                    self.seen.send(seen).unwrap();
                }
            }
            Completion::Done(result) => {
                let closed = Overlapped::Closed(token, result.err().map(|error| error.kind()));
                self.seen.send(closed).unwrap();
            }
            _ => {
                self.seen.send(Overlapped::Completed(token)).unwrap();
                if token == 1 {
                    cx.close_file(self.file.unwrap(), 3).unwrap();
                }
            }
        }
    }
}

/// Catches a write, a read, a sync, or a close accepted while a request is pending on the file (a write, a read,
/// a sync, or a write or a read that ended on the spot for its offset); a second request past the offset limit
/// that ends with `InvalidInput` instead of being refused; a refusal that does not hand the buffer back, that
/// delivers a completion for its token, that ends the pending request, or that keeps the file from taking
/// requests afterwards; and a refused close that kills the number or is carried out.
#[test]
fn a_second_request_before_the_first_completion_is_refused() {
    let _guard = files_test();
    for first in [
        First::Write,
        First::Read,
        First::Sync,
        First::WritePastTheLimit,
        First::ReadPastTheLimit,
    ] {
        for second in [
            Second::Write,
            Second::Read,
            Second::Sync,
            Second::Close,
            Second::WritePastTheLimit,
            Second::ReadPastTheLimit,
        ] {
            let dir = TempDir::new("pending");
            let path = dir.path().join("file");
            let (seen, events) = mpsc::channel();
            let runtime = Builder::new()
                .threads(1)
                .start(move |cx| {
                    cx.open_file(
                        path.clone(),
                        FileOptions {
                            read: true,
                            write: true,
                            create: true,
                            ..FileOptions::default()
                        },
                        0,
                    );
                    Overlap {
                        first,
                        second,
                        file: None,
                        seen: seen.clone(),
                    }
                })
                .unwrap();
            let back = match second {
                Second::Write | Second::WritePastTheLimit => Some(vec![2, 2]),
                Second::Read | Second::ReadPastTheLimit => Some(vec![3; 3]),
                Second::Sync | Second::Close => None,
            };
            let expected = [
                Overlapped::Refused(back),
                Overlapped::Refused(None),
                Overlapped::Completed(1),
                // The close made from the first completion succeeded, so the number was alive and the file took
                // a request again.
                Overlapped::Closed(3, None),
            ];
            for event in expected {
                assert_eq!(
                    events.recv_timeout(TIMEOUT).unwrap(),
                    event,
                    "{first:?} then {second:?}"
                );
            }
            runtime.stop();
            runtime.join().unwrap();
            // Every handler is dropped by now, so this is everything that was left.
            let rest: Vec<Overlapped> = events.try_iter().collect();
            assert!(rest.is_empty(), "{first:?} then {second:?}: {rest:?}");
        }
    }
}

// A handler that opens two files (tokens 10 and 11), writes to the first, writes to the second or asks about it,
// and writes to the second again when the completion of the first file's write arrives: before the completion
// of the second file's request is delivered. It reports whether that write was refused.
struct Early {
    files: Vec<corgio::FileId>,
    // Whether the second file's request is a stat instead of a write.
    stat: bool,
    // A file opened after the two requests. The file thread takes its requests in order and each of them is one
    // turn of it, so once this file exists both have ended.
    marker: PathBuf,
    refused: mpsc::Sender<bool>,
}

impl Handler for Early {
    type Message = ();

    fn accepted(&mut self, _cx: &mut Context<'_, ()>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
        match completion {
            Completion::Opened(Ok(file)) if token != 12 => {
                self.files.push(file);
                if let [first, second] = self.files[..] {
                    cx.write_file(first, 0, vec![1], 1).unwrap();
                    if self.stat {
                        cx.stat_file(second, 2).unwrap();
                    } else {
                        cx.write_file(second, 0, vec![2], 2).unwrap();
                    }
                    // Waits here until the file thread has finished both, so that both results are collected
                    // in the same round and the second completion waits behind the first.
                    cx.open_file(self.marker.clone(), create(), 12);
                    let start = std::time::Instant::now();
                    while !self.marker.exists() {
                        assert!(
                            start.elapsed() < TIMEOUT,
                            "the file thread did not reach the marker"
                        );
                        thread::sleep(std::time::Duration::from_millis(1));
                    }
                }
            }
            Completion::Written(..) if token == 1 => {
                let refused = cx.write_file(self.files[1], 1, vec![3], 3).is_err();
                self.refused.send(refused).unwrap();
            }
            _ => {}
        }
    }
}

/// Catches a file that takes a request again as soon as the file thread finished the one before, instead of when
/// that one's completion is delivered: the refusal would then depend on timing. The request before is a write
/// in one run and a stat in the other.
#[test]
fn a_request_before_the_previous_completion_is_delivered_is_refused() {
    let _guard = files_test();
    for stat in [false, true] {
        let dir = TempDir::new("early");
        let (a, b) = (dir.path().join("a"), dir.path().join("b"));
        let marker = dir.path().join("marker");
        let (refused, answers) = mpsc::channel();
        let runtime = Builder::new()
            .threads(1)
            .start(move |cx| {
                cx.open_file(a.clone(), create(), 10);
                cx.open_file(b.clone(), create(), 11);
                Early {
                    files: Vec::new(),
                    stat,
                    marker: marker.clone(),
                    refused: refused.clone(),
                }
            })
            .unwrap();
        assert!(
            answers.recv_timeout(TIMEOUT).unwrap(),
            "the request was accepted (stat: {stat})"
        );
        runtime.stop();
        runtime.join().unwrap();
    }
}

// The size of the large request of the fairness tests: 256 turns of the file thread.
const LARGE: usize = 16 * 1024 * 1024;

/// A FIFO in a test's directory. Opening it for reading keeps the file thread in that call until something opens
/// it for writing. `release` does that, and so does the drop when the test fails first: a file thread left in the
/// open would outlive the test and could be taken for the next test's file thread. The runtime's join waits for
/// the call, so a test that does not test that wait must release the FIFO before joining.
#[cfg(unix)]
struct Fifo {
    path: PathBuf,
    writer: Option<fs::File>,
}

#[cfg(unix)]
impl Fifo {
    fn new(dir: &Path) -> Fifo {
        use std::os::unix::ffi::OsStrExt;
        let path = dir.join("fifo");
        let name = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
        // SAFETY: `name` is a NUL-terminated string that lives through the call.
        let made = unsafe { libc::mkfifo(name.as_ptr(), 0o600) };
        assert_eq!(made, 0, "mkfifo: {}", io::Error::last_os_error());
        Fifo { path, writer: None }
    }

    // Whether a reader is in the open of the FIFO (or has it open): a non-blocking open for writing succeeds only
    // then, and fails with ENXIO otherwise. A writer it opens is kept, which lets that open return.
    fn reader_waits(&mut self) -> bool {
        use std::os::unix::fs::OpenOptionsExt;
        match fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&self.path)
        {
            Ok(writer) => {
                self.writer = Some(writer);
                true
            }
            Err(error) => {
                assert_eq!(error.raw_os_error(), Some(libc::ENXIO), "{error}");
                false
            }
        }
    }

    // Lets the open that waits on the FIFO return. Opening for both reading and writing does not wait for the
    // other end, so this returns even when nothing waits.
    fn release(&mut self) {
        if self.writer.is_none() {
            self.writer = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&self.path)
                .ok();
        }
    }
}

#[cfg(unix)]
impl Drop for Fifo {
    fn drop(&mut self) {
        self.release();
    }
}

// Waits until the file thread that a test stopped waiting for (join_timeout) has ended, so that the Linux pinning
// test, which finds the thread by its name, does not find it. Elsewhere no test looks for the thread and the wait
// is a no-op.
#[cfg(all(unix, target_os = "linux"))]
fn wait_for_no_file_thread() {
    let deadline = std::time::Instant::now() + TIMEOUT;
    loop {
        let mut alive = false;
        for entry in fs::read_dir("/proc/self/task").unwrap() {
            let tid = entry.unwrap().file_name();
            let path = format!("/proc/self/task/{}/comm", tid.to_str().unwrap());
            let comm = fs::read_to_string(path).unwrap_or_default();
            alive |= comm.trim() == "corgio-0-file";
        }
        if !alive {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the file thread left by join_timeout did not end"
        );
        thread::sleep(std::time::Duration::from_millis(1));
    }
}

#[cfg(all(unix, not(target_os = "linux")))]
fn wait_for_no_file_thread() {}

/// Catches a file thread that runs a large write to the end before any other file's request, instead of giving
/// each file a turn. The file thread is held in the open of a FIFO until both requests are queued, so the order
/// does not depend on how the threads are scheduled.
#[cfg(unix)]
#[test]
fn a_small_write_to_another_file_finishes_before_a_large_write() {
    let _guard = files_test();
    let dir = TempDir::new("fairness");
    let server = Server::with(Builder::new().threads(1));
    let mut fifo = Fifo::new(dir.path());
    let a = open(&server, &dir.path().join("a"), 1);
    let b = open(&server, &dir.path().join("b"), 2);

    let held = fifo.path.clone();
    server.call(0, move |_, cx| {
        cx.open_file(held, read_only(), 5);
        cx.write_file(a, 0, vec![7; LARGE], 3).unwrap();
        cx.write_file(b, 0, vec![9], 4).unwrap();
    });
    fifo.release();

    assert!(matches!(server.next(), Seen::Opened(5, Ok(_))));
    match server.next() {
        Seen::Written(4, Ok(1), bytes) => assert_eq!(bytes, vec![9]),
        Seen::Written(3, ..) => panic!("the large write ended before the small write"),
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

/// Catches a file thread that runs a large read to the end before any other file's request. The file thread is
/// held in the open of a FIFO until both requests are queued, as in the test above.
#[cfg(unix)]
#[test]
fn a_small_write_to_another_file_finishes_before_a_large_read() {
    let _guard = files_test();
    let dir = TempDir::new("fairness-read");
    let server = Server::with(Builder::new().threads(1));
    let mut fifo = Fifo::new(dir.path());
    let a_path = dir.path().join("a");
    fs::write(&a_path, vec![7; LARGE]).unwrap();
    let a = open_with(&server, &a_path, read_only(), 1);
    let b = open(&server, &dir.path().join("b"), 2);

    let held = fifo.path.clone();
    server.call(0, move |_, cx| {
        cx.open_file(held, read_only(), 5);
        cx.read_file(a, 0, vec![0; LARGE], 3).unwrap();
        cx.write_file(b, 0, vec![9], 4).unwrap();
    });
    fifo.release();

    assert!(matches!(server.next(), Seen::Opened(5, Ok(_))));
    match server.next() {
        Seen::Written(4, Ok(1), _) => {}
        Seen::Read(3, ..) => panic!("the large read ended before the small write"),
        other => panic!("expected the small write first, got {other:?}"),
    }
    match server.next() {
        Seen::Read(3, Ok(n), buffer) => {
            assert_eq!(n, LARGE);
            assert!(buffer.iter().all(|&byte| byte == 7));
        }
        other => panic!("expected the large read next, got {other:?}"),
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

/// Catches a stat that reports a stale length or the wrong type, for an open file and for a path, and a missing
/// path that ends with anything but `NotFound`.
#[test]
fn stat_reports_the_length_and_the_type() {
    let _guard = files_test();
    let dir = TempDir::new("stat");
    let path = dir.path().join("file");
    let server = Server::with(Builder::new().threads(1));
    let file = open(&server, &path, 1);

    let empty = stat_file(&server, file, 2);
    assert!(empty.is_file());
    assert_eq!(empty.len(), 0);

    server.call(0, move |_, cx| {
        cx.write_file(file, 0, b"twelve bytes".to_vec(), 3).unwrap()
    });
    assert!(matches!(server.next(), Seen::Written(3, Ok(12), _)));
    assert_eq!(stat_file(&server, file, 4).len(), 12);

    let named = stat_path(&server, &path, 5);
    assert!(named.is_file());
    assert_eq!(named.len(), 12);
    assert!(stat_path(&server, dir.path(), 6).is_dir());

    let missing = dir.path().join("missing");
    server.call(0, move |_, cx| cx.stat_path(missing, 7));
    match server.next() {
        Seen::Stat(7, Err(error)) => assert_eq!(error.kind(), io::ErrorKind::NotFound),
        other => panic!("expected Stat(Err(NotFound)) for token 7, got {other:?}"),
    }

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches a path stat that does not start the file thread when it is the thread's first file request.
#[test]
fn a_path_stat_starts_the_file_thread() {
    let _guard = files_test();
    let dir = TempDir::new("statfirst");
    let server = Server::with(Builder::new().threads(1));

    assert!(stat_path(&server, dir.path(), 1).is_dir());

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches a stat that cannot tell a replaced file from the one that is open: after another file is renamed over
/// the path, the open file must keep its device and inode numbers and its length, and the path must report the
/// new file's.
#[cfg(unix)]
#[test]
fn stat_tells_a_replaced_path_from_the_open_file() {
    use std::os::unix::fs::MetadataExt;

    let _guard = files_test();
    let dir = TempDir::new("replaced");
    let path = dir.path().join("file");
    let server = Server::with(Builder::new().threads(1));
    let file = open(&server, &path, 1);
    server.call(0, move |_, cx| {
        cx.write_file(file, 0, b"twelve bytes".to_vec(), 2).unwrap()
    });
    assert!(matches!(server.next(), Seen::Written(2, Ok(12), _)));

    let opened = stat_file(&server, file, 3);
    let known = fs::metadata(&path).unwrap();
    assert_eq!((opened.dev(), opened.ino()), (known.dev(), known.ino()));
    let named = stat_path(&server, &path, 4);
    assert_eq!((named.dev(), named.ino()), (opened.dev(), opened.ino()));

    // A path stat reports the file a symbolic link names, not the link.
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&path, &link).unwrap();
    let linked = stat_path(&server, &link, 7);
    assert!(linked.is_file());
    assert_eq!(linked.ino(), opened.ino());

    // The first file stays open, so its inode number is not given to the new file.
    let other = dir.path().join("other");
    fs::write(&other, b"new").unwrap();
    fs::rename(&other, &path).unwrap();

    let named = stat_path(&server, &path, 5);
    assert_eq!(named.dev(), opened.dev());
    assert_ne!(named.ino(), opened.ino());
    assert_eq!(named.len(), 3);
    let still = stat_file(&server, file, 6);
    assert_eq!((still.dev(), still.ino()), (opened.dev(), opened.ino()));
    assert_eq!(still.len(), 12);

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches a stat that does not mark its file as taken, one that goes through while another request holds the
/// file, and a refused request that still gets a completion.
#[test]
fn a_stat_takes_its_turn_on_the_file() {
    let _guard = files_test();
    let dir = TempDir::new("statbusy");
    let path = dir.path().join("file");
    let server = Server::with(Builder::new().threads(1));
    let file = open(&server, &path, 1);

    let refused = server.call(0, move |_, cx| {
        cx.write_file(file, 0, b"data".to_vec(), 2).unwrap();
        cx.stat_file(file, 3).is_err()
    });
    assert!(refused, "a stat made while a write is pending was accepted");
    assert!(matches!(server.next(), Seen::Written(2, Ok(4), _)));

    let refused = server.call(0, move |_, cx| {
        cx.stat_file(file, 4).unwrap();
        cx.sync_file(file, 5).is_err()
    });
    assert!(refused, "a sync made while a stat is pending was accepted");
    match server.next() {
        Seen::Stat(4, Ok(metadata)) => assert_eq!(metadata.len(), 4),
        other => panic!("expected Stat for token 4, got {other:?}"),
    }

    // Neither refused request left a completion behind, and the file takes requests again.
    server.call(0, move |_, cx| cx.sync_file(file, 6).unwrap());
    assert!(matches!(server.next(), Seen::Synced(6, Ok(()))));

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches an open that drops `nonblocking`: the open of a FIFO for reading waits for a writer unless
/// `O_NONBLOCK` reaches the OS, and `Opened` would not come.
#[cfg(unix)]
#[test]
fn a_nonblocking_open_does_not_wait_for_a_writer() {
    use std::os::unix::fs::FileTypeExt;

    let _guard = files_test();
    let dir = TempDir::new("flags");
    let server = Server::with(Builder::new().threads(1));
    let fifo = Fifo::new(dir.path());

    let options = FileOptions {
        read: true,
        nonblocking: true,
        ..FileOptions::default()
    };
    let file = open_with(&server, &fifo.path, options, 1);
    assert!(stat_file(&server, file, 2).file_type().is_fifo());

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches file results that all become completions in the round that finds them: while a round's worth of
/// completions waits to be delivered the sockets are not read, so a pile of file results would hold up the bytes
/// of every connection until the whole pile was delivered.
#[test]
fn a_pile_of_file_results_does_not_hold_up_a_socket_read() {
    use std::io::Write;

    let _guard = files_test();
    // Several rounds' worth of completions.
    const PILE: usize = 1000;
    let dir = TempDir::new("pile");
    let missing = dir.path().join("missing");
    let marker = dir.path().join("marker");
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    client.write_all(b"x").unwrap();

    // The opens of a missing file fail one after another on the file thread. The thread waits here until the
    // file thread has gone through all of them (the marker is opened last), so the next round finds the whole
    // pile at once, with the receive armed and the client's byte there.
    server.call(0, move |_, cx| {
        cx.recv_vectored(sock, 7);
        for _ in 0..PILE {
            cx.open_file(missing.clone(), read_only(), 1);
        }
        cx.open_file(marker.clone(), create(), 2);
        let start = std::time::Instant::now();
        while !marker.exists() {
            assert!(
                start.elapsed() < TIMEOUT,
                "the file thread did not reach the marker"
            );
            thread::sleep(std::time::Duration::from_millis(1));
        }
    });

    // The failed opens seen before and after the byte. The marker's open is not counted: it ends last, and its
    // result may come well after the file exists.
    let (mut before, mut after) = (0, 0);
    let (mut received, mut marked) = (false, false);
    while before + after < PILE || !received || !marked {
        match server.next() {
            Seen::Opened(1, Err(_)) if received => after += 1,
            Seen::Opened(1, Err(_)) => before += 1,
            Seen::Opened(2, Ok(_)) => marked = true,
            Seen::Recv(7, Ok(Some(bytes)), _) => {
                assert_eq!(bytes, b"x");
                received = true;
            }
            other => panic!("unexpected: {other:?}"),
        }
    }
    assert!(
        after > 0,
        "the byte was delivered only after all {before} file results"
    );

    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches file results that take a fixed share of the round whatever waits already: with completions made on
/// the spot waiting, a fixed share would put file results before the byte, and the sockets would be read only
/// after them.
#[test]
fn file_results_leave_room_when_other_completions_wait() {
    use std::io::Write;

    let _guard = files_test();
    const PILE: usize = 1000;
    // Completions made on the spot: more than half a round's worth, less than a whole one.
    const ON_THE_SPOT: usize = 200;
    let dir = TempDir::new("room");
    let missing = dir.path().join("missing");
    let marker = dir.path().join("marker");
    let server = Server::start(1);
    // A dead number: a request on it ends on the spot with `NotFound`.
    let dead = open(&server, &dir.path().join("dead"), 8);
    server.call(0, move |_, cx| cx.close_file(dead, 9).unwrap());
    assert!(matches!(server.next(), Seen::Done(9, Ok(()))));
    let (mut client, sock) = server.accept();
    client.write_all(b"x").unwrap();
    // The byte is in the socket and the thread has seen it through Poll, so the receive armed below reads it in
    // the first round that has the pile.
    crate::common::wait_in_socket(&server, sock, 1);

    server.call(0, move |_, cx| {
        cx.recv_vectored(sock, 7);
        for _ in 0..ON_THE_SPOT {
            cx.sync_file(dead, 3).unwrap();
        }
        for _ in 0..PILE {
            cx.open_file(missing.clone(), read_only(), 1);
        }
        cx.open_file(marker.clone(), create(), 2);
        let start = std::time::Instant::now();
        while !marker.exists() {
            assert!(
                start.elapsed() < TIMEOUT,
                "the file thread did not reach the marker"
            );
            thread::sleep(std::time::Duration::from_millis(1));
        }
    });

    // The failed opens seen before and after the byte.
    let (mut before, mut after) = (0, 0);
    let (mut on_the_spot, mut received, mut marked) = (0, false, false);
    while before + after < PILE || on_the_spot < ON_THE_SPOT || !received || !marked {
        match server.next() {
            Seen::Synced(3, Err(_)) => on_the_spot += 1,
            Seen::Opened(1, Err(_)) if received => after += 1,
            Seen::Opened(1, Err(_)) => before += 1,
            Seen::Opened(2, Ok(_)) => marked = true,
            Seen::Recv(7, Ok(Some(bytes)), _) => {
                assert_eq!(bytes, b"x");
                received = true;
            }
            other => panic!("unexpected: {other:?}"),
        }
    }
    // The round that finds the pile turns no file results while 200 completions wait (the room is gone), so the
    // byte comes before every one of them. A fixed share would put file results before it.
    assert_eq!(before, 0, "file results were delivered before the byte");

    server.runtime.stop();
    server.runtime.join().unwrap();
}

// The tokens of `Drowned`: the on-the-spot sync of a dead number that keeps the completions waiting, and the open
// whose result must come through the wait.
const KEEP: u64 = 3;
const WANTED: u64 = 4;

// A handler that keeps more completions waiting than a round delivers, round after round: each completion of its
// on-the-spot sync (a dead file number) makes another one. It reports the open of `wanted`, which the file thread
// finishes at once, when it finally arrives.
struct Drowned {
    dead: Option<corgio::FileId>,
    wanted: PathBuf,
    opened: mpsc::Sender<()>,
}

impl Handler for Drowned {
    type Message = ();

    fn accepted(&mut self, _cx: &mut Context<'_, ()>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
        match completion {
            Completion::Opened(Ok(file)) if token == 1 => {
                self.dead = Some(file);
                cx.close_file(file, 2).unwrap();
            }
            // The close ended: seed the queue with more completions than a round delivers, then ask for the file
            // whose result must come through. Each sync of the dead number ends on the spot with `NotFound`.
            Completion::Done(Ok(())) if token == 2 => {
                for _ in 0..300 {
                    cx.sync_file(self.dead.unwrap(), KEEP).unwrap();
                }
                cx.open_file(self.wanted.clone(), read_only(), WANTED);
            }
            Completion::Synced(Err(_)) if token == KEEP => {
                cx.sync_file(self.dead.unwrap(), KEEP).unwrap();
            }
            Completion::Opened(result) if token == WANTED => {
                result.unwrap();
                self.opened.send(()).unwrap();
            }
            _ => {}
        }
    }
}

/// Catches file results that are held up for good while more than a room's worth of completions wait round after
/// round: the room gives such a round none, and without the minimum in the round after the open would never
/// arrive.
#[test]
fn file_results_come_through_when_completions_wait_round_after_round() {
    let _guard = files_test();
    let dir = TempDir::new("starved");
    let dead = dir.path().join("dead");
    let wanted = dir.path().join("wanted");
    fs::write(&wanted, b"x").unwrap();
    let (opened, opens) = mpsc::channel();
    let runtime = Builder::new()
        .threads(1)
        .start(move |cx| {
            cx.open_file(dead.clone(), create(), 1);
            Drowned {
                dead: None,
                wanted: wanted.clone(),
                opened: opened.clone(),
            }
        })
        .unwrap();
    opens.recv_timeout(TIMEOUT).expect(
        "the open result never came: the completions waiting round after round held the file results up",
    );
    runtime.stop();
    runtime.join().unwrap();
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
        cx.write_file(file, 0, vec![3; 8 * 1024 * 1024], 2).unwrap()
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

/// Catches a runtime that waits forever at stop because the file thread does not end while a read is pending.
#[test]
fn stopping_with_a_read_pending_joins() {
    let _guard = files_test();
    let dir = TempDir::new("stop-read");
    let path = dir.path().join("big");
    fs::write(&path, vec![3; LARGE]).unwrap();
    let server = Server::with(Builder::new().threads(1));
    let file = open_with(&server, &path, read_only(), 1);

    server.call(0, move |_, cx| {
        cx.read_file(file, 0, vec![0; LARGE], 2).unwrap()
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

// The attempts of a test that needs its stop to land while the file thread is in the open of a FIFO. A stop that
// lands before that open makes the file thread skip it; the attempt then checked nothing and is made again.
#[cfg(unix)]
const ATTEMPTS: usize = 5;

/// Catches a `Runtime::join` that returns while the file thread is in a call: the join must wait for the call to
/// return. A normal file is opened first (token 1) and the FIFO right after (token 2), so the FIFO's open is
/// usually under way when the stop lands. When the stop lands first, the open is skipped and the join returns at
/// once; whether a reader was in the open tells that apart from a join that did not wait.
#[cfg(unix)]
#[test]
fn join_waits_for_a_file_call_to_return() {
    let _guard = files_test();
    for _ in 0..ATTEMPTS {
        if join_waits_once() {
            return;
        }
    }
    panic!("the stop landed before the open of the FIFO in all {ATTEMPTS} attempts");
}

// One attempt of `join_waits_for_a_file_call_to_return`. Returns false if the open was skipped.
#[cfg(unix)]
fn join_waits_once() -> bool {
    let dir = TempDir::new("join-fifo");
    let server = Server::with(Builder::new().threads(1));
    // Declared after the server, so that a panic releases the FIFO before the runtime is dropped and its loop
    // thread waits for the file thread in the open.
    let mut fifo = Fifo::new(dir.path());
    let normal = dir.path().join("normal");
    let held = fifo.path.clone();
    server.call(0, move |_, cx| {
        cx.open_file(normal, create(), 1);
        cx.open_file(held, read_only(), 2);
    });
    assert!(matches!(server.next(), Seen::Opened(1, Ok(_))));

    server.runtime.stop();
    let (joined, join) = mpsc::channel();
    thread::spawn(move || {
        let _ = joined.send(server.runtime.join());
    });
    match join.recv_timeout(std::time::Duration::from_millis(300)) {
        Ok(result) => {
            result.unwrap();
            assert!(
                !fifo.reader_waits(),
                "join returned while the file thread was in the open of a FIFO"
            );
            false
        }
        Err(_) => {
            fifo.release();
            join.recv_timeout(TIMEOUT)
                .expect("join did not return after the file thread's call ended")
                .unwrap();
            true
        }
    }
}

/// Catches a `Runtime::join_timeout` that waits for the file thread's call to return instead of ending with
/// `TimedOut`, and one that leaves the runtime waiting for the thread again when it is dropped. As in
/// `join_waits_for_a_file_call_to_return`, an attempt whose stop lands before the FIFO's open is made again.
#[cfg(unix)]
#[test]
fn join_timeout_ends_while_a_file_call_lasts() {
    let _guard = files_test();
    for _ in 0..ATTEMPTS {
        if join_timeout_once() {
            return;
        }
    }
    panic!("the stop landed before the open of the FIFO in all {ATTEMPTS} attempts");
}

// One attempt of `join_timeout_ends_while_a_file_call_lasts`. Returns false if the open was skipped.
#[cfg(unix)]
fn join_timeout_once() -> bool {
    let dir = TempDir::new("join-timeout-fifo");
    let server = Server::with(Builder::new().threads(1));
    // Declared after the server, so that a panic releases the FIFO before the runtime is dropped and its loop
    // thread waits for the file thread in the open.
    let mut fifo = Fifo::new(dir.path());
    let normal = dir.path().join("normal");
    let held = fifo.path.clone();
    server.call(0, move |_, cx| {
        cx.open_file(normal, create(), 1);
        cx.open_file(held, read_only(), 2);
    });
    assert!(matches!(server.next(), Seen::Opened(1, Ok(_))));

    let Server { runtime, .. } = server;
    runtime.stop();
    let (joined, join) = mpsc::channel();
    thread::spawn(move || {
        let _ = joined.send(runtime.join_timeout(std::time::Duration::from_millis(300)));
    });
    let outcome = match join.recv_timeout(TIMEOUT) {
        Ok(outcome) => outcome,
        Err(_) => {
            // A join_timeout that waits for the file thread must not hang the test: let the call return first.
            fifo.release();
            panic!("join_timeout did not return while the file thread was in the open");
        }
    };
    let exercised = match outcome {
        Err(error) => {
            assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
            true
        }
        Ok(()) => {
            assert!(
                !fifo.reader_waits(),
                "join_timeout returned Ok while the file thread was in the open of a FIFO"
            );
            false
        }
    };
    // The runtime was let go, maybe with the file thread still in the open. Let the open return and wait for the
    // thread to end, so that the Linux pinning test does not find it.
    fifo.release();
    wait_for_no_file_thread();
    exercised
}

// A handler that opens the file at the path it is sent, panics when it is sent no path, and reports its thread's
// number when it is dropped, which is when its thread's loop has ended.
#[cfg(unix)]
struct Bystander {
    thread: usize,
    ended: mpsc::Sender<usize>,
}

#[cfg(unix)]
impl Handler for Bystander {
    type Message = Option<PathBuf>;

    fn accepted(&mut self, _cx: &mut Context<'_, Option<PathBuf>>, _listener: usize, _sock: Sock) {}

    fn completed(
        &mut self,
        _cx: &mut Context<'_, Option<PathBuf>>,
        _token: u64,
        _completion: Completion,
    ) {
    }

    fn message(&mut self, cx: &mut Context<'_, Option<PathBuf>>, path: Option<PathBuf>) {
        match path {
            Some(path) => cx.open_file(path, read_only(), 0),
            None => panic!("the handler of thread {} panics", self.thread),
        }
    }
}

#[cfg(unix)]
impl Drop for Bystander {
    fn drop(&mut self) {
        let _ = self.ended.send(self.thread);
    }
}

/// Catches a panic that keeps the other threads running while the panicking thread's file thread is in a call:
/// here that call is the open of a FIFO, which lasts until the test lets it return. The panicking thread waits for
/// its file thread, but thread 1 must stop while the FIFO is still held, before the test releases it.
#[cfg(unix)]
#[test]
fn a_panic_stops_the_other_threads_while_the_file_thread_is_in_a_call() {
    let _guard = files_test();
    for _ in 0..ATTEMPTS {
        if panic_stops_once() {
            return;
        }
    }
    panic!("the file thread was not in the open of the FIFO when thread 1 stopped, in all {ATTEMPTS} attempts");
}

// One attempt of `a_panic_stops_the_other_threads_while_the_file_thread_is_in_a_call`. Returns false if the file
// thread was not in the open when thread 1 stopped, which checked nothing.
#[cfg(unix)]
fn panic_stops_once() -> bool {
    use crate::common::runtime_panic;

    let dir = TempDir::new("panic-stop");
    let (ended, ends) = mpsc::channel();
    let runtime = Builder::new()
        .threads(2)
        .start(move |cx| Bystander {
            thread: cx.thread(),
            ended: ended.clone(),
        })
        .unwrap();
    let mut fifo = Fifo::new(dir.path());
    let handle = runtime.handle().clone();

    assert!(handle.send(0, Some(fifo.path.clone())).is_ok());
    // Gives the file thread time to enter the open; whether it did is checked below.
    thread::sleep(std::time::Duration::from_millis(50));
    assert!(handle.send(0, None).is_ok());

    // The handler of thread 0 is dropped as its panic unwinds. The handler of thread 1 is dropped only when
    // thread 1 has stopped, and the file thread of thread 0 must still be in the open then.
    loop {
        match ends.recv_timeout(TIMEOUT) {
            Ok(1) => break,
            Ok(_) => {}
            Err(_) => {
                fifo.release();
                panic!("thread 1 did not stop while thread 0 waited for its file thread");
            }
        }
    }
    let exercised = fifo.reader_waits();

    fifo.release();
    let message = runtime_panic(runtime);
    assert!(
        message.contains("the handler of thread 0 panics"),
        "{message}"
    );
    exercised
}

/// Catches a file thread that starts a request made after the runtime was told to stop: the stop would be
/// followed by one more call on the file system, and the runtime would wait for it.
#[test]
fn a_request_made_after_stop_is_not_carried_out() {
    let _guard = files_test();
    let dir = TempDir::new("after-stop");
    let late = dir.path().join("late");
    let server = Server::with(Builder::new().threads(1));
    // The file thread is running and waits for a job, so it takes the next one at once.
    open(&server, &dir.path().join("first"), 1);

    let path = late.clone();
    server.call(0, move |_, cx| {
        cx.handle().stop();
        cx.open_file(path, create(), 2);
        // Gives the file thread time to take the job before this thread ends and the job is dropped with it.
        thread::sleep(std::time::Duration::from_millis(50));
    });
    let Server { runtime, seen } = server;
    runtime.join().unwrap();
    assert!(
        !late.exists(),
        "the file requested after the stop was created"
    );
    assert!(
        seen.try_recv().is_err(),
        "a completion arrived after the stop"
    );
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
        // A file thread that an earlier test let go may still be ending. Wait for it, so that the name below
        // belongs to this test's thread and not to that one.
        wait_for_no_file_thread();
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
