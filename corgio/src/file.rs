//! Files: [`FileId`], [`FileOptions`], and the file table and file thread of one loop thread.
//!
//! A file request made through [`Context`](crate::Context) goes to a file thread that the loop thread starts at
//! its first file request. The file thread makes the blocking calls (open, write, read, sync, stat, close) and
//! puts the results in a queue; the loop thread turns them into completions and delivers them like socket
//! completions. So the loop never waits on a file.
//!
//! When the runtime stops, the loop thread stops sending jobs and joins its file thread before it drops its Poll.
//! Dropping the sending end lets the file thread finish the call it is in and end. So a call that does not return
//! (the open of a FIFO with no writer, a hung network file system) holds up
//! [`Runtime::join`](crate::Runtime::join) for as long as it lasts, and
//! [`Runtime::join_timeout`](crate::Runtime::join_timeout) is the way to bound that wait.
//!
//! The file thread transfers at most [`FILE_SLICE`] bytes of a write or a read in one turn and then goes behind
//! the other jobs, so a large write or read on one file does not hold up a small request on another.

use crate::affinity;
use crate::handle::Handle;
use crate::handler::Completion;
use crate::poll::run::COMPLETION_BATCH;
use crate::poll::socks::Socks;
use crate::slab::{Key, Slab};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::fs::{File, Metadata, OpenOptions};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, Sender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

#[cfg(unix)]
use std::os::unix::fs::{FileExt, OpenOptionsExt};
#[cfg(windows)]
use std::os::windows::fs::FileExt;

/// The most a write or a read job transfers in one turn of the file thread.
const FILE_SLICE: usize = 64 * 1024;

/// A file owned by this thread's loop: a number like [`Sock`](crate::Sock), given by
/// [`Context::open_file`](crate::Context::open_file). It means something only on the thread that opened it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct FileId(Key);

impl FileId {
    pub(crate) fn from_key(key: Key) -> FileId {
        FileId(key)
    }

    fn key(self) -> Key {
        self.0
    }
}

/// How [`Context::open_file`](crate::Context::open_file) opens a file. At least one of `read` and `write` must be
/// set, or the open fails with `InvalidInput`.
#[derive(Clone, Copy, Debug, Default)]
pub struct FileOptions {
    /// Opens the file for reading ([`Context::read_file`](crate::Context::read_file)).
    pub read: bool,
    /// Opens the file for writing ([`Context::write_file`](crate::Context::write_file)).
    pub write: bool,
    /// Creates the file if it does not exist. Needs `write`.
    pub create: bool,
    /// Creates the file, and fails if it exists. `create` and `truncate` are then ignored. Needs `write`.
    pub create_new: bool,
    /// Cuts the file to length 0. Needs `write`.
    pub truncate: bool,
    /// The permissions of a created file on Unix (`0o644` when `None`). Ignored on Windows.
    pub mode: Option<u32>,
    /// Extra flags for the `open` call on Unix, given as the standard library's `OpenOptionsExt::custom_flags`
    /// takes them (it masks the access mode bits out). 0 adds none. With `O_NONBLOCK` the open of a FIFO for
    /// reading returns at once instead of waiting for a writer. Ignored on Windows.
    pub custom_flags: i32,
}

/// The error of a file request made while another request on the same file is pending: the file takes one
/// request at a time, and the one before has not had its completion delivered.
///
/// The refused request was not started: no completion arrives for its token, and the file and its pending
/// request are as they were. The field hands back what the request was given: the bytes of a write, the buffer
/// of a read, and nothing for a sync, a stat, or a close.
pub struct FileBusy<T = ()>(pub T);

// Written by hand so that an `unwrap` does not print the whole buffer, and needs no `T: Debug`.
impl<T> fmt::Debug for FileBusy<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileBusy").finish_non_exhaustive()
    }
}

impl<T> fmt::Display for FileBusy<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a request is already pending on this file")
    }
}

impl<T> std::error::Error for FileBusy<T> {}

// File results are turned into completions only while fewer than this many completions wait to be delivered: half
// of a round's worth. A pile of file results therefore leaves the rest for later rounds, and the sockets are read
// before them.
const FILE_RESULT_ROOM: usize = COMPLETION_BATCH / 2;

// The file results the round after one that turned none turns when no room is left. Without it, a handler that
// keeps FILE_RESULT_ROOM or more completions waiting round after round (see `Drowned` in the runtime tests) would
// hold every file result up for as long as it does.
const FILE_RESULT_MIN: usize = 16;

/// How many file results a round turns into completions when `waiting` completions wait to be delivered and
/// `after_zero` says the round before turned none while results were left.
fn result_limit(waiting: usize, after_zero: bool) -> usize {
    let room = FILE_RESULT_ROOM.saturating_sub(waiting);
    if room == 0 && after_zero {
        FILE_RESULT_MIN
    } else {
        room
    }
}

/// One open file in the table.
struct Entry {
    // The key the file thread knows the file by.
    key: u64,
    // Whether a request on the file is waiting for its completion to be delivered.
    pending: bool,
}

/// The files of one loop thread: the slots of the open files, the file thread, and the results not yet collected.
pub(crate) struct Files {
    table: Slab<Entry>,
    // The key given to the next open file. It only grows, so a key from a closed file never names a new file.
    next_key: u64,
    worker: Option<Worker>,
    // Starts the file thread. It is made where the handler's message type is known to be `Send`, and called at
    // the first file request and again after a start that failed. So `Files` needs no type parameter and the
    // request methods need no bound.
    spawn: Spawn,
    // Results taken out of the worker's queue and not yet turned into completions, oldest first.
    results: VecDeque<Done>,
    // Whether the last round turned none and left results: the next round turns FILE_RESULT_MIN instead of the
    // room when no room is left.
    zero_round: bool,
}

/// The way to start the file thread: it owns the cloned `Handle<M>`, the thread number, and the pinned CPU. It is
/// called again after a start that failed.
type Spawn = Box<dyn Fn(Receiver<Job>, Arc<Mutex<VecDeque<Done>>>) -> io::Result<JoinHandle<()>>>;

/// The file thread and the ends of the two queues it shares with the loop thread.
struct Worker {
    jobs: Sender<Job>,
    results: Arc<Mutex<VecDeque<Done>>>,
    join: JoinHandle<()>,
}

/// A request the loop thread gives to the file thread.
enum Job {
    Open {
        key: u64,
        path: PathBuf,
        options: FileOptions,
        token: u64,
    },
    Write {
        file: FileId,
        key: u64,
        offset: u64,
        bytes: Vec<u8>,
        token: u64,
        // How much of `bytes` is already written. A slice left over from the last turn starts here.
        written: usize,
    },
    Read {
        file: FileId,
        key: u64,
        offset: u64,
        buffer: Vec<u8>,
        token: u64,
        // How much of `buffer` is already filled. A slice left over from the last turn starts here.
        filled: usize,
    },
    Sync {
        file: FileId,
        key: u64,
        token: u64,
    },
    Stat {
        file: FileId,
        key: u64,
        token: u64,
    },
    StatPath {
        path: PathBuf,
        token: u64,
    },
    Close {
        key: u64,
        token: u64,
    },
    SyncDir {
        path: PathBuf,
        token: u64,
    },
}

/// One result the file thread gives back to the loop thread.
enum Done {
    Opened {
        token: u64,
        key: u64,
        result: io::Result<()>,
    },
    Written {
        file: FileId,
        token: u64,
        result: io::Result<usize>,
        bytes: Vec<u8>,
    },
    Read {
        file: FileId,
        token: u64,
        result: io::Result<usize>,
        buffer: Vec<u8>,
    },
    Synced {
        file: FileId,
        token: u64,
        result: io::Result<()>,
    },
    DirSynced {
        token: u64,
        result: io::Result<()>,
    },
    Stat {
        // The open file the request was made on. `None` for a path.
        file: Option<FileId>,
        token: u64,
        result: io::Result<Box<Metadata>>,
    },
    Closed {
        token: u64,
        result: io::Result<()>,
    },
}

impl Files {
    pub(crate) fn new<M: Send + 'static>(
        handle: Handle<M>,
        thread: usize,
        cpu: Option<usize>,
    ) -> Files {
        let spawn: Spawn = Box::new(
            move |jobs: Receiver<Job>, results: Arc<Mutex<VecDeque<Done>>>| {
                let handle = handle.clone();
                std::thread::Builder::new()
                    .name(format!("corgio-{thread}-file"))
                    .spawn(move || run(jobs, results, handle, thread, cpu))
            },
        );
        Files {
            table: Slab::new(),
            next_key: 0,
            worker: None,
            spawn,
            results: VecDeque::new(),
            zero_round: false,
        }
    }

    /// Sends a write request, or queues `Written(Err(NotFound))` right away for a dead number, handing `bytes`
    /// back. Refuses it, handing `bytes` back, if a request is already pending on the file.
    pub(crate) fn write(
        &mut self,
        socks: &mut Socks,
        file: FileId,
        offset: u64,
        bytes: Vec<u8>,
        token: u64,
    ) -> Result<(), FileBusy<Vec<u8>>> {
        let Some(entry) = self.table.get_mut(file.key()) else {
            socks.finish(token, Completion::Written(Err(not_found()), bytes), None);
            return Ok(());
        };
        if entry.pending {
            return Err(FileBusy(bytes));
        }
        // A request that ends on the spot for its offset holds the file like any other, until its completion
        // is delivered.
        entry.pending = true;
        if past_the_limit(offset, bytes.len()) {
            socks.finish(
                token,
                Completion::Written(Err(too_far()), bytes),
                Some(file),
            );
            return Ok(());
        }
        let key = entry.key;
        self.send(Job::Write {
            file,
            key,
            offset,
            bytes,
            token,
            written: 0,
        });
        Ok(())
    }

    /// Sends a read request, or queues `Read(Err(NotFound))` right away for a dead number, handing `buffer`
    /// back. Refuses it, handing `buffer` back, if a request is already pending on the file.
    pub(crate) fn read(
        &mut self,
        socks: &mut Socks,
        file: FileId,
        offset: u64,
        buffer: Vec<u8>,
        token: u64,
    ) -> Result<(), FileBusy<Vec<u8>>> {
        let Some(entry) = self.table.get_mut(file.key()) else {
            socks.finish(token, Completion::Read(Err(not_found()), buffer), None);
            return Ok(());
        };
        if entry.pending {
            return Err(FileBusy(buffer));
        }
        // A request that ends on the spot for its offset holds the file like any other, until its completion
        // is delivered.
        entry.pending = true;
        if past_the_limit(offset, buffer.len()) {
            socks.finish(token, Completion::Read(Err(too_far()), buffer), Some(file));
            return Ok(());
        }
        let key = entry.key;
        self.send(Job::Read {
            file,
            key,
            offset,
            buffer,
            token,
            filled: 0,
        });
        Ok(())
    }

    /// Sends a sync request, or queues `Synced(Err(NotFound))` right away for a dead number. Refuses it if a
    /// request is already pending on the file.
    pub(crate) fn sync(
        &mut self,
        socks: &mut Socks,
        file: FileId,
        token: u64,
    ) -> Result<(), FileBusy> {
        let Some(entry) = self.table.get_mut(file.key()) else {
            socks.finish(token, Completion::Synced(Err(not_found())), None);
            return Ok(());
        };
        if entry.pending {
            return Err(FileBusy(()));
        }
        entry.pending = true;
        let key = entry.key;
        self.send(Job::Sync { file, key, token });
        Ok(())
    }

    /// Sends a stat request, or queues `Stat(Err(NotFound))` right away for a dead number. Refuses it if a
    /// request is already pending on the file.
    pub(crate) fn stat(
        &mut self,
        socks: &mut Socks,
        file: FileId,
        token: u64,
    ) -> Result<(), FileBusy> {
        let Some(entry) = self.table.get_mut(file.key()) else {
            socks.finish(token, Completion::Stat(Err(not_found())), None);
            return Ok(());
        };
        if entry.pending {
            return Err(FileBusy(()));
        }
        entry.pending = true;
        let key = entry.key;
        self.send(Job::Stat { file, key, token });
        Ok(())
    }

    /// Closes a file. The number dies at once; the file itself is dropped on the file thread. For a dead number
    /// queues `Done(Err(NotFound))` right away. Refuses the close, leaving the number alive, if a request is
    /// already pending on the file.
    pub(crate) fn close(
        &mut self,
        socks: &mut Socks,
        file: FileId,
        token: u64,
    ) -> Result<(), FileBusy> {
        let Some(entry) = self.table.get_mut(file.key()) else {
            socks.finish(token, Completion::Done(Err(not_found())), None);
            return Ok(());
        };
        if entry.pending {
            return Err(FileBusy(()));
        }
        let key = entry.key;
        self.table.remove(file.key()).expect("just looked up");
        self.send(Job::Close { key, token });
        Ok(())
    }

    /// Applies the results the file thread has finished, oldest first: fills slots for opened files, and queues
    /// each completion in the socket table's completion queue, as many as [`result_limit`] allows for the
    /// completions that wait already. Leftovers from the last round are turned first; a round that has none takes
    /// the whole shared queue in one swap, so nothing is copied and its lock is taken once. Returns whether the
    /// next round must look at the shared queue without waiting, either because results are left or because this
    /// round did not look. The pending mark of a file whose request ended is cleared when that completion is
    /// delivered ([`ended`](Files::ended)).
    pub(crate) fn collect(&mut self, socks: &mut Socks) -> bool {
        let Some(worker) = &self.worker else {
            return false;
        };
        let looked = self.results.is_empty();
        if looked {
            // The loop turned the wake flag off before this call (Handle::opening_files), so a result put in after
            // this swap wakes the thread again. A result put in before it is in the queue this swap takes.
            std::mem::swap(
                &mut self.results,
                &mut *worker
                    .results
                    .lock()
                    .expect("the file result queue is not poisoned"),
            );
        }
        let limit = result_limit(socks.waiting_completions(), self.zero_round);
        for _ in 0..limit {
            let Some(result) = self.results.pop_front() else {
                break;
            };
            self.apply(socks, result);
        }
        self.zero_round = limit == 0 && !self.results.is_empty();
        // A round with leftovers does not take the shared queue, and clearing the wake flag is what lets this call
        // run: a result put in before that clear would be left there with no wake to come. So the next round must
        // look, which a leftover count that is already zero at the end of this round would not otherwise say.
        !self.results.is_empty() || !looked
    }

    /// Turns one finished result into a completion.
    fn apply(&mut self, socks: &mut Socks, result: Done) {
        match result {
            Done::Opened { token, key, result } => match result {
                Ok(()) => {
                    let file = FileId::from_key(self.table.insert(Entry {
                        key,
                        pending: false,
                    }));
                    socks.finish(token, Completion::Opened(Ok(file)), None);
                }
                Err(error) => socks.finish(token, Completion::Opened(Err(error)), None),
            },
            Done::Written {
                file,
                token,
                result,
                bytes,
            } => socks.finish(token, Completion::Written(result, bytes), Some(file)),
            Done::Read {
                file,
                token,
                result,
                buffer,
            } => socks.finish(token, Completion::Read(result, buffer), Some(file)),
            Done::Synced {
                file,
                token,
                result,
            } => socks.finish(token, Completion::Synced(result), Some(file)),
            Done::DirSynced { token, result } => {
                socks.finish(token, Completion::Synced(result), None)
            }
            Done::Stat {
                file,
                token,
                result,
            } => socks.finish(token, Completion::Stat(result), file),
            Done::Closed { token, result } => socks.finish(token, Completion::Done(result), None),
        }
    }

    /// The completion of the file's pending request is about to be delivered: the file takes a request again.
    pub(crate) fn ended(&mut self, file: FileId) {
        self.table
            .get_mut(file.key())
            .expect("a file with a pending request is not closed")
            .pending = false;
    }

    fn send(&self, job: Job) {
        self.worker
            .as_ref()
            .expect("the file thread is started")
            .jobs
            .send(job)
            .expect("the file thread has ended");
    }
}

impl Files {
    /// Sends an open request, starting the file thread first if it is not running. Ends the request on the spot
    /// with `Opened(Err(_))` when the thread cannot be started.
    pub(crate) fn open(
        &mut self,
        socks: &mut Socks,
        path: PathBuf,
        options: FileOptions,
        token: u64,
    ) {
        if let Err(error) = self.start() {
            socks.finish(token, Completion::Opened(Err(error)), None);
            return;
        }
        let key = self.next_key;
        self.next_key += 1;
        self.send(Job::Open {
            key,
            path,
            options,
            token,
        });
    }

    /// Sends a directory sync request, starting the file thread first if it is not running. Ends the request on
    /// the spot with `Synced(Err(_))` when the thread cannot be started.
    pub(crate) fn sync_dir(&mut self, socks: &mut Socks, path: PathBuf, token: u64) {
        if let Err(error) = self.start() {
            socks.finish(token, Completion::Synced(Err(error)), None);
            return;
        }
        self.send(Job::SyncDir { path, token });
    }

    /// Sends a stat request for a path, starting the file thread first if it is not running. Ends the request on
    /// the spot with `Stat(Err(_))` when the thread cannot be started.
    pub(crate) fn stat_path(&mut self, socks: &mut Socks, path: PathBuf, token: u64) {
        if let Err(error) = self.start() {
            socks.finish(token, Completion::Stat(Err(error)), None);
            return;
        }
        self.send(Job::StatPath { path, token });
    }

    // Starts the file thread if it is not running. A start that fails leaves no thread, and the next request
    // tries again.
    fn start(&mut self) -> io::Result<()> {
        if self.worker.is_some() {
            return Ok(());
        }
        let (jobs, receiver) = mpsc::channel();
        let results = Arc::new(Mutex::new(VecDeque::new()));
        let join = (self.spawn)(receiver, Arc::clone(&results))?;
        self.worker = Some(Worker {
            jobs,
            results,
            join,
        });
        Ok(())
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        // Dropping the sending end lets the file thread finish the call it is in and end, so join it. A call that
        // does not return (the open of a FIFO with no writer, a hung network file system) holds up this join for
        // as long as it lasts; Runtime::join_timeout bounds that wait. Joining before Poll is dropped matters:
        // the file thread may wake this thread with the result of that call. The stop has already happened
        // (StopOnExit in poll::run is dropped before this), so a job the file thread has not started is skipped.
        if let Some(worker) = self.worker.take() {
            let Worker { jobs, join, .. } = worker;
            drop(jobs);
            let _ = join.join();
        }
    }
}

/// The file thread: takes jobs, does one turn of each in arrival order, and reports the finished ones. A write
/// or a read that has bytes left goes behind the jobs that arrived while it ran. It ends when the loop thread
/// has ended, dropping the jobs not finished (a write among them may be partly written) and the open files. The
/// loop thread ends the job channel and joins this thread ([`Files::drop`]) after the call this thread is in
/// returns, so this thread never outlives the loop thread.
fn run<M>(
    jobs: Receiver<Job>,
    results: Arc<Mutex<VecDeque<Done>>>,
    handle: Handle<M>,
    thread: usize,
    cpu: Option<usize>,
) {
    // Pinning is best effort, as for the loop threads: a failed pin leaves the thread running unpinned.
    if let Some(cpu) = cpu {
        let _ = affinity::pin_current_thread(cpu);
    }
    let mut files: HashMap<u64, File> = HashMap::new();
    let mut queue: VecDeque<Job> = VecDeque::new();
    // The write or read with bytes left from the last turn. It goes behind newly arrived jobs, not in front of them.
    let mut carry: Option<Job> = None;
    loop {
        // Take every job already sent before choosing the next turn's job, so a write's or a read's next slice
        // does not run ahead of a job that arrived while the slice was being written or read.
        let mut disconnected = false;
        loop {
            match jobs.try_recv() {
                Ok(job) => queue.push_back(job),
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    disconnected = true;
                    break;
                }
            }
        }
        if disconnected {
            break;
        }
        if let Some(job) = carry.take() {
            queue.push_back(job);
        }
        let job = match queue.pop_front() {
            Some(job) => job,
            // Nothing to do: wait for the next job.
            None => match jobs.recv() {
                Ok(job) => job,
                Err(_) => break,
            },
        };
        // The runtime is stopping: the job is dropped, not started. The thread goes on taking and dropping jobs
        // until the loop thread has ended, so the loop thread can still send them.
        if handle.is_stopped() {
            continue;
        }
        carry = turn(job, &mut files, &results, &handle, thread);
    }
}

/// Does one turn of the job: all of it for open, sync, stat, close, and directory sync, and at most
/// [`FILE_SLICE`] bytes for a write or a read. Reports the job if it ended, and returns the write or read job
/// that has bytes left.
fn turn<M>(
    job: Job,
    files: &mut HashMap<u64, File>,
    results: &Mutex<VecDeque<Done>>,
    handle: &Handle<M>,
    thread: usize,
) -> Option<Job> {
    match job {
        Job::Open {
            key,
            path,
            options,
            token,
        } => {
            let result = open_file(&path, options).map(|file| {
                files.insert(key, file);
            });
            report(results, handle, thread, Done::Opened { token, key, result });
            None
        }
        Job::Write {
            file,
            key,
            offset,
            bytes,
            token,
            written,
        } => {
            let Some(opened) = files.get(&key) else {
                let result = Err(not_found());
                report(
                    results,
                    handle,
                    thread,
                    Done::Written {
                        file,
                        token,
                        result,
                        bytes,
                    },
                );
                return None;
            };
            let target = (written + FILE_SLICE).min(bytes.len());
            let mut at = written;
            let result = loop {
                if at == target {
                    break Ok(());
                }
                // A short write continues from where it stopped; only the slice is limited to one turn.
                #[cfg(unix)]
                let wrote = opened.write_at(&bytes[at..target], offset + at as u64);
                #[cfg(windows)]
                let wrote = opened.seek_write(&bytes[at..target], offset + at as u64);
                match wrote {
                    Ok(0) => break Err(ErrorKind::WriteZero.into()),
                    Ok(n) => at += n,
                    Err(error) if error.kind() == ErrorKind::Interrupted => {}
                    Err(error) => break Err(error),
                }
            };
            match result {
                Ok(()) if at == bytes.len() => {
                    let result = Ok(at);
                    report(
                        results,
                        handle,
                        thread,
                        Done::Written {
                            file,
                            token,
                            result,
                            bytes,
                        },
                    );
                    None
                }
                Ok(()) => Some(Job::Write {
                    file,
                    key,
                    offset,
                    bytes,
                    token,
                    written: at,
                }),
                Err(error) => {
                    let result = Err(error);
                    report(
                        results,
                        handle,
                        thread,
                        Done::Written {
                            file,
                            token,
                            result,
                            bytes,
                        },
                    );
                    None
                }
            }
        }
        Job::Read {
            file,
            key,
            offset,
            mut buffer,
            token,
            filled,
        } => {
            let Some(opened) = files.get(&key) else {
                let result = Err(not_found());
                report(
                    results,
                    handle,
                    thread,
                    Done::Read {
                        file,
                        token,
                        result,
                        buffer,
                    },
                );
                return None;
            };
            let target = (filled + FILE_SLICE).min(buffer.len());
            let mut at = filled;
            // `Ok(true)`: the end of the file came. `Ok(false)`: the slice is filled.
            let result = loop {
                if at == target {
                    break Ok(false);
                }
                // A short read continues from where it stopped; only the slice is limited to one turn.
                #[cfg(unix)]
                let read = opened.read_at(&mut buffer[at..target], offset + at as u64);
                #[cfg(windows)]
                let read = opened.seek_read(&mut buffer[at..target], offset + at as u64);
                match read {
                    Ok(0) => break Ok(true),
                    Ok(n) => at += n,
                    Err(error) if error.kind() == ErrorKind::Interrupted => {}
                    Err(error) => break Err(error),
                }
            };
            match result {
                Ok(false) if at < buffer.len() => Some(Job::Read {
                    file,
                    key,
                    offset,
                    buffer,
                    token,
                    filled: at,
                }),
                Ok(_) => {
                    let result = Ok(at);
                    report(
                        results,
                        handle,
                        thread,
                        Done::Read {
                            file,
                            token,
                            result,
                            buffer,
                        },
                    );
                    None
                }
                Err(error) => {
                    let result = Err(error);
                    report(
                        results,
                        handle,
                        thread,
                        Done::Read {
                            file,
                            token,
                            result,
                            buffer,
                        },
                    );
                    None
                }
            }
        }
        Job::Sync { file, key, token } => {
            let result = match files.get(&key) {
                Some(opened) => opened.sync_data(),
                None => Err(not_found()),
            };
            report(
                results,
                handle,
                thread,
                Done::Synced {
                    file,
                    token,
                    result,
                },
            );
            None
        }
        Job::Stat { file, key, token } => {
            let result = match files.get(&key) {
                Some(opened) => opened.metadata().map(Box::new),
                None => Err(not_found()),
            };
            let file = Some(file);
            report(
                results,
                handle,
                thread,
                Done::Stat {
                    file,
                    token,
                    result,
                },
            );
            None
        }
        Job::StatPath { path, token } => {
            let result = std::fs::metadata(&path).map(Box::new);
            let file = None;
            report(
                results,
                handle,
                thread,
                Done::Stat {
                    file,
                    token,
                    result,
                },
            );
            None
        }
        Job::Close { key, token } => {
            let result = match files.remove(&key) {
                Some(file) => {
                    drop(file);
                    Ok(())
                }
                None => Err(not_found()),
            };
            report(results, handle, thread, Done::Closed { token, result });
            None
        }
        Job::SyncDir { path, token } => {
            #[cfg(unix)]
            let result = File::open(&path).and_then(|dir| dir.sync_all());
            // Windows has no portable directory sync: nothing to do, and it succeeds.
            #[cfg(windows)]
            let result: io::Result<()> = {
                let _ = path;
                Ok(())
            };
            report(results, handle, thread, Done::DirSynced { token, result });
            None
        }
    }
}

// Puts a result in the queue and wakes the loop thread. The result goes in first and the wake flag is touched
// second, the same order as `Handle::post` keeps for mail.
fn report<M>(results: &Mutex<VecDeque<Done>>, handle: &Handle<M>, thread: usize, done: Done) {
    results
        .lock()
        .expect("the file result queue is not poisoned")
        .push_back(done);
    handle.wake_files(thread);
}

/// Opens the file with the options. The standard library refuses, with `InvalidInput`, options that set neither
/// `read` nor `write`, and creation or truncation without `write`.
fn open_file(path: &Path, options: FileOptions) -> io::Result<File> {
    let mut open = OpenOptions::new();
    open.read(options.read)
        .write(options.write)
        .create(options.create)
        .create_new(options.create_new)
        .truncate(options.truncate);
    #[cfg(unix)]
    open.mode(options.mode.unwrap_or(0o644))
        .custom_flags(options.custom_flags);
    open.open(path)
}

/// The error of a request made with a dead [`FileId`].
fn not_found() -> io::Error {
    io::Error::new(ErrorKind::NotFound, "file is closed")
}

/// Whether `len` bytes at `offset` would end past the largest file offset an OS takes (`i64::MAX`).
fn past_the_limit(offset: u64, len: usize) -> bool {
    offset
        .checked_add(len as u64)
        .is_none_or(|end| end > i64::MAX as u64)
}

/// The error of a write or a read that would end past the largest file offset.
fn too_far() -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, "offset is too large")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Catches a limit that does not shrink with the completions that wait, that turns results while no room is
    /// left, or that leaves the round after one that turned none without the minimum.
    #[test]
    fn the_result_limit_follows_the_waiting_completions() {
        for (waiting, limit) in [
            (0, 128),
            (1, 127),
            (112, 16),
            (127, 1),
            (128, 0),
            (239, 0),
            (240, 0),
            (254, 0),
            (255, 0),
            (256, 0),
            (1000, 0),
        ] {
            assert_eq!(result_limit(waiting, false), limit, "{waiting} waiting");
        }
        for waiting in 0..COMPLETION_BATCH {
            let limit = result_limit(waiting, false);
            assert!(
                waiting + limit < COMPLETION_BATCH,
                "{waiting} waiting: {limit}"
            );
        }
        // A round that turned none is followed by one that turns the minimum when no room is left, and the same
        // room as usual otherwise.
        for waiting in 0..COMPLETION_BATCH {
            let limit = result_limit(waiting, true);
            if result_limit(waiting, false) == 0 {
                assert_eq!(limit, FILE_RESULT_MIN, "{waiting} waiting");
            } else {
                assert_eq!(limit, result_limit(waiting, false), "{waiting} waiting");
            }
        }
        assert_eq!(result_limit(1000, true), FILE_RESULT_MIN);
    }

    /// Catches a round with leftovers that turns the last of them and says the next round need not look: such a
    /// round does not take the shared queue, and the wake flag was turned off before it, so a result put there
    /// meanwhile would wait with no wake to come.
    #[test]
    fn a_round_with_leftovers_has_the_next_round_look_at_the_shared_queue() {
        use crate::buf::Sizes;
        use crate::poll::pool::Pool;
        use std::rc::Rc;

        let poll = mio::Poll::new().unwrap();
        let pool = Rc::new(Pool::new(Sizes::default()).unwrap());
        let mut socks = Socks::new(poll.registry().try_clone().unwrap(), pool);
        let failed = || Done::Opened {
            token: 1,
            key: 0,
            result: Err(io::Error::from(ErrorKind::NotFound)),
        };
        let shared = Arc::new(Mutex::new(VecDeque::from([failed()])));
        let mut files = Files {
            table: Slab::new(),
            next_key: 0,
            worker: Some(Worker {
                jobs: mpsc::channel().0,
                results: Arc::clone(&shared),
                join: std::thread::spawn(|| {}),
            }),
            spawn: Box::new(|_, _| unreachable!("the worker is there")),
            results: VecDeque::from([failed()]),
            zero_round: false,
        };
        assert!(
            files.collect(&mut socks),
            "a round that did not look at the shared queue told the next not to"
        );
        assert!(files.results.is_empty());
        assert_eq!(socks.waiting_completions(), 1);
        // The next round looks and turns the result that waited in the shared queue.
        assert!(!files.collect(&mut socks));
        assert_eq!(socks.waiting_completions(), 2);
    }
}
