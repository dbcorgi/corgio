//! Files: [`FileId`], [`FileOptions`], and the file table and file thread of one loop thread.
//!
//! A file request made through [`Context`](crate::Context) goes to a file thread that the loop thread starts at
//! its first file request. The file thread makes the blocking calls (open, write, read, sync, close) and puts the
//! results in a queue; the loop thread turns them into completions and delivers them like socket completions. So
//! the loop never waits on a file.
//!
//! When the runtime stops, the loop thread joins the file thread only when it is not in a call. A call that does
//! not return (the open of a FIFO with no writer, a hung network file system) does not hold up
//! [`Runtime::join`](crate::Runtime::join): the thread is let go and ends when the call returns.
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
use std::fs::{File, OpenOptions};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{fence, AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

#[cfg(unix)]
use std::os::unix::fs::{FileExt, OpenOptionsExt};
#[cfg(windows)]
use std::os::windows::fs::FileExt;

/// The most a write or a read job transfers in one turn of the file thread.
const FILE_SLICE: usize = 64 * 1024;

/// The most opens and directory syncs one thread leaves unfinished at once: sent, and not yet turned into a
/// completion. Each holds a path and a turn of the file thread, and a file system that is slow (a network mount,
/// a spinning disk) would otherwise let requests pile up without bound while the loop keeps accepting them. 64
/// is a handler's batch of opens in one cycle without waiting, and small enough that the paths of a stalled
/// thread stay a few KiB. A request past the bound ends at once with `WouldBlock` ([`too_many_opens`]).
const FILE_OPENS_IN_FLIGHT: usize = 64;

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
}

/// The error of a file request made while another request on the same file is pending: the file takes one
/// request at a time, and the one before has not had its completion delivered.
///
/// The refused request was not started: no completion arrives for its token, and the file and its pending
/// request are as they were. The field hands back what the request was given: the bytes of a write, the buffer
/// of a read, and nothing for a sync or a close.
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

// File results are turned into completions only up to this many completions waiting to be delivered: half of a
// round's worth. The sockets are not read while a whole round's worth waits, so the other half is left for
// what the sockets read.
const FILE_RESULT_ROOM: usize = COMPLETION_BATCH / 2;

// The file results turned into completions in a round even when that many completions wait already, so that
// the completions a handler makes on the spot (a send that ends at once, a request on a dead number) do not
// take all of the file results' share. It gives way to the sockets' reads: file results stop one short of a
// whole round's worth of waiting completions, so with 240 or more waiting fewer than 16 are turned, and with
// 255 or more none are.
//
// A round that the limit gives none is never followed by another: after it, the next round turns FILE_RESULT_MIN
// when results wait, even when 240 or more completions wait already. Otherwise a handler that keeps 255 or more
// waiting round after round (see `Drowned` in the runtime tests) would hold every file result up for as long as
// it does. If those 16 bring the waiting completions to a whole round's worth, the sockets are not read in that
// one round; the rounds after it are as usual.
//
// A handler that answers each file completion with one completion made on the spot sees the share swing between
// rounds (128, then 16, then 112, ...), because what it made in one round is what waits in the next.
const FILE_RESULT_MIN: usize = 16;

/// How many file results a round turns into completions when `waiting` completions wait to be delivered and
/// `after_zero` says the round before turned none.
fn result_limit(waiting: usize, after_zero: bool) -> usize {
    let limit = FILE_RESULT_ROOM
        .saturating_sub(waiting)
        .max(FILE_RESULT_MIN)
        .min((COMPLETION_BATCH - 1).saturating_sub(waiting));
    if after_zero {
        limit.max(FILE_RESULT_MIN)
    } else {
        limit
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
    // The opens and directory syncs sent and not yet turned into completions (FILE_OPENS_IN_FLIGHT).
    opens_in_flight: usize,
    // Whether the last round turned none because the limit gave it none: the next round turns at least
    // FILE_RESULT_MIN instead.
    zero_round: bool,
}

/// The way to start the file thread: it owns the cloned `Handle<M>`, the thread number, and the pinned CPU. It is
/// called again after a start that failed.
type Spawn = Box<
    dyn Fn(
        Receiver<Job>,
        Arc<Mutex<VecDeque<Done>>>,
        Arc<AtomicBool>,
    ) -> io::Result<JoinHandle<()>>,
>;

/// The file thread and the ends of the two queues it shares with the loop thread, and whether it is in a job.
struct Worker {
    jobs: Sender<Job>,
    results: Arc<Mutex<VecDeque<Done>>>,
    // Set by the file thread around a job, so that dropping this struct joins the thread only when it is not in
    // a call that may last forever.
    busy: Arc<AtomicBool>,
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
            move |jobs: Receiver<Job>,
                  results: Arc<Mutex<VecDeque<Done>>>,
                  busy: Arc<AtomicBool>| {
                let handle = handle.clone();
                std::thread::Builder::new()
                    .name(format!("corgio-{thread}-file"))
                    .spawn(move || run(jobs, results, busy, handle, thread, cpu))
            },
        );
        Files {
            table: Slab::new(),
            next_key: 0,
            worker: None,
            spawn,
            results: VecDeque::new(),
            opens_in_flight: 0,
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
    /// completions that wait already. Leftovers from the last round are turned first, and the file thread's queue
    /// is taken only when they are gone, so a round with leftovers does not move the whole queue. Returns whether
    /// results may be left for the next round, which must then not wait. The pending mark of a file whose request
    /// ended is cleared when that completion is delivered ([`ended`](Files::ended)).
    pub(crate) fn collect(&mut self, socks: &mut Socks) -> bool {
        let Some(worker) = &self.worker else {
            return false;
        };
        let shared = Arc::clone(&worker.results);
        let limit = result_limit(socks.waiting_completions(), self.zero_round);
        let mut turned = 0;
        while turned < limit {
            let Some(result) = take_result(&mut self.results, &shared) else {
                break;
            };
            self.apply(socks, result);
            turned += 1;
        }
        if turned == limit {
            // The limit, not an empty queue, ended the round, so results may be left in the file thread's queue:
            // the next round must look again instead of waiting for a wake. Zero is possible only when the limit
            // was zero, and that round is followed by one that turns FILE_RESULT_MIN.
            self.zero_round = turned == 0;
            return true;
        }
        // The file thread's queue was looked at last and had nothing: nothing is left for the next round.
        self.zero_round = false;
        false
    }

    /// Turns one finished result into a completion, and clears the file's pending mark or the count of opens.
    fn apply(&mut self, socks: &mut Socks, result: Done) {
        match result {
            Done::Opened { token, key, result } => {
                self.opens_in_flight -= 1;
                match result {
                    Ok(()) => {
                        let file = FileId::from_key(self.table.insert(Entry {
                            key,
                            pending: false,
                        }));
                        socks.finish(token, Completion::Opened(Ok(file)), None);
                    }
                    Err(error) => socks.finish(token, Completion::Opened(Err(error)), None),
                }
            }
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
                self.opens_in_flight -= 1;
                socks.finish(token, Completion::Synced(result), None)
            }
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
    /// with `Opened(Err(_))` when the thread cannot be started, or with `Opened(Err(WouldBlock))` when
    /// FILE_OPENS_IN_FLIGHT opens and directory syncs wait already.
    pub(crate) fn open(
        &mut self,
        socks: &mut Socks,
        path: PathBuf,
        options: FileOptions,
        token: u64,
    ) {
        if self.opens_in_flight >= FILE_OPENS_IN_FLIGHT {
            socks.finish(token, Completion::Opened(Err(too_many_opens())), None);
            return;
        }
        if let Err(error) = self.start() {
            socks.finish(token, Completion::Opened(Err(error)), None);
            return;
        }
        self.opens_in_flight += 1;
        let key = self.next_key;
        self.next_key += 1;
        self.send(Job::Open {
            key,
            path,
            options,
            token,
        });
    }

    /// Sends a directory sync request, starting the file thread first if it is not running. Refused like an open
    /// when FILE_OPENS_IN_FLIGHT opens and directory syncs wait already, and with the start's error when the
    /// thread cannot be started.
    pub(crate) fn sync_dir(&mut self, socks: &mut Socks, path: PathBuf, token: u64) {
        if self.opens_in_flight >= FILE_OPENS_IN_FLIGHT {
            socks.finish(token, Completion::Synced(Err(too_many_opens())), None);
            return;
        }
        if let Err(error) = self.start() {
            socks.finish(token, Completion::Synced(Err(error)), None);
            return;
        }
        self.opens_in_flight += 1;
        self.send(Job::SyncDir { path, token });
    }

    // Starts the file thread if it is not running. A start that fails leaves no thread, and the next request
    // tries again.
    fn start(&mut self) -> io::Result<()> {
        if self.worker.is_some() {
            return Ok(());
        }
        let (jobs, receiver) = mpsc::channel();
        let results = Arc::new(Mutex::new(VecDeque::new()));
        let busy = Arc::new(AtomicBool::new(false));
        let join = (self.spawn)(receiver, Arc::clone(&results), Arc::clone(&busy))?;
        self.worker = Some(Worker {
            jobs,
            results,
            busy,
            join,
        });
        Ok(())
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        // Dropping the sending end ends the file thread after the call it is in, and a call can last forever:
        // the open of a FIFO with no writer, a hung network file system. The thread sets `busy` before it starts
        // a job and clears it after, and the stop has already happened (StopOnExit in poll::run is dropped
        // before this), so a job it has not started yet is skipped. So join the thread only when it is not in a
        // job; otherwise drop the JoinHandle and let it go: it reports its result through the shared queue
        // (still alive through its Arc) and ends at the closed job channel. Its wake is safe after this thread's
        // Poll is dropped, because the waker owns its OS handle rather than borrowing Poll.
        if let Some(worker) = self.worker.take() {
            let Worker {
                jobs, busy, join, ..
            } = worker;
            drop(jobs);
            fence(Ordering::SeqCst);
            if !busy.load(Ordering::SeqCst) {
                let _ = join.join();
            }
        }
    }
}

/// The file thread: takes jobs, does one turn of each in arrival order, and reports the finished ones. A write
/// or a read that has bytes left goes behind the jobs that arrived while it ran. It ends when the loop thread
/// has ended, dropping the jobs not finished (a write among them may be partly written) and the open files. The
/// loop thread need not wait for it: when the runtime stops in a call, [`Files::drop`] lets it go, so it can
/// outlive the loop thread and its Poll by the length of that call.
fn run<M>(
    jobs: Receiver<Job>,
    results: Arc<Mutex<VecDeque<Done>>>,
    busy: Arc<AtomicBool>,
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
        // until the loop thread has ended, so the loop thread can still send them. `busy` is set around the
        // check and the turn, so that the loop thread joins this one only when it is not in a call.
        busy.store(true, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        if handle.is_stopped() {
            busy.store(false, Ordering::SeqCst);
            continue;
        }
        carry = turn(job, &mut files, &results, &handle, thread);
        busy.store(false, Ordering::SeqCst);
    }
}

/// The next result to turn this round: leftovers first, and the file thread's finished results only when they are
/// gone. The two queues change places, so nothing is copied and the file thread's queue is not locked while
/// leftovers wait. `None` when both are empty.
fn take_result(local: &mut VecDeque<Done>, shared: &Mutex<VecDeque<Done>>) -> Option<Done> {
    if local.is_empty() {
        std::mem::swap(
            local,
            &mut *shared
                .lock()
                .expect("the file result queue is not poisoned"),
        );
    }
    local.pop_front()
}

/// Does one turn of the job: all of it for open, sync, close, and directory sync, and at most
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
    open.mode(options.mode.unwrap_or(0o644));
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

/// The error of an open or a directory sync refused because the thread holds FILE_OPENS_IN_FLIGHT already.
/// `WouldBlock` because the request is not wrong and would succeed once an earlier one ends, like a call that
/// would block.
fn too_many_opens() -> io::Error {
    io::Error::new(
        ErrorKind::WouldBlock,
        "too many opens and directory syncs are pending on this thread",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    // A finished result of a directory sync with `token`.
    fn done(token: u64) -> Done {
        Done::DirSynced {
            token,
            result: Ok(()),
        }
    }

    /// Catches a limit that does not shrink with the completions that wait, that drops below the minimum while
    /// there is room for it, that lets file results bring the waiting completions to a whole round's worth, or
    /// that leaves the round after one that turned nothing without the minimum.
    #[test]
    fn the_result_limit_follows_the_waiting_completions() {
        for (waiting, limit) in [
            (0, 128),
            (1, 127),
            (112, 16),
            (127, 16),
            (128, 16),
            (239, 16),
            (240, 15),
            (254, 1),
            (255, 0),
            (256, 0),
            (1000, 0),
        ] {
            assert_eq!(result_limit(waiting, false), limit, "{waiting} waiting");
        }
        for waiting in 0..COMPLETION_BATCH {
            assert!(
                waiting + result_limit(waiting, false) < COMPLETION_BATCH,
                "{waiting} waiting"
            );
        }
        // A round that turned nothing is followed by one that turns at least the minimum, even past a round's
        // worth of waiting completions.
        for waiting in 0..COMPLETION_BATCH {
            let limit = result_limit(waiting, true);
            assert!(limit >= FILE_RESULT_MIN, "{waiting} waiting: {limit}");
            if result_limit(waiting, false) == 0 {
                assert_eq!(limit, FILE_RESULT_MIN, "{waiting} waiting");
            }
        }
        assert_eq!(result_limit(1000, true), FILE_RESULT_MIN);
    }

    /// Catches a collection that locks the file thread's queue and takes all of it while leftovers wait: the
    /// leftovers must be turned first, in order, and the shared queue touched only when they are gone.
    #[test]
    fn leftovers_are_turned_before_the_shared_queue_is_touched() {
        let shared = Mutex::new(VecDeque::from([done(3), done(4)]));
        let mut local = VecDeque::from([done(1), done(2)]);
        for token in [1, 2] {
            assert!(
                matches!(
                    take_result(&mut local, &shared),
                    Some(Done::DirSynced { token: got, .. }) if got == token
                ),
                "{token}"
            );
            assert_eq!(shared.lock().unwrap().len(), 2, "{token}");
        }
        for token in [3, 4] {
            assert!(
                matches!(
                    take_result(&mut local, &shared),
                    Some(Done::DirSynced { token: got, .. }) if got == token
                ),
                "{token}"
            );
        }
        assert!(take_result(&mut local, &shared).is_none());
        assert_eq!(shared.lock().unwrap().len(), 0);
    }
}
