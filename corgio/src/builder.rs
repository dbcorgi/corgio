//! Runtime settings.

use crate::buf::{Sizes, DEFAULT_BUFFER_MEMORY, DEFAULT_BUFFER_SIZE, DEFAULT_READ_SIZE};
use crate::handler::{Context, Handler};
use crate::runtime::{Config, Runtime};
use crate::topology;
use std::io;
use std::net::SocketAddr;
use std::thread;

const DEFAULT_EVENT_CAPACITY: usize = 1024;

/// How threads are placed on CPUs. Set with [`Builder::placement`].
///
/// CPU numbers are the OS's logical CPU numbers.
///
/// - Linux: the logical CPU number the kernel assigns (the same as `taskset` and `processor` in `/proc/cpuinfo`).
/// - Windows: the number counted by joining processor groups in group order. Processor `k` of group `g` has the
///   number `k` plus the active processor counts of the groups before `g`.
/// - Other OSes (macOS included) do not support pinning.
///
/// A thread that fails to pin runs unpinned. The runtime still starts, and at startup prints the failed threads
/// and the cause to standard error in one line. [`Runtime::cpus`] and [`Context::cpu`] tell which threads are
/// pinned.
#[non_exhaustive]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Placement {
    /// No pinning. The operating system places the threads. The default.
    #[default]
    Unpinned,
    /// Pins thread i to CPU `cpus[i]`. A thread is pinned before it calls the function that makes the handler,
    /// so the memory the handler first uses is first touched on the pinned CPU.
    Cpus(Vec<usize>),
    /// Reads the machine's CPU layout (NUMA nodes and physical cores), picks a CPU for each thread, and pins it.
    /// After pinning it behaves like [`Placement::Cpus`].
    ///
    /// The chosen CPUs come only from the candidate CPUs. On Linux these are the CPUs the thread that called
    /// [`start`](Builder::start) may run on (`sched_getaffinity`, following `taskset` and the cgroup's cpuset).
    /// A thread that is not pinned separately inherits the process's set, so this is usually the CPUs the
    /// process may run on; but if the calling thread is pinned to one CPU, that one CPU is the only candidate.
    /// On Windows it is the process's affinity mask when there is one processor group, and the active
    /// processors of all groups when there are several.
    ///
    /// For each node, it first lists one CPU per physical core (the smallest number in the core, cores in
    /// ascending order of that number), then lists the remaining hyperthreads after them in the same way.
    /// [`Numa`] decides the order in which nodes are used, and thread i gets the ith CPU of the resulting list.
    /// If [`threads`](Builder::threads) was not called, the thread count is the smaller of the candidate CPU
    /// count and [`std::thread::available_parallelism`], and that many are taken from the front of the list.
    /// This is because the cgroup's CPU quota (`docker --cpus`) does not reduce the candidate CPUs and reduces
    /// only `available_parallelism`. A thread count larger than the candidate CPU count is treated as a
    /// configuration mistake.
    ///
    /// [`start`](Builder::start) decides the order once, and does not follow later changes when CPUs go online
    /// or offline or the CPUs the process may run on change. If the CPU layout cannot be read (an OS without
    /// support such as macOS, or Linux without sysfs), the runtime starts unpinned and at startup prints the
    /// cause to standard error in one line.
    Auto(Numa),
}

/// The order in which automatic placement uses NUMA nodes. There is no default.
///
/// Measured with 32 threads on a 192 vCPU machine (1 socket, 3 NUMA nodes), the latency p99 of `Fill` was
/// lower than that of `Interleave` (0.53\~0.60 ms versus 0.71\~0.73 ms). On a two-socket machine, `Fill` was
/// the fastest when the load generator was on node 0, and the slowest when it was on node 1. `Fill` fills from
/// node 0, so use it when traffic flows on the node 0 side. The numbers are in "Performance" in the README.
///
/// Nodes are used in ascending order of their numbers, and a node with no candidate CPU counts as absent. With
/// only one node, both values produce the same order.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Numa {
    /// Fills one node completely before moving to the next node. With few threads, they gather on one node.
    Fill,
    /// Picks one CPU from each node in turn (node 0, node 1, …, node 0 again). A node whose CPUs are all used
    /// is skipped. Threads are spread evenly across nodes.
    Interleave,
}

/// Which thread an accepted connection is handed to. Set with [`Builder::balance`].
///
/// Used only on the poll path. The io_uring path does not use it, because each thread opens an SO_REUSEPORT
/// listening socket on the same address and the kernel splits the connections ([`Io::Uring`]).
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Balance {
    /// Hands connections to threads in turn, in the order they are accepted. The `n`th connection the runtime
    /// accepts (from 0, counted across all listening sockets) goes to thread `n % thread count`. The default.
    /// Nothing is counted between threads.
    #[default]
    RoundRobin,
    /// Hands the connection to the thread with the fewest registered sockets.
    ///
    /// The value counted per thread is the number of sockets now in that thread's socket table (accepted
    /// connections, [`Context::connect`] calls that did not fail on the spot, and sockets entered with
    /// [`Context::attach`], that have not yet left with [`Context::close`] or [`Context::detach`]), plus the
    /// number of connections sent to that thread but not yet delivered to [`Handler::accepted`]. Every socket
    /// the handler has is counted, not only client connections but also backend connections, idle connections,
    /// and so on. The runtime's listening sockets are not counted. Even when connections arrive all at once, a
    /// sent connection enters the count right away, so they do not pile onto one thread.
    ///
    /// If several threads have the smallest value, the starting point moves by one for each connection and the
    /// connection goes to the first such thread found. So while the values are equal, connections go in turn.
    ///
    /// The value is approximate. With several listening sockets, several threads accepting at the same time can
    /// pick the same thread at the same moment, and a thread can read a value while another thread is adding or
    /// removing a socket. The goal is not to pick the thread with the fewest exactly, but to keep the socket
    /// count roughly even across threads.
    ///
    /// The cost of counting is one atomic operation each time a socket is added or removed and each time a
    /// connection is sent, and reading as many atomic values as there are threads each time a connection is
    /// placed.
    FewestSources,
}

/// The path the runtime ([`Builder::start`]) uses for I/O. Chosen with [`Builder::io`]; [`Runtime::io`] tells
/// the chosen path.
///
/// Both paths make the same behavioral promises (the shape of the completions the handler sees and the
/// delivery guarantees). The differences are in "What differs by path" in the crate documentation.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Io {
    /// Chooses the best path available. The default.
    ///
    /// On Linux with the `uring` feature on, it tries to build a test ring at startup. If that works, it
    /// chooses [`Io::Uring`] and writes `corgio: io: io_uring` to standard error. If not (the kernel is older
    /// than 6.1, the kernel version lacks the fix for the bug that loses multishot receive wakeups, seccomp
    /// blocks it, or a needed operation is missing), it chooses [`Io::Poll`] and writes
    /// `corgio: io: poll (io_uring unavailable: <stage>: <reason>)`.
    /// In other builds it always chooses [`Io::Poll`] and writes nothing (there is only one choice).
    #[default]
    Auto,
    /// The io_uring path (Linux 6.1 or later, `uring` feature). At startup it checks the kernel version and
    /// builds a test ring; if that works, it runs on this path and writes `corgio: io: io_uring` to standard
    /// error. If not, [`Builder::start`] returns the error `io_uring unavailable: <stage>: <reason>`. It does not
    /// fall back to the poll path.
    ///
    /// Kernel version: it must be a version with the fix for the kernel bug where multishot receive loses
    /// wakeups and connections get stuck. That is 6.1.175, 6.6.140, 6.12.86, 6.18.20, 6.19.10 or later, or 7.0
    /// or later. Other versions give an error whose stage is `kernel`.
    ///
    /// In builds with the `uring` feature off or not on Linux, [`Builder::start`] returns an
    /// [`Unsupported`](io::ErrorKind::Unsupported) error.
    Uring,
    /// The path where the runtime reads and writes sockets on the handler's behalf on top of `mio` (epoll on
    /// Linux, kqueue on macOS, IOCP on Windows).
    Poll,
}

/// Collects runtime settings and starts the runtime with [`start`](Builder::start).
#[derive(Clone, Debug)]
pub struct Builder {
    threads: Option<usize>,
    event_capacity: usize,
    listen: Vec<SocketAddr>,
    placement: Placement,
    balance: Balance,
    io: Io,
    buffer_size: usize,
    // If not set, it is `max(64 KiB, buffer_size)`.
    read_size: Option<usize>,
    buffer_memory: usize,
}

impl Builder {
    /// Default settings: the thread count is [`std::thread::available_parallelism`], 1024 event slots, no
    /// listening sockets, no CPU pinning, connections handed to threads in turn, the path is [`Io::Auto`],
    /// 16 KiB per buffer, 64 KiB read at a time, and 128 MiB of buffer memory per thread.
    pub fn new() -> Builder {
        Builder {
            threads: None,
            event_capacity: DEFAULT_EVENT_CAPACITY,
            listen: Vec::new(),
            placement: Placement::Unpinned,
            balance: Balance::RoundRobin,
            io: Io::Auto,
            buffer_size: DEFAULT_BUFFER_SIZE,
            read_size: None,
            buffer_memory: DEFAULT_BUFFER_MEMORY,
        }
    }

    /// The thread count. All threads are created at startup, and their number does not grow or shrink while
    /// running. If this is not called, the thread count is the length of the list when [`Placement::Cpus`] is
    /// set, and the smaller of the candidate CPU count and [`std::thread::available_parallelism`] when
    /// [`Placement::Auto`] is set (`available_parallelism` if the candidate CPUs cannot be read).
    pub fn threads(mut self, threads: usize) -> Builder {
        self.threads = Some(threads);
        self
    }

    /// The maximum number of events a thread takes from Poll at once. Events beyond it are taken in the next
    /// cycle. Used only on the poll path.
    pub fn event_capacity(mut self, events: usize) -> Builder {
        self.event_capacity = events;
        self
    }

    /// Accepts TCP connections on this address. Calling it several times creates that many listening sockets,
    /// and the call order (from 0) is the listening socket number passed to [`Handler::accepted`].
    ///
    /// [`balance`](Builder::balance) decides which thread takes an accepted connection. With the default,
    /// [`Balance::RoundRobin`], the `n`th connection the runtime accepts (from 0, counted across all listening
    /// sockets) goes to thread `n % thread count`.
    ///
    /// On the io_uring path each thread opens one SO_REUSEPORT listening socket on this address, and the kernel
    /// splits the connections. With port 0, the other threads also use the port the kernel chose for the first
    /// socket.
    pub fn listen(mut self, addr: SocketAddr) -> Builder {
        self.listen.push(addr);
        self
    }

    /// How threads are placed on CPUs. The default is [`Placement::Unpinned`].
    pub fn placement(mut self, placement: Placement) -> Builder {
        self.placement = placement;
        self
    }

    /// Which thread an accepted connection is handed to. The default is [`Balance::RoundRobin`].
    pub fn balance(mut self, balance: Balance) -> Builder {
        self.balance = balance;
        self
    }

    /// The path the runtime uses for I/O. The default is [`Io::Auto`].
    pub fn io(mut self, io: Io) -> Builder {
        self.io = io;
        self
    }

    /// The bytes in one runtime buffer ([`Buf`](crate::Buf)). One receive completion carries at most this much,
    /// and buffers to send ([`Context::alloc`]) have this size too. The default is 16 KiB.
    ///
    /// It must be a power of two from 16 KiB to 512 KiB. Otherwise [`start`](Builder::start) returns
    /// [`InvalidInput`](io::ErrorKind::InvalidInput). The upper end, 512 KiB, is the bytes read in one round in
    /// which group shares are split. If one buffer were larger, there would be no unit to split a round by share.
    pub fn buffer_size(mut self, bytes: usize) -> Builder {
        self.buffer_size = bytes;
        self
    }

    /// The bytes a socket that receives a lot reads at once. If not set, it is the larger of 64 KiB and
    /// [`buffer_size`](Builder::buffer_size) (if only `buffer_size` is set to 128 KiB, this is 128 KiB too).
    ///
    /// On the poll path, if a socket's previous read filled its buffer, the next read fills
    /// `read_size / buffer_size` buffers at once (one receive completion comes for each received buffer, in
    /// order). If it fills less, the next read is one buffer again. On the io_uring path it has no per-socket
    /// effect ("What differs by path" in the crate documentation).
    ///
    /// It must be at least [`buffer_size`](Builder::buffer_size), a multiple of it, and at most 512 KiB.
    /// Otherwise [`start`](Builder::start) returns [`InvalidInput`](io::ErrorKind::InvalidInput). The upper end
    /// has the same reason as for `buffer_size`.
    pub fn read_size(mut self, bytes: usize) -> Builder {
        self.read_size = Some(bytes);
        self
    }

    /// The buffer memory of one thread. The buffer count is `buffer_memory / buffer_size` (rounded down), and
    /// the default is 128 MiB (8192 buffers at the default buffer size).
    ///
    /// The buffer count must be from 64 to 65536. Otherwise [`start`](Builder::start) returns
    /// [`InvalidInput`](io::ErrorKind::InvalidInput). The upper end is because buffer numbers are 16 bits (the
    /// buffer number of an io_uring receive buffer ring entry is 16 bits too).
    ///
    /// Not all of it is used from the start. A buffer takes memory when first used. On Linux and macOS each
    /// thread reserves this much address space (real memory is attached when used), and if it cannot be
    /// reserved, `start` returns that OS error. On Windows buffers are allocated one at a time when first used.
    ///
    /// Memory that buffers have not used in the last 10 seconds is released to the OS. It keeps the most used
    /// in those 10 seconds plus 10% (at least 4 MiB), and releases the rest bit by bit within 1% of the
    /// thread's time. It releases even while the thread is busy. The differences between OSes are in item 6 of
    /// "What differs by path" in the crate documentation.
    ///
    /// Each group's receive buffer limit is this buffer count split by share, so when many groups receive at
    /// the same time, the limit of one group gets smaller (at the default, 10 groups with equal shares get 819
    /// buffers each, about 12.8 MiB, and 100 groups get 81, about 1.3 MiB). If that is not enough, raise this
    /// value (item 6 of "Groups and shares" in [`Context`]).
    pub fn buffer_memory(mut self, bytes: usize) -> Builder {
        self.buffer_memory = bytes;
        self
    }

    /// Spawns the threads and starts the runtime.
    ///
    /// `factory` is called once per thread, on that thread, to make that thread's handler. So the handler need
    /// not be `Send`. From the [`Context`] that `factory` receives it can learn the thread number, and it can
    /// also open connections needed from the start ([`Context::connect`]) or create groups. This function
    /// returns without waiting for all the `factory` calls.
    ///
    /// When pinning to CPUs ([`Placement::Cpus`], [`Placement::Auto`]), it returns after waiting for every
    /// thread to finish pinning (or fail), and if a thread could not pin, it prints one line to standard error.
    ///
    /// The path is set with [`io`](Builder::io) (each variant of [`Io`]). [`Runtime::io`] tells the chosen path.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidInput`](io::ErrorKind::InvalidInput) if the thread count or event capacity is 0. The
    /// same holds when the [`Placement::Cpus`] list is empty, holds the same CPU twice, or has a length different
    /// from the thread count set with [`threads`](Builder::threads), and when the thread count is larger than the
    /// candidate CPU count with [`Placement::Auto`]. The same holds when [`buffer_size`](Builder::buffer_size),
    /// [`read_size`](Builder::read_size), or [`buffer_memory`](Builder::buffer_memory) breaks its rule (the error
    /// message states the rule).
    /// A failure to pin and a failure to read the CPU layout are not errors.
    /// If the thread count cannot be determined, Poll cannot be created, the address cannot be bound, or a
    /// thread cannot be spawned, it returns that error. When it returns an error, no threads are left running.
    ///
    /// If [`Io::Uring`] is chosen and the test ring cannot be built, it returns the error
    /// `io_uring unavailable: <stage>: <reason>` (with the kind of the cause); if this build has no io_uring
    /// path, it returns [`Unsupported`](io::ErrorKind::Unsupported). If a thread on the io_uring path cannot
    /// build its ring or buffer pool, it returns that error (it does not fall back to the poll path even if the
    /// test ring worked). The same holds when the eventfd cannot be created or a listening socket cannot be
    /// opened (for a listening socket, `listen <address>: <reason>`).
    pub fn start<H, F>(self, factory: F) -> io::Result<Runtime<H::Message>>
    where
        H: Handler + 'static,
        F: Fn(&mut Context<'_, H::Message>) -> H + Send + Sync + 'static,
    {
        #[cfg(not(all(target_os = "linux", feature = "uring")))]
        let io =
            match self.io {
                Io::Auto | Io::Poll => Io::Poll,
                Io::Uring => return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "io_uring is not available in this build (Linux with the uring feature only)",
                )),
            };
        #[cfg(all(target_os = "linux", feature = "uring"))]
        let requested = self.io;
        let (config, unread) = self.config()?;
        // Chooses the path with a test ring and writes the chosen path in one line. This works the same way as
        // the pinning failure notice (`runtime::report_failures`).
        #[cfg(all(target_os = "linux", feature = "uring"))]
        let io = {
            use crate::uring::probe;
            let (io, line) = probe::resolve(requested, probe::check)?;
            if let Some(line) = line {
                eprintln!("{line}");
            }
            io
        };
        let runtime = Runtime::start(config, io, factory)?;
        report_unread(unread);
        Ok(runtime)
    }

    // Checks the settings and turns them into the config that starts the runtime. If automatic placement could
    // not read the CPU layout, it also returns the cause (this is not an error).
    fn config(self) -> io::Result<(Config, Option<io::Error>)> {
        let read_size = self
            .read_size
            .unwrap_or(DEFAULT_READ_SIZE.max(self.buffer_size));
        let sizes = Sizes::new(self.buffer_size, read_size, self.buffer_memory)?;
        // Why automatic placement could not read the CPU layout.
        let mut unread = None;
        let (threads, cpus) = match self.placement {
            Placement::Unpinned => (self.threads, None),
            Placement::Cpus(cpus) => {
                let threads = self.threads.unwrap_or(cpus.len());
                check_cpus(&cpus, threads)?;
                (Some(threads), Some(cpus))
            }
            Placement::Auto(numa) => {
                let (threads, cpus) = auto(self.threads, numa)?;
                match cpus {
                    Ok(cpus) => (threads, Some(cpus)),
                    Err(error) => {
                        unread = Some(error);
                        (threads, None)
                    }
                }
            }
        };
        let threads = match threads {
            Some(threads) => threads,
            None => thread::available_parallelism()?.get(),
        };
        for (name, value) in [
            ("threads", threads),
            ("event_capacity", self.event_capacity),
        ] {
            if value == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{name} must be at least 1"),
                ));
            }
        }
        let config = Config {
            threads,
            event_capacity: self.event_capacity,
            listen: self.listen,
            cpus,
            balance: self.balance,
            sizes,
        };
        Ok((config, unread))
    }
}

// If automatic placement could not read the CPU layout, prints one line to standard error.
fn report_unread(unread: Option<io::Error>) {
    if let Some(error) = unread {
        eprintln!("corgio: threads are not pinned: cannot read the CPU topology ({error})");
    }
}

// Placement::Auto: decides the thread count and the CPU to pin each thread to. If the candidate CPUs were read,
// the thread count is fixed (InvalidInput if it is too large), and the CPU list has that length. If the CPU
// layout cannot be read, returns the cause instead of the list.
fn auto(threads: Option<usize>, numa: Numa) -> io::Result<(Option<usize>, io::Result<Vec<usize>>)> {
    let allowed = match topology::allowed() {
        Ok(allowed) => allowed,
        Err(error) => return Ok((threads, Err(error))),
    };
    let threads = auto_threads(threads, allowed.len(), || {
        Ok(thread::available_parallelism()?.get())
    })?;
    let cpus = topology::ordered(&allowed, numa).map(|mut cpus| {
        cpus.truncate(threads);
        cpus
    });
    Ok((Some(threads), cpus))
}

// The thread count for Placement::Auto. If not set, it is the smaller of the candidate CPU count (`allowed`) and
// `parallelism()`; a set count larger than the candidate CPU count is InvalidInput.
fn auto_threads(
    threads: Option<usize>,
    allowed: usize,
    parallelism: impl FnOnce() -> io::Result<usize>,
) -> io::Result<usize> {
    match threads {
        None => Ok(allowed.min(parallelism()?)),
        Some(threads) if threads > allowed => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("placement needs {threads} cpus but the calling thread may run on only {allowed} cpus"),
        )),
        Some(threads) => Ok(threads),
    }
}

// Checks that the Placement::Cpus list matches the thread count, is not empty, and has no duplicate CPU.
fn check_cpus(cpus: &[usize], threads: usize) -> io::Result<()> {
    let invalid = |message: String| Err(io::Error::new(io::ErrorKind::InvalidInput, message));
    if cpus.is_empty() {
        return invalid("placement lists no cpus".to_string());
    }
    if cpus.len() != threads {
        return invalid(format!(
            "placement lists {} cpus for {threads} threads",
            cpus.len()
        ));
    }
    let mut sorted = cpus.to_vec();
    sorted.sort_unstable();
    if let Some(pair) = sorted.windows(2).find(|pair| pair[0] == pair[1]) {
        return invalid(format!("placement lists cpu {} twice", pair[0]));
    }
    Ok(())
}

impl Default for Builder {
    fn default() -> Builder {
        Builder::new()
    }
}

#[cfg(test)]
mod tests {
    use super::auto_threads;
    use std::io;

    #[test]
    fn auto_thread_count_is_capped_by_available_parallelism() {
        // 14 candidate CPUs with a CPU quota of 2 (docker --cpus=2) give 2 threads.
        assert_eq!(auto_threads(None, 14, || Ok(2)).unwrap(), 2);
        // If taskset allows only 4, it is 4 even when available_parallelism is larger.
        assert_eq!(auto_threads(None, 4, || Ok(16)).unwrap(), 4);
        // A set count does not look at available_parallelism.
        assert_eq!(auto_threads(Some(3), 4, || panic!("not asked")).unwrap(), 3);
        let error = auto_threads(Some(5), 4, || Ok(8)).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("only 4 cpus"), "{error}");
    }
}
