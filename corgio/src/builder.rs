//! Runtime settings.

use crate::buf::{Sizes, DEFAULT_BUFFER_MEMORY, DEFAULT_BUFFER_SIZE, DEFAULT_READ_SIZE};
use crate::handler::{Context, Handler};
use crate::poll::listen::DEFAULT_BACKLOG;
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

/// Which thread an accepted connection is handed to. Set for every [`Builder::listen`] socket with
/// [`Builder::balance`], or for one listening socket with [`Builder::listen_with`].
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Balance {
    /// Hands connections to threads in turn, in the order they are accepted. The `n`th connection placed in turn
    /// (from 0, counted across all listening sockets; connections [`Handler::place`] placed are not counted) goes
    /// to thread `n % thread count`. The default. Nothing is counted between threads unless another listening
    /// socket uses [`FewestSources`](Balance::FewestSources).
    #[default]
    RoundRobin,
    /// Hands the connection to the thread with the fewest registered sockets.
    ///
    /// The value counted per thread is the number of sockets now in that thread's socket table (accepted
    /// connections, [`Context::connect`] calls that did not fail on the spot, and sockets entered with
    /// [`Context::attach`], that have not yet left with [`Context::close`] or [`Context::detach`]), plus the
    /// number of accepted connections picked for that thread but not yet in its table. Every socket the handler
    /// has is counted, not only client connections but also backend connections, idle connections, and so on.
    /// The runtime's listening sockets are not counted. Even when connections arrive all at once, an accepted
    /// connection enters the count as soon as its thread is picked, so they do not pile onto one thread.
    ///
    /// If several threads have the smallest value, the starting point moves by one for each connection and the
    /// connection goes to the first such thread found. So while the values are equal, connections go in turn.
    ///
    /// The value is approximate. With several listening sockets, several threads accepting at the same time can
    /// pick the same thread at the same moment, and a thread can read a value while another thread is adding or
    /// removing a socket. The goal is not to pick the thread with the fewest exactly, but to keep the socket
    /// count roughly even across threads.
    ///
    /// Counting is on when any listening socket given to the [`Builder`] uses this balance. Then connections
    /// the other listening sockets place are counted too.
    ///
    /// The cost of counting is one atomic operation each time a connection is placed, a socket is connected or
    /// attached, and a socket is closed or detached, and reading as many atomic values as there are threads
    /// each time this balance places a connection.
    FewestSources,
    /// Hands the connection to the thread [`Handler::place`] picks. The thread that owns the listening socket
    /// calls it for each connection with the listening socket number and the peer address. If it returns
    /// `None`, the connection is placed in turn, as with [`RoundRobin`](Balance::RoundRobin). `place` is not
    /// called for listening sockets with another balance.
    Handler,
}

/// How many buffers to offer for a continuous receive ([`recv_vectored`](crate::Context::recv_vectored)).
/// Both policies start with one buffer, respect [`Builder::read_size`] and leave the pool reserve free.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReadPolicy {
    /// Use the configured maximum after a full read and one buffer otherwise.
    #[default]
    AfterFull,
    /// Remember recent bulk transfers separately for each socket.
    ///
    /// A full read allows the configured maximum on the next read, unless the pool limited the
    /// number of buffers. After 64 KiB without a short read or `WouldBlock` (including the bytes
    /// of a final short read), a short read or `WouldBlock` resumes at up to 64 KiB instead of
    /// one buffer. Two successive reads of at most 4 KiB each or 100 ms without a successful
    /// read clear that history. Expiry is checked at the next read, without a timer.
    ///
    /// This can save reads for repeated large replies, at the cost of more work per read and
    /// potentially higher latency for other sockets on the same thread.
    Adaptive,
}

/// Collects runtime settings and starts the runtime with [`start`](Builder::start).
#[derive(Clone, Debug)]
pub struct Builder {
    threads: Option<usize>,
    event_capacity: usize,
    // Each listening socket's address and its own balance; `None` takes `balance`.
    listen: Vec<(SocketAddr, Option<Balance>)>,
    // If not set, it is the longest queue the kernel allows (`DEFAULT_BACKLOG`).
    listen_backlog: Option<u32>,
    placement: Placement,
    balance: Balance,
    buffer_size: usize,
    // If not set, it is `max(64 KiB, buffer_size)`.
    read_size: Option<usize>,
    read_policy: ReadPolicy,
    buffer_memory: usize,
}

impl Builder {
    /// Default settings: the thread count is [`std::thread::available_parallelism`], 1024 event slots, no
    /// listening sockets, the longest listen backlog the kernel allows, no CPU pinning, connections handed to
    /// threads in turn, 16 KiB per buffer, 64 KiB read at a time, and 128 MiB of buffer memory per thread.
    pub fn new() -> Builder {
        Builder {
            threads: None,
            event_capacity: DEFAULT_EVENT_CAPACITY,
            listen: Vec::new(),
            listen_backlog: None,
            placement: Placement::Unpinned,
            balance: Balance::RoundRobin,
            buffer_size: DEFAULT_BUFFER_SIZE,
            read_size: None,
            read_policy: ReadPolicy::default(),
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
    /// cycle.
    pub fn event_capacity(mut self, events: usize) -> Builder {
        self.event_capacity = events;
        self
    }

    /// Accepts TCP connections on this address. Calling it several times creates that many listening sockets,
    /// and the call order (from 0, shared with [`listen_with`](Builder::listen_with)) is the listening socket
    /// number passed to [`Handler::accepted`].
    ///
    /// Listening socket number `k` is owned by thread `k % thread count`, which accepts on it and hands each
    /// connection to the thread [`balance`](Builder::balance) picks.
    ///
    /// [`balance`](Builder::balance) decides which thread takes an accepted connection. With the default,
    /// [`Balance::RoundRobin`], the `n`th connection placed in turn (from 0, counted across all listening
    /// sockets) goes to thread `n % thread count`. The balance set with `balance` applies whether `balance` is
    /// called before or after this.
    pub fn listen(mut self, addr: SocketAddr) -> Builder {
        self.listen.push((addr, None));
        self
    }

    /// Accepts TCP connections on this address, and hands them to threads by `balance` instead of the one set
    /// with [`balance`](Builder::balance). Otherwise the same as [`listen`](Builder::listen): the listening
    /// socket number is its place among the `listen` and `listen_with` calls (from 0).
    pub fn listen_with(mut self, addr: SocketAddr, balance: Balance) -> Builder {
        self.listen.push((addr, Some(balance)));
        self
    }

    /// The backlog of every listening socket (the argument of `listen(2)`): how many connections the kernel
    /// keeps for a listening socket after their TCP handshake has finished and before the runtime accepts them.
    ///
    /// While the queue is full the kernel completes no more handshakes. Linux drops them, and the client sends
    /// its SYN again after 1 second, then 3 and 7, so the connection takes that long to open. The queue fills
    /// when connections arrive faster than the thread that owns the listening socket accepts them: clients
    /// reconnecting all at once after a failover or a restart, for example.
    ///
    /// If this is not called, the backlog is the longest the kernel allows. The kernel also cuts a larger value
    /// down to that limit without an error: `net.core.somaxconn` on Linux (4096 by default since Linux 5.4, 128
    /// before) and `kern.ipc.somaxconn` on macOS (128 by default). Raise that setting if the queue must be
    /// longer. On Linux, `ss -ltn` shows the backlog in effect (`Send-Q`) and the connections waiting now
    /// (`Recv-Q`), and `nstat -az TcpExtListenOverflows` counts the times the queue was full.
    ///
    /// It must be at least 1. Otherwise [`start`](Builder::start) returns
    /// [`InvalidInput`](io::ErrorKind::InvalidInput).
    pub fn listen_backlog(mut self, connections: u32) -> Builder {
        self.listen_backlog = Some(connections);
        self
    }

    /// How threads are placed on CPUs. The default is [`Placement::Unpinned`].
    pub fn placement(mut self, placement: Placement) -> Builder {
        self.placement = placement;
        self
    }

    /// Which thread a connection accepted on a [`listen`](Builder::listen) socket is handed to. The default is
    /// [`Balance::RoundRobin`]. A [`listen_with`](Builder::listen_with) socket keeps its own balance.
    pub fn balance(mut self, balance: Balance) -> Builder {
        self.balance = balance;
        self
    }

    /// The bytes in one runtime buffer ([`Buf`](crate::Buf)). One receive completion carries at most this much,
    /// and buffers to send ([`Context::alloc`]) have this size too. The default is 16 KiB.
    ///
    /// It must be a power of two from 16 KiB to 512 KiB. Otherwise [`start`](Builder::start) returns
    /// [`InvalidInput`](io::ErrorKind::InvalidInput). The upper end, 512 KiB, is the upper bound of the size of
    /// one buffer.
    pub fn buffer_size(mut self, bytes: usize) -> Builder {
        self.buffer_size = bytes;
        self
    }

    /// The bytes a socket that receives a lot reads at once. If not set, it is the larger of 64 KiB and
    /// [`buffer_size`](Builder::buffer_size) (if only `buffer_size` is set to 128 KiB, this is 128 KiB too).
    ///
    /// By default, after a full read the next read takes up to `read_size / buffer_size` buffers.
    /// Each received buffer produces one completion, in order. A short read returns the target to
    /// one buffer. See [`read_policy`](Builder::read_policy) for the adaptive option.
    ///
    /// It also limits how much one send request writes in a round of the loop to
    /// `max(read_size, 2 × buffer_size)` bytes. A larger request ends with a partial
    /// [`Sent`](crate::Completion::Sent), and the handler sends the rest in a new request
    /// ([`send`](crate::Context::send)). So changing `read_size` can change where large sends are split as well
    /// as how much is read at once.
    ///
    /// It must be at least [`buffer_size`](Builder::buffer_size), a multiple of it, and at most 512 KiB.
    /// Otherwise [`start`](Builder::start) returns [`InvalidInput`](io::ErrorKind::InvalidInput). The upper end
    /// is the same as that of `buffer_size`.
    pub fn read_size(mut self, bytes: usize) -> Builder {
        self.read_size = Some(bytes);
        self
    }

    /// Sets the read policy for continuous receives on all threads. The default is
    /// [`ReadPolicy::AfterFull`]. [`recv`](crate::Context::recv) always uses one buffer.
    ///
    /// ```
    /// use corgio::{Builder, ReadPolicy};
    ///
    /// let builder = Builder::new()
    ///     .buffer_size(16 * 1024)
    ///     .read_size(256 * 1024)
    ///     .read_policy(ReadPolicy::Adaptive);
    /// ```
    pub fn read_policy(mut self, policy: ReadPolicy) -> Builder {
        self.read_policy = policy;
        self
    }

    /// The buffer memory of one thread. The buffer count is `buffer_memory / buffer_size` (rounded down), and
    /// the default is 128 MiB (8192 buffers at the default buffer size).
    ///
    /// The buffer count must be from 64 to 65536. Otherwise [`start`](Builder::start) returns
    /// [`InvalidInput`](io::ErrorKind::InvalidInput). The upper end is because buffer numbers are 16 bits.
    ///
    /// Not all of it is used from the start. A buffer takes memory when first used. On Linux and macOS each
    /// thread reserves this much address space (real memory is attached when used), and if it cannot be
    /// reserved, `start` returns that OS error. On Windows buffers are allocated one at a time when first used.
    ///
    /// Memory that buffers have not used in the last 10 seconds is released to the OS. It keeps the most used
    /// in those 10 seconds plus 10% (at least 4 MiB), and releases the rest bit by bit within 1% of the
    /// thread's time. It releases even while the thread is busy.
    ///
    /// On Linux the memory of unused buffers is released to the OS with `MADV_DONTNEED` (the tests check this).
    /// On macOS it is released with `MADV_FREE_REUSABLE`. What shrinks is the memory Activity Monitor shows
    /// (phys_footprint); the RSS in `ps` does not shrink. On Windows the buffers are only dropped, and whether
    /// that memory goes back to the OS was not measured. A thread whose page is larger than its buffer (for
    /// example, 16 KiB buffers on a kernel with 64 KiB pages) does not release memory. If releasing fails (for
    /// example, in a process locked with `mlockall`), that thread stops releasing (with the `logging` feature on,
    /// it prints one line to standard error).
    ///
    /// When the buffers run out, receives wait for buffers. If that happens while the handler returns its
    /// buffers, raise this value (item 2 of "Receiving" in [`Context`]).
    pub fn buffer_memory(mut self, bytes: usize) -> Builder {
        self.buffer_memory = bytes;
        self
    }

    /// Spawns the threads and starts the runtime.
    ///
    /// `factory` is called once per thread, on that thread, to make that thread's handler. So the handler need
    /// not be `Send`. From the [`Context`] that `factory` receives it can learn the thread number, and it can
    /// also open connections needed from the start ([`Context::connect`]). This function
    /// returns without waiting for all the `factory` calls.
    ///
    /// When pinning to CPUs ([`Placement::Cpus`], [`Placement::Auto`]), it returns after waiting for every
    /// thread to finish pinning (or fail), and if a thread could not pin, it prints one line to standard error.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidInput`](io::ErrorKind::InvalidInput) if the thread count, event capacity, or
    /// [`listen_backlog`](Builder::listen_backlog) is 0. The same holds when the [`Placement::Cpus`] list is empty, holds the same CPU twice, or has a length different
    /// from the thread count set with [`threads`](Builder::threads), and when the thread count is larger than the
    /// candidate CPU count with [`Placement::Auto`]. The same holds when [`buffer_size`](Builder::buffer_size),
    /// [`read_size`](Builder::read_size), or [`buffer_memory`](Builder::buffer_memory) breaks its rule (the error
    /// message states the rule).
    /// A failure to pin and a failure to read the CPU layout are not errors.
    /// If the thread count cannot be determined, Poll cannot be created, the address cannot be bound, or a
    /// thread cannot be spawned, it returns that error. When it returns an error, no threads are left running.
    pub fn start<H, F>(self, factory: F) -> io::Result<Runtime<H::Message>>
    where
        H: Handler + 'static,
        F: Fn(&mut Context<'_, H::Message>) -> H + Send + Sync + 'static,
    {
        let (config, unread) = self.config()?;
        let runtime = Runtime::start(config, factory)?;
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
        // `listen` takes a C int. A value beyond it means "as long as the kernel allows" all the same.
        let backlog = match self.listen_backlog {
            Some(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "listen_backlog must be at least 1",
                ))
            }
            Some(connections) => i32::try_from(connections).unwrap_or(i32::MAX),
            None => DEFAULT_BACKLOG,
        };
        let config = Config {
            threads,
            event_capacity: self.event_capacity,
            listen: self
                .listen
                .into_iter()
                .map(|(addr, balance)| (addr, balance.unwrap_or(self.balance)))
                .collect(),
            backlog,
            cpus,
            sizes,
            read_policy: self.read_policy,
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
