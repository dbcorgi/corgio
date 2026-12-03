# corgio

[한국어](README.md) | English

**One thread per core, one event loop per thread.**

corgio is a Rust network runtime library built on [mio](https://github.com/tokio-rs/mio). Everything that happens on a connection is handled by one thread from start to finish. The base layer has no `async`/`await`. When a socket's readiness event (a notice that it can now be read or written) arrives, the runtime calls the handler directly. To write `async`/`await` code, enable the `rt` feature and use the `corgio::rt` module that sits on top. It is built for servers with many connections and little work per connection, such as proxies and gateways.

```mermaid
flowchart LR
  C(["Connection"]) --> A{{"Placement"}}
  A --> T0["Thread 0<br/>event loop<br/>handler"]
  A --> T1["Thread 1<br/>event loop<br/>handler"]
  A --> T2["Thread N-1<br/>event loop<br/>handler"]
  T0 <-. "messages" .-> T1
  T1 <-. "messages" .-> T2
```

A connection handed to a thread never leaves that thread. Between threads there are no locks, no work stealing (idle threads taking work from other threads), and no shared task queue. If something must go to another thread, user code passes it over explicitly as a message.

| | |
|---|---|
| **Execution model** | The thread count is fixed at startup, and each thread has its own mio Poll |
| **Programming model** | The runtime calls the methods of the user's `Handler` on the thread where the event occurred |
| **Contents** | A single crate, `corgio`, with connection accept and thread placement, timers, share-based scheduling within a thread, messages between threads, and CPU pinning with automatic NUMA placement. TLS (`corgio::tls`) and `async`/`await` (`corgio::rt`: tasks, TCP, timers and `Interval`, channels, TLS) are optional features (see "Features" below) |
| **Dependencies** | mio, plus `libc` (Linux) and `windows-sys` (Windows) called directly for CPU pinning (both the same versions mio uses). The TLS features (`aws-lc-rs`, `ring`) add [rustls](https://github.com/rustls/rustls), and the `rt` feature adds nothing |
| **Safety** | `unsafe` appears only in the two OS-call modules for CPU pinning and reading the CPU layout (`affinity`, `topology`). `corgio::tls` and `corgio::rt` use `#![forbid(unsafe_code)]` |
| **Status** | 0.1.0, not yet published. The public API may change |

## Design

In a server that receives requests, forwards them to a backend, and returns the responses hundreds of thousands of times per second, the expensive part is not computation but **waking threads**. Measured on a relay server written in Go, CPU per command was 7.5\~9.7 µs when the thread that received a command processed it itself, and 33\~39 µs when every command woke another thread (Docker on macOS).

So in corgio the thread that receives a request processes it to the end. Two tools let the connections within a thread share its time fairly.

- **Turn budget**: The cap on how much one connection is processed at a time (64 KiB by default), kept by the handler. A handler that uses it up requests its next turn and yields the thread.
- **Groups and shares**: Connections are put into groups, and each group gets a share. When several groups are busy, thread time is split in proportion to their shares.

### Use cases

| Good fit | Poor fit |
|---|---|
| Servers with many connections and short work per connection, such as proxies and gateways | Spreading long CPU-bound computation across many threads |
| Services that need consistent latency | Programs that need the tokio ecosystem (hyper, tonic, and so on) |
| Handling connection state without locks | Expecting threads to share work automatically |

If you need libraries from the tokio ecosystem, [tokio](https://tokio.rs) is the better choice. Tasks in `corgio::rt` never leave the thread they were spawned on, so they need not be `Send`. However, the tokio I/O traits are not implemented.

## Architecture

### System context

corgio is a library that network servers use, sitting between user code (handlers) and the operating system.

```mermaid
flowchart LR
  CL["Client<br/>[external system]"]
  subgraph APP["Network server [system]"]
    H["Handler<br/>[user code]"]
    CG["corgio<br/>[library]"]
    H -->|"register · request"| CG
    CG -->|"deliver events"| H
  end
  UP["Backend<br/>[external system]"]
  OS["Operating system<br/>[external system]"]
  CL ==>|"TCP · TLS"| APP
  APP ==>|"TCP · TLS"| UP
  CG -->|"mio"| OS
```

### Process layout

A process has N threads, and each thread has its own event loop and handler. Thread 0 owns the listening sockets (sockets that accept new connections). By default the nth connection goes to thread n % N; with `Builder::balance(Balance::FewestSources)` it goes to the thread with the fewest registered sockets (see "Connection placement" below).

```mermaid
flowchart TB
  CL["Client<br/>[external system]"]
  subgraph P["Server process"]
    direction TB
    L["Listening socket<br/>owned by thread 0"]
    subgraph T0["Thread 0"]
      E0["Event loop<br/>[corgio]"]
      H0["Handler<br/>[user code]"]
      E0 <--> H0
    end
    subgraph T1["Thread 1"]
      E1["Event loop<br/>[corgio]"]
      H1["Handler<br/>[user code]"]
      E1 <--> H1
    end
    subgraph TN["Thread N-1"]
      EN["Event loop<br/>[corgio]"]
      HN["Handler<br/>[user code]"]
      EN <--> HN
    end
    L -->|"to thread<br/>n % N"| E0
    L -.->|"message queue"| E1
    L -.->|"message queue"| EN
  end
  UP["Backend<br/>[external system]"]
  CL ==> L
  H0 ==> UP
  H1 ==> UP
  HN ==> UP
```

- Threads share no state. Poll, timers, groups, and connection state all belong to one thread. So handlers and their state need not be `Send`, and there is nothing to lock. With `Balance::FewestSources`, the threads share only one atomic per thread that counts its sockets.
- The only path between threads is a message queue. It is used only when thread 0 hands an accepted connection to another thread, and when a handler sends a message (sockets included) to another thread. The sender pushes onto the message queue and wakes the receiving thread.
- A thread with nothing to do sleeps. It waits in Poll until the next event or the nearest timer deadline, and does not wake periodically.

### Module layout

Components of the `corgio` crate depend only in the direction of the arrows below; there are no reverse dependencies.

```mermaid
flowchart TB
  U["Handler<br/>[user code]"]
  subgraph C["corgio [crate]"]
    direction TB
    B["builder"]
    R["runtime"]
    D["driver"]
    N["net"]
    HD["handler"]
    HA["handle"]
    TM["timers"]
    S["sources"]
    SH["shares"]
    B --> R --> D
    D --> N --> HD
    HD --> HA
    HD --> TM --> S
    HD --> S --> SH
  end
  subgraph T["Optional modules [feature]"]
    AS["rt<br/>[rt]"]
    TS["tls::TlsStream<br/>[aws-lc-rs or ring]"]
  end
  M["mio<br/>[external library]"]
  RT["rustls<br/>[external library]"]
  U -->|"implements"| HD
  U -->|"uses"| TS
  U -->|"uses"| AS
  AS -->|"implements"| HD
  AS --> TS
  D --> M
  TS --> RT
```

| Component | Responsibility |
|---|---|
| `builder` | Collects settings and starts the runtime |
| `runtime` | Spawns N threads, signals stop, and waits for them to finish. If one thread dies, it stops everything |
| `driver` | The event loop of one thread, repeating the "Event loop cycle" below |
| `net` | Hands connections accepted by the listening sockets to threads, round-robin or to the thread with the fewest registered sockets. If an accept fails for lack of file descriptors, it retries 0.5 seconds later |
| `handler` | The `Handler` trait users implement, and the `Context` lent to each call |
| `handle` | Used outside the runtime threads to send messages or stop the runtime |
| `timers` | Per-thread timers: set, cancel, and move deadlines |
| `sources` | The table of registered sources (sockets and the like registered with Poll). IDs carry a generation so a released ID is never confused with a new registration |
| `shares` | Gives the next job to the group with the smallest time used divided by share |
| `tls` | Handles TLS on top of a socket the handler owns. Uses only `corgio`'s public API and rustls |
| `rt` | Runs `async`/`await` tasks on one executor handler per thread. Uses only `corgio`'s public API, plus `tls` when a TLS feature is enabled too |

### Event loop cycle

A thread repeats the order below forever. As long as handlers respect the turn budget, timers and messages are not delayed even when some connections have a lot to process. On a thread that has created groups, readiness events also go into the group queues together with requested turns, and are delivered according to shares.

```mermaid
flowchart LR
  P(["Wait in Poll"]) --> T["Due<br/>timers"]
  T --> R["Ready<br/>sources"]
  R --> M["Received<br/>messages"]
  M --> Q["Requested<br/>turns"]
  Q --> P
```

### Request flow

The flow of a relay server forwarding a client's command to a backend and returning the response. Every step happens on the same thread. `ready` is called when a socket is ready, and `turn` when a requested turn comes.

```mermaid
sequenceDiagram
  participant C as Client
  participant E as Event loop (corgio)
  participant H as Handler (user code)
  participant U as Backend
  C->>E: command bytes arrive
  E->>H: ready(client socket)
  H->>U: write the command read to the backend socket
  U->>E: response bytes arrive
  E->>H: ready(backend socket)
  H->>C: write the response read to the client socket
  Note over E,H: If the response exceeds the turn budget,<br/>the handler moves only the budget,<br/>requests a turn with request_turn, and returns
  E->>H: turn(backend socket)
  H->>C: write the rest
```

## Performance

Measured on Linux with an example that passes bytes unchanged between clients and Redis (`examples/redis_relay.rs`). The comparison is a forwarding program with the same structure (one thread per core) built on tokio.

| Load (16-byte GET) | corgio — CPU per command | tokio — CPU per command | Throughput | Latency p99 |
|---|---|---|---|---|
| 1 Redis, 50 connections | 18.3\~18.4 µs | 18.8\~19.0 µs | 140k/s | 0.5 ms |
| 4 Redis, 50 connections each | 11.5 µs | 11.5\~11.6 µs | 560k\~570k/s | 0.4 ms |
| 4 Redis, 500 connections each | 11.8\~11.9 µs | 12.0\~12.1 µs | 530k\~540k/s | 2.5\~2.6 ms |

CPU per command is the CPU time used by the relay server divided by the number of commands processed. Under this load Redis was the bottleneck, so throughput and latency were the same for both implementations; that is why they are compared by CPU per command.

- With the same structure, the cost is almost the same as tokio (within 3%). This does not mean corgio is faster; it means working at the lower layer directly costs nothing extra.
- The corgio values above were measured on code from before the group feature. With groups, the clock is read once per job; with one group per target as in the example, measured side by side on the same day, CPU per command was 1\~3% higher. The cost of code with the group feature but without groups was not measured separately on Linux.
- The same forwarding program written with `async`/`await` in `corgio::rt` (`examples/async_relay.rs`), measured side by side on the same day, had 3\~8% higher CPU per command (3\~5% for 16-byte GET, 8% for 300 KB responses), with the same throughput and latency.
- Conditions: relay server on AWS c8i.8xlarge (8 threads on 8 physical cores), Redis on c8i.4xlarge, same availability zone, kernel 6.18, 2 runs per configuration. Values are from test machines, not production, and TLS and burst load were not measured.

The effect of share-based scheduling was measured by putting connections to two targets on a single thread. Target A had 200 connections reading 300 KB responses, and target B had 4 connections sending short commands. These are reference values measured in Docker on macOS.

| | No groups | One group per target, equal shares |
|---|---|---|
| B throughput | 1,700\~2,000 /s | 4,600\~4,800 /s |
| B latency p99 | 7.1\~7.4 ms | 1.1 ms |

The effect of CPU pinning (running a thread only on designated cores) was measured on AWS c8i.48xlarge (192 vCPU, one socket exposed as 3 NUMA nodes). A NUMA node is a group of CPUs together with the memory they reach fastest. The load generator was kept on physical cores separate from the relay server, and the responses were short GETs. Each configuration was measured twice.

| 32 threads, 1 Redis | Not pinned | `Auto(Numa::Fill)` | `Auto(Numa::Interleave)` |
|---|---|---|---|
| Latency p99 (`redis_relay`) | 0.97\~1.00 ms | 0.56\~0.60 ms | 0.71\~0.72 ms |
| Latency p99 (`async_relay`) | 0.84\~0.93 ms | 0.53\~0.56 ms | 0.73 ms |
| Thread migrations during the run | 782\~1,266 | 32\~35 | 31\~35 |

- CPU per command was the same across the three placements, within 3%. With 8 threads, latency did not differ either.
- So on a single-socket machine running many threads, pinning is recommended, and `Numa::Fill` is the recommended automatic placement.

On a two-socket AWS c7i.48xlarge (192 vCPU, one NUMA node per socket), we also measured 32 threads, 4 Redis, and short GETs. The results flipped depending on which socket the load generator was on.

| Load generator | Placement | Throughput | CPU per command | Latency p99 |
|---|---|---|---|---|
| Node 0 | Not pinned | 355k\~358k/s | 20.0 µs | 0.90 ms |
| Node 0 | `Auto(Numa::Fill)` | 529k\~530k/s | 16.0\~16.1 µs | 0.82 ms |
| Node 0 | `Auto(Numa::Interleave)` | 423k\~424k/s | 18.8\~18.9 µs | 0.78\~0.81 ms |
| Node 1 | Not pinned | 507k\~508k/s | 15.1\~15.2 µs | 0.79\~0.80 ms |
| Node 1 | `Auto(Numa::Fill)` | 350k\~351k/s | 21.4\~21.5 µs | 0.91 ms |
| Node 1 | `Auto(Numa::Interleave)` | 415k\~418k/s | 18.4\~18.7 µs | 0.78 ms |

- `Fill` puts all 32 threads on node 0. It was fastest when the load generator was on the same socket, and slowest when it was on the other socket.
- So on a two-socket machine, `Fill` is not always better. The gain comes from placing the threads on the same socket as where the traffic flows (clients, network card) `[hypothesis: consistent with the table above, but the cause was not isolated]`.
- Large responses were not measured. Values are from test machines, not production.

## Supported environments

| | |
|---|---|
| **Operating systems** | Linux (epoll), macOS (kqueue), Windows (IOCP) |
| **Architectures** | Only targets with 64-bit pointers are supported. Other targets do not compile |
| **Rust** | 1.88 or later. CI compiles with this version on all three OSes |
| **io_uring** | Not used yet. Linux uses epoll |
| **mio** | The public API has no mio types. corgio has its own sockets (`corgio::net`), event kinds (`corgio::Interest`), and registrable things (`corgio::Source`). So corgio's public API stays the same even when mio's major version changes |
| **CI** | Format check, static analysis (clippy), tests on Linux, macOS, and Windows, and TLS tests with two crypto providers (aws-lc-rs, ring) |

The full list of OS-specific behavior is in "플랫폼" (Platform) in the `corgio` crate documentation.

| | Linux | macOS | Windows |
|---|---|---|---|
| **Readiness events** | Arrive only when the state changes | Same as Linux | Each time a read or write returns `WouldBlock`, the event for a direction that is ready arrives again |
| **Registrable sources** | Anything with a file descriptor (`AsRawFd`) | Same as Linux | Only `corgio::net` sockets (`TcpStream`, `UdpSocket`). Sockets you create yourself are wrapped with `from_std` and registered. Listening sockets cannot be registered directly (`Builder::listen` handles listening) |
| **Timer lateness** | Under 1 ms | Almost none | Up to the system timer interval (usually 15.6 ms) |
| **CPU pinning of threads** (`Placement::Cpus`, `Placement::Auto`) | Works | Does not work. Runs without pinning and prints one warning line at startup | Works |
| **Connections not accepted** | Stay in the kernel's backlog queue | Dropped | Not verified |

On Windows, to avoid spinning, a handler must handle **only the directions the event reported** (read only when a read event arrived). If an accept fails for lack of file descriptors, corgio retries accepting 0.5 seconds later. On macOS, connections dropped in the meantime are lost, and connections arriving after that are accepted.

## Repository layout

```text
corgio/          Runtime crate. src/tls/ (tls module) and src/rt/ (rt module) are enabled by features
examples/        Examples built only on the public API (redis_relay, async_relay: Redis relay servers)
```

## Features

There is a single crate, `corgio`, and no features are enabled by default. Without features you get only the core runtime used through handlers. Enable what you need in the `corgio` dependency in `Cargo.toml`, as in `features = ["rt", "aws-lc-rs", "tls12", "logging"]`. The TLS feature names follow rustls.

| Feature | Enables |
|---|---|
| `rt` | `corgio::rt` (the `async`/`await` layer on top of the core runtime). Adds no dependencies. |
| `aws-lc-rs` | `corgio::tls`, with aws-lc-rs as the crypto backend. Together with `rt`, also `corgio::rt::tls`. |
| `ring` | Same as `aws-lc-rs`, with ring as the backend. |
| `tls12` | Allows TLS 1.2 (TLS 1.3 only when off). Does not enable the TLS module by itself. |
| `logging` | rustls logging through the `log` crate. Does not enable the TLS module by itself. |
| `tls` | `corgio::tls` without a backend. The backend features enable it, so it is usually not listed. |

Enable only one of the two backend features. The reason is in "rustls and crypto backends" below.

## Usage

Implement `Handler` and start it with `Builder`. There is one handler per thread, created on that thread and called only on that thread. Handlers own the sockets; the runtime passes only IDs (`Id`) and events.

Here is a server that counts and discards the bytes it receives. All Rust code in this document is compiled and run by `cargo test` as doctests.

```rust
use corgio::net::TcpStream;
use corgio::{Builder, Context, Handler, Id, Interest, Ready};
use std::collections::HashMap;
use std::io::{ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A handler that counts and discards the bytes it receives. One is created per thread.
struct Discard {
    conns: HashMap<Id, TcpStream>,
    received: Arc<AtomicUsize>,
}

impl Discard {
    /// One turn. Events arrive only once per state change, so read until WouldBlock.
    /// If the turn budget runs out first, request the next turn and yield the thread to other connections.
    fn drain(&mut self, cx: &mut Context<'_, ()>, id: Id) {
        let Some(stream) = self.conns.get_mut(&id) else { return };
        let mut buf = [0; 4096];
        let mut budget = cx.turn_budget();
        loop {
            if budget == 0 {
                return cx.request_turn(id);
            }
            let max = budget.min(buf.len());
            match stream.read(&mut buf[..max]) {
                Ok(0) => break,
                Ok(n) => {
                    self.received.fetch_add(n, Relaxed);
                    budget -= n;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => break,
            }
        }
        // The peer closed or an error occurred. Deregister first, then drop the socket.
        if let Some(mut stream) = self.conns.remove(&id) {
            let _ = cx.deregister(id, &mut stream);
        }
    }
}

impl Handler for Discard {
    type Message = ();

    fn accepted(
        &mut self,
        cx: &mut Context<'_, ()>,
        _listener: usize,
        mut stream: TcpStream,
        _peer: SocketAddr,
    ) {
        if let Ok(id) = cx.register(&mut stream, Interest::READABLE) {
            self.conns.insert(id, stream);
        }
    }

    fn ready(&mut self, cx: &mut Context<'_, ()>, id: Id, _ready: Ready) {
        self.drain(cx, id);
    }

    fn turn(&mut self, cx: &mut Context<'_, ()>, id: Id) {
        self.drain(cx, id);
    }
}

fn main() -> std::io::Result<()> {
    let received = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&received);
    let runtime = Builder::new()
        .threads(2)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| Discard {
            conns: HashMap::new(),
            received: Arc::clone(&counter),
        })?;

    // A plain client outside the runtime.
    let mut client = std::net::TcpStream::connect(runtime.local_addrs()[0])?;
    client.write_all(b"hello")?;
    drop(client);
    let deadline = Instant::now() + Duration::from_secs(10);
    while received.load(Relaxed) < 5 {
        assert!(Instant::now() < deadline, "the server did not read the bytes in time");
        std::thread::yield_now();
    }

    runtime.stop();
    runtime.join()
}
```

Writing (keeping unwritten bytes and waiting for a write event), non-blocking connect, and half-close (closing only one direction) are shown in `examples/redis_relay.rs`.

### Connection placement

With the default (`Balance::RoundRobin`), connections accepted by the listening sockets are handed to threads in turn, in the order they were accepted. The nth connection goes to thread n % N. If connection lifetimes vary widely, the number of connections per thread can drift apart. In that case, use `Builder::new().balance(Balance::FewestSources)` to hand each connection to the thread with the fewest registered sockets.

- **What is counted**: Every socket registered on that thread and not yet `deregister`ed (client, backend, idle connections, UDP, and so on), plus connections sent to that thread but not yet delivered to the handler. Listening sockets and `create_token` slots are not counted.
- **Ties**: The starting point shifts with each connection, so ties are broken round-robin.
- **Accuracy**: Approximate. With several listening sockets, threads accepting at the same time can pick the same thread.
- **`RoundRobin`**: Counts nothing.

## Timers

Timers are per thread and fire only on the thread that set them. A timer fires once and is done.

- `cx.set_timer(deadline, value)` / `cx.set_timer_after(duration, value)`: Sets a timer and returns a `TimerId`. When it fires, `Handler::timer` is called with that ID and the value (`usize`, for carrying a connection table index and the like).
- `cx.cancel_timer(id)`: Cancels it. `true` if the timer had not fired yet.
- `cx.reset_timer(id, new deadline)`: Moves the deadline. The ID and value stay the same.

A timer never fires before its deadline and fires at most once. Cancelling or moving a timer by the ID of one that has already fired or been cancelled returns `false` and does nothing. The thread checks for due timers on every cycle of the event loop, so timers are not delayed even on a busy thread.

A thread with nothing to do sleeps until the nearest deadline, or indefinitely if there are no timers. However, it never sleeps longer than 1,000,000 seconds (about 11.6 days) at a time. So a thread with only timers further out than that wakes once per that interval and goes back to sleep.

If the duration given to `set_timer_after` is too large to add to the current time (such as `Duration::MAX`), it does not panic; instead it sets a timer that never fires. That ID is still valid, so it can be cancelled or given a deadline with `reset_timer`.

```rust
use corgio::{Builder, Context, Handler, Id, Ready, TimerId};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// A handler that, on receiving a message, sets a timer to fire 20 milliseconds later, and when it fires reports the time elapsed.
struct Alarm {
    pending: Option<(TimerId, Instant)>,
    rang: mpsc::Sender<Duration>,
}

impl Handler for Alarm {
    type Message = ();

    fn ready(&mut self, _cx: &mut Context<'_, ()>, _id: Id, _ready: Ready) {}

    fn message(&mut self, cx: &mut Context<'_, ()>, _message: ()) {
        // Take the time before setting the timer. The timer does not fire until 20 milliseconds after this instant.
        let set_at = Instant::now();
        // 7 is the value carried by the timer. It comes back unchanged when the timer fires.
        let timer = cx.set_timer_after(Duration::from_millis(20), 7);
        self.pending = Some((timer, set_at));
    }

    fn timer(&mut self, _cx: &mut Context<'_, ()>, timer: TimerId, data: usize) {
        let (pending, set_at) = self.pending.take().unwrap();
        assert_eq!((timer, data), (pending, 7));
        self.rang.send(set_at.elapsed()).unwrap();
    }
}

fn main() -> std::io::Result<()> {
    let (rang, rings) = mpsc::channel();
    let runtime = Builder::new().threads(1).start(move |_cx| Alarm {
        pending: None,
        rang: rang.clone(),
    })?;

    runtime.handle().send(0, ()).unwrap();
    let waited = rings.recv_timeout(Duration::from_secs(10)).unwrap();
    assert!(waited >= Duration::from_millis(20));

    runtime.stop();
    runtime.join()
}
```

`examples/redis_relay.rs` shows connect and idle timeouts built with a single timer per connection. The idle timeout does not move the timer every time bytes flow. It records only the time of the last activity, and when the timer fires, sets it again for the remaining time.

## Groups and shares

Without groups, a thread's time is split by the number of busy connections. A side with 100 busy connections gets 100 times as much as a side with 1, and when many connections move large data, other connections' short requests wait behind them. Groups prevent this skew. User code decides how to group connections (by peer, user, request type, and so on).

- `cx.create_group(share)`: Creates a group on this thread and returns a `Group`. The share is an integer from 1 to `MAX_SHARE` (10000) and is used only as a ratio to other groups.
- `cx.register_in(group, source, interest)`: Registers the source in that group; the group does not change until it is deregistered. `cx.register` and listening sockets go into the default group (`Group::default()`, initial share `DEFAULT_SHARE` = 100).
- `cx.set_share(group, share)`: Changes the share. It applies from the job running now.
- `cx.remove_group(group)`: Removes the group. Returns `ResourceBusy` if sources remain, and the default group cannot be removed.

Groups are per thread. Their IDs are valid only on the thread that created them, and shares are not balanced across threads.

What is divided is the time spent on jobs of the sources in a group. Here one job means the runtime taking that source off the queue once and delivering it. One `Handler::ready` call or one `Handler::turn` call is one job, and if a turn and an event were both waiting, the two back-to-back calls `turn` and `ready` are one job. Since it is time measured by reading the clock before and after the job, not bytes or call counts, a group whose jobs are heavy (moving large results or using TLS) is called that much less often.

A thread that has created groups puts readiness events and requested turns into the queue of the source's group. Then, among groups whose queues are not empty, it delivers jobs first from the group with the smallest time used so far divided by share.

- Groups that always have work split the thread's handler time in proportion to their shares. A job is never interrupted midway, so the amount a group uses beyond its share never exceeds the time of one of its jobs (at most two calls).
- A group with no work cannot save up its share. A group that gets work after a long idle period also uses only its share from then on. However, a group that gets work while another group's job is running may start ahead by up to the time of that one job.
- If only one group has work, it uses the whole thread regardless of shares.
- Sources in the same group are called once each, in the order they entered the queue.

Which group the time is charged to depends on the kind of job.

- **`ready` and `turn` of a registered source**: That source's group.
- **Accepts on a listening socket**: The default group. `accepted`, called on the spot when the same thread keeps the connection, is also charged to the default group, whichever group the connection is registered in.
- **Timers, messages, and `accepted` for connections handed over by another thread**: Charged to no group, and delivered regardless of shares.

A thread that has created groups runs queued jobs for at most 0.5 milliseconds at a time before returning to Poll. There it puts new events into the queues and checks due timers, messages, and the stop flag. A job that is running finishes even if it exceeds 0.5 milliseconds. So no matter how much work piles up in one group, a source of another group that just became ready waits only that long plus one job before entering the queue. This applies to jobs that run after the call that created the first group returns.

### Thread modes and delivery guarantees

A thread delivers readiness events and requested turns differently depending on whether it has created groups. Once it creates even one group, all sources on that thread, including those left in the default group, are delivered the other way; once all created groups are removed, it returns to the original way.

| | Thread without groups | Thread with groups |
|---|---|---|
| Readiness events | Delivered where they are received from Poll | Put into the source's group queue, then delivered. Events arriving while queued are merged into one |
| Requested turns | Delivered once per cycle, in queue order | Delivered by group share and queue order. May come again within the same cycle |
| When a turn and an event are both waiting | Called separately | `turn` is called, immediately followed by `ready` |
| Time spent running queued jobs | Runs every queued job once | At most 0.5 milliseconds at a time |
| Clock | Not read | Read once per job |

On either kind of thread, and even while switching from one to the other, the following three hold.

- A readiness event for a valid registration is delivered to `ready` for that ID. It may be delivered on its own or merged into an event delivered later for the same ID. It is never delivered for the ID of a released registration.
- A requested turn is delivered to `turn` exactly once while that registration is valid.
- Due timers, messages, and stop are not delayed no matter how many events and turns are piled up.

The other cells of the table are not guaranteed behavior. Do not write handlers that rely on whether an event is delivered in the cycle it was received, whether read and write events arrive merged, or whether `turn` and `ready` for the same ID are called back to back.

On a thread with groups, when `ready` for an ID is called right after `turn` for the same ID, and both methods read and write a full turn budget, that source works up to twice the budget at once. To prevent this, in a `ready` whose immediately preceding call was `turn` for the same ID, do not read or write; defer to the next turn with `request_turn` (`examples/redis_relay.rs` does this). The other examples in this document and the doc examples in `corgio::tls` create no groups, so the two calls never come together, and they do not do this.

```rust
use corgio::net::TcpStream;
use corgio::{Builder, Context, Group, Handler, Id, Interest, Ready, DEFAULT_SHARE};
use std::net::SocketAddr;

/// A handler that keeps one group per listening socket and puts accepted connections in that group.
struct Tenants {
    groups: Vec<Group>,
    conns: Vec<(Id, TcpStream)>,
}

impl Handler for Tenants {
    type Message = ();

    fn accepted(
        &mut self,
        cx: &mut Context<'_, ()>,
        listener: usize,
        mut stream: TcpStream,
        _peer: SocketAddr,
    ) {
        // This connection's readiness events and turns are delivered within the share of its listening socket's group.
        let group = self.groups[listener];
        if let Ok(id) = cx.register_in(group, &mut stream, Interest::READABLE) {
            self.conns.push((id, stream));
        }
    }

    // Reading and writing work the same as without groups.
    fn ready(&mut self, _cx: &mut Context<'_, ()>, _id: Id, _ready: Ready) {}
}

fn main() -> std::io::Result<()> {
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    // When work piles up on the connections of both listening sockets, the thread's time is split 1:3.
    let shares = [DEFAULT_SHARE, 3 * DEFAULT_SHARE];
    let runtime = Builder::new()
        .threads(1)
        .listen(any)
        .listen(any)
        .start(move |cx| Tenants {
            // Groups are per thread, so create them in this function, which is called once per thread.
            groups: shares
                .iter()
                .map(|&share| cx.create_group(share).unwrap())
                .collect(),
            conns: Vec::new(),
        })?;

    runtime.stop();
    runtime.join()
}
```

A relay server with one group per target is in `examples/redis_relay.rs`.

## TLS

`corgio::tls::TlsStream` binds one non-blocking socket owned by the handler to one rustls session. It exists only when a crypto backend feature (`aws-lc-rs` or `ring`) is enabled. The side accepting TLS from clients (`TlsStream::server`) and the side connecting to a backend over TLS (`TlsStream::client`) are the same type. What you register with the runtime is still the socket (`socket_mut`). The stream knows nothing about the runtime; it reads and writes the socket only when the handler receives an event and calls the stream's methods. No call blocks.

| Method | What it does |
|---|---|
| `server(socket, config, prefix)` / `client(socket, config, name, prefix)` | Starts TLS without reading or writing the socket. `prefix` is TLS bytes the handler already read from the socket before that (`&[]` if none). On failure it returns a `StartError` holding the cause (`error()`) and the socket (`into_socket()`, `into_parts()`), so take the socket out and deregister it if it was registered, or otherwise just propagate it as an `io::Error` with `?`. |
| `handshake()` | Advances the handshake as far as it can without blocking; `true` once it is done. |
| `read(buf)` / `write(buf)` / `flush()` | `std::io::Read` and `Write`. Read and write plaintext; `flush` sends ciphertext left in the session to the socket. |
| `close_write()` | Ends sending. TCP FIN goes out after the preceding ciphertext and `close_notify` (the TLS alert saying there is no more data to send) have all gone out. |
| `interest()` | The events to receive now. Always read, plus write if the session has ciphertext not yet sent. |
| `buffered_plaintext()` | Bytes of plaintext the session has decrypted but not yet handed out through `read`. |
| `set_buffer_limit(bytes)` | The limit on ciphertext the session buffers when the socket will not take it (64 KiB by default). |
| `connection()` | The rustls session. Read handshake results such as protocol version, ALPN, peer certificates, and SNI here. |
| `socket()` / `socket_mut()` / `into_parts()` | Borrow the socket, or split the stream into socket and session. Unread plaintext and unsent ciphertext stay in the session, and only the progress of `close_write` is lost, so if you split after `close_write` returned `WouldBlock`, the caller must send FIN itself after flushing all ciphertext. |

Handlers must follow these five rules.

1. After creating the stream, call `handshake()` once without waiting for an event. If it returns `false`, call it again each time an event (read or write) arrives for that socket. Calling `read`, `write`, or `close_write` before it becomes `true` returns a `NotConnected` error. The stream has no timeout, so the handler must set one with a timer.
2. When `handshake()` first returns `true`, try one read and one write right there. Plaintext that arrived with the last bytes of the handshake may already be in the session, and that event will not come again.
3. Reading follows the same rules as for sockets. Read until `read` returns `WouldBlock`, or if you stop earlier because the turn budget ran out, request a turn with `request_turn`. `read` never returns `WouldBlock` while plaintext remains in the session. So even if nothing more comes from the socket, read the remaining plaintext when the requested turn comes.
4. When a write event arrives, call `flush()`. Ciphertext the session produces (plaintext passed to `write`, handshake messages, alerts answering what was read) is written to the socket right away by the call that produced it. It stays in the session only when the socket will not take it, and if so a write event will arrive. Remaining ciphertext goes out only when a stream method is called, so you must call `flush()` even with no plaintext to write.
5. Either register for both read and write events from the start, or check `interest()` each time you call the stream and change the registration with `reregister` if it differs.

If the peer sent `close_notify`, `read` returns `Ok(0)`, and this side can keep writing. If the peer closed TCP without `close_notify`, `read` returns an `UnexpectedEof` error. To end sending from this side, call `close_write()`. If you simply drop the stream, neither `close_notify` nor ciphertext not yet written to the socket goes out.

TLS errors (`rustls::Error`) come wrapped in an `io::Error` of kind `InvalidData`, and can be extracted with `downcast_ref::<rustls::Error>()`. However, not every `InvalidData` is a `rustls::Error`. When the peer's message exceeds the size rustls can buffer (64 KiB during the handshake), and when the session did not take all of `prefix`, there is only a message describing the cause. `read` does not report errors on the socket's write side. It first hands out the plaintext read and the peer's `close_notify`, and the next `write` or `flush` reports the write-side error.

TLS 1.3 0-RTT data (data the client sends before the handshake completes) is not accepted. If you pass a configuration that accepts 0-RTT data (one where `ServerConfig::max_early_data_size` is not 0), `TlsStream::server` does not create the stream and returns an `InvalidInput` error.

A complete compiling example is at the top of the `corgio::tls` module documentation (`cargo doc -p corgio --features aws-lc-rs --open`), and a relay server using TLS on both sides is in `examples/redis_relay.rs`.

### rustls and crypto backends

`corgio` re-exports the rustls it uses as `corgio::tls::rustls`. `corgio::rt::tls` uses this rustls too. Configurations (`ServerConfig`, `ClientConfig`) and names (`pki_types::ServerName`) must come from this version. Reading certificates and keys to build configurations is up to user code.

Both backends need a C compiler to build. If only one backend feature (`aws-lc-rs`, `ring`) is enabled, `ServerConfig::builder()` and `ClientConfig::builder()` use that backend. If both are enabled, or only `tls` is enabled without a backend, the program must choose the backend with `rustls::crypto::CryptoProvider::install_default`.

## Build and test

```sh
cargo build --workspace
cargo test --workspace
cargo test -p corgio
cargo test -p corgio --features rt
cargo test -p corgio --features rt,aws-lc-rs,tls12,logging
cargo test -p corgio --features ring
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
```

Building with `--workspace` also enables on `corgio` the features the examples enable (`rt`, `aws-lc-rs`, `tls12`, `logging`). To check each feature combination, pick features with `-p corgio`. The combinations CI runs are in `.github/workflows/ci.yml`.

The crypto backends of the TLS features are written in C, so a C compiler is required. If you use `corgio` as a dependency without enabling these features, it is not needed. However, `corgio`'s tests need a C compiler even without features, because of the dev-dependencies that generate certificates (rcgen, aws-lc-rs). On Windows, building aws-lc-rs also needs NASM (an assembler). To avoid installing NASM, set `AWS_LC_SYS_PREBUILT_NASM=1` as CI does.

## Running the examples

```sh
cargo run --release -p corgio-examples --example redis_relay -- \
    -pair 0.0.0.0:6380=127.0.0.1:6379 -threads 4 -connect-timeout-ms 5000 -idle-timeout-s 60 -stats
```

- `-pair LISTEN=TARGET[@SHARE]`: Listen address and target, which may be given more than once. Each creates one group per thread that holds that target's connections, and `SHARE` is that group's share (1\~10000, default 100).
- `-connect-timeout-ms MS`: Target connect timeout. Default 5000.
- `-idle-timeout-s S`: Time before closing a connection with no bytes flowing in either direction. Default 0 (never close).
- `-stats`: Prints to stderr every second the thread count, the connection count per thread, forwards per second, and handler time per `-pair` (`handler_ms`: milliseconds summed across all threads, `handler_pct`: its ratio). Handler time is measured by the example itself, so it differs from the runtime's share accounting.
- `-tls-cert FILE -tls-key FILE`: Accepts TLS from clients (certificate chain and private key PEM, both together). Plaintext if omitted.
- `-backend-tls -backend-ca FILE [-backend-name NAME]`: Connects to the target over TLS. `-backend-ca` (PEM of trusted CAs) is required, and `-backend-name` is the name to verify in the certificate (default: the host of `TARGET`).
- `-balance fewest`: Hands connections to the thread with the fewest registered sockets (both client side and target side). The default is round-robin.

With TLS enabled, `-connect-timeout-ms` covers not only the TCP connection to the target but also until the TLS handshakes on both sides complete. Connections not fully established within it are closed.

```sh
cargo run --release -p corgio-examples --example redis_relay -- \
    -pair 0.0.0.0:6380=redis.internal:6379 -threads 4 \
    -tls-cert server.crt -tls-key server.key -backend-tls -backend-ca ca.crt
```
