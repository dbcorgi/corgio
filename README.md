# corgio

**One thread per core, one event loop per thread.**

corgio is a Rust network runtime library built on [mio](https://github.com/tokio-rs/mio). Everything that happens on a connection is handled by one thread from start to finish. It uses the completion model and has no `async`/`await`: the handler puts requests (receive, send, close, and so on) into its `Context`, the runtime carries them out on the socket it owns, and calls the handler with each result. It is built for servers with many connections and little work per connection, such as proxies and gateways.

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
| **Execution model** | The thread count is fixed at startup, and each thread has its own mio Poll, or its own io_uring ring with the `uring` feature on Linux |
| **Programming model** | The handler puts requests into its `Context`; the runtime does the I/O and calls the user's `Handler` with each completion on the thread that owns the socket |
| **Contents** | A single crate, `corgio`, with connection accept and thread placement, runtime-owned buffers, timers, byte shares between groups within a thread, messages between threads, and CPU pinning with automatic NUMA placement. TLS (`corgio::tls`) is an optional feature (see "Features" below) |
| **Dependencies** | mio, plus `libc` (Linux) and `windows-sys` (Windows) called directly for CPU pinning (both the same versions mio uses). The TLS features (`aws-lc-rs`, `ring`) add [rustls](https://github.com/rustls/rustls). The `uring` feature adds [io-uring](https://github.com/tokio-rs/io-uring) and socket2 on Linux only |
| **Safety** | `unsafe` appears only in the two OS-call modules for CPU pinning and reading the CPU layout (`affinity`, `topology`), and in the `uring` module of the `uring` feature (the buffer ring's memory, ring submissions, file descriptors from the kernel, the eventfd). `corgio::tls` uses `#![forbid(unsafe_code)]` |
| **Status** | 0.1.0, not yet published. The public API may change |

## Design

In a server that receives requests, forwards them to a backend, and returns the responses hundreds of thousands of times per second, the expensive part is not computation but **waking threads**. Measured on a relay server written in Go, CPU per command was 7.5\~9.7 µs when the thread that received a command processed it itself, and 33\~39 µs when every command woke another thread (Docker on macOS).

So in corgio the thread that receives a request processes it to the end. Two tools let the connections within a thread share its time fairly.

- **Per-round limits**: In one round of the event loop the runtime reads each socket once (one buffer, or `read_size` worth of buffers after a read that filled its buffers) and delivers at most 256 completions, so a busy connection cannot hold the thread. On the io_uring path a socket can receive several buffers of its group's ring in one round.
- **Groups and shares**: Sockets are put into groups, and each group gets a share. When several groups have receives pending, the bytes received in a round are split in proportion to their shares.

### Use cases

| Good fit | Poor fit |
|---|---|
| Servers with many connections and short work per connection, such as proxies and gateways | Spreading long CPU-bound computation across many threads |
| Services that need consistent latency | Programs that need the tokio ecosystem (hyper, tonic, and so on) |
| Handling connection state without locks | Expecting threads to share work automatically |

If you need libraries from the tokio ecosystem, [tokio](https://tokio.rs) is the better choice. `async`/`await` will come back as a separate crate, `corgio-async`.

## Architecture

### System context

corgio is a library that network servers use, sitting between user code (handlers) and the operating system.

```mermaid
flowchart LR
  CL["Client<br/>[external system]"]
  subgraph APP["Network server [system]"]
    H["Handler<br/>[user code]"]
    CG["corgio<br/>[library]"]
    H -->|"requests"| CG
    CG -->|"deliver completions"| H
  end
  UP["Backend<br/>[external system]"]
  OS["Operating system<br/>[external system]"]
  CL ==>|"TCP · TLS"| APP
  APP ==>|"TCP · TLS"| UP
  CG -->|"mio"| OS
```

### Process layout

A process has N threads, and each thread has its own event loop and handler. Thread 0 owns the listening sockets (sockets that accept new connections). By default the nth connection goes to thread n % N; with `Builder::balance(Balance::FewestSources)` it goes to the thread with the fewest sockets (see "Connection placement" below).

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

- Threads share no state. Poll, sockets, buffers, timers, groups, and connection state all belong to one thread. So handlers and their state need not be `Send`, and there is nothing to lock. With `Balance::FewestSources`, the threads share only one atomic per thread that counts its sockets.
- The only path between threads is a message queue. It is used only when thread 0 hands an accepted connection to another thread, and when a handler sends a message (a detached socket included) to another thread. The sender pushes onto the message queue and wakes the receiving thread.
- A thread with nothing to do sleeps. It waits in Poll until the next event or the nearest timer deadline, and does not wake periodically. The one exception is returning buffer memory: while more than 4 MiB of buffers have memory attached, the thread wakes once every 10 seconds to look for unused memory, and every 10 ms while it has some to return.

### Module layout

Components of the `corgio` crate depend only in the direction of the arrows below; there are no reverse dependencies.

```mermaid
flowchart TB
  U["Handler<br/>[user code]"]
  subgraph C["corgio [crate]"]
    direction TB
    B["builder"]
    R["runtime"]
    PR["poll::run"]
    PS["poll::socks"]
    PW["poll::wait"]
    UR["uring::run<br/>[uring]"]
    US["uring::socks<br/>[uring]"]
    L["listen"]
    HD["handler"]
    HA["handle"]
    TM["timers"]
    BF["buf"]
    FL["flows"]
    SH["shares"]
    B --> R --> PR
    R --> UR
    UR --> PW
    UR --> HD
    HD --> US
    US --> BF
    US --> FL
    PR --> PW
    PR --> L
    PR --> HD
    HD --> PS
    HD --> HA
    HD --> TM
    HD --> BF
    PS --> BF
    PS --> FL --> SH
  end
  subgraph T["Optional modules [feature]"]
    TS["tls::TlsStream<br/>[aws-lc-rs or ring]"]
  end
  M["mio<br/>[external library]"]
  IU["io-uring<br/>[external library]"]
  RT["rustls<br/>[external library]"]
  U -->|"implements"| HD
  U -->|"uses"| TS
  TS -->|"requests through"| HD
  PS --> M
  PW --> M
  US --> IU
  TS --> RT
```

| Component | Responsibility |
|---|---|
| `builder` | Collects settings and starts the runtime |
| `runtime` | Spawns N threads, signals stop, and waits for them to finish. If one thread dies, it stops everything |
| `poll::run` | The event loop of one thread, repeating the "Event loop cycle" below |
| `poll::socks` | The socket table: each socket's pending requests, the reading done for them, and the queue of completions to deliver |
| `poll::wait` | Each thread's Poll, waker, and message queue, and how long to wait in Poll |
| `uring` (feature `uring`, Linux) | The io_uring path: `probe` (choosing the path with a test ring), `ring` (one `io_uring_enter` per round), `pool` (the shared buffer pool), `rings` (a registered receive ring per group, refilled each round with only what it uses), `socks` (the socket table and the request table), `listen` (an SO_REUSEPORT listening socket and multishot accept per thread), `run` (the event loop) |
| `listen` | Hands connections accepted by the listening sockets to threads, round-robin or to the thread with the fewest sockets. If an accept fails for lack of file descriptors, it retries 0.5 seconds later |
| `handler` | The `Handler` trait users implement, the `Context` lent to each call, and `Completion` |
| `handle` | Used outside the runtime threads to send messages or stop the runtime |
| `timers` | Per-thread timers: set, cancel, and move deadlines |
| `buf` | The runtime-owned buffers (`Buf`, by default 8192 of 16 KiB per thread), the buffer settings, and the buffer state |
| `flows` | Counts the groups that have receives pending and splits a round's bytes between them |
| `shares` | Gives the next read to the group with the smallest bytes received divided by share |
| `tls` | Handles TLS on top of a runtime-owned socket. Uses only `corgio`'s public API and rustls |

### Event loop cycle

A thread repeats the order below forever. Each round reads each socket once and delivers at most 256 completions, so timers, messages, and the stop flag are not delayed even when some connections have a lot to receive. (On the io_uring path a socket can receive several buffers of its group's ring in one round.)

```mermaid
flowchart LR
  P(["Wait in Poll"]) --> T["Due<br/>timers"]
  T --> E["Events<br/>(mark sockets)"]
  E --> A["Accept"]
  A --> M["Received<br/>messages"]
  M --> R["Read<br/>(by share)"]
  R --> C["Deliver<br/>completions"]
  C --> F["after_completions"]
  F --> P
```

### Request flow

The flow of a relay server forwarding a client's command to a backend and returning the response. Every step happens on the same thread. The handler only puts requests into `Context`; `completed` is called with each result.

```mermaid
sequenceDiagram
  participant C as Client
  participant E as Event loop (corgio)
  participant H as Handler (user code)
  participant U as Backend
  C->>E: command bytes arrive
  E->>H: completed(Recv: buffer from the client socket)
  H->>E: send(backend socket, the same buffer)
  E->>U: write the command
  E->>H: completed(Sent)
  U->>E: response bytes arrive
  E->>H: completed(Recv: buffer from the backend socket)
  H->>E: send(client socket, the same buffer)
  E->>C: write the response
  Note over E,H: A receive reads each socket once in a round, one Recv completion per buffer,<br/>so a long response comes as several Recv completions
```

## Performance

Measured on Linux with an example that passes bytes unchanged between clients and Redis (`examples/redis_relay.rs`). The comparison is a forwarding program with the same structure (one thread per core) built on tokio. All values in this section were measured with the readiness-based implementation that came before the completion model; to be re-measured.

The io_uring path is measured in step 7.

| Load (16-byte GET) | corgio — CPU per command | tokio — CPU per command | Throughput | Latency p99 |
|---|---|---|---|---|
| 1 Redis, 50 connections | 18.3\~18.4 µs | 18.8\~19.0 µs | 140k/s | 0.5 ms |
| 4 Redis, 50 connections each | 11.5 µs | 11.5\~11.6 µs | 560k\~570k/s | 0.4 ms |
| 4 Redis, 500 connections each | 11.8\~11.9 µs | 12.0\~12.1 µs | 530k\~540k/s | 2.5\~2.6 ms |

CPU per command is the CPU time used by the relay server divided by the number of commands processed. Under this load Redis was the bottleneck, so throughput and latency were the same for both implementations; that is why they are compared by CPU per command.

- With the same structure, the cost is almost the same as tokio (within 3%). This does not mean corgio is faster; it means working at the lower layer directly costs nothing extra.
- The corgio values above were measured on code from before the group feature. In the readiness-based implementation, groups read the clock once per job; with one group per target as in the example, measured side by side on the same day, CPU per command was 1\~3% higher. The cost of code with the group feature but without groups was not measured separately on Linux. The completion-based implementation divides received bytes and does not read the clock.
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
| **io_uring** | With the `uring` feature, on Linux 6.1 or later whose kernel has the fix for a bug that loses multishot receive wakeups and leaves connections stuck: 6.1.175, 6.6.140, 6.12.86, 6.18.20, 6.19.10 or later in those series, or 7.0 or later. `Io::Auto` (the default) uses io_uring when the kernel version passes and a test ring works, and prints `corgio: io: io_uring`; when the kernel is older, seccomp blocks it (as Docker's default profile does) or the kernel lacks something, it falls back to the poll path and prints `corgio: io: poll (io_uring unavailable: <stage>: <reason>)`. `Io::Uring` fails to start instead of falling back. Without the feature, or on other OSes, `Io::Uring` returns `Unsupported` |
| **mio** | The public API has no mio types. The runtime owns the sockets and the handler holds only their numbers (`corgio::Sock`). So corgio's public API stays the same even when mio's major version changes |
| **CI** | Format check, static analysis (clippy), tests on Linux, macOS, and Windows, and TLS tests with two crypto providers (aws-lc-rs, ring) |

The full list of OS-specific behavior is in "Platform" in the `corgio` crate documentation.

| | Linux | macOS | Windows |
|---|---|---|---|
| **Readiness events under the runtime** | Arrive only when the state changes | Same as Linux | Each time a read or write returns `WouldBlock`, the event for a direction that is ready arrives again |
| **Timer lateness** | Under 1 ms | Almost none | Up to the system timer interval (usually 15.6 ms) |
| **CPU pinning of threads** (`Placement::Cpus`, `Placement::Auto`) | Works | Does not work. Runs without pinning and prints one warning line at startup | Works |
| **Connections not accepted** | Stay in the kernel's backlog queue | Dropped | Not verified |

The runtime reads and writes the sockets itself, so the Windows rule against spinning (retry a direction that returned `WouldBlock` only after an event for that direction arrives) is kept by the runtime; handlers have nothing to do for it. If an accept fails for lack of file descriptors, corgio retries accepting 0.5 seconds later. On macOS, connections dropped in the meantime are lost, and connections arriving after that are accepted.

## Repository layout

```text
corgio/          Runtime crate. src/tls/ (tls module) is enabled by features
examples/        Examples built only on the public API (redis_relay: a Redis relay server)
```

## Features

There is a single crate, `corgio`, and no features are enabled by default. Without features you get only the core runtime used through handlers. Enable what you need in the `corgio` dependency in `Cargo.toml`, as in `features = ["aws-lc-rs", "tls12", "logging"]`. The TLS feature names follow rustls.

| Feature | Enables |
|---|---|
| `aws-lc-rs` | `corgio::tls`, with aws-lc-rs as the crypto backend. As in rustls's defaults, TLS 1.3 prefers the post-quantum hybrid key exchange `X25519MLKEM768`. |
| `ring` | Same as `aws-lc-rs`, with ring as the backend. ring has no ML-KEM, so key exchange is not post-quantum. |
| `tls12` | Allows TLS 1.2 (TLS 1.3 only when off). Does not enable the TLS module by itself. |
| `logging` | rustls logging through the `log` crate. Does not enable the TLS module by itself. |
| `tls` | `corgio::tls` without a backend. The backend features enable it, so it is usually not listed. |
| `uring` | The io_uring path (`Io::Uring`, and `Io::Auto` picks it when available). Linux 6.1.175, 6.6.140, 6.12.86, 6.18.20, 6.19.10 or later in those series, or 7.0 or later. On other OSes it compiles and pulls in nothing. |

Enable only one of the two backend features. The reason is in "rustls and crypto backends" below.

## Usage

Implement `Handler` and start it with `Builder`. There is one handler per thread, created on that thread and called only on that thread. The runtime owns the sockets; the handler holds their numbers (`Sock`), puts requests into `Context`, and receives each result as a `Completion` in `Handler::completed`.

- Every request carries a user token (`0..=MAX_TOKEN`), which comes back unchanged with its completion.
- Every request ends with exactly one last completion: `Recv` with `more` false, `Sent`, or `Done`. Completions are delivered after the request method returns, never inside it.
- Received and sent bytes travel in runtime buffers (`Buf`, by default 8192 of 16 KiB per thread; set with `Builder::buffer_size` and `Builder::buffer_memory`). Give a received buffer back with `release` when done with it; a buffer being sent can be released after its `Sent` arrives.
- A request on a closed or detached `Sock` does not panic; it ends with `NotFound`.

Here is a server that counts and discards the bytes it receives. All Rust code in this document is compiled and run by `cargo test` as doctests.

```rust
use corgio::{Builder, Completion, Context, Handler, Sock};
use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A handler that counts and discards the bytes it receives. One is created per thread.
struct Discard {
    // The token of a connection's requests is its index here.
    socks: Vec<Option<Sock>>,
    received: Arc<AtomicUsize>,
}

impl Handler for Discard {
    type Message = ();

    fn accepted(&mut self, cx: &mut Context<'_, ()>, _listener: usize, sock: Sock) {
        let token = self.socks.len() as u64;
        self.socks.push(Some(sock));
        // A continuous receive: one completion per buffer received, until EOF or an error.
        cx.recv(sock, token);
    }

    fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
        match completion {
            Completion::Recv(Ok(Some(buf)), _) => {
                self.received.fetch_add(buf.len(), Relaxed);
                // Give the buffer back once done with it.
                cx.release(buf);
            }
            // The receive ended: the peer closed (EOF) or an error occurred. Close the socket.
            Completion::Recv(_, false) => {
                if let Some(sock) = self.socks[token as usize].take() {
                    cx.close(sock, token);
                }
            }
            // The result of the close.
            _ => {}
        }
    }
}

fn main() -> std::io::Result<()> {
    let received = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&received);
    let runtime = Builder::new()
        .threads(2)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| Discard {
            socks: Vec::new(),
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

Sending (one send per socket at a time, resending the rest after a partial `Sent`), connecting (`Context::connect`), half-close (`Context::shutdown_write`), and waiting for buffers to come back (`after_completions`) are shown in `examples/redis_relay.rs`.

### Connection placement

With the default (`Balance::RoundRobin`), connections accepted by the listening sockets are handed to threads in turn, in the order they were accepted. The nth connection goes to thread n % N. If connection lifetimes vary widely, the number of connections per thread can drift apart. In that case, use `Builder::new().balance(Balance::FewestSources)` to hand each connection to the thread with the fewest sockets.

- **What is counted**: Every socket in that thread's table (accepted connections, `connect`, `attach`) that has not yet left it with `close` or `detach` (client, backend, idle connections, and so on), plus connections sent to that thread but not yet delivered to the handler. Listening sockets are not counted.
- **Ties**: The starting point shifts with each connection, so ties are broken round-robin.
- **Accuracy**: Approximate. With several listening sockets, threads accepting at the same time can pick the same thread.
- **`RoundRobin`**: Counts nothing.

## Buffers

Each thread has its own pool of runtime buffers. Three `Builder` settings shape it; `start` checks them together and returns `InvalidInput`, with the rule in the message, if one is broken.

| Setting | Default | Allowed | Why |
|---|---|---|---|
| `buffer_size(bytes)` | 16 KiB | a power of two from 16 KiB to 512 KiB | 512 KiB is what one dividing round reads; a larger buffer leaves nothing to divide |
| `read_size(bytes)` | 64 KiB or `buffer_size`, whichever is larger | a multiple of `buffer_size`, at most 512 KiB | same as above |
| `buffer_memory(bytes)` | 128 MiB | `buffer_memory / buffer_size` buffers, from 64 to 65536 | a buffer number is 16 bits |

- A buffer takes memory when it is first used. On Linux and macOS `buffer_memory` reserves that much address space per thread up front (memory is attached on use); if it cannot be reserved, `start` returns the OS error. On Windows each buffer is allocated when it is first used.
- Unused buffer memory goes back to the OS: each thread keeps its peak use over the last 10 seconds plus 10% (at least 4 MiB) and returns the rest of its free buffers, oldest first. How it is returned on each OS is in the crate documentation ("What differs by path", item 6).
- On the io_uring path with Linux 6.12 or later, receive buffer rings are registered with `IOU_PBUF_RING_INC`, so the kernel packs consecutive receives into one buffer: each `Recv` completion carries a piece of a buffer that cannot be filled further, and the buffer returns to the pool after all its pieces are released and the kernel is done with it. Group limits and `held` count buffers, not pieces.
- On the poll path a socket whose last read filled its buffers reads `read_size / buffer_size` buffers with one `readv` next time, and each buffer arrives as its own `Recv` completion. On the io_uring path `read_size` has no per-socket effect.

### Group buffer limit

A group can hold at most `buffers × share / (sum of the shares of the groups with receives pending)` receive buffers at once (at least 1). With one such group the limit is every buffer. A receive of a group at its limit waits quietly and continues when one of the group's buffers comes back or the limit rises (another group stops receiving); only an empty shared pool ends a receive with `ENOBUFS`. `cx.buffer_stats(group)` reports `held`, `limit` and `deferred` (receives that waited for buffers); `cx.buffer_stats_total()` does the same for the thread.

**Do not hold received buffers while waiting for the rest of a message.** Copy a large message into application memory and release each `Buf` right away. A group whose handler keeps its buffers stops receiving at its limit, and stays stopped until it releases them; a growing `deferred` shows this state. HAProxy warns of the same risk for its buffer limit (`tune.buffers.limit`: "in certain situations of sustained shortage, some tasks may freeze until their timeout expires").

The more groups receive at once, the smaller each group's limit. With the default 8192 buffers (128 MiB ÷ 16 KiB) and equal shares:

| Groups receiving | Limit per group |
|---|---|
| 10 | 819 buffers (about 12.8 MiB) |
| 100 | 81 buffers (about 1.3 MiB) |

If that is too small for your messages, raise `buffer_memory`. On the io_uring path every group with a receive pending also keeps one standby buffer in its ring, so the number of groups receiving at once cannot exceed the buffer count.

## Timers

Timers are per thread and fire only on the thread that set them. A timer fires once and is done.

- `cx.set_timer(deadline, value)` / `cx.set_timer_after(duration, value)`: Sets a timer and returns a `TimerId`. When it fires, `Handler::timer` is called with that ID and the value (`usize`, for carrying a connection table index and the like).
- `cx.cancel_timer(id)`: Cancels it. `true` if the timer had not fired yet.
- `cx.reset_timer(id, new deadline)`: Moves the deadline. The ID and value stay the same.

A timer never fires before its deadline and fires at most once. Cancelling or moving a timer by the ID of one that has already fired or been cancelled returns `false` and does nothing. The thread checks for due timers on every round of the event loop, so timers are not delayed even on a busy thread.

A thread with nothing to do sleeps until the nearest deadline, or indefinitely if there are no timers. However, it never sleeps longer than 1,000,000 seconds (about 11.6 days) at a time. So a thread with only timers further out than that wakes once per that interval and goes back to sleep. Returning buffer memory is the other exception: while more than 4 MiB of buffers have memory attached, the thread wakes once every 10 seconds, and every 10 ms while it has memory to return.

If the duration given to `set_timer_after` is too large to add to the current time (such as `Duration::MAX`), it does not panic; instead it sets a timer that never fires. That ID is still valid, so it can be cancelled or given a deadline with `reset_timer`.

```rust
use corgio::{Builder, Completion, Context, Handler, Sock, TimerId};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// A handler that, on receiving a message, sets a timer to fire 20 milliseconds later, and when it fires reports the time elapsed.
struct Alarm {
    pending: Option<(TimerId, Instant)>,
    rang: mpsc::Sender<Duration>,
}

impl Handler for Alarm {
    type Message = ();

    // There is no listening socket, so no connection or completion comes.
    fn accepted(&mut self, _cx: &mut Context<'_, ()>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, _cx: &mut Context<'_, ()>, _token: u64, _completion: Completion) {}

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

Without groups, a thread reads each socket with a receive pending once in each round. A side with 100 busy connections receives 100 times as much as a side with 1, and when many connections move large data, other connections' short requests wait behind them. Groups prevent this skew. User code decides how to group connections (by peer, user, request type, and so on).

- `cx.create_group(share)`: Creates a group on this thread and returns a `Group`. The share is an integer from 1 to `MAX_SHARE` (10000) and is used only as a ratio to other groups.
- `cx.set_group(sock, group)`: Moves a socket into that group. Call it before putting a receive on the socket; it returns `ResourceBusy` while a receive is pending. A socket enters the default group (`Group::default()`, initial share `DEFAULT_SHARE` = 100) when it joins the thread's table.
- `cx.set_share(group, share)`: Changes the share. It applies to the bytes charged from then on.
- `cx.remove_group(group)`: Removes the group. Returns `ResourceBusy` if sockets remain, and the default group cannot be removed.

Groups are per thread. Their IDs are valid only on the thread that created them, and shares are not balanced across threads.

What is divided is the bytes received.

- Bytes are divided only when two or more groups have a socket with a receive pending. With one such group or none, the thread ignores shares and reads each socket with a receive pending once in each round. It counts groups with receives pending, not groups created.
- When dividing, a round reads up to 512 KiB (the last read may exceed that by less than one buffer), and the groups that have something to read split those bytes in proportion to their shares. If only one group has something to read, it receives them all. A group that was idle cannot save up its share.
- A socket reads once in a round, at most `read_size` (64 KiB by default). So shares take effect when the sockets with something to read exceed what fills a round (8 of them by default), and a group with fewer busy sockets than that may receive less than its share.
- On the io_uring path each group has a receive ring, and what is divided is the buffers put into the rings: a round puts up to `512 KiB / buffer_size` buffers (32 by default) into the rings in proportion to the shares and charges each buffer at its full size. A group ring with a receive pending that used nothing last round also gets one standby buffer outside that budget, so a short request of an idle group does not wait for the budget; a ring the budget ran out on does not count as idle. The buffers left in a ring go back to the shared pool once no receive is pending on that ring.
- On the io_uring path a thread can create 65535 groups (the default group aside). Each group with a receive pending holds one standby buffer, so the number of groups with receives pending at once cannot exceed the thread's buffer count.
- Time spent in handler calls is not measured. So a group whose bytes are expensive to handle (TLS, parsing) uses more CPU than its share.
- Sends, timers, messages, and accepts are delivered regardless of shares.

```rust
use corgio::{Builder, Completion, Context, Group, Handler, Sock, DEFAULT_SHARE};
use std::net::SocketAddr;

/// A handler that keeps one group per listening socket and puts accepted connections in that group.
struct Tenants {
    groups: Vec<Group>,
    socks: Vec<Sock>,
}

impl Handler for Tenants {
    type Message = ();

    fn accepted(&mut self, cx: &mut Context<'_, ()>, listener: usize, sock: Sock) {
        // The bytes this connection receives are counted within the share of its listening socket's group.
        // Move the socket before putting a receive on it.
        cx.set_group(sock, self.groups[listener]).unwrap();
        cx.recv(sock, self.socks.len() as u64);
        self.socks.push(sock);
    }

    // Receiving works the same as without groups.
    fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
        match completion {
            Completion::Recv(Ok(Some(buf)), _) => cx.release(buf),
            Completion::Recv(_, false) => cx.close(self.socks[token as usize], token),
            _ => {}
        }
    }
}

fn main() -> std::io::Result<()> {
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    // When both listening sockets' connections have much to receive, the bytes are split 1:3.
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
            socks: Vec::new(),
        })?;

    runtime.stop();
    runtime.join()
}
```

A relay server with one group per target is in `examples/redis_relay.rs`.

### Delivery guarantees

- Every request ends with exactly one last completion: `Recv` with `more` false, `Sent`, or `Done`.
- Completions are delivered after the request method returns. The handler is never called from inside a request method.
- A round delivers at most 256 completions; the rest are delivered in the next round without waiting. Due timers, messages, and stop are not delayed however many completions pile up.

## TLS

`corgio::tls::TlsStream` binds the number of one runtime-owned socket (`Sock`) to one rustls session. It exists only when a crypto backend feature (`aws-lc-rs` or `ring`) is enabled. The side accepting TLS from clients (`TlsStream::server`) and the side connecting to a backend over TLS (`TlsStream::client`) are the same type. The stream does not read or write the socket itself: it feeds received `Buf`s into the session and sends the ciphertext the session produces in `Buf`s through `Context::send`. The stream puts the receives, sends, and write shutdowns on its socket, all with the token given when it was created. No call blocks.

| Method | What it does |
|---|---|
| `server(sock, config, prefix, token)` / `client(sock, config, name, prefix, token)` | Creates the stream without putting a request on the socket. `prefix` is TLS bytes the handler already received on the socket before that (`&[]` if none). On failure it returns a `StartError` holding the cause (`error()`) and the socket (`into_sock()`, `into_parts()`); take the socket out and close it. |
| `start(cx)` | Sends the first flight and puts the first receive. Call it once after creating the stream (for `client` on a `connect`ed socket, after its `Done(Ok)`). |
| `on_recv(cx, result)` / `on_sent(cx, result)` / `on_done(cx, result)` | Hand over the `Recv`, `Sent`, and `Done` completions that came with the stream's token. The handshake advances inside them. They return `Progress` (`established_now`, `readable`, `needs_buffers`). |
| `read(buf)` | Reads plaintext. `Ok(0)` once the peer sent `close_notify`; `WouldBlock` when the session has no plaintext. |
| `resume(cx)` | Puts the next receive (and feeds held ciphertext) after `read` returned `WouldBlock`, or retries work deferred for lack of buffers. |
| `write(cx, buf)` / `flush(cx)` | Writes plaintext and sends the ciphertext. `write` returns `WouldBlock` when the session's pending ciphertext reaches the buffer limit (64 KiB by default, `set_buffer_limit`). |
| `close_write(cx)` | Ends sending. TCP FIN goes out after the preceding ciphertext and `close_notify` (the TLS alert saying there is no more data to send) have all gone out; the result comes through `on_done`. |
| `in_flight()` | Requests with the stream's token whose last completion has not come yet. |
| `connection()` | The rustls session. Read handshake results such as protocol version, ALPN, peer certificates, and SNI here. |
| `into_parts()` | Splits the stream into socket number, session, and the ciphertext `Buf` it holds. Unread plaintext stays in the session. |

Handlers must follow these four rules.

1. **Start and hand over completions.** Call `start` once after creating the stream. Hand each completion that came with the stream's token to `on_recv`, `on_sent`, or `on_done` by its kind. The stream has no timeout, so the handler must set one with a timer. If `server` or `client` fails, take the `Sock` out of the `StartError` and close it (propagating it with `?` leaves the socket open).
2. **Read and write where the handshake completes.** When `Progress::established_now` is set, `read` and do the deferred `write` right there. Plaintext that arrived with the last handshake message may already be in the session.
3. **Read until `WouldBlock`, then `resume`.** When `Progress::readable` is set, `read` until `WouldBlock` (or the end or an error) and call `resume`. The stream puts the next receive only when the session's plaintext is empty and it holds no ciphertext, so stopping earlier means no receive completion comes again. If you stop earlier for your own budget, call `request_turn`, read the rest in `after_completions`, and then call `resume`.
4. **`resume` after buffers come back.** When `Progress::needs_buffers` is set (or `write`, `flush`, or `close_write` returns `ENOBUFS`), call `resume` after buffers come back (for example in `after_completions` when `free_buffers() > 0`). Retrying right away with `request_turn` spins.

To finish, the handler closes the socket with a token other than the stream's, keeps handing over the completions (cancellations) that come with the stream's token, and once `in_flight()` is 0, takes the held ciphertext `Buf` out with `into_parts` and releases it.

TLS errors (`rustls::Error`) come wrapped in an `io::Error` of kind `InvalidData`, and can be extracted with `downcast_ref::<rustls::Error>()`. If received bytes cause a TLS error, the stream tries once to send the alert rustls queued, and `on_recv` or `resume` returns the error right away; the socket stays open, so the handler closes it. Receive-side errors (a receive error, bytes after the peer's `close_notify`, a TCP end without `close_notify` as `UnexpectedEof`) are reported by `read` after all the plaintext before them. Send-side errors are reported by the next `write`, `flush`, or `close_write`, never by `read`, so the plaintext and `close_notify` the peer sent before closing can be read first.

TLS 1.3 0-RTT data (data the client sends before the handshake completes) is not accepted. If you pass a configuration that accepts 0-RTT data (one where `ServerConfig::max_early_data_size` is not 0), `TlsStream::server` does not create the stream and returns an `InvalidInput` error.

A complete compiling example is at the top of the `corgio::tls` module documentation (`cargo doc -p corgio --features aws-lc-rs --open`), and a relay server using TLS on both sides is in `examples/redis_relay.rs`.

### rustls and crypto backends

`corgio` re-exports the rustls it uses as `corgio::tls::rustls`. Configurations (`ServerConfig`, `ClientConfig`) and names (`pki_types::ServerName`) must come from this version. Reading certificates and keys to build configurations is up to user code.

Both backends need a C compiler to build. If only one backend feature (`aws-lc-rs`, `ring`) is enabled, `ServerConfig::builder()` and `ClientConfig::builder()` use that backend. If both are enabled, or only `tls` is enabled without a backend, the program must choose the backend with `rustls::crypto::CryptoProvider::install_default`.

## Build and test

```sh
cargo build --workspace
cargo test --workspace
cargo test -p corgio
cargo test -p corgio --features aws-lc-rs,tls12,logging
cargo test -p corgio --features ring
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
```

Building with `--workspace` also enables on `corgio` the features the examples enable (`aws-lc-rs`, `tls12`, `logging`). To check each feature combination, pick features with `-p corgio`. The combinations CI runs are in `.github/workflows/ci.yml`.

The crypto backends of the TLS features are written in C, so a C compiler is required. If you use `corgio` as a dependency without enabling these features, it is not needed. However, `corgio`'s tests need a C compiler even without features, because of the dev-dependencies that generate certificates (rcgen, aws-lc-rs). On Windows, building aws-lc-rs also needs NASM (an assembler). To avoid installing NASM, set `AWS_LC_SYS_PREBUILT_NASM=1` as CI does.

## Running the examples

```sh
cargo run --release -p corgio-examples --example redis_relay -- \
    -pair 0.0.0.0:6380=127.0.0.1:6379 -threads 4 -connect-timeout-ms 5000 -idle-timeout-s 60 -stats
```

- `-pair LISTEN=TARGET[@SHARE]`: Listen address and target, which may be given more than once. Each creates one group per thread that holds that target's connections, and `SHARE` is that group's share of the received bytes (1\~10000, default 100).
- `-connect-timeout-ms MS`: Target connect timeout. Default 5000.
- `-idle-timeout-s S`: Time before closing a connection with no bytes flowing in either direction. Default 0 (never close).
- `-stats`: Prints to stderr every second the thread count, the connection count per thread, forwards per second, and handler time per `-pair` (`handler_ms`: milliseconds summed across all threads, `handler_pct`: its ratio). Handler time is measured by the example itself; the runtime divides received bytes, not handler time.
- `-tls-cert FILE -tls-key FILE`: Accepts TLS from clients (certificate chain and private key PEM, both together). Plaintext if omitted.
- `-backend-tls -backend-ca FILE [-backend-name NAME]`: Connects to the target over TLS. `-backend-ca` (PEM of trusted CAs) is required, and `-backend-name` is the name to verify in the certificate (default: the host of `TARGET`).
- `-cpus LIST` / `-auto fill|interleave`: Pins thread i to the ith CPU of `LIST`, or to CPUs chosen from the machine's NUMA layout (`Placement::Auto`).
- `-balance fewest`: Hands connections to the thread with the fewest sockets (both client side and target side). The default is round-robin.
- `-io auto|uring|poll`: The runtime's I/O path (`corgio::Io`). Default `auto`. The io_uring path needs `--features uring` (for example `cargo run --release -p corgio-examples --features uring --example redis_relay -- ... -io uring`). The startup line prints the path chosen as `io=`.
- `-buffer-size BYTES` / `-buffer-memory BYTES`: `Builder::buffer_size` and `Builder::buffer_memory` (bytes of one buffer, and bytes of buffer memory per thread). Without them the runtime's defaults apply.

With TLS enabled, `-connect-timeout-ms` covers not only the TCP connection to the target but also until the TLS handshakes on both sides complete. Connections not fully established within it are closed.

```sh
cargo run --release -p corgio-examples --example redis_relay -- \
    -pair 0.0.0.0:6380=redis.internal:6379 -threads 4 \
    -tls-cert server.crt -tls-key server.key -backend-tls -backend-ca ca.crt
```
