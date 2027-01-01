# corgio

[![crates.io](https://img.shields.io/crates/v/corgio.svg)](https://crates.io/crates/corgio)
[![docs.rs](https://img.shields.io/docsrs/corgio)](https://docs.rs/corgio)
[![CI](https://github.com/dbcorgi/corgio/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/dbcorgi/corgio/actions/workflows/ci.yml)
[![MSRV](https://img.shields.io/crates/msrv/corgio)](https://crates.io/crates/corgio)
[![license](https://img.shields.io/crates/l/corgio.svg)](LICENSE)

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

The runtime never moves a connection off the thread it was handed to. Between the event-loop threads there are no locks, no work stealing (idle threads taking work from other threads), and no shared task queue. If something must go to another thread, user code passes it over explicitly as a message.

| | |
|---|---|
| **Execution model** | The event-loop thread count is fixed at startup, and each thread has its own mio Poll. A thread that makes a file request also starts one file thread for the blocking file calls |
| **Programming model** | The handler puts requests into its `Context`; the runtime does the I/O and calls the user's `Handler` with each completion on the thread that owns the socket |
| **Contents** | A single crate, `corgio`, with connection accept and thread placement, runtime-owned buffers, timers, messages between threads, file requests that do not block the loop, and CPU pinning with automatic NUMA placement. TLS (`corgio::tls`) is an optional feature (see "Features" below) |
| **Dependencies** | mio, plus `libc` (Unix) and `windows-sys` (Windows) called directly for CPU pinning, Linux descriptor table growth, buffer memory on Linux and macOS, and `O_NONBLOCK` in file opens on Unix (both the same versions mio uses). The TLS features add [rustls](https://github.com/rustls/rustls) (`rustls`, `aws-lc-rs`, `ring`) or the [openssl](https://github.com/rust-openssl/rust-openssl) crate (`openssl`, `openssl-vendored`) |
| **Safety** | `unsafe` is confined to OS calls for CPU placement and topology (`affinity`, `topology`), Linux descriptor table growth (`fds`), and buffer memory (`mem`: mmap, `madvise`). `corgio::tls` uses `#![forbid(unsafe_code)]` |
| **Status** | The public API may change |

## Design

In a server that receives requests, forwards them to a backend, and returns the responses hundreds of thousands of times per second, the expensive part is not computation but **waking threads**. Measured on a relay server written in Go, CPU per command was 7.5\~9.7 µs when the thread that received a command processed it itself, and 33\~39 µs when every command woke another thread (Docker on macOS).

In corgio the thread that receives a request processes it to the end. To give other connections a turn, the event loop reads each socket at most once per round. When several connections are transferring large amounts of data, the thread checks for new events between groups of multi-buffer reads instead of waiting for every busy socket.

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

A process has N event-loop threads, and each has its own event loop and handler. A thread that makes file requests also starts one file thread of its own, which does the blocking file calls and reports back to it. Listening socket k (a socket that accepts new connections, numbered in the order of the `Builder::listen` and `Builder::listen_with` calls; sockets opened later with `Handle::listen` continue the numbering) is owned by thread k % N, so a single listening socket is owned by thread 0. By default the nth connection goes to thread n % N; with `Balance::FewestSources` it goes to the thread with the fewest sockets, and with `Balance::Handler` to the thread the handler picks. Each listening socket can have its own balance (see "Connection placement" below).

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
    L -->|"to the thread<br/>its balance picks"| E0
    L -.->|"message queue"| E1
    L -.->|"message queue"| EN
  end
  UP["Backend<br/>[external system]"]
  CL ==> L
  H0 ==> UP
  H1 ==> UP
  HN ==> UP
```

- Threads share almost no state. Poll, sockets, buffers, timers, and connection state all belong to one thread. So handlers and their state need not be `Send`, and there is nothing to lock. Besides the message queues, the threads share only the run state (running, not listening, stopped), the counter that numbers connections placed in turn, the counter that numbers listening sockets, and, when a listening socket uses `Balance::FewestSources`, one atomic per thread that counts its sockets. A thread that uses files also shares a locked queue of file results with its own file thread.
- The only path between event-loop threads is a message queue (a file thread reports to its event-loop thread through a queue of its own). It is used only when the thread that owns a listening socket hands an accepted connection to another thread, when a handler sends a message (a detached socket included) to another thread, and when `Handle::listen` or `Handle::close_listener` sends a listening socket or a close request to the thread that owns it. The sender pushes onto the message queue and wakes the receiving thread, unless a wake is already on its way to it: a burst of messages or handed-over connections costs one wake (a system call), not one each.
- A thread with nothing to do sleeps. It waits in Poll until the next event or the nearest timer deadline, and does not wake periodically. The one exception is returning buffer memory: while more than 4 MiB of buffers have memory attached, the thread wakes once every 10 seconds to look for unused memory, and every 10 ms while it has some to return.

### Module layout

The components of the `corgio` crate and their main dependencies are below; an arrow points from a component to one it uses.

```mermaid
flowchart TB
  U["Handler<br/>[user code]"]
  subgraph C["corgio [crate]"]
    direction TB
    B["builder"]
    R["runtime"]
    PR["poll::run"]
    PS["poll::socks"]
    PP["poll::pool"]
    PW["poll::wait"]
    L["poll::listen"]
    HD["handler"]
    EN["engine"]
    HA["handle"]
    TM["timers"]
    LS["loop_stats"]
    BF["buf"]
    SK["sock"]
    SL["slab"]
    RL["release"]
    ME["mem"]
    AF["affinity"]
    TP["topology"]
    B --> R --> PR
    B --> TP
    R --> AF
    PR --> PW
    PR --> L
    PR --> HD
    PR --> PP
    HD --> EN
    HD --> PS
    HD --> HA
    HD --> TM
    HD --> LS
    HD --> BF
    PS --> EN
    PS --> BF
    PS --> PP
    PS --> SK
    SK --> SL
    PP --> EN
    PP --> RL
    PP --> ME
  end
  subgraph T["Optional modules [feature]"]
    TS["tls::TlsStream<br/>[rustls, aws-lc-rs, ring, openssl or openssl-vendored]"]
  end
  M["mio<br/>[external library]"]
  RT["rustls<br/>[external library]"]
  OS["openssl<br/>[external library]"]
  U -->|"implements"| HD
  U -->|"uses"| TS
  TS -->|"requests through"| HD
  PS --> M
  PW --> M
  TS --> RT
  TS --> OS
```

| Component | Responsibility |
|---|---|
| `builder` | Collects settings and starts the runtime |
| `runtime` | Spawns N threads, signals stop, and waits for them to finish. If one thread dies, it stops everything |
| `poll::run` | The event loop of one thread, repeating the "Event loop cycle" below |
| `poll::socks` | The socket table: each socket's pending requests, the reading done for them, and the queue of completions to deliver |
| `poll::pool` | Each thread's buffer pool: the buffer memory and the stack of free buffers (the buffer returned last is reused first) |
| `poll::wait` | Each thread's Poll, waker, and message queue, and how long to wait in Poll |
| `poll::listen` | Hands connections accepted by the listening sockets to threads by each socket's balance: round-robin, to the thread with the fewest sockets, or to the thread the handler picks. If an accept fails for lack of file descriptors, it retries 0.5 seconds later |
| `handler` | The `Handler` trait users implement, the `Context` lent to each call, and `Completion` |
| `engine` | The contract between `Context` and the code that drives the sockets: the requests a handler makes (`Engine`) and the buffer store they use (`BufferStore`) |
| `handle` | Used inside and outside the runtime threads to send messages to threads or stop the runtime |
| `file` | Each thread's file table and its file thread, which makes the blocking file calls (see "Files" below) |
| `timers` | Per-thread timers: set, cancel, and move deadlines |
| `loop_stats` | Per-thread loop statistics (`LoopStats`): rounds, time asleep in Poll, and the longest round, from the clock reads the loop already makes |
| `buf` | The runtime-owned buffers (`Buf`, by default 8192 of 16 KiB per thread), the buffer settings, and the buffer state |
| `release` | Returns unused buffer memory to the OS (see "Buffers" below) |
| `mem` | The buffer memory on Linux and macOS: one anonymous mmap per thread, returned to the OS with `madvise` |
| `sock` | `Sock`, the user token limit (`MAX_TOKEN`), and the errors carried in completions |
| `slab` | The slots of the socket table, looked up by a number that carries a slot and a generation |
| `affinity` | Pins a thread to one CPU (OS calls) |
| `fds` | Optional Linux file descriptor table preallocation before starting threads |
| `topology` | Reads the CPU layout (NUMA nodes, physical cores) and orders the CPUs for `Placement::Auto` (OS calls) |
| `tls` | Handles TLS on top of a runtime-owned socket with rustls or OpenSSL, chosen per connection. Uses an internal receive that ends after one socket read |

### Event loop cycle

A thread repeats the order below forever. Each round reads each socket at most once and delivers at most 256 completions, so timers, messages, and the run state are not delayed even when some connections have a lot to receive. By default the runtime delivers queued completions after full reads and at the end of reading. The rest wait in order for the next round.

For a relay that forwards small messages, implement `fn deliver_after_read() -> bool { true }` on `Handler`. The loop then delivers queued completions after short reads too, subject to the same limit. A callback can run before the next ready socket is read, so it may still be possible to disarm that socket's receive. This option does not change the read size.

```mermaid
flowchart LR
  P(["Wait in Poll"]) --> T["Due<br/>timers"]
  T --> E["Events<br/>(mark sockets)"]
  E --> A["Accept"]
  A --> M["Received<br/>messages"]
  M --> FR["File<br/>results"]
  FR --> R["Read each socket at most once;<br/>deliver after full reads or every read<br/>and at the end"]
  R --> F["after_completions"]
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
  Note over E,H: A receive reads each socket at most once in a round, one Recv completion per buffer,<br/>so a long response comes as several Recv completions
```

## Performance

Measured on Linux with an example that passes bytes unchanged between clients and Redis (`examples/redis_relay.rs`, 8 threads), driven by `redis-benchmark`. CPU per command is the CPU time (user + system) used by the relay server divided by the number of commands it forwarded. Each configuration was run twice; the ranges cover both runs.

| Load (16-byte GET) | CPU per command | Throughput | Latency p99 |
|---|---|---|---|
| 1 Redis, 50 connections | 16.3\~16.4 µs | 166k\~169k/s | 0.39 ms |
| 4 Redis, 50 connections each | 10.0 µs | 607k\~612k/s | 0.47 ms |
| 4 Redis, 500 connections each | 10.7\~10.8 µs | 570k\~582k/s | 2.5\~2.6 ms |

- Conditions: relay server on AWS c8i.8xlarge, limited to CPUs 0\~7 (`docker --cpuset-cpus 0-7`), kernel 6.18. Redis (4 instances) and the load generator on a separate c8i.4xlarge in the same availability zone.
- Values are from test machines, not production. TLS, large responses and burst load were not measured here.

The two placement studies below were measured with an earlier implementation of the runtime (readiness-based); they show how `Placement` choices behave, not the current cost per command.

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
| **mio** | The public API has no mio types. The runtime owns the sockets and the handler holds only their numbers (`corgio::Sock`). So corgio's public API stays the same even when mio's major version changes |
| **CI** | Format check, static analysis (clippy), tests on Linux, macOS, and Windows, TLS tests with two crypto providers (aws-lc-rs, ring) and with the OpenSSL engine (Linux, macOS), and a documentation check that the public API has no mio types |

The full list of OS-specific behavior is the "Platform" section of the crate's doc comment at the top of `corgio/src/lib.rs`; `cargo doc -p corgio --open` shows it as a page.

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
corgio/tests/    Integration tests: runtime/ and tls/ (one binary each), accept_retry.rs and signal.rs (separate binaries), bench.rs and bench_wake.rs (ignored measurements), tidy.rs (repository text rules)
examples/        Examples built only on the public API (redis_relay: a Redis relay server)
```

## Features

There is a single crate, `corgio`, and no features are enabled by default. Without features you get only the core runtime used through handlers. Enable what you need in the `corgio` dependency in `Cargo.toml`, as in `features = ["aws-lc-rs", "logging"]`. `corgio::tls` exists when at least one TLS engine is enabled; the rustls and OpenSSL engines can be enabled together.

| Feature | Enables |
|---|---|
| `aws-lc-rs` | The rustls engine (TLS 1.3 and 1.2), with aws-lc-rs as the crypto backend. As in rustls's defaults, TLS 1.3 prefers the post-quantum hybrid key exchange `X25519MLKEM768`. |
| `ring` | Same as `aws-lc-rs`, with ring as the backend. ring has no ML-KEM, so key exchange is not post-quantum. |
| `rustls` | The rustls engine without a backend. The backend features enable it, so it is usually not listed. |
| `openssl` | The OpenSSL engine, linked to the OpenSSL installed on the system (found with pkg-config, Homebrew, vcpkg, or `OPENSSL_DIR`). |
| `openssl-vendored` | The OpenSSL engine with OpenSSL built from source and linked statically, including algorithms old peers may need (see "OpenSSL engine" below). Needs a C compiler, perl, and make. |
| `logging` | rustls logging through the `log` crate. Does not enable the TLS module by itself. |
| `loop-profile` | Measure how each thread spends its time outside Poll. Adds clock reads around I/O and callbacks. |

Enable only one of the two rustls backend features. The reason is in "rustls and crypto backends" below.

## Usage

On Linux, optionally call `corgio::preallocate_fds(65_535)?` once before starting any threads to move descriptor table growth out of the event loop. Count all descriptors across runtimes, not just connections. This example targets slot 65,534 and requires a soft `RLIMIT_NOFILE` of at least 65,535. The function does not raise the limit or reserve slots. Zero does nothing; nonzero requests outside Linux return `Unsupported`.

Implement `Handler` and start it with `Builder`. There is one handler per thread, created on that thread and called only on that thread. The runtime owns the sockets; the handler holds their numbers (`Sock`), puts requests into `Context`, and receives each result as a `Completion` in `Handler::completed`.

- Every request carries a user token (`0..=MAX_TOKEN`), which comes back unchanged with its completion.
- Every request ends with exactly one last completion: `Recv` with `more` false, `Sent`, `Opened`, `Written`, `Read`, `Synced`, `Stat`, or `Done`. A file request refused with `FileBusy` was not made and gets none. A successful `disarm_recv` or `finish_recv` ends a receive without a final completion. A thread delivers nothing once it has seen the runtime stop. Completions are delivered after the request method returns, never inside it.
- Receives use runtime buffers (`Buf`, by default 8192 of 16 KiB per thread; set with `Builder::buffer_size` and `Builder::buffer_memory`). `Buf::truncate` keeps only the front of a buffer's used range without copying it. Give a received buffer back with `release` when done with it; a buffer being sent can be released after its `Sent` arrives.
- `Context::send_vectored` sends pool buffers in order, optionally followed by bytes from a `Vec<u8>`. The runtime returns the vector in `Completion::Sent` so you can reuse it. A socket can have only one send in flight.
- A handler can keep a `SendQueue` per destination. Call `push` and `send_next` on arrival, then `on_sent` and, on success, `send_next` on each `Sent`. The first buffer goes out immediately. Buffers that arrive during a send can go out together, behind any unsent bytes. The handler sets the batch limit and decides when to pause reads. See the plain TCP path in [redis_relay](examples/redis_relay.rs).
- **Moving from 0.8 to 0.9:** replace `cx.send_static(sock, bytes, token)` with `cx.send(sock, bytes, token)`. `send` takes either `&Buf` or static bytes such as `b"goodbye"`. Static bytes need no pool buffer, so a fixed error packet can go out even when the pool is empty. Both forms report the byte count in `Sent`; after a short write, advance the buffer or send the remaining slice.
- `Option<Sock>`, `Option<TimerId>` and `Option<Buf>` take no more space than the type itself.
- A request on a closed or detached `Sock` does not panic; it ends with `NotFound`.
- `Context::detach` takes a socket with no request armed out of the thread's table as a non-blocking `std::net::TcpStream`; send it to another thread in a message and put it in that thread's table with `Context::attach_nonblocking`. `Context::attach` does the same for any `TcpStream` and first switches it to non-blocking; `attach_nonblocking` skips that system call, so a blocking stream given to it would stop the thread's loop while the runtime reads or writes it.
- **Moving from 0.7 to 0.8:** match the ownership returned on failure rather than an `io::Error` alone. `corgio::DetachError::Retained(error)` keeps the original `Sock` live. `AttachError::Rejected { error, stream }` gives the connection back without reading or writing it. You can send it back to the original thread, but that thread must attach it again under a new number, and registration can fail there too. Dropping the rejection closes the connection. `Closed` from either operation is final.
- `Context::disarm_recv` disarms a one-shot receive (`recv`) on the spot, with no completion, no system call, and no allocation. `Ok(())` means the runtime read nothing for it, so the socket can be detached right after with nothing left to arrive for it. It refuses with `NotFound` when no receive is armed (none was, or the runtime already read its buffer, EOF, or error and the completion is queued or delivered) and with `InvalidInput` for a continuing receive (`recv_vectored`); then nothing is changed.
- At a protocol boundary, `cx.finish_recv(sock, token)` can end the current `recv_vectored` with that token. `true` means no further completion will arrive for it and you can rearm immediately. You still own buffers already delivered. `false` changes nothing: even an unrelated completion in this thread's queue or a socket still marked readable prevents success. The call does not check the kernel for more bytes or EOF. A reused token cannot distinguish successive receives on the same socket.
- `cancel_recv` cancels whatever receive is armed. Its token identifies the cancellation, not the receive. Already queued buffers still arrive even after a detach, so wait for the cancel's `Done` before handing off the connection.
- `Context::socket(sock)` lends the OS socket of a live connection (accepted, connected, or attached) for socket options. Use it for options only: reading, writing, closing, or changing the blocking mode through it breaks the runtime's handling of the socket. TCP keepalive with `socket2`:

```rust
use corgio::{Context, Sock};
use socket2::{SockRef, TcpKeepalive};
use std::time::Duration;

fn keepalive<M>(cx: &Context<'_, M>, sock: Sock) -> std::io::Result<()> {
    let keepalive = TcpKeepalive::new().with_time(Duration::from_secs(60));
    SockRef::from(&cx.socket(sock)?).set_tcp_keepalive(&keepalive)
}
```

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
        cx.recv_vectored(sock, token);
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
            // The result of the close. `Completion` is `#[non_exhaustive]`, so a `match` on it needs a wildcard arm.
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

### Sending a vector

If a response is already in a `Vec<u8>`, pass it directly to the runtime instead of copying it into pool buffers. This sends raw TCP bytes. For a TLS connection, pass plaintext to `TlsStream::write` instead.

The handler keeps the offset and moves the vector into the request. `Sent` returns the entire vector unchanged, even on a partial write, error or cancellation by `close`. If the runtime stops before delivery, it drops the outstanding request without calling the handler.

For pool buffers alone, use `cx.send_vectored(sock, bufs, None, token)`. This returns `Completion::Sent(result, None)`, as do `send`, `SendQueue` and the sends made by `TlsStream`.

```rust
use corgio::{Completion, Context, Sock};
use std::io;

// Start with offset 0. Keep the offset with the socket until the send finishes.
fn start<M>(cx: &mut Context<'_, M>, sock: Sock, bytes: Vec<u8>, token: u64) {
    cx.send_vectored(sock, &[], Some((bytes, 0)), token);
}

// Call for this send's token. Return the allocation for reuse, or None while sending.
fn sent<M>(cx: &mut Context<'_, M>, sock: Sock, token: u64, offset: &mut usize,
           completion: Completion) -> Option<(io::Result<()>, Vec<u8>)> {
    let Completion::Sent(result, Some(bytes)) = completion else {
        panic!("expected a vector send");
    };
    match result {
        Ok(n) => {
            *offset += n;
            if *offset == bytes.len() {
                Some((Ok(()), bytes))
            } else {
                cx.send_vectored(sock, &[], Some((bytes, *offset)), token);
                None
            }
        }
        Err(error) => Some((Err(error), bytes)),
    }
}
```

To send a header and body together, pass the header buffers instead of `&[]`. The write count covers the header first, then `bytes[offset..]`. Only advance the vector offset by the bytes written **after** the header. On error, do not replay the request: some bytes may already have gone out.

The vector counts as one of `MAX_SEND_BUFS` buffers. Its length cannot exceed `u32::MAX` bytes. An offset equal to the length sends an empty suffix.

### Listen backlog

The backlog is how many connections the kernel keeps for a listening socket after their TCP handshake has finished and before the runtime accepts them. While that queue is full, the kernel completes no more handshakes: Linux drops them, and the client sends its SYN again after 1 second, then 3 and 7. One thread accepts for a listening socket, so the queue is what absorbs a burst, such as every client reconnecting after a failover or a restart.

By default the backlog is the longest the kernel allows, and `Builder::listen_backlog(n)` sets it for every listening socket.

- **The kernel's limit**: A larger value is cut down to the limit without an error. The limit is `net.core.somaxconn` on Linux (4096 by default since Linux 5.4, 128 before) and `kern.ipc.somaxconn` on macOS (128 by default). Raise it there if the queue must be longer.
- **Checking it on Linux**: `ss -ltn` shows the backlog in effect (`Send-Q`) and the connections waiting now (`Recv-Q`). `nstat -az TcpExtListenOverflows TcpExtListenDrops` counts the times the queue was full.
- **Why it is set here**: mio's `TcpListener::bind` and the standard library fix the TCP backlog at 128, so the runtime creates its listening sockets itself.

### Opening and closing listening sockets while running

`Handle::listen(addr, balance)` opens a listening socket while the runtime runs, and `Handle::close_listener(number)` closes one, whether it was given to the `Builder` or opened later. Both can be called from a handler (`Context::handle`) or from a thread outside the runtime.

- **Errors come back at once**: `listen` binds on the calling thread, so an address in use is returned by the call. It returns the socket's number and the address it is bound to (the port the OS chose for port 0).
- **Numbers**: They continue after the sockets given to the `Builder` and are never used again. Socket k is owned by thread k % N, and its connections arrive in `Handler::accepted` with that number.
- **Closing one socket**: Connections already accepted keep working. Connections the kernel had completed but the runtime had not accepted yet are closed with the socket. A number that is closed or was never given does nothing.
- **Limits**: `listen` fails after `stop_listening` or `stop`. `Balance::FewestSources` needs a listening socket with that balance given to the `Builder`, because sockets are counted only when the runtime started with one.

### Connection placement

With the default (`Balance::RoundRobin`), connections accepted by the listening sockets are handed to threads in turn, in the order they were accepted. The nth connection placed in turn goes to thread n % N. If connection lifetimes vary widely, the number of connections per thread can drift apart. In that case, use `Builder::new().balance(Balance::FewestSources)` to hand each connection to the thread with the fewest sockets.

- **What is counted**: Every socket in that thread's table (accepted connections, `connect`, `attach`) that has not yet left it with `close` or `detach` (client, backend, idle connections, and so on), plus accepted connections picked for that thread but not yet delivered to the handler. Listening sockets are not counted.
- **Ties**: The starting point shifts with each connection, so ties are broken round-robin.
- **Accuracy**: Approximate. With several listening sockets, threads accepting at the same time can pick the same thread.
- **`RoundRobin`**: Counts nothing, unless another listening socket uses `FewestSources`.

`Builder::balance` sets the balance of every `Builder::listen` socket, whether it is called before or after `listen`. `Builder::listen_with(addr, balance)` gives one listening socket its own balance. When any listening socket uses `FewestSources`, the connections every listening socket places are counted, so it sees them all.

With `Balance::Handler`, the thread that owns the listening socket calls `Handler::place` for each connection with the listening socket number and the peer address, before `accepted`. `Some(thread)` hands the connection to that thread, and `Some(cx.thread())` keeps it on this thread without a message between threads. `None` places it in turn, as `RoundRobin` does; a connection that `place` gave a thread does not use up a turn. A thread number of `cx.threads()` or more panics. `place` is never called for a listening socket with another balance. The example below spreads a busy port in turn and keeps every connection of a quiet port on thread 1, which owns its listening socket:

```rust
use corgio::{Balance, Builder, Completion, Context, Handler, Sock};
use std::net::SocketAddr;

struct Proxy;

impl Handler for Proxy {
    type Message = ();

    // Called only for listening socket 1, the one with `Balance::Handler`.
    fn place(&mut self, cx: &mut Context<'_, ()>, _listener: usize, _peer: SocketAddr) -> Option<usize> {
        Some(cx.thread())
    }

    fn accepted(&mut self, cx: &mut Context<'_, ()>, _listener: usize, sock: Sock) {
        cx.close(sock, 0);
    }

    fn completed(&mut self, _cx: &mut Context<'_, ()>, _token: u64, _completion: Completion) {}
}

fn main() -> std::io::Result<()> {
    let any = "127.0.0.1:0".parse().unwrap();
    let runtime = Builder::new()
        .threads(4)
        // Listening socket 0, owned by thread 0: busy, placed in turn.
        .listen(any)
        // Listening socket 1, owned by thread 1: quiet, kept on thread 1.
        .listen_with(any, Balance::Handler)
        .start(|_cx| Proxy)?;
    runtime.stop();
    runtime.join()
}
```

### Stopping

`stop` (on `Runtime` or `Handle`) tells every thread to end: each thread finishes the round it is in, drops its handler, and closes every socket it owns. The runtime waits for nothing at `stop`: connections in the middle of a request are cut.

`stop_listening` makes every thread close its listening sockets, so the OS refuses new connections to those addresses. It cannot be undone, and calling it again or after `stop` does nothing. Connections the runtime already accepted keep working. Connections the kernel had completed but the runtime had not accepted yet are closed together with the listening socket, so those clients see their connection fail or be reset.

To stop without cutting connections:

1. Call `stop_listening`.
2. Send every thread a message telling it to finish its connections.
3. Wait for every thread's answer that its connections are finished.
4. Call `stop`, then `join`.

`Handler::accepted` can still be called after `stop_listening` returns, and even after a thread received the message of step 2: a connection another thread accepted before it closed its listening socket (each thread closes it at its next return from Poll, so a thread may still accept after the call) travels to its thread as a message, and messages from different senders are not ordered with each other. A handler that is finishing its connections closes such a connection right away.

## Files

File requests work like socket requests: the handler puts one into `Context`, and its completion arrives in `Handler::completed` on the same thread. `Context::open_file` opens or creates a file with `FileOptions` (`read`, `write`, `create`, `create_new`, `truncate`, and on Unix the mode and `nonblocking`) and gives its number, a `FileId`. `Context::write_file` writes bytes at an offset, `Context::read_file` reads bytes from an offset, `Context::sync_file` makes the writes durable, `Context::sync_dir` makes a directory's entries durable, `Context::stat_file` and `Context::stat_path` ask the OS about an open file and about a path, and `Context::close_file` closes the file.

- `FileOptions` must set `read`, `write`, or both; a file is read only if it was opened with `read` and written only if opened with `write`. A request the file was not opened for ends with the OS's error and hands its buffer back; an empty write or read ends with `Ok(0)` without touching the file. `create`, `create_new`, and `truncate` need `write`, and on Windows so does `sync_file`.
- One file takes one request at a time: a write, a read, a sync, a stat, and a close must each be made after the completion of the one before is delivered. So a sync started after a write's completion covers that write. A request made before the previous one's completion is delivered is refused: the call returns `Err(FileBusy)`, which hands the bytes or the buffer back, nothing is started, and no completion arrives for it. A request on a closed `FileId` is accepted and ends with `NotFound`.
- A write ends with one `Written(Ok(n), bytes)` when every byte is written (or with an error, and then with `bytes` handed back), so the `Vec` can be reused. A read fills the buffer it is given up to the buffer's length and ends with one `Read(Ok(n), buffer)`; `n` is less than the length only when the file ended first, and 0 at the end of the file. `open_file` ends with `Opened(io::Result<FileId>)`, `sync_file` and `sync_dir` with `Synced`, `stat_file` and `stat_path` with `Stat`, and `close_file` with `Done`.
- `Stat` carries the standard library's `std::fs::Metadata` in a `Box`: the length, the type, and on Unix the device and inode numbers. `stat_file` asks about the file that is open and `stat_path` about what the path names now (it follows symbolic links, and on Unix it does not open the file), so on Unix equal device and inode numbers say that the path still names the open file.
- `FileOptions::nonblocking` opens the file with `O_NONBLOCK` on Unix: the open of a FIFO for reading returns at once instead of waiting for a writer. It is ignored on Windows.
- The requests of a thread are carried out by a file thread that the thread starts at its first `open_file`, `sync_dir`, or `stat_path`. It is pinned to the thread's CPU when the thread is pinned. It writes or reads at most 64 KiB of a request per turn and then lets the other files' requests run, so a large write or read on one file does not hold up a small request on another. If it cannot be started, the request that would start it ends at once with `Opened(Err(_))`, `Synced(Err(_))`, or `Stat(Err(_))`, and a later request tries again.
- Open, directory sync, and path stat requests made before their completions arrive queue on the file thread without bound, like messages to a thread. A handler that must not let a slow file system (a network mount, a spinning disk) pile them up waits for completions before making more.
- File results become completions only while fewer than 128 completions wait to be delivered, as many as the room left below 128; the rest come in later rounds without waiting. A round that turns none while results are left is followed by one that turns 16 even with no room left, so completions a handler keeps waiting cannot hold the file results up for good.
- A write or a read that would end past offset `i64::MAX` ends with `InvalidInput`.
- When the runtime stops, the file thread drops its open files after the call it is in and ends. The runtime waits for that call: if it does not return (the open of a FIFO with no writer, a hung network file system), `join` (or dropping the runtime) waits until it does, and `Runtime::join_timeout` bounds the wait. Requests not finished by then are dropped (a write among them may be partly written), and a request made after the stop is not started. A thread delivers no completion once it has seen the stop. The cycle in which a handler makes the stop still finishes and may deliver completions.

```rust
use corgio::{Builder, Completion, Context, FileId, FileOptions, Handler, Sock};
use std::sync::mpsc;
use std::time::Duration;

/// A handler that opens a file, writes a line, makes it durable, reads it back, and reports what it read.
struct Journal {
    file: Option<FileId>,
    read: mpsc::Sender<Vec<u8>>,
}

impl Handler for Journal {
    type Message = ();

    // There is no listening socket, so no connection comes.
    fn accepted(&mut self, _cx: &mut Context<'_, ()>, _listener: usize, _sock: Sock) {}

    // Each step starts from the completion of the one before, because a file takes one request at a time. A
    // request made earlier would return `Err(FileBusy)`; here that cannot happen, so the results are unwrapped.
    fn completed(&mut self, cx: &mut Context<'_, ()>, _token: u64, completion: Completion) {
        match completion {
            Completion::Opened(file) => {
                let file = file.unwrap();
                self.file = Some(file);
                cx.write_file(file, 0, b"hello\n".to_vec(), 1).unwrap();
            }
            Completion::Written(written, _bytes) => {
                assert_eq!(written.unwrap(), 6);
                cx.sync_file(self.file.unwrap(), 2).unwrap();
            }
            Completion::Synced(synced) => {
                synced.unwrap();
                // The buffer's length is how much to read. The file holds less, so the read ends at its end.
                cx.read_file(self.file.unwrap(), 0, vec![0; 64], 3).unwrap();
            }
            Completion::Read(read, mut buffer) => {
                buffer.truncate(read.unwrap());
                self.read.send(buffer).unwrap();
                cx.close_file(self.file.take().unwrap(), 4).unwrap();
            }
            // `Done` of the close, and variants added in later versions.
            _ => {}
        }
    }
}

fn main() -> std::io::Result<()> {
    let path = std::env::temp_dir().join(format!("corgio-readme-{}", std::process::id()));
    let (read, reads) = mpsc::channel();
    let opened = path.clone();
    let runtime = Builder::new().threads(1).start(move |cx| {
        let options = FileOptions {
            read: true,
            write: true,
            create: true,
            truncate: true,
            ..FileOptions::default()
        };
        cx.open_file(opened.clone(), options, 0);
        Journal {
            file: None,
            read: read.clone(),
        }
    })?;

    assert_eq!(reads.recv_timeout(Duration::from_secs(10)).unwrap(), b"hello\n");

    runtime.stop();
    runtime.join()?;
    std::fs::remove_file(path)
}
```

## Buffers

Each thread has its own pool of runtime buffers. Three `Builder` settings shape it; `start` checks them together and returns `InvalidInput`, with the rule in the message, if one is broken.

| Setting | Default | Allowed | Why |
|---|---|---|---|
| `buffer_size(bytes)` | 16 KiB | a power of two from 16 KiB to 512 KiB | 512 KiB is the upper bound of one buffer |
| `read_size(bytes)` | 64 KiB or `buffer_size`, whichever is larger | a multiple of `buffer_size`, at most 512 KiB | the same upper bound as `buffer_size`. It also limits one send request to `max(read_size, 2 × buffer_size)` bytes per round |
| `buffer_memory(bytes)` | 128 MiB | `buffer_memory / buffer_size` buffers, from 64 to 65536 | a buffer number is 16 bits |

- A buffer takes memory when it is first used. On Linux and macOS `buffer_memory` reserves that much address space per thread up front (memory is attached on use); if it cannot be reserved, `start` returns the OS error. On Windows each buffer is allocated when it is first used.
- Unused buffer memory goes back to the OS: each thread keeps its peak use over the last 10 seconds plus 10% (at least 4 MiB) and returns the rest of its free buffers, oldest first.
  - Linux: `madvise(MADV_DONTNEED)` on the buffer's pages.
  - macOS: `madvise(MADV_FREE_REUSABLE)`, or `MADV_DONTNEED` if that fails. What shrinks is the memory Activity Monitor shows (phys_footprint); the RSS in `ps` does not.
  - Windows: the buffers are dropped; whether that memory goes back to the OS was not measured.
  - A thread whose page is larger than its buffer (for example, 16 KiB buffers on a kernel with 64 KiB pages) does not return memory, and a thread on which returning fails (for example, in a process locked with `mlockall`) stops returning.
- `cx.release(buf)` makes a buffer available for reuse immediately. To see what the pool keeps, read `cx.buffer_stats()`:
  - `warm` counts buffers in use and those kept for reuse. A buffer counts as warm as soon as it is taken, even before the first write. This is not a measurement of resident memory.
  - `keep` is the target number of warm buffers after the thread releases unused memory. It starts at `limit` until the first measurement window ends. It never makes the pool allocate buffers.
  - `release` is `ReleaseStatus::Enabled`, `Unsupported` (page larger than buffer), or `Failed` (a release failed). Only `Enabled` uses the target. Buffers can be reused in all three states.
- Each buffer filled by a read arrives in its own `Recv` completion, in order. The [read policy](#receiving) chooses how many buffers to offer for the next read.

## Timers

Timers are per thread and fire only on the thread that set them. A timer fires once and is done.

- `cx.set_timer(deadline, value)` / `cx.set_timer_after(duration, value)`: Sets a timer and returns a `TimerId`. When it fires, `Handler::timer` is called with that ID and the value (`usize`, for carrying a connection table index and the like).
- `cx.cancel_timer(id)`: Cancels it. `true` if the timer had not fired yet.
- `cx.reset_timer(id, new deadline)`: Moves the deadline. The ID and value stay the same.
- `cx.now()`: The time of this round of the event loop. The first call in a round reads the clock (unless the loop already read it to fire timers), and later calls in the same round return the same time without reading it again. `cx.set_timer(cx.now() + delay, value)` sets a timer from it; `set_timer_after` reads the clock itself.

A timer never fires before its deadline and fires at most once. Cancelling or moving a timer by the ID of one that has already fired or been cancelled returns `false` and does nothing. The thread checks for due timers on every round of the event loop, so timers keep firing even on a busy thread. A round fires at most 256 timers, earliest deadline first; the rest fire in the following rounds without waiting.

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

## Receiving

The runtime reads each socket with a receive pending at most once per round. With the default `ReadPolicy::AfterFull`, a continuous receive (`recv_vectored`) starts with one buffer and uses up to `read_size` after a full read. A short read returns it to one buffer. `recv` is a one-shot receive that always takes one buffer under either policy.

To keep large transfers from delaying small requests, the thread checks for events again after multi-buffer reads have returned at least `2 × read_size / buffer_size` buffers in a round. It finishes each read in full. Reads returning just one buffer do not count toward this limit. This applies to both plain TCP and TLS.

For example, with 16 KiB buffers and `read_size` set to 256 KiB, two full 256 KiB reads reach the limit. The next round can give newly readable sockets a turn before resuming the backlog, provided they did not fill their previous read. The thread returns to the backlog before letting another group go first. Receives waiting for buffers still take precedence, in the order they started waiting.

Use `Builder::read_policy(ReadPolicy::Adaptive)` for sockets that repeatedly receive large replies. For example, with 16 KiB buffers and a 256 KiB `read_size`, a full 16 KiB read allows up to 256 KiB next. If that read returns 48 KiB, the socket has delivered 64 KiB in total. It can now resume at 64 KiB after a short read or `WouldBlock`. It never waits to fill a buffer. A read limited by the pool cannot raise the target just by filling its available buffers.

The history is per socket. It clears after two consecutive successful reads of at most 4 KiB each or 100 ms without data, checked when reading again. Adaptive reads can reduce work for repeated large replies and increase latency for other sockets on the thread. Only the adaptive policy allocates history, and only when more than one buffer fits in `read_size`.

- An accepted connection joins the read queue on its first read event (on Windows it can join at once), so a protocol where the server speaks first pays no empty read per connection on Unix. A receive armed in `Handler::accepted` can join the queue in the next round if the peer's bytes are already there.
- Receives and `cx.alloc()` take buffers from the same pool. `cx.buffer_stats()` reports the thread's `held`, `limit`, `deferred` (times a receive went into the wait queue), `waiting` (receives waiting now) and `in_use` (buffers not free, whoever has them; a value that does not come back down when the thread is idle counts buffers the handler still holds or dropped without `release`).
- A receive that finds no buffer, or only the last 4 buffers that receives leave to `cx.alloc()`, stays armed and waits in the thread's queue until buffers come back. A thread with only waiting receives can sleep indefinitely. Use a repeating timer to check `cx.buffer_stats()` even when no data arrives.
  - `waiting_since` is `Some(Instant)` from the first receive entering an empty wait queue until the queue empties. Use `since.elapsed()` on that instant. This is the age of the backlog, not the wait of the oldest socket: the head can change while other receives wait.
  - Check `cx.buffer_stats().waiting` before scanning sockets. If it is nonzero, `cx.recv_waiting_since(sock)?` tells you when a particular socket joined the queue. `None` means it is not waiting for buffers, not that it received data: a receive can also be cancelled or disarmed. Check for `Recv(Ok(Some(buf)), _)` on that receive.
  - `returned` counts buffers returned to the pool through `release`, including those taken with `alloc`. It excludes unused buffers offered to a read and memory returned to the OS. Subtract successive samples. If the queue stays nonempty while `returned` grows, buffers are circulating, but a particular socket may still be waiting.

**Do not hold received buffers while waiting for the rest of a message.** Copy a large message into application memory and release each `Buf` right away. A handler that keeps its buffers empties the pool, and its receives wait; a `waiting` that stays above 0 shows this state. If the pool is too small for your messages, raise `buffer_memory`.

### Delivery guarantees

- Every socket request ends with exactly one last completion: `Recv` with `more` false, `Sent`, or `Done`, except receives ended by `disarm_recv` or `finish_recv` and requests still open when the runtime stops.
- Completions are delivered after the request method returns. The handler is never called from inside a request method.
- A round delivers at most 256 completions; the rest are delivered in order from the next round on, without waiting. Due timers, messages, and stop are not delayed however many completions pile up.

## Loop statistics

`cx.loop_stats()` reports the thread's event loop: `rounds` (rounds run), `asleep` (total time waited in Poll) and `longest_round` (the longest time one round worked since the previous call, which sets it back to zero). `rounds` and `asleep` only grow; read them from a repeating timer and take differences over each interval:

- share of the time working = 1 - `asleep` difference / interval
- average round = (interval - `asleep` difference) / `rounds` difference

The statistics use only the clock reads around Poll, taken while a timer is pending or the buffer pool wants the clock to release memory. The separate clock checks for adaptive reads do not contribute to the statistics. In other rounds `rounds` still grows but `asleep` and `longest_round` do not advance; keep a repeating timer so that every round is measured.

For a diagnostic build, enable `loop-profile` and take differences of `cx.loop_profile()` snapshots. Each snapshot covers completed rounds on this thread, even without timers. Reading it does not reset any counters. `work` is elapsed time after Poll, not CPU time. It includes time the OS scheduled the thread out.

`work` is split into `reads`, `writes`, `completions` (queue and request bookkeeping), `handlers`, `timers`, `reclamation` (unused pool memory) and `other` (including readiness, accepting, messages and file results). A timer callback that sends data counts the socket write in `writes`, the rest of the callback in `handlers` and only the timer machinery in `timers`. The extra clock reads affect the timings even if you never read the profile. Leave the feature off for throughput measurements.

## Keeping connections in balance

The runtime divides a thread's reading among connections, not among the classes your application has in mind (tenants, request types, backends). A class with many busy connections or large transfers takes more of the bytes and buffers. The handler can limit such a class itself.

What a thread does in each round of its event loop (one pass of waiting for events, reading sockets, and delivering completions):

- It reads each socket that has a receive armed at most once, up to `read_size` (64 KiB by default). After multi-buffer reads return two full reads' worth of buffers, the thread goes back to checking for events.
- It delivers at most 256 completions; the rest come first in the following rounds.
- One send request writes at most `max(read_size, 2 × buffer_size)` bytes in a round; a larger one ends with a partial `Sent`, and the rest is sent in a new request. The limit is per request: a request made from the `Sent` completion writes in the same round.
- It accepts at most 64 connections per listening socket. Accepting stops for the round once it has made 128 completions (a connection the handler closes on the spot makes one). Connections handed over from other threads have a separate allowance of 128 completions.
- If 256 completions are waiting, the thread pauses reading. The next round can read even with a full completion queue, so a handler that keeps making completions cannot prevent reads indefinitely.
- It takes up to 256 messages and fires up to 256 due timers per round.
- Timers and messages do not wait behind receiving.
- Receives and `cx.alloc()` take buffers from one pool per thread, and receives leave the last 4 buffers to `alloc`. When no more are free, receives wait until buffers come back; `cx.buffer_stats().waiting` counts them.

### Limiting a class on each thread

Arm the receives of a class with `cx.recv` instead of `cx.recv_vectored`. A one-shot receive reads one buffer (`buffer_size`, 16 KiB by default) and ends, so the handler decides when the connection reads again. Arm them in `Handler::after_completions`, which runs once at the end of a round.

- **Byte budget per round.** Refill each class's budget there, and arm receives only while it lasts, one buffer's worth each. Connections left over are armed in a later round; `cx.request_turn()` starts that round at once.
- **Cap on buffers held.** Count the buffers a class holds (received and not yet released). Stop arming the class at its cap, and arm again once the count drops. This keeps one class from emptying the pool, which would make the receives of every class wait. A class can go over its cap by the receives it already armed, one buffer each.

The echo server below uses both. A connection's class is its listening socket here; it can be anything the handler knows, such as the peer address or a tenant.

```rust
use corgio::{Buf, Builder, Completion, Context, Handler, Sock};
use std::collections::VecDeque;
use std::io::{Read, Write};
use std::time::Duration;

/// The size of one runtime buffer, set on the `Builder` below. A one-shot receive reads at most this much.
const BUFFER_SIZE: usize = 16 * 1024;

/// The limits and state of one class of connections on one thread.
struct Class {
    /// Bytes this class may arm receives for in one round.
    budget_per_round: usize,
    /// Buffers this class may hold before it stops arming receives.
    max_held: usize,
    /// What is left of this round's budget.
    budget: usize,
    /// Buffers received and not yet released.
    held: usize,
    /// Connections waiting for their next receive.
    ready: VecDeque<usize>,
}

impl Class {
    fn new(budget_per_round: usize, max_held: usize) -> Class {
        Class { budget_per_round, max_held, budget: 0, held: 0, ready: VecDeque::new() }
    }
}

struct Conn {
    sock: Sock,
    class: usize,
    /// The received buffer being sent back.
    sending: Option<Buf>,
}

/// An echo server. The token of a connection's requests is its index in `conns`.
struct Echo {
    classes: Vec<Class>,
    conns: Vec<Conn>,
}

impl Handler for Echo {
    type Message = ();

    fn accepted(&mut self, _cx: &mut Context<'_, ()>, listener: usize, sock: Sock) {
        // The first receive is armed in `after_completions`, at the end of this round.
        self.classes[listener].ready.push_back(self.conns.len());
        self.conns.push(Conn { sock, class: listener, sending: None });
    }

    fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
        let conn = &mut self.conns[token as usize];
        let class = &mut self.classes[conn.class];
        match completion {
            Completion::Recv(Ok(Some(buf)), _) => {
                class.held += 1;
                cx.send(conn.sock, &buf, token);
                conn.sending = Some(buf);
            }
            // The peer finished sending, or the receive failed.
            Completion::Recv(_, false) => cx.close(conn.sock, token),
            Completion::Sent(result, None) => {
                let mut buf = conn.sending.take().unwrap();
                match result {
                    // Part was sent: send the rest.
                    Ok(n) if n < buf.len() => {
                        buf.advance(n);
                        cx.send(conn.sock, &buf, token);
                        conn.sending = Some(buf);
                    }
                    Ok(_) => {
                        cx.release(buf);
                        class.held -= 1;
                        class.ready.push_back(token as usize);
                    }
                    Err(_) => {
                        cx.release(buf);
                        class.held -= 1;
                        cx.close(conn.sock, token);
                    }
                }
            }
            _ => {}
        }
    }

    fn after_completions(&mut self, cx: &mut Context<'_, ()>) {
        for class in &mut self.classes {
            class.budget = class.budget_per_round;
            while class.budget >= BUFFER_SIZE && class.held < class.max_held {
                let Some(at) = class.ready.pop_front() else { break };
                class.budget -= BUFFER_SIZE;
                cx.recv(self.conns[at].sock, at as u64);
            }
            // Out of budget: arm the rest in the next round, started at once.
            // At the cap: the `Sent` that releases a buffer brings this call back.
            if !class.ready.is_empty() && class.held < class.max_held {
                cx.request_turn();
            }
        }
    }
}

fn main() -> std::io::Result<()> {
    let any = "127.0.0.1:0".parse().unwrap();
    let runtime = Builder::new()
        .threads(1)
        .buffer_size(BUFFER_SIZE)
        // Class 0: short requests, no limits.
        .listen(any)
        // Class 1: large transfers, 64 KiB per round and 256 buffers held on each thread.
        .listen(any)
        .start(|_cx| Echo {
            classes: vec![Class::new(usize::MAX, usize::MAX), Class::new(64 * 1024, 256)],
            conns: Vec::new(),
        })?;

    for &addr in runtime.local_addrs() {
        let mut client = std::net::TcpStream::connect(addr)?;
        client.set_read_timeout(Some(Duration::from_secs(10)))?;
        client.write_all(b"ping")?;
        let mut echo = [0; 4];
        client.read_exact(&mut echo)?;
        assert_eq!(&echo, b"ping");
    }

    runtime.stop();
    runtime.join()
}
```

### Separate runtimes

For full isolation, start one `Runtime` per class, each with its own listening sockets. The classes then share no thread, buffer pool, or socket. `Placement::Cpus` pins each runtime's threads to CPUs of its own (on Linux and Windows).

### Limits

- Time spent in the handler is not counted. A class whose bytes are costly to handle (TLS, parsing) uses more CPU than its bytes suggest.
- Budgets and caps live in each thread's handler. A class's total across the runtime can reach the per-thread value times the number of threads.

## TLS

`corgio::tls::TlsStream` binds the number of one runtime-owned socket (`Sock`) to one TLS session of one of two engines: rustls or OpenSSL. It exists only when at least one engine feature is enabled (see "Features"). The engine is chosen per connection by the constructor, and both engines can be used in one program. The side accepting TLS from clients and the side connecting to a backend over TLS are the same type. The stream does not read or write the socket itself: it feeds received `Buf`s into the session and sends the ciphertext the session produces in `Buf`s through `Context::send`, or two `Buf`s through `Context::send_vectored` when the ciphertext does not fit one, so a full record (a little larger than a 16 KiB buffer) goes out in one write. The second `Buf` is taken only while more than half of the thread's buffers are free. It receives one read at a time: one buffer, or as many as a read of `recv_vectored` takes (up to `read_size`, by the read policy), each handed over in its own `Recv`. The stream puts the receives, sends, and write shutdowns on its socket, all with the token given when it was created. No call blocks.

| Method | What it does |
|---|---|
| `server(sock, config, prefix, token)` / `client(sock, config, name, prefix, token)` | Creates a rustls stream without putting a request on the socket. `prefix` is TLS bytes the handler already received on the socket before that (`&[]` if none). On failure it returns a `StartError` holding the cause (`error()`) and the socket (`into_sock()`, `into_parts()`); take the socket out and close it. |
| `openssl_server(sock, ssl, prefix, token)` / `openssl_client(sock, ssl, prefix, token)` | The same for an OpenSSL stream. `ssl` is an `openssl::ssl::Ssl` the application made from its own `SslContext`; for a client, set SNI (`set_hostname`) and the name to verify (`param_mut().set_host`) on it. The name is checked only if the context verifies the peer (`set_verify(SslVerifyMode::PEER)` and trust roots); `SslContext::builder` alone verifies nothing (see "OpenSSL engine"). |
| `start(cx)` | Sends the first flight and puts the first receive. Call it once after creating the stream (for `client` on a `connect`ed socket, after its `Done(Ok)`). |
| `on_recv(cx, result, more)` / `on_sent(cx, result)` / `on_done(cx, result)` | Hand over the `Recv`, `Sent`, and `Done` completions that came with the stream's token; a `Recv` with both of its values, because one read of the stream can fill several buffers and `more` tells it that another is still to come. The handshake advances inside them. `on_recv` and `on_sent` return `Progress` (`established_now`, `readable`, `needs_buffers`); `on_done` returns the result of the write shutdown. |
| `read(buf)` | Reads plaintext. `Ok(0)` once the peer sent `close_notify`; `WouldBlock` when the session has no plaintext. |
| `resume(cx)` | Puts the next receive (and feeds held ciphertext) after `read` returned `WouldBlock`, or retries sends deferred for lack of buffers. |
| `write(cx, buf)` / `flush(cx)` | Writes plaintext and sends the ciphertext. `write` returns `WouldBlock` when the session's pending ciphertext reaches the buffer limit (64 KiB by default, `set_buffer_limit`). |
| `close_write(cx)` | Ends sending. TCP FIN goes out after the preceding ciphertext and `close_notify` (the TLS alert saying there is no more data to send) have all gone out; the result comes through `on_done`. |
| `in_flight()` | Requests with the stream's token whose last completion has not come yet. |
| `recv_armed(cx)` | Checks whether the owning thread still has this stream's receive armed, including while waiting for a buffer. False once the runtime has read data, EOF or an error for it, even before the last completion arrives. This does not consume input, disturb queue order or guarantee the peer is alive. |
| `is_handshaking()` | Whether the handshake has not finished yet. |
| `buffered_plaintext()` | Plaintext bytes the session has decrypted and `read` has not yet returned. |
| `connection()` | The session, as `SessionRef::Rustls(&rustls::Connection)` or `SessionRef::Openssl(&SslRef)` (or with `.rustls()` / `.openssl()`). Read handshake results such as protocol version, cipher suite, ALPN, peer certificates, and SNI here. |
| `sock()` | The socket number, for closing the socket or asking for addresses. Putting a receive or send on it directly breaks the stream. |
| `into_parts()` | Splits the stream into socket number, session (`Session`, one variant per engine), and the ciphertext buffers it holds (a `Vec<Buf>`: empty, or up to one read's worth). Unread plaintext stays in the session. |
| `detach(cx)` | Returns a `DetachedTls` that owns the socket and TLS state together. Send it to the destination thread and call `detached.attach(cx, token)` there, then `start`. |
| `from_parts(sock, session, token)` | Rebuilds a stream from raw parts after `into_parts`. Unlike `DetachedTls::attach`, it processes the session again and can discard a failed session. Call `start` on success. |

Handlers must follow these four rules.

1. **Start and hand over completions.** Call `start` once after creating the stream. Hand each completion that came with the stream's token to `on_recv`, `on_sent`, or `on_done` by its kind. The stream has no timeout, so the handler must set one with a timer. If `server` or `client` fails, take the `Sock` out of the `StartError` and close it (propagating it with `?` leaves the socket open).
2. **Read and write where the handshake completes.** When `Progress::established_now` is set, `read` and do the deferred `write` right there. Plaintext that arrived with the last handshake message may already be in the session.
3. **Read until `WouldBlock`, then `resume`.** When `Progress::readable` is set, read into a nonempty buffer. Stop on EOF or an error. On `WouldBlock`, call `resume`. The next socket read waits until the session's plaintext is empty, the stream holds no ciphertext, and every buffer of its last read was handed over. If you stop reading plaintext for your own budget, keep passing on the remaining `Recv` completions of the current read. Call `request_turn`, read the rest in `after_completions`, and resume on `WouldBlock`.
4. **`resume` after buffers come back.** Receives wait for buffers by themselves, but sends take theirs with `alloc`. When `Progress::needs_buffers` is set (a send was deferred) or `write`, `flush`, or `close_write` returns `ENOBUFS`, call `resume` after buffers come back (for example in `after_completions` when `free_buffers() > 0`). Retrying right away with `request_turn` spins.

To finish, close the socket with a token other than the stream's. Keep passing on all completions with the stream's token, even after an error or the close's `Done`: the rest of a read may still arrive, and handling a completion can cause another request. Once the close's `Done` has arrived and `in_flight()` is 0, release all the buffers returned by `into_parts`.

In 0.8, `TlsStream::detach` returns one `DetachedTls` instead of a `(TcpStream, Session)` pair. On the destination thread `detached.attach(cx, token)` registers the socket without starting I/O. `AttachError::Rejected { stream, .. }` returns the whole `Box<DetachedTls>` for another attempt, including unread plaintext and unsent ciphertext. `AttachError::Closed` is final. On success, call `start` once: it can send immediately and may report `readable` for buffered plaintext or a peer's `close_notify` instead of arming a receive. After the plaintext, `read` returns `Ok(0)` for `close_notify`.

Before attaching an idle connection, `detached.peek(&mut [0; 1])` checks the non-blocking TCP socket without consuming input. `Ok(0)` means TCP EOF, `WouldBlock` means nothing is ready right now, and `Ok(1)` means wire data is waiting. It might be a TLS control record rather than application data. Attach the connection and let TLS process it before deciding whether to reuse it. `peek` cannot see plaintext or `close_notify` already held by the session.

If `detach` fails, match `corgio::tls::DetachError`:

- `Busy(stream)`: pass on pending completions, drain held ciphertext with `read` and `resume`, then try again. A peer that keeps sending may keep the stream busy.
- `Retained { stream, error }`: keep using the original number and token. The receive keeps its place in the buffer wait queue. Do not call `start` again.
- `Ended(stream)`: do not wait for pending I/O before closing. Close the socket with a separate token and keep passing on completions as described above. The stream can still yield earlier plaintext.
- `Closed(error)`: the number was already dead or the runtime could not restore the registration and closed the socket.

A stream that is not idle (it holds ciphertext, or its peer keeps sending) can be moved with these steps:

1. Drain the ciphertext the stream holds: `read` until `WouldBlock`, then `resume`, and repeat while `resume` reports `readable`. Keep the plaintext read here with the connection's own data.
2. `cancel_recv` the receive the stream armed, with a token other than the stream's, hand over the completions as usual, and wait for the cancel's `Done` and for any `Sent`.
3. If `in_flight()` is not 0 or `buffered_plaintext()` is above 0, go back to step 1: a receive that completed before the cancel brought data, and the stream armed the next one.
4. `into_parts`, `Context::detach` the socket, and send the `TcpStream` and the `Session` to the other thread in a message.
5. There, `attach_nonblocking` the `TcpStream`, then `from_parts(sock, session, token)` and `start`.

While the peer keeps sending, steps 1 to 3 repeat, so move a stream when its peer is quiet.

After these steps `into_parts` returns no held ciphertext. If it does, those bytes cannot go into a session again and the stream cannot continue on another thread: release the buffers and close the socket.

Use `DetachedTls::into_parts` only if you need the raw socket and session outside the runtime. Unlike `DetachedTls::attach`, rebuilding from raw parts with `from_parts` loses deferred I/O errors and the stream's write shutdown state. Do not use that path after `close_write`. The session keeps its unread plaintext, unsent ciphertext, and buffer limit. A rustls session that saw TCP EOF without `close_notify` is accepted and its `read` returns `UnexpectedEof` after its plaintext, while an OpenSSL session that saw that EOF, or any session that failed with a TLS error, makes `from_parts` return `InvalidData`. In these cases the handler closes the socket.

TLS errors come wrapped in an `io::Error` of kind `InvalidData`, and can be extracted with `downcast_ref::<rustls::Error>()` or `downcast_ref::<openssl::ssl::Error>()`, depending on the engine. If received bytes cause a TLS error, the stream tries once to send the alert the engine queued, and `on_recv` or `resume` returns the error right away; the socket stays open, so the handler closes it. Receive-side errors (a receive error, a TCP end without `close_notify` as `UnexpectedEof`) are reported by `read` after all the plaintext before them. Bytes that come after the peer's `close_notify` are discarded (RFC 8446 6.1), and `read` ends with `Ok(0)`. Send-side errors are reported by the next `write`, `flush`, or `close_write`, never by `read`, so the plaintext and `close_notify` the peer sent before closing can be read first.

TLS 1.3 0-RTT data (data the client sends before the handshake completes) is not accepted. If you pass a configuration that accepts 0-RTT data (one where `ServerConfig::max_early_data_size` is not 0), `TlsStream::server` does not create the stream and returns an `InvalidInput` error. The OpenSSL engine does not read early data either.

Both engines behave the same through `TlsStream`, including writes made while a renegotiation the peer started is in progress (the OpenSSL engine holds that plaintext and sends it when the renegotiation is done). The differences that remain: the buffer limit counts plaintext bytes in rustls and ciphertext bytes in OpenSSL; OpenSSL sends no alert to bytes that look like a plain HTTP request; and with OpenSSL, `close_write` can return a TLS error if the session has already failed with one.

A complete compiling example is in the doc comment at the top of `corgio/src/tls/mod.rs` (`cargo doc -p corgio --features aws-lc-rs --open` shows it as the page of `corgio::tls`), and a relay server using TLS on both sides is in `examples/redis_relay.rs`.

### rustls and crypto backends

`corgio` re-exports the rustls it uses as `corgio::tls::rustls`. Configurations (`ServerConfig`, `ClientConfig`) and names (`pki_types::ServerName`) must come from this version. Reading certificates and keys to build configurations is up to user code.

Both backends need a C compiler to build. If only one backend feature (`aws-lc-rs`, `ring`) is enabled, `ServerConfig::builder()` and `ClientConfig::builder()` use that backend. If both are enabled, or only `rustls` is enabled without a backend, the program must choose the backend with `rustls::crypto::CryptoProvider::install_default`.

### OpenSSL engine

The OpenSSL engine is for peers rustls does not speak to: TLS 1.0 and 1.1, RSA key exchange, CBC suites, and other old algorithms. `corgio` re-exports the `openssl` crate it uses as `corgio::tls::openssl`; `Ssl` and `SslContext` must come from it. `corgio` sets no protocol versions, cipher suites, or security level: the application's `SslContext` decides. Pick the engine per connection, for example rustls for current clients and OpenSSL for a listener or backend known to be old.

For old peers, build the contexts yourself, and use them only on the listeners and backends meant for old peers: a server context with minimum TLS 1.0 and security level 0 accepts any client at TLS 1.0. The `openssl` crate's presets do not fit: `SslConnector::builder` drops 3DES, DES, RC4, IDEA, and SEED from its cipher list; `SslAcceptor::mozilla_intermediate_v5` and `mozilla_modern_v5` turn off TLS 1.0 and 1.1 and keep only forward-secret suites; and none of them lowers the security level, so TLS 1.0 and 1.1 still fail on OpenSSL 3.1 and later (above level 0).

`SslContext::builder` verifies nothing by default: a client context made with it accepts any server certificate. A client context needs `set_verify(SslVerifyMode::PEER)` and trust roots (`set_default_verify_paths()`, `set_ca_file`, or `cert_store_mut().add_cert`); the name set with `param_mut().set_host` is checked only then.

```rust
#[cfg(feature = "openssl")]
use corgio::tls::openssl::error::ErrorStack;
#[cfg(feature = "openssl")]
use corgio::tls::openssl::ssl::{SslContext, SslContextBuilder, SslMethod, SslVerifyMode, SslVersion};

// What old peers need, for both sides.
#[cfg(feature = "openssl")]
fn legacy_context(method: SslMethod) -> Result<SslContextBuilder, ErrorStack> {
    let mut context = SslContext::builder(method)?;
    context.set_min_proto_version(Some(SslVersion::TLS1))?;
    // OpenSSL 3.1 and later refuse TLS 1.0 and 1.1 above security level 0 (3.0 does in most cases).
    context.set_security_level(0);
    // Every suite the library has (RSA key exchange, CBC, 3DES, SEED, ...) except anonymous and unencrypted ones.
    // `DEFAULT:3DES` would not work: DEFAULT removes 3DES and SEED with `!`, and removed suites never come back.
    context.set_cipher_list("ALL:!aNULL:!eNULL:@SECLEVEL=0")?;
    Ok(context)
}

#[cfg(feature = "openssl")]
fn legacy_server_context() -> Result<SslContext, ErrorStack> {
    let context = legacy_context(SslMethod::tls_server())?;
    // ... set_certificate, set_private_key ...
    Ok(context.build())
}

#[cfg(feature = "openssl")]
fn legacy_client_context() -> Result<SslContext, ErrorStack> {
    let mut context = legacy_context(SslMethod::tls_client())?;
    // Without these two, the server's certificate is not checked at all.
    context.set_verify(SslVerifyMode::PEER);
    context.set_default_verify_paths()?;
    // Per connection: `ssl.set_hostname(name)` (SNI) and `ssl.param_mut().set_host(name)` (the name to check).
    Ok(context.build())
}
```

Which algorithms exist depends on how OpenSSL was built:

- `openssl` uses the system OpenSSL, with whatever the distribution compiled in; it may lack SEED, Camellia, IDEA, 3DES, or weak ciphers. It reads the distribution's `openssl.cnf` (and crypto policies) when a context is made, and the values the application then sets win. RHEL's OpenSSL also blocks SHA-1 signatures in the library itself; old peers there may need the LEGACY crypto policy as well as security level 0.
- `openssl-vendored` builds OpenSSL from source with SEED, Camellia, IDEA, weak ciphers, SSLv3, and the legacy provider built in. Building them in does not enable them: the context still decides. It does not read the distribution's `openssl.cnf` (it looks in `/usr/local/ssl`), but it does read the file named by `OPENSSL_CONF`.

SEED, IDEA, and RC4 live in OpenSSL's legacy provider. Load it with `openssl::provider::Provider::try_load(None, "legacy", true)` before `SslContext::builder` creates the context (the context looks up its ciphers in the providers loaded at that moment), and keep the returned value alive.

## Build and test

```sh
cargo build --workspace
cargo test --workspace
cargo test -p corgio
cargo test -p corgio --features loop-profile
cargo test -p corgio --features aws-lc-rs,logging
cargo test -p corgio --features ring
cargo test -p corgio --features aws-lc-rs,openssl-vendored
cargo test -p corgio --test runtime -- --ignored stress
cargo test --release -p corgio --test bench -- --ignored --nocapture
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
```

Building with `--workspace` also enables on `corgio` the features the examples enable (`aws-lc-rs`, `logging`). To check each feature combination, pick features with `-p corgio`. The combinations CI runs are in `.github/workflows/ci.yml`.

The tests the two `--ignored` commands run are skipped by default. `stress` is a 12-second load test. `bench` (Unix only) prints measurements to stderr; `CORGIO_BENCH_BUFFER` sets the buffer size in bytes (the runtime's default if unset) and `CORGIO_BENCH_HEAVY` the number of heavy connections in `bench_mixed` (32 if unset). Its `bench_rearm` measures, for 1000 idle connections on one thread, taking a one-shot receive back (`disarm_recv`, or `cancel_recv` and its `Done`) and moving the socket (`detach`, `attach_nonblocking`). `bench_wake` (Unix only, run the same way with `--test bench_wake --test-threads 1`) measures handing messages and connections to another thread in bursts of `CORGIO_BENCH_BURST` (64 if unset).

The crypto backends of the TLS features and OpenSSL are written in C, so a C compiler is required (`openssl-vendored` also needs perl and make). If you use `corgio` as a dependency without enabling these features, it is not needed. However, `corgio`'s tests need a C compiler even without features, because of the dev-dependencies that generate certificates (rcgen, aws-lc-rs). On Windows, building aws-lc-rs without the `aws-lc-rs` feature (no features, or `ring`) also needs NASM (an assembler); with the feature on, rustls makes aws-lc-rs use prebuilt NASM objects. To avoid installing NASM, set `AWS_LC_SYS_PREBUILT_NASM=1` as CI does.

## Running the examples

```sh
cargo run --release -p corgio-examples --example redis_relay -- \
    -pair 0.0.0.0:6380=127.0.0.1:6379 -threads 4 -connect-timeout-ms 5000 -idle-timeout-s 60 -stats
```

- `-pair LISTEN=TARGET`: Listen address and target, which may be given more than once.
- `-threads N`: The thread count. Required.
- `-connect-timeout-ms MS`: Target connect timeout. Default 5000.
- `-idle-timeout-s S`: Time before closing a connection with no bytes flowing in either direction. Default 0 (never close). A deadline beyond the clock's range never expires.
- `-stats`: Prints to stderr every second the thread count, the connection count per thread, forwards per second, handler time per `-pair` (`handler_ms`: milliseconds summed across all threads, `handler_pct`: its ratio), and the receive buffers summed across all threads (`buffers`: held/limit/deferred/waiting). Handler time is measured by the example itself; the runtime does not measure it.
- `-tls-cert FILE -tls-key FILE`: Accepts TLS from clients (certificate chain and private key PEM, both together). Plaintext if omitted.
- `-backend-tls -backend-ca FILE [-backend-name NAME]`: Connects to the target over TLS. `-backend-ca` (PEM of trusted CAs) is required, and `-backend-name` is the name to verify in the certificate (default: the host of `TARGET`).
- `-cpus LIST` / `-auto fill|interleave`: Pins thread i to the ith CPU of `LIST`, or to CPUs chosen from the machine's NUMA layout (`Placement::Auto`).
- `-balance fewest`: Hands connections to the thread with the fewest sockets (both client side and target side). The default is round-robin.
- `-buffer-size BYTES` / `-buffer-memory BYTES`: `Builder::buffer_size` and `Builder::buffer_memory` (bytes of one buffer, and bytes of buffer memory per thread). Without them the runtime's defaults apply.

With TLS enabled, `-connect-timeout-ms` covers not only the TCP connection to the target but also until the TLS handshakes on both sides complete. Connections not fully established within it are closed.

```sh
cargo run --release -p corgio-examples --example redis_relay -- \
    -pair 0.0.0.0:6380=redis.internal:6379 -threads 4 \
    -tls-cert server.crt -tls-key server.key -backend-tls -backend-ca ca.crt
```
