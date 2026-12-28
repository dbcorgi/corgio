# corgio-http

Experimental HTTP/1.1 support in the Corgio workspace. This milestone implements a streaming proxy with one fixed plaintext origin and optional TLS on both listener types. Use only with controlled peers.

## Run on loopback

From the workspace root, run the server and proxy in separate terminals.

```sh
cargo run -p corgio-http --example http_server -- 127.0.0.1:9000
cargo run -p corgio-http --example reverse_proxy -- 127.0.0.1:8080 127.0.0.1:9000 2 32
```

In another terminal, run the standalone client or the integration tests.

```sh
cargo run -p corgio-http --example http_client -- 127.0.0.1:8080
cargo test -p corgio-http --locked
```

The client should print a 200 response and the text `web`. The last two proxy arguments select the worker count and maximum idle origin connections per worker. Set the idle limit to zero to disable reuse.

## API and ownership

- `serve` accepts a Corgio builder, per-worker limits, an optional fixed origin, and a service factory. Each worker creates its own synchronous callback. Return `Action::Respond` or `Action::Forward`. Do not block the worker.
- `get` starts a single worker without listeners, returns one response or error and joins that worker. It is a blocking convenience function for the caller. Forwarding uses the existing worker and its own pool.
- `Client::new` keeps one worker for serial GETs on a single plaintext origin. Call `Client::get` from a blocking thread. With a nonzero idle limit the worker can reuse one connection after a complete, self-delimited response. A close indication, timeout, malformed response or unexpected EOF retires it. A peer may close an idle socket at any time. Failed requests are never automatically retried.
- `h1` exposes the codec for incremental input and comparison against other transports. Discard a decoder and its connection after an error. EOF before a full message is a failure.
- Every worker has a single immutable upstream destination. Use separate runtimes for different origins or trust boundaries. No DNS resolution or automatic replay occurs.
- Each worker uses nonrepeating socket IDs with separate operation tags. Closing retains the wire and submitted buffers through the last completion. A complete, untransformed piece of a fixed-length body may move directly from a one-shot receive into an idle send queue. Fragmented metadata and mixed input are copied and the receive buffer is returned before waiting for more input. The driver uses SendQueue for ordered partial writes.
- A downstream exchange leases an origin exclusively. Clean responses may release their origin independently of downstream persistence. Observe idle connections using one-shot reads and disarm before leasing. Close on ambiguous completion, extra bytes, EOF or timeout. A peer can still close after checkout. Failed writes are never retried.
- Scratch storage defaults to 32 MiB per worker. It covers retained decoder bytes, queued requests and deferred writes. It excludes header objects, temporary encoding, application data, Corgio buffers and kernel memory. A failed scratch reservation can close the connection.

## Repeated GET requests

```rust,no_run
use corgio_http::{Client, Limits, Origin};
let origin = Origin::new("127.0.0.1:9000".parse().unwrap(), "origin.test").unwrap();
let mut client = Client::new(origin, Limits::default())?;
for path in ["/first", "/second"] {
    let response = client.get(path)?;
    println!("{}", response.status);
}
# Ok::<(), std::io::Error>(())
```

Set `Limits { idle: 0, ..Limits::default() }` to reuse only the runtime. The response body limit is 32 KiB. Dropping the client joins its worker. If the outer wait for the worker itself times out, construct a new client.

## Worker placement

Listeners inherit the supplied Corgio builder. With a dedicated CPU set, compare `Builder::placement(corgio::Placement::Cpus(ids))` with unpinned workers. The number of IDs must match the worker count. For connections with uneven lifetimes, `Builder::balance(corgio::Balance::FewestSources)` counts registered sockets, including origin sockets. It adds accounting work and does not migrate existing connections. The default remains round robin.

## Bounded inspection

Use `serve_inspected` when a decision must precede any contact with the origin. Each worker admits up to 256 inspections by default. Admission reserves head and body space from the scratch budget. The default two-second deadline includes uploads, service callbacks and waiting for results. Set the deadline for the workload. A full queue returns 503. Incomplete uploads time out with 408 and pending decisions with 504.

The service sees a borrowed head and the entire decoded payload, limited to 64 KiB by default and at most 64 KiB. Larger bodies receive 413. The inspected path rejects nonempty trailers and forwards approved payloads exactly once with a new Content-Length. Use the streaming API for larger uploads. A local response never sends the inspected payload upstream.

Return `Inspection::Ready(action)` for local decisions or `Inspection::Park(Box::new(move |ticket| ...))` for external work. Submit to a bounded executor without waiting on the worker. Limit any copies and outstanding jobs in that executor. Each ticket exposes its deadline and cancellation state. Dropping an unused ticket requests a 503. Completing it consumes the ticket and queues a fixed-size verdict for the owning worker. A successful enqueue can still lose to a timeout or disconnect. Results for expired exchanges are discarded. The worker dispatches up to 64 queued decisions per turn by default. Application work already running must cooperate with cancellation.

For example, a factory can share a bounded `SyncSender<Deferred>` with the application. A failed submission drops the unsent ticket and releases the wait through a local 503.

```rust
use corgio_http::{Deferred, Inspection};
fn submit(queue: std::sync::mpsc::SyncSender<Deferred>) -> Inspection {
    Inspection::Park(Box::new(move |ticket| {
        let _ = queue.try_send(ticket);
    }))
}
```

### Completion delivery

`Deferred::complete_timed` takes a verdict and a function pointer. The worker calls it with the elapsed time from the start of submission to dispatch. That interval includes waiting for the queue and prior results in the same batch. It excludes external service time. Keep the observer nonblocking. The regular `complete` method does not capture a submission timestamp.

Only the first result in an empty queue requests a remote turn. The worker moves a bounded batch into local storage before dispatch. A callback can submit more work without holding the queue lock. Include external executors when sizing worker counts. For example, on two dedicated CPUs measure one HTTP worker and one external worker alongside two HTTP workers sharing those CPUs with the executor. Use `Builder::placement` to set explicit CPU IDs on supported systems.

## TLS listeners

Enable the `rustls` feature and configure a crypto provider through the runtime. Pass a shared `Arc<rustls::ServerConfig>` to `serve_tls` for streaming or `serve_inspected_tls` for bounded inspection, before the factory argument. Both use the same service factories as their plaintext equivalents. Configure the certificate for the listener. ALPN can be empty or HTTP/1.1 only. Early data is rejected at startup. The listener decrypts on the worker owning the socket, keeps one HTTP output frame until its encrypted output flushes, and sends close_notify on successful HTTP close. Timeouts and errors can abort the connection.

TLS session memory is separate from the scratch limit. Configure the connection count and handshake deadline (the header timeout includes the handshake) accordingly. The upstream leg is plaintext. This feature does not add TLS to `get` or `Client`.

```sh
cargo test -p corgio-http --locked --features rustls
```

## Streaming and backpressure

`Action::Forward` streams uploads and responses independently. The proxy can send an already buffered fixed-length prefix with its head without waiting for more data. On a plaintext leg, the proxy can read multiple buffers in one call and submit them together when the entire read belongs to a fixed-length body. It caps the read at the remaining length, 64 KiB, the runtime read size and the available pool capacity. A chunked stream still goes through the parser and takes up to 32 KiB per batch. Short reads progress immediately. The default runtime buffer stays at 16 KiB. Use `Builder::read_size(16384)` with that buffer size to restrict each read to one buffer. An outstanding write pauses the one-shot read on its source. The last matching send completion makes that direction writable again. When buffers are scarce, the driver defers one frame per destination, charges it to the worker budget and retries in FIFO order after completions. A stalled upload still permits reading an early response. The upstream socket is retired on early final responses, incomplete messages, unread extra bytes and EOF.

The service callback receives the request head. A local response to a request with an unread body closes the connection. Both the local `Response` encoder and standalone `get` collector use a 32 KiB body limit. For a different transport, feed the public codec up to 16 KiB per read and drive it as follows.

1. Use `Requests::push` and `take_head`. The legacy `take` method accepts only bodyless GET. Use `Request::forward` to generate a fresh upstream head.
2. Pull one `body_frame` at a time. Retain each returned frame through short writes and resume on writability. If it returns None and `body_done` is false, read more input. Retain any subsequent request for the next exchange.
3. Feed `ReplyStream::push` and poll `next_frame` until it needs input. Signal EOF explicitly. Send each returned frame in full before requesting another. Only a complete, reusable response on a fully written exchange can return to the pool.
4. After forwarding the final head, terminate an incomplete exchange by closing the connection. Never append an error response to a partially forwarded one.

## Supported subset

- HTTP/1.1 origin-form GET and HEAD without bodies, POST, PUT and PATCH. Single valid Host, no ambiguous length, no upgrades. Preserve duplicate end-to-end fields and rebuild Host and message framing. The proxy does not establish trust in forwarded metadata.
- Content-Length or a single chunked coding. Chunk extensions are bounded and dropped on re-encoding. Trailer names are restricted to Digest, Content-Digest, Repr-Digest, Server-Timing, X-Checksum and X-Trace. Other trailer names are rejected. Trailers remain separate from initial fields.
- The proxy handles 100 Continue locally after admission. It relays other supported informational heads, limits interim responses to eight, and handles HEAD, 204, 304 and close-delimited responses. Reject 101. Support 205 only with explicit zero length.
- The head limit is 32 KiB, the target limit 8 KiB and the field count limit 100. Bound chunk lines to 1 KiB and trailers to 8 KiB and 32 fields. The proxy limits request payloads to 8 MiB and responses to 64 MiB. Set exchange timeouts to fit the expected transfer time.
- Process pipelined requests sequentially. Keep the client write half open. Once pipelined data is buffered, a later disconnect may be detected by a deadline. Runtime stop remains immediate. Graceful drain, upstream TLS and HTTP/2 are outside this milestone.
