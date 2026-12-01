# dbcorgi-pool

코어마다 스레드를 하나씩 두고, 스레드마다 이벤트 루프 하나를 도는 런타임 라이브러리다. dbcorgi Worker(DB 프록시)의 실행 구조로 쓰려고 만든다.

- **입출력**: [mio](https://github.com/tokio-rs/mio) 위에 이벤트 루프를 직접 만든다. 리눅스는 epoll, 맥은 kqueue를 쓴다. 윈도우와 io_uring은 지원하지 않는다.
- **지원 대상**: 유닉스이면서 포인터가 64비트인 대상만 지원한다. 그 밖의 대상에서는 컴파일되지 않는다.
- **mio와의 관계**: mio의 타입(`mio::event::Source`, `mio::Interest`, `mio::net::TcpStream`)이 공개 API에 들어 있고, 크레이트가 `dbcorgi_pool::mio`로 다시 내보낸다. 그래서 mio의 주 버전이 바뀌면 이 크레이트에도 호환이 깨지는 변경이다.
- **상태**: 뼈대 단계(0.1.0, 아직 공개 전)다. 아래 "있는 것"만 있고, 타이머·TLS·스레드 안의 몫 나누기는 아직 없다. 공개 API는 바뀔 수 있다.
- **설계 문서**: 이 저장소에는 없다. dbcorgi 저장소(비공개)의 `design/docs/engine-threading.md`에 있다.

## 모델

- 스레드 N개를 시작할 때 모두 만들고, 도는 동안 늘리거나 줄이지 않는다.
- 스레드는 자기 `mio::Poll` 하나를 혼자 쓴다. 스레드끼리 Poll을 함께 쓰지 않는다.
- 연결은 처음 맡은 스레드에서 끝까지 처리된다. 일 훔치기는 없다. 다른 스레드로 넘기려면 쓰는 쪽이 메시지에 실어 직접 넘긴다.
- 한 차례의 일에는 상한이 있다. 연결 하나는 한 번에 차례 예산(기본 64 KiB)까지만 처리하고 같은 스레드의 다른 연결에 차례를 넘긴다.
- 일이 없는 스레드는 Poll에서 잔다.

## 있는 것

라이브러리 크레이트는 `dbcorgi-pool/`에 있다. 표는 아래 층부터 적었고, 각 층은 자기보다 위에 적힌 층만 쓴다.

| 파일 | 맡은 일 |
|---|---|
| `src/sources.rs` | 등록 표. 번호(`Id`)에 자리 번호와 세대를 실어, 닫힌 등록의 번호가 다시 쓰이지 않게 한다. 차례 큐도 여기 있다. |
| `src/handle.rs` | 스레드 밖에서 안으로 들어가는 길. 스레드마다 우편함과 깨우개가 있고, `Handle`로 메시지를 보내거나 런타임을 멈춘다. |
| `src/handler.rs` | 쓰는 쪽이 구현하는 `Handler`와, 호출마다 빌려주는 `Context`. |
| `src/net.rs` | 듣기 소켓. 받은 연결을 `n % 스레드 수` 규칙으로 스레드에 나눠 준다. |
| `src/driver.rs` | 스레드 하나의 이벤트 루프. Poll에서 받은 소식, 우편함, 청해진 차례를 한 바퀴에 한 번씩 돌린다. |
| `src/runtime.rs` | 스레드를 띄우고, 멈추고, 끝나기를 기다린다. |
| `src/builder.rs` | 설정(스레드 수, 이벤트 버퍼, 차례 예산, 듣는 주소). |

`examples/`는 공개 API만으로 만든 예제 크레이트다. `redis_relay.rs`는 Redis 바이트 전달 프록시다.

## 쓰는 법

`Handler`를 구현하고 `Builder`로 띄운다. 핸들러는 스레드마다 하나씩 그 스레드에서 만들어지고 그 스레드에서만 불리므로, 상태를 잠그거나 `Send`로 만들 필요가 없다. 소켓은 핸들러가 갖고, 런타임은 번호(`Id`)와 소식만 전한다.

아래는 받은 바이트를 세고 버리는 서버다. 이 코드는 `cargo test`가 문서 시험으로 컴파일하고 실행한다.

```rust
use dbcorgi_pool::mio::net::TcpStream;
use dbcorgi_pool::mio::Interest;
use dbcorgi_pool::{Builder, Context, Handler, Id, Ready};
use std::collections::HashMap;
use std::io::{ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// 받은 바이트를 세고 버리는 핸들러. 스레드마다 하나씩 만들어진다.
struct Discard {
    conns: HashMap<Id, TcpStream>,
    received: Arc<AtomicUsize>,
}

impl Discard {
    /// 한 차례. 소식은 상태가 바뀔 때 한 번만 오므로 WouldBlock이 날 때까지 읽는다.
    /// 그 전에 차례 예산을 다 쓰면 다음 차례를 청하고 다른 연결에 스레드를 넘긴다.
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
        // 상대가 닫았거나 오류가 났다. 등록을 풀고 나서 소켓을 버린다.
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

    // 런타임 밖의 평범한 클라이언트.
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

쓰기(못 쓴 바이트 보관, 쓰기 소식 기다리기), 논블로킹 연결 맺기, 한쪽만 닫기(half-close)는 `examples/redis_relay.rs`에 있다.

## 빌드와 시험

```sh
cargo build --workspace
cargo test --workspace
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
```

## 예제 실행

```sh
cargo run --release -p dbcorgi-pool-examples --example redis_relay -- \
    -pair 0.0.0.0:6380=127.0.0.1:6379 -threads 4 -stats
```

`-pair LISTEN=TARGET`은 여러 번 줄 수 있다. `-stats`를 주면 1초마다 스레드 수, 스레드별 연결 수, 초당 전달 횟수를 표준 오류에 찍는다.
