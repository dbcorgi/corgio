# dbcorgi-pool

코어마다 스레드를 하나씩 두고, 스레드마다 이벤트 루프 하나를 도는 런타임 라이브러리다. dbcorgi Worker(DB 프록시)의 실행 구조로 쓰려고 만든다.

- **입출력**: [mio](https://github.com/tokio-rs/mio) 위에 이벤트 루프를 직접 만든다. 리눅스는 epoll, 맥은 kqueue를 쓴다. 윈도우와 io_uring은 지원하지 않는다.
- **지원 대상**: 유닉스이면서 포인터가 64비트인 대상만 지원한다. 그 밖의 대상에서는 컴파일되지 않는다.
- **mio와의 관계**: mio의 타입(`mio::event::Source`, `mio::Interest`, `mio::net::TcpStream`)이 공개 API에 들어 있고, 크레이트가 `dbcorgi_pool::mio`로 다시 내보낸다. 그래서 mio의 주 버전이 바뀌면 이 크레이트에도 호환이 깨지는 변경이다.
- **TLS**: 따로 둔 크레이트 `dbcorgi-pool-tls`가 [rustls](https://github.com/rustls/rustls) 위에서 맡는다. 런타임 크레이트 `dbcorgi-pool`이 기대는 것은 여전히 mio 하나다. 아래 "TLS"에 적었다.
- **상태**: 뼈대 단계(0.1.0, 아직 공개 전)다. 아래 "있는 것"만 있고, 스레드 안의 몫 나누기는 아직 없다. 공개 API는 바뀔 수 있다.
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
| `src/timers.rs` | 스레드 하나의 타이머. 한 번 울리는 타이머를 기한 순으로 들고 있고, 번호(`TimerId`)는 울리거나 취소되면 다시 맞지 않는다. |
| `src/handle.rs` | 스레드 밖에서 안으로 들어가는 길. 스레드마다 우편함과 깨우개가 있고, `Handle`로 메시지를 보내거나 런타임을 멈춘다. |
| `src/handler.rs` | 쓰는 쪽이 구현하는 `Handler`와, 호출마다 빌려주는 `Context`. |
| `src/net.rs` | 듣기 소켓. 받은 연결을 `n % 스레드 수` 규칙으로 스레드에 나눠 준다. 파일 디스크립터 부족 같은 오류로 받지 못하면 0.5초 쉬었다가 다시 받는다. |
| `src/driver.rs` | 스레드 하나의 이벤트 루프. 기한이 된 타이머, Poll에서 받은 소식, 우편함, 청해진 차례를 한 바퀴에 한 번씩 돌리고, 일이 없으면 가장 가까운 타이머 기한까지 잔다. |
| `src/runtime.rs` | 스레드를 띄우고, 멈추고, 끝나기를 기다린다. |
| `src/builder.rs` | 설정(스레드 수, 이벤트 버퍼, 차례 예산, 듣는 주소). |

TLS 크레이트는 `dbcorgi-pool-tls/`에 있다. `src/stream.rs`의 `TlsStream`과, 그것을 만들지 못했을 때의 오류인 `src/error.rs`의 `StartError`가 전부이고, 런타임 크레이트의 공개 API와 rustls만 쓴다.

`examples/`는 두 크레이트의 공개 API만으로 만든 예제 크레이트다. `redis_relay.rs`는 Redis 바이트 전달 프록시이고, 클라이언트의 TLS를 받는 것과 대상에 TLS로 붙는 것을 따로 켤 수 있다.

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

## 타이머

타이머는 스레드마다 따로 있고, 건 스레드에서만 울린다. 한 번 울리면 끝난다.

- `cx.set_timer(기한, 값)` / `cx.set_timer_after(시간, 값)`: 타이머를 걸고 번호(`TimerId`)를 받는다. 울리면 `Handler::timer`가 그 번호와 값으로 불린다. 값(`usize`)은 런타임이 뜻을 모르고 그대로 돌려주는 것으로, mio의 `Token`과 같은 구실이다. 타이머가 무엇의 것인지(연결 표의 자리 번호 등)를 실어 두면 번호에서 상태를 찾는 표를 따로 둘 필요가 없다.
- `cx.cancel_timer(번호)`: 취소한다. 아직 울리지 않았으면 `true`이고, 그 타이머는 울리지 않는다.
- `cx.reset_timer(번호, 새 기한)`: 아직 울리지 않은 타이머의 기한을 옮긴다. 번호와 값은 그대로다.

타이머는 기한 전에는 울리지 않고, 많아야 한 번 울린다. 울리거나 취소된 타이머의 번호는 죽어서, 그 번호로 하는 취소와 옮기기는 `false`를 돌려주고 아무 일도 하지 않는다. 스레드는 이벤트 루프를 한 바퀴 돌 때마다 기한이 된 타이머를 살피므로 바쁜 스레드에서도 타이머가 굶지 않는다. 일이 없는 스레드는 가장 가까운 기한까지만 자고, 타이머가 없으면 기한 없이 잔다. 다만 한 번에 100만 초(약 11.6일)보다 오래 자지는 않아서, 그보다 먼 기한의 타이머만 걸린 스레드는 그 간격마다 한 번 깨었다가 다시 잔다.

`set_timer_after`에 준 시간이 너무 커서 지금 시각에 더할 수 없으면(`Duration::MAX` 등) 패닉하지 않고 울리지 않는 타이머가 걸린다. 그 번호는 살아 있어서 취소하거나 `reset_timer`로 기한을 줄 수 있다.

```rust
use dbcorgi_pool::{Builder, Context, Handler, Id, Ready, TimerId};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// 메시지를 받으면 20밀리초 뒤에 울릴 타이머를 걸고, 울리면 그동안 흐른 시간을 알리는 핸들러.
struct Alarm {
    pending: Option<(TimerId, Instant)>,
    rang: mpsc::Sender<Duration>,
}

impl Handler for Alarm {
    type Message = ();

    fn ready(&mut self, _cx: &mut Context<'_, ()>, _id: Id, _ready: Ready) {}

    fn message(&mut self, cx: &mut Context<'_, ()>, _message: ()) {
        // 시각은 타이머를 걸기 전에 잰다. 타이머는 이 시각에서 20밀리초가 지나기 전에는 울리지 않는다.
        let set_at = Instant::now();
        // 7은 타이머에 실어 두는 값이다. 울릴 때 그대로 돌아온다.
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

연결 제한 시간과 유휴 제한 시간을 연결마다 타이머 하나로 만드는 예는 `examples/redis_relay.rs`에 있다. 유휴 제한 시간은 바이트가 오갈 때마다 타이머를 옮기지 않고 마지막 활동 시각만 적어 두었다가, 타이머가 울릴 때 남은 시간만큼 다시 건다.

## TLS

`dbcorgi-pool-tls`의 `TlsStream`은 핸들러가 가진 논블로킹 소켓 하나와 rustls 세션 하나를 묶는다. 클라이언트의 TLS를 받는 쪽(`TlsStream::server`)과 뒤쪽 서버에 TLS로 붙는 쪽(`TlsStream::client`)이 같은 타입이다. 런타임에 등록하는 것은 여전히 소켓이고(`socket_mut`), 스트림은 런타임을 모른다. 핸들러가 소식을 받고 스트림의 메서드를 부를 때만 소켓을 읽고 쓰며, 어느 호출도 막히지 않는다.

| 메서드 | 하는 일 |
|---|---|
| `server(socket, config, prefix)` / `client(socket, config, name, prefix)` | 소켓 위에서 TLS를 시작한다. 소켓을 읽거나 쓰지 않는다. `prefix`는 TLS를 시작하기 전에 핸들러가 소켓에서 이미 읽어 버린 TLS 바이트다(없으면 `&[]`). 만들지 못하면 `StartError`를 돌려주고, 그 안에 까닭(`error()`)과 넘겨받은 소켓(`into_socket()`, `into_parts()`)이 들어 있다. 등록된 소켓이면 꺼내어 등록을 풀고, 아니면 `?`로 `io::Error`로 바꿔 올려도 된다. |
| `handshake()` | 핸드셰이크를 막히지 않는 데까지 진행한다. 끝났으면 `true`다. |
| `read(buf)` / `write(buf)` / `flush()` | `std::io::Read`와 `Write`다. 평문을 읽고, 평문을 쓰고, 세션에 남은 암호문을 소켓으로 내보낸다. |
| `close_write()` | 보내기를 끝낸다. `close_notify`와 그 앞의 암호문이 다 나간 뒤에 TCP FIN이 나간다. |
| `interest()` | 이 소켓이 지금 받아야 할 소식. 언제나 읽기가 들어 있고, 세션에 못 나간 암호문이 있으면 쓰기가 더해진다. |
| `buffered_plaintext()` | 세션이 복호화해 들고 있고 아직 `read`로 내주지 않은 평문의 바이트 수. |
| `set_buffer_limit(bytes)` | 소켓이 받지 않을 때 세션이 쌓아 둘 암호문의 한도. 기본 64 KiB다. |
| `connection()` | rustls 세션. 프로토콜 버전, ALPN, 상대 인증서, SNI 같은 핸드셰이크의 결과를 여기서 읽는다. |
| `socket()` / `socket_mut()` / `into_parts()` | 소켓을 빌리거나, 스트림을 소켓과 세션으로 나눈다. 나눌 때 읽지 않은 평문과 못 보낸 암호문은 세션에 그대로 남는다. 사라지는 것은 `close_write`를 어디까지 했는지뿐이다. `close_write`가 `WouldBlock`을 돌려준 채로 나누면 FIN은 호출자가 암호문을 다 내보낸 뒤 직접 보내야 한다. |

핸들러가 지킬 것은 다섯 가지다.

1. 스트림을 만든 뒤 소식을 기다리지 말고 `handshake()`를 한 번 부른다. `false`면 그 소켓의 소식(읽기든 쓰기든)이 올 때마다 다시 부른다. `true`가 되기 전의 `read`, `write`, `close_write`는 `NotConnected` 오류다. 제한 시간은 스트림에 없으니 핸들러가 타이머로 건다.
2. `handshake()`가 처음 `true`를 돌려주면 그 자리에서 읽기와 쓰기를 한 번씩 해 본다. 핸드셰이크의 마지막 바이트와 함께 온 평문이 이미 세션에 들어 있을 수 있고, 그 소식은 다시 오지 않는다.
3. 읽기는 소켓과 같은 규칙이다. `read`가 `WouldBlock`을 돌려줄 때까지 읽거나, 차례 예산을 다 써서 그 전에 멈추면 `request_turn`으로 차례를 청한다. 세션에 평문이 남아 있는데 `read`가 `WouldBlock`을 돌려주는 일은 없으므로, 소켓에서 더 오는 것이 없어도 청한 차례에서 남은 평문을 마저 읽는다.
4. 쓰기 소식이 오면 `flush()`를 부른다. 세션이 만든 암호문(`write`가 받은 평문, 핸드셰이크 메시지, 읽은 것에 답하는 경보)은 그것을 만든 호출이 바로 소켓에 써 본다. 소켓이 받지 않을 때만 세션에 남고, 그래서 남았다면 쓰기 소식이 온다. 남은 암호문은 스트림의 메서드가 불릴 때만 나가므로 쓸 평문이 없어도 불러야 한다.
5. 받을 소식은 읽기와 쓰기를 처음부터 함께 등록해 두거나, 스트림을 부른 뒤마다 `interest()`를 보고 등록해 둔 것과 다르면 `reregister`로 바꾼다.

닫을 때는 이렇다. 상대가 `close_notify`를 보냈으면 `read`가 `Ok(0)`을 돌려주고, 이쪽의 쓰기는 계속할 수 있다. 상대가 `close_notify` 없이 TCP를 닫았으면 `read`가 `UnexpectedEof` 오류를 돌려준다. 이쪽은 `close_write()`로 보내기를 끝낸다. 스트림을 그냥 버리면 `close_notify`도, 아직 소켓에 쓰지 못한 암호문도 나가지 않는다.

TLS 오류(`rustls::Error`)는 `InvalidData` 종류의 `io::Error`에 싸여 나오고 `downcast_ref::<rustls::Error>()`로 꺼낸다. 다만 `InvalidData`가 모두 `rustls::Error`인 것은 아니다. 상대의 메시지가 rustls가 읽어 둘 수 있는 크기(핸드셰이크 중 64 KiB)를 넘었을 때와 세션이 `prefix`를 끝까지 받지 않았을 때는 까닭을 적은 글만 들어 있다. `read`는 소켓의 쓰기 쪽 오류를 알리지 않는다. 읽은 평문과 상대의 `close_notify`를 먼저 내주고, 쓰기 쪽 오류는 다음 `write`나 `flush`가 알린다.

TLS 1.3의 0-RTT 데이터는 받지 않는다. 0-RTT 데이터를 받게 한 설정(`ServerConfig::max_early_data_size`가 0이 아니다)으로는 `TlsStream::server`가 스트림을 만들지 않고 `InvalidInput` 오류를 돌려준다.

컴파일되는 전체 예는 `dbcorgi-pool-tls` 크레이트 문서의 첫머리에 있고(`cargo doc -p dbcorgi-pool-tls --open`), 양쪽 TLS를 다 쓰는 프록시는 `examples/redis_relay.rs`에 있다.

### rustls와 암호 공급자

크레이트는 자기가 쓰는 rustls를 `dbcorgi_pool_tls::rustls`로 다시 내보낸다. 설정(`ServerConfig`, `ClientConfig`)과 이름(`pki_types::ServerName`)은 이 버전의 것을 써야 한다. 인증서와 키를 읽어 설정을 만드는 일은 쓰는 쪽의 몫이다.

기능은 rustls의 것을 그대로 잇는다.

| 기능 | 기본 | 뜻 |
|---|---|---|
| `aws-lc-rs` | 켬 | 암호 공급자로 aws-lc-rs를 쓴다. |
| `ring` | 끔 | 암호 공급자로 ring을 쓴다. |
| `tls12` | 켬 | TLS 1.2를 쓸 수 있게 한다. 끄면 TLS 1.3만 남는다. |
| `logging` | 켬 | rustls가 `log` 크레이트로 기록을 남긴다. |

두 공급자 모두 빌드에 C 컴파일러가 필요하다. 공급자 기능이 하나만 켜져 있으면 `ServerConfig::builder()`와 `ClientConfig::builder()`가 그것을 쓴다. 둘 다 켜져 있거나 둘 다 꺼져 있으면 프로그램이 `rustls::crypto::CryptoProvider::install_default`로 정해 두어야 한다.

## 빌드와 시험

```sh
cargo build --workspace
cargo test --workspace
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
```

`dbcorgi-pool-tls`의 암호 공급자가 C로 돼 있어서 C 컴파일러가 있어야 한다. `dbcorgi-pool`만 쓴다면 필요 없다.

## 예제 실행

```sh
cargo run --release -p dbcorgi-pool-examples --example redis_relay -- \
    -pair 0.0.0.0:6380=127.0.0.1:6379 -threads 4 -connect-timeout-ms 5000 -idle-timeout-s 60 -stats
```

- `-pair LISTEN=TARGET`: 여러 번 줄 수 있다.
- `-connect-timeout-ms MS`: 대상과 맺어지기를 기다리는 시간의 상한. 기본 5000이다.
- `-idle-timeout-s S`: 어느 방향으로도 바이트가 오가지 않는 연결을 닫기까지의 시간. 기본 0이고, 0이면 닫지 않는다.
- `-stats`: 1초마다 스레드 수, 스레드별 연결 수, 초당 전달 횟수를 표준 오류에 찍는다.
- `-tls-cert FILE -tls-key FILE`: 클라이언트의 TLS를 여기서 받는다. 인증서 사슬과 개인 키의 PEM 파일이고, 둘을 함께 준다. 주지 않으면 클라이언트 쪽은 평문이다.
- `-backend-tls -backend-ca FILE [-backend-name NAME]`: 대상에 TLS로 붙는다. `-backend-ca`는 믿을 인증 기관의 PEM 파일이고 꼭 주어야 한다. `-backend-name`은 대상의 인증서에서 확인할 이름이고, 주지 않으면 `TARGET`의 호스트 부분을 쓴다.

TLS를 켜면 `-connect-timeout-ms`는 대상과의 TCP 연결에 더해 양쪽의 TLS 핸드셰이크가 끝날 때까지를 잰다. 그 안에 다 맺어지지 않은 연결은 닫힌다.

```sh
cargo run --release -p dbcorgi-pool-examples --example redis_relay -- \
    -pair 0.0.0.0:6380=redis.internal:6379 -threads 4 \
    -tls-cert server.crt -tls-key server.key -backend-tls -backend-ca ca.crt
```
