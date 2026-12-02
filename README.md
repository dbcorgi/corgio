# corgio

코어마다 스레드를 하나씩 두고, 스레드마다 이벤트 루프 하나를 도는 런타임 라이브러리다. dbcorgi Worker(DB 프록시)의 실행 구조로 쓰려고 만든다.

- **입출력**: [mio](https://github.com/tokio-rs/mio) 위에 이벤트 루프를 직접 만든다. 리눅스는 epoll, 맥은 kqueue, 윈도우는 IOCP를 쓴다(윈도우에서는 mio가 IOCP 위에서 소켓의 준비 소식을 흉내 낸다). io_uring은 지원하지 않는다.
- **지원 대상**: 포인터가 64비트인 리눅스, 맥, 윈도우를 지원한다. 32비트 대상과, 유닉스도 윈도우도 아닌 대상에서는 컴파일되지 않는다. OS마다 다른 점은 아래와 같고, 전체 목록은 크레이트 문서의 "플랫폼"에 있다.
  - **준비 소식**: 리눅스와 맥에서는 상태가 바뀔 때만 온다. 윈도우에서는 소켓의 읽기나 쓰기가 `WouldBlock`을 돌려줄 때마다 mio가 그 소켓에 등록된 방향을 모두 다시 켠다(mio 1.2.5 `src/sys/windows/mod.rs`의 `IoSourceState::do_io`, `src/sys/windows/selector.rs`의 `SockState::feed_event`). 그래서 읽기와 쓰기를 함께 등록한 소켓에서는 읽기가 `WouldBlock`으로 끝날 때마다, 소켓에 쓸 자리가 있는 한 쓰기 소식이 다시 온다. 핸들러는 `WouldBlock`을 받은 방향을 그 방향의 소식이 올 때까지 다시 해 보지 않아야 한다(`Handler::ready`의 문서). 어기면 리눅스와 맥에서는 헛된 시스템 콜 하나로 끝나지만 윈도우에서는 스레드가 헛돈다. 읽기만 등록한 소켓에는 해당하지 않는다.
  - **등록할 수 있는 소스**: 리눅스와 맥에서는 파일 디스크립터가 있는 소스(`AsRawFd`), 윈도우에서는 소켓(`AsRawSocket`)뿐이다.
  - **타이머**: 어느 OS에서든 기한 전에는 울리지 않는다. 일이 없는 스레드가 기한에 깨는 것이 리눅스에서는 1밀리초 미만, 윈도우에서는 시스템 타이머의 눈금(보통 15.6밀리초)까지 늦을 수 있다.
- **mio와의 관계**: mio의 타입(`mio::event::Source`, `mio::Interest`, `mio::net::TcpStream`)이 공개 API에 들어 있고, 크레이트가 `corgio::mio`로 다시 내보낸다. 그래서 mio의 주 버전이 바뀌면 이 크레이트에도 호환이 깨지는 변경이다.
- **TLS**: 따로 둔 크레이트 `corgio-tls`가 [rustls](https://github.com/rustls/rustls) 위에서 맡는다. 런타임 크레이트 `corgio`가 기대는 것은 여전히 mio 하나다. 아래 "TLS"에 적었다.
- **상태**: 뼈대 단계(0.1.0, 아직 공개 전)다. 아래 "있는 것"만 있다. 공개 API는 바뀔 수 있다.
- **설계 문서**: 이 저장소에는 없다. dbcorgi 저장소(비공개)의 `design/docs/engine-threading.md`에 있다.

## 모델

- 스레드 N개를 시작할 때 모두 만들고, 도는 동안 늘리거나 줄이지 않는다.
- 스레드는 자기 `mio::Poll` 하나를 혼자 쓴다. 스레드끼리 Poll을 함께 쓰지 않는다.
- 연결은 처음 맡은 스레드에서 끝까지 처리된다. 일 훔치기는 없다. 다른 스레드로 넘기려면 쓰는 쪽이 메시지에 실어 직접 넘긴다.
- 한 차례의 일에는 상한이 있다. 연결 하나는 한 번에 차례 예산(기본 64 KiB)까지만 처리하고 같은 스레드의 다른 연결에 차례를 넘긴다.
- 소스는 그룹에 넣을 수 있고, 그룹마다 몫이 있다. 여러 그룹에 일이 몰리면 스레드의 핸들러 시간을 몫에 비례해 나눠 쓰고, 일이 있는 그룹이 하나뿐이면 그 그룹이 다 쓴다. 아래 "그룹과 몫"에 적었다.
- 일이 없는 스레드는 Poll에서 잔다.

## 있는 것

라이브러리 크레이트는 `corgio/`에 있다. 표는 아래 층부터 적었고, 각 층은 자기보다 위에 적힌 층만 쓴다.

| 파일 | 맡은 일 |
|---|---|
| `src/shares.rs` | 그룹과 몫. 그룹마다 줄 하나와 몫, 가상 시간을 두고, 일이 줄 서 있는 그룹 가운데 다음에 일할 그룹을 고른다. 시계는 보지 않고, 일에 든 값은 받아서 셈한다. |
| `src/sources.rs` | 등록 표. 번호(`Id`)에 자리 번호와 세대를 실어, 닫힌 등록의 번호가 다시 쓰이지 않게 한다. 소스마다 기다리는 일(준비 소식, 청한 차례)을 적어 두고 그 번호를 그룹의 줄에 세운다. |
| `src/timers.rs` | 스레드 하나의 타이머. 한 번 울리는 타이머를 기한 순으로 들고 있고, 번호(`TimerId`)는 울리거나 취소되면 다시 맞지 않는다. |
| `src/handle.rs` | 스레드 밖에서 안으로 들어가는 길. 스레드마다 우편함과 깨우개가 있고, `Handle`로 메시지를 보내거나 런타임을 멈춘다. |
| `src/handler.rs` | 쓰는 쪽이 구현하는 `Handler`와, 호출마다 빌려주는 `Context`. |
| `src/net.rs` | 듣기 소켓. 받은 연결을 `n % 스레드 수` 규칙으로 스레드에 나눠 준다. 파일 디스크립터 부족 같은 오류로 받지 못하면 0.5초 쉬었다가 다시 받는다. |
| `src/driver.rs` | 스레드 하나의 이벤트 루프. 기한이 된 타이머, Poll에서 받은 소식, 우편함, 줄 선 일을 한 바퀴에 한 번씩 돌리고, 일이 없으면 가장 가까운 타이머 기한까지 잔다. 그룹을 만든 스레드에서는 핸들러 호출에 걸린 시간을 재서 그룹에 매기고, 줄 선 일을 0.5밀리초씩 끊어 돌린다. |
| `src/runtime.rs` | 스레드를 띄우고, 멈추고, 끝나기를 기다린다. |
| `src/builder.rs` | 설정(스레드 수, 이벤트 버퍼, 차례 예산, 듣는 주소). |

TLS 크레이트는 `corgio-tls/`에 있다. `src/stream.rs`의 `TlsStream`과, 그것을 만들지 못했을 때의 오류인 `src/error.rs`의 `StartError`가 전부이고, 런타임 크레이트의 공개 API와 rustls만 쓴다.

`examples/`는 두 크레이트의 공개 API만으로 만든 예제 크레이트다. `redis_relay.rs`는 Redis 바이트 전달 프록시이고, 클라이언트의 TLS를 받는 것과 대상에 TLS로 붙는 것을 따로 켤 수 있다.

## 쓰는 법

`Handler`를 구현하고 `Builder`로 띄운다. 핸들러는 스레드마다 하나씩 그 스레드에서 만들어지고 그 스레드에서만 불리므로, 상태를 잠그거나 `Send`로 만들 필요가 없다. 소켓은 핸들러가 갖고, 런타임은 번호(`Id`)와 소식만 전한다.

아래는 받은 바이트를 세고 버리는 서버다. 이 코드는 `cargo test`가 문서 시험으로 컴파일하고 실행한다.

```rust
use corgio::mio::net::TcpStream;
use corgio::mio::Interest;
use corgio::{Builder, Context, Handler, Id, Ready};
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
use corgio::{Builder, Context, Handler, Id, Ready, TimerId};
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

## 그룹과 몫

스레드 하나가 여러 곳(프록시라면 여러 데이터베이스)의 연결을 맡으면, 그룹이 없을 때는 스레드의 시간이 바쁜 연결 수대로 나뉜다. 바쁜 연결이 100개인 쪽이 1개인 쪽의 100배를 쓰고, 큰 결과를 옮기는 연결이 많으면 다른 쪽의 짧은 명령이 그 뒤에서 기다린다. 그룹은 이것을 막는다.

- `cx.create_group(몫)`: 이 스레드에 그룹을 만들고 번호(`Group`)를 받는다. 몫은 1부터 `MAX_SHARE`(10000)까지의 정수이고, 다른 그룹의 몫과 견준 비율만 뜻이 있다.
- `cx.register_in(그룹, 소스, 관심)`: 소스를 그 그룹에 등록한다. `cx.register`는 기본 그룹(`Group::default()`, 처음 몫은 `DEFAULT_SHARE` = 100)에 등록한다. 런타임의 듣기 소켓도 기본 그룹에 든다. 소스의 그룹은 등록을 풀 때까지 바뀌지 않는다.
- `cx.set_share(그룹, 몫)`: 몫을 바꾼다. 시간은 일이 끝날 때 그때의 몫으로 셈하므로, 지금 돌고 있는 일부터 새 몫으로 셈한다.
- `cx.remove_group(그룹)`: 그룹을 없앤다. 그 그룹에 등록된 소스가 남아 있으면 `ResourceBusy` 오류이고, 기본 그룹은 없앨 수 없다.

그룹은 스레드마다 따로 있다. 번호는 만든 스레드에서만 뜻이 있고, 스레드를 건너 몫을 맞추지는 않는다.

나누는 것은 그룹에 속한 소스의 일에 걸린 시간이다. 일 하나는 런타임이 그 소스를 줄에서 한 번 꺼내 전하는 것으로, `Handler::ready` 호출 하나이거나 `Handler::turn` 호출 하나이거나, 차례와 소식이 함께 기다리고 있었으면 `turn`과 `ready`를 잇달아 부르는 두 호출이다. 바이트 수나 호출 횟수가 아니라 일 앞뒤에 시계를 읽어 잰 시간이므로, 일 하나가 무거운 그룹(큰 결과를 옮긴다, TLS를 쓴다)은 그만큼 덜 불린다. 그룹을 만든 스레드는 준비 소식과 청한 차례를 그 소스의 그룹에 줄 세워 두었다가, 줄이 비지 않은 그룹 가운데 지금까지 쓴 시간을 몫으로 나눈 값이 가장 작은 그룹의 일부터 전한다.

- 일이 계속 있는 그룹들은 스레드의 핸들러 시간을 몫에 비례해 나눠 쓴다. 일은 도중에 끊기지 않으므로, 한 그룹이 제 몫보다 더 쓴 양은 그 그룹의 일 하나(많으면 두 호출)에 걸린 시간을 넘지 않는다.
- 일이 없는 그룹은 몫을 모아 두지 못한다. 오래 쉬었다가 일이 생긴 그룹도 그때부터 제 몫만큼만 쓴다. 다만 다른 그룹의 일이 도는 동안 일이 생긴 그룹은 그 일 하나에 걸린 시간만큼 앞선 자리에서 시작할 수 있다.
- 일이 있는 그룹이 하나뿐이면 그 그룹이 몫과 상관없이 스레드를 다 쓴다.
- 같은 그룹의 소스들은 줄 선 순서대로 한 번씩 불린다.

시간이 매겨지는 곳은 이렇다.

- 핸들러가 등록한 소스의 `ready`와 `turn`은 그 소스의 그룹에 매겨진다.
- 듣기 소켓이 연결을 받는 일은 기본 그룹에 매겨진다. 받은 연결을 그 스레드가 맡으면 `Handler::accepted`가 그 자리에서 불리므로, 거기에 걸린 시간도 기본 그룹의 것이다. 그 연결을 어느 그룹에 등록하든 그렇다.
- 타이머, 메시지, 다른 스레드가 받아서 맡긴 연결의 `accepted`는 어느 그룹에도 매겨지지 않고 몫과 상관없이 전해진다.

그룹을 만든 스레드는 줄 선 일을 한 번에 0.5밀리초까지만 돌리고 Poll로 돌아가 새 소식을 줄 세우고 기한이 된 타이머, 메시지, 멈춤 표시를 살핀다. 돌고 있던 일 하나는 0.5밀리초를 넘겨서도 끝까지 돈다. 그래서 한쪽 그룹에 일이 아무리 밀려 있어도, 방금 준비된 다른 그룹의 소스는 그 시간과 일 하나만큼만 기다렸다가 줄에 선다. 첫 그룹을 만든 호출이 돌아간 뒤에 도는 일부터 이렇게 한다.

### 두 가지 스레드와 전달에 대한 약속

스레드는 그룹을 만들었는지에 따라 준비 소식과 청한 차례를 다르게 전한다. 그룹을 하나라도 만들면 그 스레드의 모든 소스가, 기본 그룹에 남은 소스도 달리 전해진다. 만든 그룹을 모두 없애면 되돌아간다.

| | 그룹을 만들지 않은 스레드 | 그룹을 만든 스레드 |
|---|---|---|
| 준비 소식 | Poll에서 받은 자리에서 전한다 | 그 소스의 그룹에 줄 세웠다가 전한다. 줄 서 있는 동안 온 소식은 하나로 합친다 |
| 청한 차례 | 한 바퀴에 한 번씩, 줄 선 순서대로 | 그룹의 몫과 줄 순서대로. 같은 바퀴에 다시 올 수 있다 |
| 차례와 소식이 함께 기다릴 때 | 따로 불린다 | `turn`을 부르고 곧바로 `ready`를 부른다 |
| 줄 선 일을 돌리는 시간 | 줄 서 있던 일을 한 번씩 다 돌린다 | 한 번에 0.5밀리초까지 |
| 시계 | 읽지 않는다 | 일 하나에 한 번 읽는다 |

어느 쪽에서든, 그리고 바뀌는 도중에도 지켜지는 약속은 셋이다.

- 살아 있는 등록에 온 준비 소식은 그 번호의 `ready`로 전해진다. 따로 전해지거나, 같은 번호에 나중에 전해지는 소식에 합쳐진다. 등록을 푼 번호로는 전해지지 않는다.
- 청한 차례는 그 등록이 살아 있는 동안 `turn`으로 꼭 한 번 전해진다.
- 기한이 된 타이머, 메시지, 멈춤은 소식과 차례가 아무리 밀려 있어도 굶지 않는다.

표의 나머지 칸은 약속이 아니다. 소식이 받은 그 바퀴에 전해지는지, 읽기 소식과 쓰기 소식이 합쳐져 오는지, 같은 번호의 `turn`과 `ready`가 잇달아 불리는지에 기대는 핸들러를 쓰면 안 된다.

그룹을 만든 스레드에서 `turn`에 곧바로 이어서 같은 번호의 `ready`가 불릴 때, 두 메서드가 똑같이 차례 예산만큼 읽고 쓰면 그 소스는 한 번에 예산의 두 배까지 일한다. 그러지 않으려면 바로 앞의 호출이 같은 번호의 `turn`이었던 `ready`에서는 읽고 쓰지 말고 `request_turn`으로 다음 차례에 미룬다. `examples/redis_relay.rs`가 그렇게 한다. 이 문서의 다른 예제들과 `corgio-tls`의 문서 예제는 그룹을 만들지 않으므로 둘이 붙어 오지 않고, 이 일을 하지 않는다.

```rust
use corgio::mio::net::TcpStream;
use corgio::mio::Interest;
use corgio::{Builder, Context, Group, Handler, Id, Ready, DEFAULT_SHARE};
use std::net::SocketAddr;

/// 듣기 소켓마다 그룹을 하나씩 두고, 받은 연결을 그 그룹에 넣는 핸들러.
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
        // 이 연결의 준비 소식과 차례는 그 듣기 소켓의 그룹이 가진 몫 안에서 전해진다.
        let group = self.groups[listener];
        if let Ok(id) = cx.register_in(group, &mut stream, Interest::READABLE) {
            self.conns.push((id, stream));
        }
    }

    // 읽고 쓰는 일은 그룹이 없을 때와 같다.
    fn ready(&mut self, _cx: &mut Context<'_, ()>, _id: Id, _ready: Ready) {}
}

fn main() -> std::io::Result<()> {
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    // 두 듣기 소켓의 연결들에 일이 몰리면 스레드의 시간이 1:3으로 나뉜다.
    let shares = [DEFAULT_SHARE, 3 * DEFAULT_SHARE];
    let runtime = Builder::new()
        .threads(1)
        .listen(any)
        .listen(any)
        .start(move |cx| Tenants {
            // 그룹은 스레드마다 따로 있으므로, 스레드마다 불리는 이 함수에서 만든다.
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

대상마다 그룹을 두는 프록시는 `examples/redis_relay.rs`에 있다.

## TLS

`corgio-tls`의 `TlsStream`은 핸들러가 가진 논블로킹 소켓 하나와 rustls 세션 하나를 묶는다. 클라이언트의 TLS를 받는 쪽(`TlsStream::server`)과 뒤쪽 서버에 TLS로 붙는 쪽(`TlsStream::client`)이 같은 타입이다. 런타임에 등록하는 것은 여전히 소켓이고(`socket_mut`), 스트림은 런타임을 모른다. 핸들러가 소식을 받고 스트림의 메서드를 부를 때만 소켓을 읽고 쓰며, 어느 호출도 막히지 않는다.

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

컴파일되는 전체 예는 `corgio-tls` 크레이트 문서의 첫머리에 있고(`cargo doc -p corgio-tls --open`), 양쪽 TLS를 다 쓰는 프록시는 `examples/redis_relay.rs`에 있다.

### rustls와 암호 공급자

크레이트는 자기가 쓰는 rustls를 `corgio_tls::rustls`로 다시 내보낸다. 설정(`ServerConfig`, `ClientConfig`)과 이름(`pki_types::ServerName`)은 이 버전의 것을 써야 한다. 인증서와 키를 읽어 설정을 만드는 일은 쓰는 쪽의 몫이다.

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

`corgio-tls`의 암호 공급자가 C로 돼 있어서 C 컴파일러가 있어야 한다. `corgio`만 쓴다면 필요 없다.

## 예제 실행

```sh
cargo run --release -p corgio-examples --example redis_relay -- \
    -pair 0.0.0.0:6380=127.0.0.1:6379 -threads 4 -connect-timeout-ms 5000 -idle-timeout-s 60 -stats
```

- `-pair LISTEN=TARGET[@SHARE]`: 여러 번 줄 수 있다. `-pair` 하나가 스레드마다 그룹 하나이고, 그 대상의 연결은 그 그룹에 든다. `SHARE`는 그 그룹의 몫(1~`MAX_SHARE`, 곧 10000)이고 주지 않으면 `DEFAULT_SHARE`(100)다. 한 스레드에서 여러 대상의 연결에 일이 몰리면 스레드의 시간이 이 몫에 비례해 나뉜다.
- `-connect-timeout-ms MS`: 대상과 맺어지기를 기다리는 시간의 상한. 기본 5000이다.
- `-idle-timeout-s S`: 어느 방향으로도 바이트가 오가지 않는 연결을 닫기까지의 시간. 기본 0이고, 0이면 닫지 않는다.
- `-stats`: 1초마다 스레드 수, 스레드별 연결 수, 초당 전달 횟수를 표준 오류에 찍는다. 함께 찍는 `handler_ms`는 그 1초 동안 `-pair`별로 연결을 돌리는 데 쓴 핸들러 시간(밀리초)을 모든 스레드에 걸쳐 더한 것이고, `handler_pct`는 그 비율이다. 예제의 핸들러가 호출마다 시계를 두 번 더 읽어 직접 잰 값이고, 런타임이 몫을 나눌 때 셈한 값이 아니다. 몫은 스레드마다 따로 나뉘므로, 스레드마다 연결의 구성이 다르면 이 비율은 몫의 비율과 같지 않다.
- `-tls-cert FILE -tls-key FILE`: 클라이언트의 TLS를 여기서 받는다. 인증서 사슬과 개인 키의 PEM 파일이고, 둘을 함께 준다. 주지 않으면 클라이언트 쪽은 평문이다.
- `-backend-tls -backend-ca FILE [-backend-name NAME]`: 대상에 TLS로 붙는다. `-backend-ca`는 믿을 인증 기관의 PEM 파일이고 꼭 주어야 한다. `-backend-name`은 대상의 인증서에서 확인할 이름이고, 주지 않으면 `TARGET`의 호스트 부분을 쓴다.

TLS를 켜면 `-connect-timeout-ms`는 대상과의 TCP 연결에 더해 양쪽의 TLS 핸드셰이크가 끝날 때까지를 잰다. 그 안에 다 맺어지지 않은 연결은 닫힌다.

```sh
cargo run --release -p corgio-examples --example redis_relay -- \
    -pair 0.0.0.0:6380=redis.internal:6379 -threads 4 \
    -tls-cert server.crt -tls-key server.key -backend-tls -backend-ca ca.crt
```
