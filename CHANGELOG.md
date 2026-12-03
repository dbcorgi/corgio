# Changelog

## Unreleased

### 완료 방식만 남김(호환이 깨지는 변경)

- 준비(readiness) 방식 공개 API를 지웠다: `Interest`, `Source`(유닉스 fd 등록 포함), `Id`, `Ready`, 준비 방식
  `Handler`(`ready`, `turn`)와 `Context`(`register`, `register_in`, `reregister`, `deregister`, `create_token`,
  `request_turn(Id)`, `turn_budget` 등), `corgio::net` 모듈 전체(`TcpStream`, `UdpSocket`), 옛
  `tls::TlsStream`의 `handshake`·`ready`·`interest`·`socket`·`socket_mut`·`Read`/`Write` 구현, 옛
  `StartError::into_socket`. UDP와 유닉스 fd 등록은 더 없다.
- 완료(completion) 방식이 크레이트 뿌리로 왔다. 임시 모듈 `corgio::completion`은 없어졌다.

  | 옛 경로 | 새 경로 |
  |---|---|
  | `corgio::completion::{Handler, Context, Completion}` | `corgio::{Handler, Context, Completion}` |
  | `corgio::completion::{Buf, Buffers, Sock, MAX_TOKEN}` | `corgio::{Buf, Buffers, Sock, MAX_TOKEN}` |
  | `corgio::completion::tls::{TlsStream, StartError, Progress}` | `corgio::tls::{TlsStream, StartError, Progress}` |
  | `Builder::start_completion` | `Builder::start` |

- `Builder::turn_budget`을 지웠다. 차례 예산을 쓰던 준비 방식 `Context::turn_budget`과 `corgio::rt`가 없어졌다.
- `corgio::rt`와 `rt` 기능을 지웠다. 나중에 별도 크레이트 `corgio-async`로 다시 얹는다.
- `corgio::tls::TlsStream`은 완료 방식 판이다. 핸들러가 지킬 것은 넷이다: 만든 뒤 `start`를 한 번 부르고 스트림
  토큰의 완료를 `on_recv`·`on_sent`·`on_done`에 넘긴다, `established_now`면 그 자리에서 읽고 쓴다,
  `readable`이면 `WouldBlock`까지 읽고 `resume`한다, `needs_buffers`면 버퍼가 돌아온 뒤 `resume`한다.
  `DEFAULT_BUFFER_LIMIT`과 `rustls` 다시 내보내기는 그대로다.
- `examples/redis_relay`는 완료 방식 판이다(옛 `completion_relay`). 인자와 출력은 옛 `completion_relay`와 같고,
  시작 줄과 사용법의 이름만 `redis_relay`가 됐다. 준비 방식 판은 커밋 `3ea9efb`에 남아 있다.

실험용 프록시 바이너리(`ownpool`)를 걷어 내고 라이브러리의 뼈대를 세웠다.

### 바꾼 것

- 프로젝트 이름을 `dbcorgi-pool`에서 **corgio**로 바꿨다. 런타임 크레이트는 `corgio`(디렉터리 `corgio/`), TLS 크레이트는 `corgio-tls`(디렉터리 `corgio-tls/`, 코드에서는 `corgio_tls`), 예제 크레이트는 `corgio-examples`이고, 저장소는 https://github.com/dbcorgi/corgio 다. 런타임 스레드의 이름도 `corgio-N`이 됐다. 이름 말고 바뀐 것은 없다. 아래 "있는 것"에 옛 이름으로 적힌 곳(`dbcorgi-pool-tls`, `dbcorgi-pool`, `dbcorgi_pool_tls::rustls`)은 각각 `corgio-tls`, `corgio`, `corgio_tls::rustls`를 가리킨다.
- 크레이트 셋(`corgio`, `corgio-tls`, `corgio-async`)을 `corgio` 하나로 합쳤다. `corgio-tls`는 `corgio::tls` 모듈, `corgio-async`는 `corgio::rt` 모듈이 됐고, 둘 다 기능(feature)으로 켠다. 옛 크레이트 이름과 경로는 남기지 않았다. 타입과 함수, 그 동작은 그대로이고 경로만 바뀌었다(`corgio_tls::TlsStream` → `corgio::tls::TlsStream`, `corgio_async::start` → `corgio::rt::start`, `corgio_async::tls::TlsStream` → `corgio::rt::tls::TlsStream`). `rustls`는 `corgio::tls::rustls` 한 곳에서만 다시 내보낸다(옛 `corgio_async::tls::rustls`는 없어졌다). `corgio`의 기본 기능은 비어 있어서, 기능을 켜지 않으면 코어 런타임만 빌드되고 C 컴파일러가 필요 없다. 아래 "있는 것"의 `corgio-tls`, `corgio-async`는 각각 `corgio::tls`, `corgio::rt`를 가리킨다. 옛 기능 조합은 아래처럼 옮긴다.

  | 옛 의존성과 기능 | `corgio`의 기능 |
  |---|---|
  | `corgio` | (없음) |
  | `corgio-tls` 기본(aws-lc-rs, tls12, logging) | `aws-lc-rs`, `tls12`, `logging` |
  | `corgio-tls`, `default-features = false`, `ring` | `ring` |
  | `corgio-async` | `rt` |
  | `corgio-async`, `tls` | `rt`, `aws-lc-rs`, `tls12`, `logging` |
  | `corgio-async`, `tls-ring` | `rt`, `ring`, `tls12`, `logging` |

  `aws-lc-rs`와 `ring`은 TLS 모듈(`tls` 기능)을 함께 켜고, `tls12`와 `logging`은 TLS 모듈이 켜져 있을 때만 `rustls`의 같은 기능을 켠다. 백엔드 없이 TLS 모듈만 켜는 `tls` 기능도 있다(이때는 프로그램이 `rustls`의 기본 백엔드를 정해 둔다). 패닉 글의 머리도 `corgio-async:`에서 `corgio::rt:`로 바뀌었다.
- 공개 API에서 `mio`를 걷어 냈다. `corgio::mio`(다시 내보내던 `mio` 크레이트)는 없어졌고, 공개 API의 `mio` 타입은 corgio의 타입으로 바뀌었다. 그래서 corgio가 쓰는 `mio`의 주 버전이 바뀌어도 공개 API는 그대로다. 옛 경로와 이름은 남기지 않았다. 이벤트 전달, 그룹, 타이머 같은 동작은 그대로이고, 바뀐 것은 아래 타입과 시그니처다.

  | 옛것 | 새것 |
  |---|---|
  | `corgio::mio::net::TcpStream` | `corgio::net::TcpStream` |
  | `corgio::mio::net::UdpSocket` | `corgio::net::UdpSocket` |
  | `corgio::mio::Interest` | `corgio::Interest` (`READABLE`, `WRITABLE`, `\|`로 합치기, `is_readable`, `is_writable`) |
  | `corgio::AsRawSource` | `corgio::Source` |
  | `Context::register`·`register_in`·`reregister`·`deregister`의 `S: mio::event::Source + AsRawSource` | `S: Source` |
  | `Handler::accepted`의 `stream: mio::net::TcpStream` | `stream: corgio::net::TcpStream` |
  | `tls::TlsStream::server`·`client`·`socket`·`socket_mut`·`into_parts`, `tls::StartError::into_socket`·`into_parts`의 `mio::net::TcpStream` | `corgio::net::TcpStream` |
  | `tls::TlsStream::interest`가 돌려주는 `mio::Interest` | `corgio::Interest` |

  - `corgio::net::TcpStream`과 `UdpSocket`은 `mio` 소켓을 감싼 타입이고, 메서드는 이 저장소가 쓰던 것만 있다. `TcpStream`: `connect`, `from_std`, `peer_addr`, `local_addr`, `shutdown`, `set_nodelay`, `take_error`, `peek`, `Read`·`Write`(`&TcpStream`에도), `From<TcpStream> for std::net::TcpStream`. `UdpSocket`: `bind`, `from_std`, `local_addr`, `send_to`, `recv_from`, `recv`. 둘 다 유닉스에서 `AsRawFd`·`AsFd`, Windows에서 `AsRawSocket`·`AsSocket`을 구현한다. 소켓 옵션은 `socket2::SockRef`처럼 이 트레이트를 받는 크레이트로 다룬다. `mio`의 `TcpListener`에 해당하는 공개 타입은 없다(리슨은 `Builder::listen`이 맡는다).
  - 유닉스(Linux, macOS)에서는 `AsRawFd`를 구현한 것이면 모두 등록할 수 있다. 전에는 `mio`의 `event::Source`이기도 해야 했다. 이제 `std::os::unix::net::UnixStream`, `std::net::TcpListener`, 다른 크레이트가 내주는 파일 디스크립터를 감싸지 않고 등록한다(논블로킹으로 바꿔 두는 것은 등록하는 쪽의 몫이다). 이때 `mio` 소켓이 디버그 빌드에서 하던 검사(한 소켓을 다른 스레드의 Poll에 또 등록하면 오류)는 없다. 다른 스레드로 넘길 때는 등록을 해제한 뒤 넘겨야 한다는 규칙은 그대로이고, 유닉스에서는 어겨도 디버그 빌드에서 잡히지 않는다.
  - Windows에서 등록할 수 있는 것은 `corgio::net::TcpStream`과 `corgio::net::UdpSocket`뿐이다. 표준 라이브러리의 소켓은 `from_std`로 감싸서 등록한다. **잃은 것이 있다**: 전에는 `mio::net::TcpListener`를 등록해 리슨 소켓을 직접 다룰 수 있었는데, 이제 Windows에서는 리슨 소켓을 직접 등록하는 길이 없다. 리슨은 `Builder::listen`으로만 한다. 유닉스에서는 `std::net::TcpListener`를 그대로 등록하면 된다.

### 있는 것

- 라이선스는 MIT다(`LICENSE`). 최소 지원 Rust 버전은 1.88이고 세 크레이트의 `rust-version`에 적었다.
- 지원 대상: 포인터가 64비트인 Linux(epoll), macOS(kqueue), Windows(IOCP. `mio`가 그 위에서 소켓의 준비 이벤트를 흉내 낸다). OS마다 다른 점은 `corgio` 크레이트 문서의 "플랫폼"에 모았다.
  - 등록 메서드(`register`, `register_in`, `reregister`, `deregister`)가 받는 소스는 `Source`다. `Source`는 직접 구현하지 않는 트레이트다. 유닉스에서는 `AsRawFd`를 구현한 타입이 저절로 갖추고, Windows에서는 `corgio::net`의 소켓만 갖춘다.
  - 핸들러의 규칙을 하나 적었다: `WouldBlock`을 받은 방향은 그 방향의 준비 이벤트가 올 때까지 다시 해 보지 않는다(`Handler::ready`의 "막힌 쪽은 다시 해 보지 않는다"). Linux와 macOS에서는 어겨도 헛된 시스템 콜 하나로 끝나지만, Windows에서는 그 `WouldBlock`이 등록된 방향을 모두 다시 켜서 이벤트가 또 오고, 스레드가 헛돈다. `corgio-tls`의 규칙(6번)과 문서 예제, `redis_relay` 예제를 이 규칙대로 고쳤다. Linux와 macOS에서 런타임과 `TlsStream`의 동작은 그대로다.
  - Windows에서 수락하려던 연결 하나에 그치는 것으로 보는 수락 오류는 WSAECONNRESET, WSAECONNABORTED, WSAECONNREFUSED다. 그 밖의 오류에는 Linux, macOS와 똑같이 0.5초 쉬었다가 다시 수락한다.
  - 타이머는 어느 OS에서든 기한 전에는 울리지 않는다. 일이 없는 스레드가 기한에 깨는 것이 Windows에서는 시스템 타이머의 눈금(보통 15.6밀리초)까지 늦을 수 있다.
  - `corgio-tls`의 기본 암호화 백엔드(aws-lc-rs)는 Windows에서 NASM 없이 빌드된다. C 컴파일러(MSVC)는 필요하다.
- `Builder`: 스레드 수(기본값은 `std::thread::available_parallelism`), 이벤트 버퍼 크기(기본 1024), 차례 예산(기본 64 KiB), 리슨 주소, 연결을 맡길 스레드를 고르는 법(`balance`, 기본 `Balance::RoundRobin`).
- 연결을 맡길 스레드: `Builder::balance(Balance::FewestSources)`를 주면 수락한 연결을 등록된 소켓이 가장 적은 스레드에 맡긴다. 스레드마다 세는 값은 지금 등록된 소켓 수(`register`·`register_in`으로 등록하고 아직 `deregister`하지 않은 것. 클라이언트 연결, 백엔드 연결, 쉬는 연결, UDP 소켓 등 모두)에 그 스레드로 보냈지만 아직 핸들러에 전하지 않은 연결 수를 더한 것이고, 리슨 소켓과 `create_token`의 자리는 세지 않는다. 가장 적은 스레드가 여럿이면 돌아가며 고른다. 여러 스레드가 동시에 수락하면 같은 스레드를 함께 고를 수 있어 값은 대략이다. 기본값 `Balance::RoundRobin`은 전과 같고 아무것도 세지 않는다. 예제 `redis_relay`에 `-balance fewest`를 더했고, 시작 줄에 `balance=`(`RoundRobin`, `FewestSources`)를 찍는다.
- CPU 고정: `Builder::placement(Placement::Cpus(목록))`은 i번 스레드를 목록의 i번째 CPU에 고정한다. 기본값 `Placement::Unpinned`는 고정하지 않고 전과 같다. 스레드는 핸들러를 만드는 함수를 부르기 전에 고정된다. 목록이 비었거나, CPU가 겹치거나, `threads`로 정한 스레드 수와 길이가 다르면 `start`가 `InvalidInput`을 돌려주고, `threads`를 정하지 않았으면 목록의 길이가 스레드 수다. 고정에 실패한 스레드는 고정되지 않은 채로 돌고, `start`는 성공하며 표준 오류에 한 줄로 알린다. 어느 스레드가 고정됐는지는 `Runtime::cpus`와 `Context::cpu`로 안다. Linux(커널의 논리 CPU 번호)와 Windows(프로세서 그룹을 이어 붙여 센 번호)에서 되고, macOS에서는 고정하지 않는다. 그래서 `corgio`에 `unsafe` 코드가 처음 들어왔다(OS 호출만, `src/affinity.rs`). 새로 드는 크레이트는 없다(`libc`, `windows-sys`는 mio가 이미 쓴다).
- 자동 CPU 배치: `Placement::Auto(Numa)`는 장비의 CPU 배치(NUMA 노드와 물리 코어)를 읽어 후보 CPU 가운데서 스레드마다 CPU를 골라 고정한다. 후보는 Linux에서 `start`를 부른 스레드가 돌 수 있는 CPU(`sched_getaffinity`, 곧 `taskset`과 cgroup의 cpuset을 따른다. 따로 고정하지 않은 스레드는 프로세스의 것을 물려받지만, CPU 하나에 고정한 스레드에서 부르면 후보도 하나다)이고, Windows에서 프로세서 그룹이 하나면 프로세스의 친화도 마스크, 여럿이면 모든 활성 프로세서다. 노드마다 물리 코어 하나에 CPU 하나씩 먼저 놓고 남은 하이퍼스레드를 그 뒤에 놓으며, `Numa::Fill`은 노드를 하나씩 다 채우고 `Numa::Interleave`는 노드를 돌아가며 고른다. `Numa`에는 기본값이 없다. `threads`를 정하지 않으면 후보 CPU 수와 `available_parallelism` 가운데 작은 쪽이 스레드 수이고(cgroup의 CPU 할당량만 건 컨테이너에서 스레드가 너무 많이 뜨지 않게), 후보 CPU보다 많이 정하면 `start`가 `InvalidInput`을 돌려준다. 순서는 시작할 때 한 번 정하고 그 뒤의 변화는 따라가지 않는다. CPU 배치를 읽지 못하면(macOS, sysfs가 없는 Linux) 고정하지 않은 채로 시작하고, 런타임이 뜬 뒤에 표준 오류에 한 줄로 알린다. 배치는 Linux에서 sysfs, Windows에서 `GetLogicalProcessorInformationEx`로 읽는다(`src/topology.rs`, OS 호출에 `unsafe`). 예제 `redis_relay`와 `async_relay`에 `-auto fill|interleave`가 생겼고, 시작 줄에 `placement=`(`unpinned`, `cpus`, `auto-fill`, `auto-interleave`)와 실제로 고정된 CPU(`cpus=`, 고정되지 않은 스레드는 `-`)를 찍는다.
- `Runtime`: 스레드 N개를 시작할 때 모두 띄운다. 스레드마다 `mio::Poll` 하나와 이벤트 루프 하나가 있다. `stop`으로 멈추고 `join`으로 끝나기를 기다린다. 값을 버리면 멈추고 기다린다.
- `Handler`: 스레드마다 하나씩 그 스레드에서 만들어지고 그 스레드에서만 불린다. 맡겨진 연결(`accepted`), 준비 이벤트(`ready`), 요청된 차례(`turn`), 메시지(`message`), 울린 타이머(`timer`), 연결 수락 오류(`accept_error`)를 받는다.
- `Context`: 소스 등록·관심 변경·등록 해제, 그룹과 몫, 다음 차례 요청, 타이머, 스레드 번호와 스레드 수, 차례 예산, 메시지 손잡이. 같은 소스를 두 번 등록하거나 번호와 맞지 않는 소스를 주면 오류를 돌려주고 아무것도 바꾸지 않는다.
- 그룹과 몫: 스레드 안에서 소스를 그룹(`Group`)으로 묶고 그룹마다 몫(1~`MAX_SHARE`, 곧 10000)을 준다. `Context::create_group`으로 만들고, `register_in`으로 소스를 그룹에 등록하고, `set_share`로 몫을 바꾸고, `remove_group`으로 없앤다(등록된 소스가 남아 있으면 `ResourceBusy`). `register`로 등록한 소스와 런타임의 리슨 소켓은 기본 그룹(`Group::default()`, 처음 몫은 `DEFAULT_SHARE` = 100)에 든다.
  - 그룹을 만든 스레드는 준비 이벤트와 요청된 차례를 그 소스의 그룹 큐에 넣고, 큐에서 꺼내 전한 일(`Handler::ready`나 `Handler::turn`, 둘이 함께 기다렸으면 `turn`에 이은 `ready`)에 걸린 시간을 재서 그룹에 매긴다. 일이 계속 있는 그룹들은 그 시간을 몫에 비례해 나눠 쓰고(어긋나는 폭은 일 하나에 걸린 시간까지), 일이 없는 그룹은 몫을 모아 두지 못하며, 일이 있는 그룹이 하나뿐이면 그 그룹이 다 쓴다. 같은 그룹의 소스들은 큐에 들어간 순서대로 불린다. 리슨 소켓이 연결을 수락하는 일은 기본 그룹에 매겨지고, 타이머, 메시지, 다른 스레드가 맡긴 연결은 어느 그룹에도 매겨지지 않는다.
  - 그룹을 만든 스레드는 큐에 들어간 일을 한 번에 0.5밀리초까지만 돌리고 Poll로 돌아가 새 이벤트를 큐에 넣고 타이머, 메시지, 멈춤 표시를 살핀다. 큐에 들어 있는 동안 같은 소스에 온 준비 이벤트는 하나로 합쳐져 한 번에 온다. 첫 그룹을 만든 호출이 돌아간 뒤에 도는 일부터 그렇게 한다.
  - 그룹을 만들지 않은 스레드는 달라지지 않는다. 준비 이벤트는 받은 자리에서 전해지고, 요청된 차례는 한 주기에 한 번씩 돌며, 시계는 읽지 않는다.
  - 두 가지 스레드 모두에서 약속하는 것은 셋이다: 살아 있는 등록에 온 준비 이벤트는 전해지고(따로, 또는 같은 번호의 나중 이벤트에 합쳐져) 등록을 해제한 번호로는 전해지지 않는다. 요청된 차례는 꼭 한 번 전해진다. 타이머, 메시지, 멈춤은 밀리지 않는다. 이벤트가 받은 그 주기에 전해지는지, 읽기와 쓰기 이벤트가 합쳐지는지, 같은 번호의 `turn`과 `ready`가 잇달아 불리는지는 약속이 아니다.
- 타이머: 스레드마다 따로 있는, 한 번 울리는 타이머. `Context::set_timer`·`set_timer_after`로 걸고, `cancel_timer`로 취소하고, `reset_timer`로 기한을 옮긴다. 걸 때 준 값(`usize`)이 울릴 때 `Handler::timer`로 그대로 돌아온다. 번호(`TimerId`)는 울리거나 취소되면 다시 맞지 않는다. 기한 전에는 울리지 않고, 신호가 poll을 끊어도 밀리지 않는다. 일이 없는 스레드는 가장 가까운 기한까지만 자되 한 번에 100만 초보다 오래 자지는 않는다.
- `Id`: 등록 번호. 자리 번호와 세대로 이뤄져 등록을 해제한 뒤에는 다시 맞지 않는다.
- `Ready::new(readable, writable)`: 핸들러나 `corgio-tls`를 런타임 없이 테스트할 때 이벤트를 흉내 내는 데 쓴다. 런타임은 실제 이벤트로만 만든다.
- 소스 없는 자리: `Context::create_token`으로 소스 없이 차례만 받는 번호를 그룹에 만들고 `remove_token`으로 없앤다. `request_turn`으로 요청한 차례가 그 번호의 `Handler::turn`으로 오고, 걸린 시간은 그 그룹의 몫으로 셈한다. OS 자원을 쓰지 않으며, 만들지 않으면 드는 비용이 없다.
- async 크레이트 `corgio-async`(선택): `corgio` 위에서 async/await로 쓰는 층. 쓰지 않으면 `corgio`는 그대로이고, 이 크레이트가 기대는 것은 `corgio` 하나다. `unsafe` 코드가 없다.
  - `start`·`start_with`가 스레드마다 실행기(`corgio::Handler` 하나)를 두고, 스레드마다 불리는 시작 함수가 돌려준 future를 그 스레드의 첫 태스크로 돌린다.
  - 태스크: `spawn`·`spawn_in`으로 만들고 `JoinHandle`로 결과를 받는다. 태스크는 만든 스레드에서만 돌아 future가 `Send`가 아니어도 된다. 손잡이를 버려도 태스크는 계속 돌고, `abort`로 중단한다. 태스크가 패닉하면 그 태스크만 끝나고 패닉은 손잡이에 `JoinError::Panic`으로 전해진다. `PanicPolicy::Stop`을 주면 태스크의 패닉이 런타임을 멈춘다.
  - TCP: `accept(listener)`가 그 스레드에 맡겨진 연결을 수락하고, `TcpStream`이 `connect`·`read`·`write`·`write_all`·`shutdown`·`peer_addr`를 준다. 준비 상태는 방향마다 라이브러리가 갖고, `WouldBlock`을 받은 방향만 기다린다. 한 방향을 기다리는 태스크는 하나다.
  - 차례 예산: 태스크는 한 번의 poll에서 `Builder::turn_budget`만큼의 바이트(읽은 것과 쓴 것의 합)만 옮기고 다른 태스크에 차례를 넘긴다.
  - 시간: `sleep`·`sleep_until`·`timeout`, 그리고 되풀이 타이머 `interval(period)`. `Interval::tick`은 기한을 내고, 첫 `tick`은 바로 끝난다. 늦게 기다리면 지난 기한 하나에 울리고 놓친 기한들은 건너뛴다(다음 기한은 울린 기한에 주기의 정수 배를 더한 시각 가운데 지금보다 뒤인 가장 이른 것). 늦은 `tick`은 끝나기 전에 다른 태스크에 차례를 한 번 넘겨, 주기보다 오래 도는 루프도 스레드를 독차지하지 않는다.
  - 채널(`sync` 모듈, 모두 한도 없음): `sync::channel`은 스레드 사이에 보낸다(런타임의 스레드끼리, 런타임 밖의 스레드와). `Sender`는 `Send`이고 복제할 수 있으며, `Receiver`도 `Send`라서 어느 스레드에서 만들었든 받을 태스크로 옮긴다. `sync::local::channel`과 `sync::local::oneshot`은 같은 스레드의 태스크끼리 쓰고 원자 연산을 쓰지 않는다. `recv`는 보내는 쪽이 모두 버려지면 `None`이고 취소에 안전하며, 값 하나마다 차례 예산에서 1을 깎는다(`accept`와 같다). 런타임의 태스크 밖에서 기다리면 예산은 없다. 받는 쪽이 버려진 뒤의 `send`는 값을 담은 `SendError`다.
  - 그룹: `create_group`으로 스레드마다 그룹을 만들어 `spawn_in`으로 태스크를 넣으면, 태스크가 도는 시간이 그룹의 몫대로 나뉜다. 그룹을 만든 스레드에서는 한 번의 차례에 태스크를 0.5밀리초까지만 돌린다.
  - TLS(`tls` 기능은 aws-lc-rs, `tls-ring` 기능은 ring 백엔드, 둘 다 기본으로 꺼져 있음): `tls::TlsStream`이 `corgio-tls`의 스트림을 `TcpStream`의 등록 위에서 돌린다. `server`·`client`가 핸드셰이크를 끝내 스트림을 돌려주고(평문 단계에서 이미 읽은 TLS 바이트는 `prefix`로 넘긴다), `read`·`write`·`write_all`·`flush`·`close_write`를 준다. 주소는 `peer_addr`·`local_addr`로, 핸드셰이크의 결과(SNI, ALPN, 버전, 상대 인증서)는 세션을 클로저로 빌려 주는 `with_connection`으로 읽는다. 준비 이벤트는 실행기가 TLS 스트림에 알리고 쓰기 이벤트에는 세션에 남은 암호문(경보 등)을 내보내므로, 읽는 태스크는 쓰기 방향을 기다리지 않는다. TLS 1.3 키 갱신의 답은 `rustls`가 이쪽의 다음 레코드와 함께 내보낸다. TLS로 넘어간 소켓은 그 자리에서 등록을 요청한다. `tls::rustls`로 `rustls`를 다시 내보낸다.
  - 예제 `async_echo`와 `async_relay`(`redis_relay`와 같은 인자를 받는 평문 TCP 프록시).
- `Handle`: 어느 스레드에서든 런타임의 스레드에 메시지를 보내고 런타임을 멈춘다. 소켓을 다른 스레드로 넘길 때도 이 길을 쓴다.
- 리슨 소켓: 수락한 연결을 기본값에서는 수락한 순서대로 스레드에 돌아가며 맡긴다(`n % 스레드 수`). 파일 디스크립터 부족처럼 연결 하나에 그치지 않는 오류로 수락하지 못하면 0.5초 쉬었다가 다시 수락한다. 새 연결이 더 오지 않아도 대기열의 연결이 수락된다. 수락하려던 연결 하나에 그치는 오류(ECONNABORTED, ECONNRESET, ECONNREFUSED, EPERM, Linux가 accept로 돌려주는 그 연결의 네트워크 오류)는 건너뛰고 쉬지 않고 계속 수락한다.
- TLS 크레이트 `dbcorgi-pool-tls`: 핸들러가 가진 논블로킹 소켓 위의 TLS 스트림 `TlsStream`. rustls의 준비 이벤트 기반 API 위에 얹었고, 런타임 크레이트 `dbcorgi-pool`이 기대는 것은 여전히 mio 하나다.
  - 서버 쪽(`TlsStream::server`)과 클라이언트 쪽(`TlsStream::client`). 평문으로 시작한 연결을 도중에 TLS로 넘길 때는 이미 읽어 버린 TLS 바이트를 `prefix`로 넘긴다. 만들지 못하면 `StartError`가 원인과 함께 넘겨받은 소켓을 돌려준다. 0-RTT 데이터를 받게 한 설정(`max_early_data_size`가 0이 아니다)으로는 서버 쪽을 만들지 않는다.
  - `handshake`로 핸드셰이크를 막히지 않게 진행하고, `std::io::Read`와 `Write`로 평문을 읽고 쓴다. 읽기는 소켓과 같은 규칙(`WouldBlock`까지 읽거나 차례를 요청한다)이고, 세션에 평문이 남아 있는데 `WouldBlock`을 돌려주지 않는다. 핸드셰이크가 끝나기 전의 읽기와 쓰기는 `NotConnected` 오류다.
  - 소켓이 받지 않아 세션에 남은 암호문은 `flush`가 내보내고, 그때 받아야 할 이벤트는 `interest`가 알려 준다. 남는 양은 `set_buffer_limit`(기본 64 KiB)으로 묶인다.
  - 스트림이 소켓의 막힌 방향을 기억한다(호환이 깨지는 변경). 소켓 읽기가 `WouldBlock`을 돌려주면 읽기가, 쓰기나 `flush`가 돌려주면 쓰기가 막힌 것으로 적고, 그 방향의 이벤트를 새 메서드 `ready(Ready)`로 받기 전에는 그 방향으로 소켓을 건드리지 않는다: 막힌 `read`는 세션에 남은 평문만 돌려주고 없으면 `WouldBlock`, 막힌 쓰기는 암호문을 세션에 둔다. `handshake`도 같다. 핸들러는 이벤트마다 `read`·`flush`보다 먼저 `ready`를 불러야 한다(규칙 0). 그래서 이벤트가 무엇이든 `read`와 `flush`를 부르는 단순한 핸들러도 Windows에서 헛돌지 않는다. 문서 예제, 테스트, `redis_relay` 예제가 이 규칙을 따른다.
  - `close_write`는 `close_notify`와 그 앞의 암호문이 다 나간 뒤에 TCP FIN을 보낸다. 상대의 `close_notify`는 `read`의 `Ok(0)`이고, `close_notify` 없는 TCP 닫힘은 `UnexpectedEof` 오류다. `read`는 소켓의 쓰기 쪽 오류를 알리지 않고 읽은 것을 먼저 내준다. 쓰기 쪽 오류는 쓰는 호출이 알린다.
  - 핸드셰이크의 결과는 `connection`이 내주는 rustls 세션에서 읽는다. `into_parts`는 스트림을 소켓과 세션으로 나누고, 읽지 않은 평문과 못 보낸 암호문은 세션에 남는다. `close_write`를 어디까지 했는지는 남지 않는다.
  - 기능: `aws-lc-rs`(기본), `ring`, `tls12`(기본), `logging`(기본). rustls를 `dbcorgi_pool_tls::rustls`로 다시 내보낸다.
- 예제 `examples/redis_relay.rs`: Redis 바이트 전달 프록시. `-pair LISTEN=TARGET[@SHARE]`마다 스레드별 그룹을 하나씩 두어, 한 스레드가 여러 대상의 연결을 맡아도 스레드의 시간이 대상별 몫(주지 않으면 같은 몫)대로 나뉜다. `-stats`는 `-pair`별로 핸들러가 쓴 시간을 모든 스레드에 걸쳐 더한 값과 그 비율(`handler_ms`, `handler_pct`)도 찍는다. 예제가 직접 잰 값이다. 한 소켓의 차례에 곧바로 이어서 온 준비 이벤트에서는 바이트를 옮기지 않고 다음 차례로 미뤄, 한 번에 차례 예산의 두 배를 쓰지 않는다. 연결 제한 시간(`-connect-timeout-ms`)과 유휴 제한 시간(`-idle-timeout-s`)이 있다. 유휴 제한 시간은 전달하는 명령마다 타이머를 건드리지 않는다. `-tls-cert`와 `-tls-key`로 클라이언트의 TLS를 받고, `-backend-tls`와 `-backend-ca`(그리고 `-backend-name`)로 대상에 TLS로 붙는다. TLS를 켜면 연결 제한 시간이 양쪽의 TLS 핸드셰이크까지 잰다. 연결이 오류로 끝나도 TLS 세션이 이미 받아 둔 암호문은 소켓으로 마저 내보낸 뒤에 닫는다.

### 없앤 것

- 스레드 여럿이 Poll 하나를 함께 쓰는 구성(`-groups`/`-threads`)과 깨우는 규칙(`-wake eager|acc|delay`). 재 보고 버린 것이다.
