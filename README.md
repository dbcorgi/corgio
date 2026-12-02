# corgio

**코어마다 스레드 하나, 스레드마다 이벤트 루프 하나.**

corgio는 [mio](https://github.com/tokio-rs/mio) 위에서 도는 Rust 네트워크 런타임 라이브러리입니다. 연결 하나에서 생기는 일은 한 스레드가 처음부터 끝까지 맡습니다. 기본 층에는 `async`/`await`가 없습니다. 소켓의 준비 이벤트(이제 읽거나 쓸 수 있다는 알림)가 오면 런타임이 핸들러를 바로 부릅니다. `async`/`await`로 쓰고 싶다면 `rt` 기능을 켜고 그 위에 얹는 `corgio::rt` 모듈을 쓰면 됩니다. 프록시나 게이트웨이처럼 연결은 많고 연결마다 할 일은 짧은 서버에 맞춰 만들었습니다.

```mermaid
flowchart LR
  C(["연결"]) --> A{{"배정"}}
  A --> T0["스레드 0<br/>이벤트 루프<br/>핸들러"]
  A --> T1["스레드 1<br/>이벤트 루프<br/>핸들러"]
  A --> T2["스레드 N-1<br/>이벤트 루프<br/>핸들러"]
  T0 <-. "메시지" .-> T1
  T1 <-. "메시지" .-> T2
```

스레드에 한 번 맡긴 연결은 그 스레드를 떠나지 않습니다. 스레드 사이에는 잠금도, 워크 스틸링(work stealing, 한가한 스레드가 다른 스레드의 일을 가져가는 방식)도, 공유 작업 큐도 없습니다. 다른 스레드에 넘길 것이 있으면 사용자 코드가 메시지로 직접 넘깁니다.

| | |
|---|---|
| **실행 모델** | 스레드 수는 시작할 때 정하고 그 뒤로 바꾸지 않습니다. 스레드마다 mio Poll을 하나씩 따로 씁니다 |
| **쓰는 방식** | 사용자가 `Handler` 트레이트를 구현해 두면, 이벤트가 생길 때 런타임이 같은 스레드에서 그 메서드를 부릅니다 |
| **들어 있는 것** | 연결 수락과 스레드 배정, 타이머, 스레드 안의 몫 나누기, 스레드 사이 메시지, CPU 고정과 NUMA 자동 배치, TLS(`corgio::tls`, 선택), `async`/`await`(`corgio::rt`, 선택: 작업, TCP, 타이머와 `Interval`, 채널, TLS). 크레이트는 `corgio` 하나이고, 선택인 것은 기능(feature)으로 켭니다(아래 「기능」) |
| **의존성** | `corgio`는 mio를 쓰고, CPU 고정에는 Linux에서 `libc`, Windows에서 `windows-sys`를 직접 부릅니다(둘 다 mio가 이미 쓰는 것과 같은 버전입니다). TLS 기능(`aws-lc-rs`, `ring`)을 켜면 여기에 [rustls](https://github.com/rustls/rustls)를 더합니다. `rt` 기능은 의존성을 더하지 않습니다 |
| **안전** | `corgio::tls`와 `corgio::rt` 모듈에는 `#![forbid(unsafe_code)]`를 적용했습니다. 그 밖에서는 CPU 고정과 CPU 배치 읽기에 쓰는 OS 호출 모듈 두 개(`affinity`, `topology`)에만 `unsafe`가 있습니다 |
| **상태** | 0.1.0이며 아직 공개하지 않았습니다. 공개 API는 바뀔 수 있습니다 |

## 왜 만들었나

corgio는 DB 프록시 [dbcorgi](https://github.com/dbcorgi)의 실행 구조로 쓰려고 만들었습니다. 프록시는 명령을 받아 백엔드에 전하고 응답을 돌려주는 일을 초당 수십만 번 합니다. 이때 비싼 것은 계산이 아니라 **스레드를 깨우는 일**입니다. dbcorgi의 Go 버전에서 재 보니, 명령을 받은 스레드가 직접 처리하면 명령당 CPU가 7.5\~9.7 µs였고, 명령마다 다른 스레드를 깨우면 33\~39 µs였습니다(macOS 위 도커).

그래서 corgio에서는 명령을 받은 스레드가 끝까지 처리합니다. 그리고 한 스레드가 맡은 연결들이 시간을 공평하게 나눠 쓰도록 도구 두 가지를 함께 제공합니다.

- **차례 예산**: 연결 하나를 한 번에 처리하는 양의 상한입니다(기본 64 KiB). 예산은 핸들러가 지킵니다. 예산을 다 쓴 핸들러는 다음 차례를 요청하고, 같은 스레드의 다른 연결에 스레드를 넘깁니다.
- **그룹과 몫**: 스레드 하나 안에서 연결을 그룹으로 묶고 그룹마다 몫을 정합니다. 무엇을 기준으로 묶을지는 사용자 코드가 정합니다. 여러 그룹이 동시에 바쁘면 스레드의 시간을 몫에 비례해 나누므로, 한 그룹이 스레드를 독차지하지 못합니다.

### 이런 일에 맞는다

| 잘 맞는 경우 | 맞지 않는 경우 |
|---|---|
| 프록시, 게이트웨이처럼 연결이 많고 연결당 일이 짧은 서버 | CPU를 오래 쓰는 계산을 여러 스레드에 나눠 맡기는 일 |
| 지연이 고르게 나와야 하는 서비스 | tokio 생태계(hyper, tonic 등)가 필요한 프로그램 |
| 연결의 상태를 잠금 없이 다루고 싶을 때 | 스레드끼리 일을 자동으로 나눠 갖기를 바랄 때 |

tokio 생태계의 라이브러리가 필요하다면 [tokio](https://tokio.rs)를 쓰는 편이 맞습니다. `corgio::rt`의 작업은 띄운 스레드를 떠나지 않으므로 `Send`가 아니어도 됩니다. 다만 tokio의 입출력 트레이트는 구현하지 않습니다.

## 구조

### corgio가 놓이는 자리

corgio는 네트워크 서버가 가져다 쓰는 라이브러리로, 사용자 코드(핸들러)와 운영체제 사이에 놓입니다.

```mermaid
flowchart LR
  CL["클라이언트<br/>[외부 시스템]"]
  subgraph APP["네트워크 서버 [시스템]"]
    H["핸들러<br/>[사용자 코드]"]
    CG["corgio<br/>[라이브러리]"]
    H -->|"등록 · 요청"| CG
    CG -->|"이벤트 전달"| H
  end
  UP["백엔드<br/>[외부 시스템]"]
  OS["운영체제<br/>[외부 시스템]"]
  CL ==>|"TCP · TLS"| APP
  APP ==>|"TCP · TLS"| UP
  CG -->|"mio"| OS
```

### 프로세스 하나의 안

프로세스 안에는 스레드가 N개 있고, 스레드마다 이벤트 루프와 핸들러가 한 벌씩 있습니다. 리슨 소켓(새 연결을 받는 소켓)은 스레드 0이 맡습니다. 기본값에서는 n번째 연결을 n % N번 스레드에 맡기고, `Builder::balance(Balance::FewestSources)`를 주면 등록된 소켓이 가장 적은 스레드에 맡깁니다(아래 「쓰는 법」 참고).

```mermaid
flowchart TB
  CL["클라이언트<br/>[외부 시스템]"]
  subgraph P["서버 프로세스"]
    direction TB
    L["리슨 소켓<br/>스레드 0 담당"]
    subgraph T0["스레드 0"]
      E0["이벤트 루프<br/>[corgio]"]
      H0["핸들러<br/>[사용자 코드]"]
      E0 <--> H0
    end
    subgraph T1["스레드 1"]
      E1["이벤트 루프<br/>[corgio]"]
      H1["핸들러<br/>[사용자 코드]"]
      E1 <--> H1
    end
    subgraph TN["스레드 N-1"]
      EN["이벤트 루프<br/>[corgio]"]
      HN["핸들러<br/>[사용자 코드]"]
      EN <--> HN
    end
    L -->|"n % N번<br/>스레드로"| E0
    L -.->|"메시지 큐"| E1
    L -.->|"메시지 큐"| EN
  end
  UP["백엔드<br/>[외부 시스템]"]
  CL ==> L
  H0 ==> UP
  H1 ==> UP
  HN ==> UP
```

- 스레드끼리 나눠 갖는 상태가 없습니다. Poll, 타이머, 그룹, 연결 상태가 모두 스레드마다 따로 있습니다. 그래서 핸들러와 그 상태는 `Send`일 필요도 없고 잠글 것도 없습니다. `Balance::FewestSources`를 고르면 스레드마다 소켓 수를 세는 원자 값 하나씩만 함께 씁니다.
- 스레드 사이를 오가는 길은 메시지 큐 하나뿐입니다. 스레드 0이 받은 연결을 다른 스레드에 맡길 때와, 핸들러가 다른 스레드에 메시지(소켓 포함)를 보낼 때만 씁니다. 보내는 쪽은 메시지 큐에 넣고 받는 스레드를 깨웁니다.
- 일이 없는 스레드는 잠듭니다. 다음 이벤트나 가장 가까운 타이머 기한까지 Poll에서 기다리고, 주기적으로 깨어나지 않습니다.

### 라이브러리의 층

`corgio` 크레이트의 컴포넌트는 아래 화살표 방향으로만 의존하고, 거꾸로 가는 의존은 없습니다.

```mermaid
flowchart TB
  U["핸들러<br/>[사용자 코드]"]
  subgraph C["corgio [크레이트]"]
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
  subgraph T["선택 모듈 [기능]"]
    AS["rt<br/>[rt]"]
    TS["tls::TlsStream<br/>[aws-lc-rs 또는 ring]"]
  end
  M["mio<br/>[외부 라이브러리]"]
  RT["rustls<br/>[외부 라이브러리]"]
  U -->|"구현"| HD
  U -->|"사용"| TS
  U -->|"사용"| AS
  AS -->|"구현"| HD
  AS --> TS
  D --> M
  TS --> RT
```

| 컴포넌트 | 맡은 일 |
|---|---|
| `builder` | 설정을 모아 런타임을 시작합니다 |
| `runtime` | 스레드 N개를 띄우고, 멈춤을 알리고, 끝나기를 기다립니다. 한 스레드가 죽으면 런타임 전체를 멈춥니다 |
| `driver` | 스레드 하나의 이벤트 루프입니다. 아래 「이벤트 루프의 한 주기」를 되풀이합니다 |
| `net` | 리슨 소켓을 맡아, 받은 연결을 스레드에 나눠 줍니다(돌아가며, 또는 등록된 소켓이 가장 적은 스레드에). 파일 디스크립터가 모자라 연결을 수락하지 못하면 0.5초 뒤 다시 시도합니다 |
| `handler` | 사용자가 구현하는 `Handler` 트레이트와, 호출마다 빌려주는 `Context` |
| `handle` | 런타임 스레드 밖에서 메시지를 보내거나 런타임을 멈출 때 씁니다 |
| `timers` | 스레드마다 있는 타이머입니다. 걸고, 취소하고, 기한을 옮깁니다 |
| `sources` | 등록한 소스(이벤트를 받으려고 Poll에 등록한 소켓 등)의 표입니다. 번호에 세대를 붙여, 해제한 등록의 번호가 새 등록과 헷갈리지 않게 합니다 |
| `shares` | 그룹마다 쓴 시간을 몫으로 나눈 값을 적어 두고, 이 값이 가장 작은 그룹에 다음 일을 줍니다 |
| `tls` | 핸들러가 가진 소켓 위에서 TLS를 처리합니다. `corgio`의 공개 API와 rustls만 씁니다 |
| `rt` | 스레드마다 핸들러 하나(실행기)를 두고 그 위에서 `async`/`await` 작업을 돌립니다. `corgio`의 공개 API만 쓰고, TLS 기능을 함께 켜면 `tls`를 씁니다 |

### 이벤트 루프의 한 주기

스레드는 아래 순서를 계속 되풀이합니다. 핸들러가 차례 예산을 지키는 한, 처리할 것이 많은 연결이 있어도 타이머와 메시지가 밀리지 않습니다. 그룹을 만든 스레드에서는 준비 이벤트도 요청된 차례와 함께 그룹의 큐에 들어갔다가 몫에 따라 전해집니다.

```mermaid
flowchart LR
  P(["Poll 대기"]) --> T["기한이 된<br/>타이머"]
  T --> R["준비된<br/>소스"]
  R --> M["받은<br/>메시지"]
  M --> Q["요청된<br/>차례"]
  Q --> P
```

### 명령 하나가 지나는 길

프록시가 클라이언트의 명령을 백엔드에 전하고 응답을 돌려주는 흐름입니다. 모든 단계가 같은 스레드에서 일어납니다. `ready`는 소켓이 준비됐을 때, `turn`은 요청한 차례가 왔을 때 불립니다.

```mermaid
sequenceDiagram
  participant C as 클라이언트
  participant E as 이벤트 루프 (corgio)
  participant H as 핸들러 (사용자 코드)
  participant U as 백엔드
  C->>E: 명령 바이트 도착
  E->>H: ready(클라이언트 소켓)
  H->>U: 읽은 명령을 백엔드 소켓에 쓴다
  U->>E: 응답 바이트 도착
  E->>H: ready(백엔드 소켓)
  H->>C: 읽은 응답을 클라이언트 소켓에 쓴다
  Note over E,H: 응답이 차례 예산보다 크면<br/>핸들러는 예산만큼만 옮기고<br/>request_turn으로 차례를 요청하고 반환한다
  E->>H: turn(백엔드 소켓)
  H->>C: 나머지를 이어서 쓴다
```

## 성능

클라이언트와 Redis 사이의 바이트를 그대로 전달하는 예제(`examples/redis_relay.rs`)를 Linux에서 잰 값입니다. 비교 대상은 같은 구조(코어마다 스레드 하나)로 tokio 위에 만든 전달 프로그램입니다.

| 부하 (16바이트 GET) | corgio — 명령당 CPU | tokio — 명령당 CPU | 처리량 | 지연 p99 |
|---|---|---|---|---|
| Redis 1대, 연결 50개 | 18.3\~18.4 µs | 18.8\~19.0 µs | 14만/s | 0.5 ms |
| Redis 4대, 연결 50개씩 | 11.5 µs | 11.5\~11.6 µs | 56\~57만/s | 0.4 ms |
| Redis 4대, 연결 500개씩 | 11.8\~11.9 µs | 12.0\~12.1 µs | 53\~54만/s | 2.5\~2.6 ms |

명령당 CPU는 프록시가 쓴 CPU 시간을 처리한 명령 수로 나눈 값입니다. 이 부하에서는 Redis 쪽이 한계여서 처리량과 지연이 두 구현에서 같았으므로, 명령당 CPU로 비교했습니다.

- 같은 구조라면 tokio와 비용이 거의 같습니다(차이 3% 안쪽). corgio가 더 빠르다는 뜻이 아니라, 낮은 층을 직접 다루면서도 비용을 더 치르지 않는다는 뜻입니다.
- 위 표의 corgio 값은 그룹 기능이 들어가기 전 코드로 잰 것입니다. 그룹을 쓰면 일 하나마다 시계를 한 번 읽는데, 예제처럼 대상마다 그룹을 두고 같은 날 나란히 재 보니 명령당 CPU가 1\~3% 높았습니다. 그룹 기능이 들어간 코드를 그룹 없이 쓸 때의 값은 Linux에서 따로 재지 않았습니다.
- 같은 전달 프로그램을 `corgio::rt`의 `async`/`await`로 쓴 예제(`examples/async_relay.rs`)는, 같은 날 나란히 재 보니 명령당 CPU가 3\~8% 높았고(16바이트 GET에서 3\~5%, 300 KB 응답에서 8%) 처리량과 지연은 같았습니다.
- 측정 조건: 프록시는 AWS c8i.8xlarge(스레드 8개를 물리 코어 8개에), Redis는 c8i.4xlarge, 같은 가용 영역, 커널 6.18, 구성마다 2회 측정. 테스트 장비에서 잰 값이며 운영 환경의 값이 아닙니다. TLS를 켠 경우와 버스트 부하는 재지 않았습니다.

몫 나누기의 효과는 스레드 하나에 두 대상의 연결을 몰아 놓고 쟀습니다. 대상 A에는 300 KB 응답을 읽는 연결 200개를, 대상 B에는 짧은 명령을 보내는 연결 4개를 붙였습니다. macOS 위 도커에서 잰 참고값입니다.

| | 그룹 없음 | 대상마다 그룹, 같은 몫 |
|---|---|---|
| B의 처리량 | 1,700\~2,000 /s | 4,600\~4,800 /s |
| B의 지연 p99 | 7.1\~7.4 ms | 1.1 ms |

CPU 고정(스레드를 정해 둔 코어에서만 돌게 하는 것)의 효과는 AWS c8i.48xlarge(192 vCPU, 소켓 1개를 NUMA 노드 3개로 나눠 보이는 장비)에서 쟀습니다. NUMA 노드는 CPU들과 그 CPU들이 가장 빨리 닿는 메모리를 묶은 단위입니다. 부하 발생기는 프록시와 물리 코어를 나눠 쓰지 않도록 따로 두었고, 응답은 짧은 GET입니다. 구성마다 2회 쟀습니다.

| 스레드 32개, Redis 1대 | 고정 안 함 | `Auto(Numa::Fill)` | `Auto(Numa::Interleave)` |
|---|---|---|---|
| 지연 p99 (`redis_relay`) | 0.97\~1.00 ms | 0.56\~0.60 ms | 0.71\~0.72 ms |
| 지연 p99 (`async_relay`) | 0.84\~0.93 ms | 0.53\~0.56 ms | 0.73 ms |
| 측정 동안 스레드가 옮겨 다닌 횟수 | 782\~1,266 | 32\~35 | 31\~35 |

- 명령당 CPU는 세 배치가 3% 안쪽으로 같았습니다. 스레드 8개에서는 지연도 차이가 없었습니다.
- 그래서 소켓이 하나인 장비에서 스레드를 많이 띄운다면 고정을 권하고, 자동 배치로는 `Numa::Fill`을 권합니다.

소켓이 둘인 AWS c7i.48xlarge(192 vCPU, 소켓마다 NUMA 노드 하나)에서도 스레드 32개, Redis 4대, 짧은 GET으로 쟀습니다. 결과는 부하 발생기를 어느 소켓에 두었느냐에 따라 뒤집혔습니다.

| 부하 발생기 | 배치 | 처리량 | 명령당 CPU | 지연 p99 |
|---|---|---|---|---|
| 노드 0 | 고정 안 함 | 35.5\~35.8만/s | 20.0 µs | 0.90 ms |
| 노드 0 | `Auto(Numa::Fill)` | 52.9\~53.0만/s | 16.0\~16.1 µs | 0.82 ms |
| 노드 0 | `Auto(Numa::Interleave)` | 42.3\~42.4만/s | 18.8\~18.9 µs | 0.78\~0.81 ms |
| 노드 1 | 고정 안 함 | 50.7\~50.8만/s | 15.1\~15.2 µs | 0.79\~0.80 ms |
| 노드 1 | `Auto(Numa::Fill)` | 35.0\~35.1만/s | 21.4\~21.5 µs | 0.91 ms |
| 노드 1 | `Auto(Numa::Interleave)` | 41.5\~41.8만/s | 18.4\~18.7 µs | 0.78 ms |

- `Fill`은 스레드 32개를 모두 노드 0에 놓습니다. 부하 발생기가 같은 소켓에 있을 때 가장 빨랐고, 다른 소켓에 있을 때 가장 느렸습니다.
- 그래서 소켓이 둘인 장비에서는 `Fill`이 언제나 낫다고 할 수 없습니다. 스레드를 트래픽이 오가는 쪽(클라이언트, 네트워크 카드)과 같은 소켓에 두어야 이득이 납니다 `[가설: 위 표와 맞지만 원인을 따로 가려 보지는 않았다]`.
- 큰 응답은 재지 않았습니다. 테스트 장비에서 잰 값이며 운영 환경의 값이 아닙니다.

## 지원 환경

| | |
|---|---|
| **운영체제** | Linux(epoll), macOS(kqueue), Windows(IOCP) |
| **아키텍처** | 포인터가 64비트인 대상만 지원합니다. 그 밖의 대상에서는 컴파일되지 않습니다 |
| **Rust** | 1.88 이상. CI가 이 버전으로 세 OS에서 컴파일해 봅니다 |
| **io_uring** | 쓰지 않습니다. 컨테이너의 기본 보안 설정이 막고, 재 보았을 때 이득도 없었습니다 |
| **mio** | 공개 API에 mio 타입이 없습니다. 소켓(`corgio::net`), 이벤트의 종류(`corgio::Interest`), 등록할 수 있는 것(`corgio::Source`)을 corgio가 따로 둡니다. 그래서 mio의 메이저 버전이 바뀌어도 corgio의 공개 API는 그대로입니다 |
| **CI** | 코드 포맷 검사, 정적 검사(clippy), Linux·macOS·Windows 테스트, 두 암호화 백엔드(crypto provider: aws-lc-rs, ring)로 돌리는 TLS 테스트 |

운영체제마다 다른 동작의 전체 목록은 `corgio` 크레이트 문서의 「플랫폼」에 있습니다.

| | Linux | macOS | Windows |
|---|---|---|---|
| **준비 이벤트** | 상태가 바뀔 때만 옵니다 | Linux와 같습니다 | 읽기나 쓰기가 `WouldBlock`을 돌려줄 때마다, 준비돼 있는 방향의 이벤트가 다시 옵니다 |
| **등록할 수 있는 소스** | 파일 디스크립터가 있는 것(`AsRawFd`) | Linux와 같음 | `corgio::net`의 소켓(`TcpStream`, `UdpSocket`)만. 직접 만든 소켓은 `from_std`로 감싸서 등록합니다. 리슨 소켓은 직접 등록할 수 없습니다(리슨은 `Builder::listen`이 맡습니다) |
| **타이머가 늦는 폭** | 1 ms 미만 | 거의 없음 | 시스템 타이머 간격(보통 15.6 ms)까지 |
| **스레드의 CPU 고정** (`Placement::Cpus`, `Placement::Auto`) | 됩니다 | 안 됩니다. 고정 없이 돌고, 시작할 때 경고를 한 줄 찍습니다 | 됩니다 |
| **수락하지 못한 연결** | 커널의 백로그 큐에 남습니다 | 버려집니다 | 확인하지 못했습니다 |

Windows에서 헛돌지 않으려면 핸들러가 **이벤트가 알려 준 방향만** 처리해야 합니다(읽기 이벤트가 왔을 때만 읽기). 파일 디스크립터가 모자라 연결을 수락하지 못하면 corgio는 0.5초 뒤 수락을 다시 시도합니다. macOS에서는 그 사이에 버려진 연결은 잃고, 그 뒤에 온 연결부터 받습니다.

## 저장소 구성

```text
corgio/          런타임 크레이트. src/tls/(tls 모듈), src/rt/(rt 모듈)이 기능으로 켜진다
examples/        공개 API만으로 만든 예제 (redis_relay, async_relay: Redis 전달 프록시)
```

## 기능

크레이트는 `corgio` 하나이고 기본으로 켜진 기능은 없습니다. 기능을 켜지 않으면 핸들러로 쓰는 코어 런타임만 있습니다. 필요한 것은 `Cargo.toml`의 `corgio` 의존성에 `features = ["rt", "aws-lc-rs", "tls12", "logging"]`처럼 적어 켭니다. TLS 기능의 이름은 rustls의 것을 그대로 따릅니다.

| 기능 | 켜지는 것 |
|---|---|
| `rt` | `corgio::rt`: 코어 런타임 위의 `async`/`await` 층입니다. 의존성을 더하지 않습니다. |
| `aws-lc-rs` | `corgio::tls`를 켜고, 암호화 백엔드로 aws-lc-rs를 씁니다. `rt`와 함께 켜면 `corgio::rt::tls`도 생깁니다. |
| `ring` | `aws-lc-rs`와 같되 암호화 백엔드로 ring을 씁니다. |
| `tls12` | TLS 1.2를 쓸 수 있게 합니다. 끄면 TLS 1.3만 남습니다. 이 기능만으로는 TLS 모듈이 켜지지 않습니다. |
| `logging` | rustls가 `log` 크레이트로 로그를 남깁니다. 이 기능만으로는 TLS 모듈이 켜지지 않습니다. |
| `tls` | 백엔드 없이 `corgio::tls`만 켭니다. 백엔드 기능이 이것을 함께 켜므로 보통 따로 적지 않습니다. |

두 백엔드 기능은 하나만 켭니다. 이유는 아래 「rustls와 암호화 백엔드」에 있습니다.

## 쓰는 법

`Handler`를 구현하고 `Builder`로 띄웁니다. 핸들러는 스레드마다 하나씩, 그 스레드에서 만들어지고 그 스레드에서만 불립니다. 소켓은 핸들러가 갖고, 런타임은 번호(`Id`)와 이벤트만 전합니다.

받은 바이트를 세고 버리는 서버 예제입니다. 이 문서의 Rust 코드는 모두 `cargo test`가 문서 테스트(doctest)로 컴파일하고 실행합니다.

```rust
use corgio::net::TcpStream;
use corgio::{Builder, Context, Handler, Id, Interest, Ready};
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
    /// 한 차례. 이벤트는 상태가 바뀔 때 한 번만 오므로 WouldBlock이 날 때까지 읽는다.
    /// 그 전에 차례 예산을 다 쓰면 다음 차례를 요청하고 다른 연결에 스레드를 넘긴다.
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

쓰기(못 쓴 바이트를 보관하고 쓰기 이벤트를 기다리기), 논블로킹 connect, half-close(한 방향만 닫기)는 `examples/redis_relay.rs`에서 볼 수 있습니다.

### 연결을 맡길 스레드

리슨 소켓이 수락한 연결은 기본값(`Balance::RoundRobin`)에서는 수락한 순서대로 스레드에 돌아가며 맡깁니다. n번째 연결은 n % N번 스레드로 갑니다. 연결마다 수명이 크게 다르면 스레드마다 쥔 연결 수가 벌어질 수 있습니다. 그럴 때는 `Builder::new().balance(Balance::FewestSources)`로 등록된 소켓이 가장 적은 스레드에 맡기면 됩니다.

- 세는 대상은 그 스레드에 지금 등록된 소켓(`Context::register`·`register_in`으로 등록하고 아직 `deregister`하지 않은 것)과, 그 스레드로 보냈지만 아직 핸들러에 전하지 않은 연결입니다. 클라이언트 연결만이 아니라 백엔드 연결, 쉬는 연결, UDP 소켓 등 핸들러가 등록한 소켓은 모두 셉니다. 리슨 소켓과 `create_token`으로 만든 자리는 세지 않습니다.
- 가장 적은 스레드가 여럿이면 연결마다 시작점을 옮겨 가며 고르므로, 값이 같은 동안에는 돌아가며 맡깁니다.
- 세는 값은 대략적입니다. 리슨 소켓이 여럿이라 여러 스레드가 동시에 수락하면 같은 스레드를 함께 고를 수 있습니다. 목표는 정확히 가장 적은 스레드를 고르는 것이 아니라 대략 고르게 나누는 것입니다.
- `RoundRobin`에서는 아무것도 세지 않습니다.

## 타이머

타이머는 스레드마다 따로 있고, 건 스레드에서만 울립니다. 한 번 울리면 끝납니다.

- `cx.set_timer(기한, 값)` / `cx.set_timer_after(시간, 값)`: 타이머를 걸고 번호(`TimerId`)를 받습니다. 타이머가 울리면 그 번호와 값으로 `Handler::timer`가 불립니다. 값(`usize`)은 런타임이 해석하지 않고 그대로 돌려줍니다(mio의 `Token`과 같습니다). 연결 표의 인덱스 같은 것을 실어 두면, 번호로 상태를 찾는 표를 따로 둘 필요가 없습니다.
- `cx.cancel_timer(번호)`: 타이머를 취소합니다. 아직 울리지 않은 타이머였으면 `true`를 돌려주고, 그 타이머는 울리지 않습니다.
- `cx.reset_timer(번호, 새 기한)`: 아직 울리지 않은 타이머의 기한을 옮깁니다. 번호와 값은 그대로입니다.

타이머는 기한 전에는 울리지 않고, 많아야 한 번 울립니다. 이미 울렸거나 취소된 타이머의 번호로 취소하거나 기한을 옮기면 `false`를 돌려주고 아무 일도 하지 않습니다. 스레드는 이벤트 루프의 매 주기마다 기한이 된 타이머를 살피므로, 바쁜 스레드에서도 타이머가 밀리지 않습니다.

일이 없는 스레드는 가장 가까운 기한까지 자고, 타이머가 없으면 기한 없이 잡니다. 다만 한 번에 100만 초(약 11.6일)보다 오래 자지는 않습니다. 그래서 그보다 먼 타이머만 걸린 스레드는 그 간격마다 한 번 깨었다가 다시 잡니다.

`set_timer_after`에 준 시간이 너무 커서 지금 시각에 더할 수 없으면(`Duration::MAX` 등), 패닉하지 않고 울리지 않는 타이머가 걸립니다. 이 번호도 유효하므로 취소하거나 `reset_timer`로 기한을 줄 수 있습니다.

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

연결 타임아웃과 유휴 타임아웃을 연결마다 타이머 하나로 만드는 예는 `examples/redis_relay.rs`에 있습니다. 유휴 타임아웃은 바이트가 오갈 때마다 타이머를 옮기지 않습니다. 마지막 활동 시각만 적어 두었다가, 타이머가 울릴 때 남은 시간만큼 다시 겁니다.

## 그룹과 몫

그룹이 없으면 스레드의 시간은 바쁜 연결 수대로 나뉩니다. 바쁜 연결이 100개인 쪽이 1개인 쪽의 100배를 쓰고, 큰 데이터를 옮기는 연결이 많으면 다른 연결의 짧은 요청이 그 뒤에서 기다립니다. 그룹은 이런 쏠림을 막아 줍니다. 연결을 어떻게 묶을지(연결 상대, 사용자, 요청 종류 등)는 사용자 코드가 정합니다.

- `cx.create_group(몫)`: 이 스레드에 그룹을 만들고 번호(`Group`)를 받습니다. 몫은 1부터 `MAX_SHARE`(10000)까지의 정수이고, 다른 그룹의 몫과 견준 비율로만 쓰입니다.
- `cx.register_in(그룹, 소스, interest)`: 소스를 그 그룹에 등록합니다. `cx.register`는 기본 그룹(`Group::default()`, 처음 몫은 `DEFAULT_SHARE` = 100)에 등록합니다. 런타임의 리슨 소켓도 기본 그룹에 들어갑니다. 소스의 그룹은 등록을 해제할 때까지 바뀌지 않습니다.
- `cx.set_share(그룹, 몫)`: 몫을 바꿉니다. 시간은 일이 끝날 때의 몫으로 계산하므로, 지금 실행 중인 일부터 새 몫이 적용됩니다.
- `cx.remove_group(그룹)`: 그룹을 없앱니다. 그 그룹에 등록된 소스가 남아 있으면 `ResourceBusy` 오류가 나고, 기본 그룹은 없앨 수 없습니다.

그룹은 스레드마다 따로 있습니다. 번호는 만든 스레드에서만 유효하고, 스레드 사이에서 몫을 맞추지는 않습니다.

나누는 대상은 그룹에 속한 소스의 일에 걸린 시간입니다. 여기서 일 하나는 런타임이 그 소스를 큐에서 한 번 꺼내 전하는 것을 말합니다. `Handler::ready` 호출 하나나 `Handler::turn` 호출 하나가 일 하나이고, 차례와 이벤트가 함께 기다리고 있었다면 `turn`과 `ready`를 잇달아 부르는 두 호출이 일 하나입니다. 바이트 수나 호출 횟수가 아니라 일 앞뒤에 시계를 읽어 잰 시간이므로, 일 하나가 무거운 그룹(큰 결과를 옮기거나 TLS를 쓰는 그룹)은 그만큼 덜 불립니다.

그룹을 만든 스레드는 준비 이벤트와 요청된 차례를 그 소스의 그룹 큐에 넣어 둡니다. 그리고 큐가 비어 있지 않은 그룹 가운데, 지금까지 쓴 시간을 몫으로 나눈 값이 가장 작은 그룹의 일부터 전합니다.

- 일이 계속 있는 그룹들은 스레드의 핸들러 시간을 몫에 비례해 나눠 씁니다. 일은 도중에 끊기지 않으므로, 한 그룹이 제 몫보다 더 쓰는 양은 그 그룹의 일 하나(많으면 두 호출)에 걸린 시간을 넘지 않습니다.
- 일이 없는 그룹은 몫을 모아 두지 못합니다. 오래 쉬다가 일이 생긴 그룹도 그때부터 제 몫만큼만 씁니다. 다만 다른 그룹의 일이 도는 동안 일이 생긴 그룹은, 그 일 하나에 걸린 시간만큼 앞선 자리에서 시작할 수 있습니다.
- 일이 있는 그룹이 하나뿐이면 그 그룹이 몫과 상관없이 스레드를 다 씁니다.
- 같은 그룹의 소스들은 큐에 들어간 순서대로 한 번씩 불립니다.

걸린 시간이 어느 그룹에 매겨지는지는 일의 종류에 따라 다릅니다.

- 핸들러가 등록한 소스의 `ready`와 `turn`에 걸린 시간은 그 소스의 그룹에 매겨집니다.
- 리슨 소켓이 연결을 수락하는 일은 기본 그룹에 매겨집니다. 받은 연결을 그 스레드가 맡으면 `Handler::accepted`가 그 자리에서 불리므로, 그 연결을 어느 그룹에 등록하든 `accepted`에 걸린 시간도 기본 그룹에 매겨집니다.
- 타이머, 메시지, 그리고 다른 스레드가 수락해서 맡긴 연결의 `accepted`는 어느 그룹에도 매겨지지 않고, 몫과 상관없이 전해집니다.

그룹을 만든 스레드는 큐의 일을 한 번에 0.5밀리초까지만 돌리고 Poll로 돌아갑니다. 거기서 새 이벤트를 큐에 넣고, 기한이 된 타이머와 메시지, 멈춤 플래그를 살핍니다. 실행 중인 일 하나는 0.5밀리초를 넘겨도 끝까지 돕니다. 그래서 한쪽 그룹에 일이 아무리 쌓여 있어도, 방금 준비된 다른 그룹의 소스는 그 시간과 일 하나만큼만 기다렸다가 큐에 들어갑니다. 이 방식은 첫 그룹을 만든 호출이 반환된 뒤에 도는 일부터 적용됩니다.

### 두 가지 스레드와 전달에 대한 약속

스레드는 그룹을 만들었는지에 따라 준비 이벤트와 요청된 차례를 다르게 전합니다. 그룹을 하나라도 만들면 기본 그룹에 남은 소스까지 그 스레드의 모든 소스가 다른 방식으로 전해지고, 만든 그룹을 모두 없애면 원래 방식으로 돌아갑니다.

| | 그룹을 만들지 않은 스레드 | 그룹을 만든 스레드 |
|---|---|---|
| 준비 이벤트 | Poll에서 받은 자리에서 전합니다 | 그 소스의 그룹 큐에 넣었다가 전합니다. 큐에 있는 동안 온 이벤트는 하나로 합칩니다 |
| 요청된 차례 | 한 주기에 한 번씩, 큐 순서대로 전합니다 | 그룹의 몫과 큐 순서대로 전합니다. 같은 주기에 다시 올 수 있습니다 |
| 차례와 이벤트가 함께 기다릴 때 | 따로 불립니다 | `turn`을 부르고 곧바로 `ready`를 부릅니다 |
| 큐의 일을 돌리는 시간 | 큐에 있던 일을 한 번씩 다 돌립니다 | 한 번에 0.5밀리초까지 |
| 시계 | 읽지 않습니다 | 일 하나에 한 번 읽습니다 |

어느 쪽 스레드에서든, 그리고 한쪽에서 다른 쪽으로 바뀌는 도중에도 다음 세 가지는 지켜집니다.

- 유효한 등록에 온 준비 이벤트는 그 번호의 `ready`로 전해집니다. 따로 전해질 수도 있고, 같은 번호에 나중에 전해지는 이벤트에 합쳐질 수도 있습니다. 해제한 등록의 번호로는 전해지지 않습니다.
- 요청된 차례는 그 등록이 유효한 동안 `turn`으로 꼭 한 번 전해집니다.
- 기한이 된 타이머, 메시지, 멈춤은 이벤트와 차례가 아무리 쌓여 있어도 밀리지 않습니다.

표의 나머지 칸은 보장하는 동작이 아닙니다. 이벤트가 받은 그 주기에 전해지는지, 읽기 이벤트와 쓰기 이벤트가 합쳐져 오는지, 같은 번호의 `turn`과 `ready`가 잇달아 불리는지에 기대는 핸들러를 쓰면 안 됩니다.

그룹을 만든 스레드에서 `turn` 바로 뒤에 같은 번호의 `ready`가 불릴 때, 두 메서드가 똑같이 차례 예산만큼 읽고 쓰면 그 소스는 한 번에 예산의 두 배까지 일하게 됩니다. 이를 막으려면, 바로 앞 호출이 같은 번호의 `turn`이었던 `ready`에서는 읽고 쓰지 말고 `request_turn`으로 다음 차례에 미루면 됩니다(`examples/redis_relay.rs`가 이렇게 합니다). 이 문서의 다른 예제와 `corgio::tls`의 문서 예제는 그룹을 만들지 않아 두 호출이 붙어 오지 않으므로, 이 처리를 하지 않습니다.

```rust
use corgio::net::TcpStream;
use corgio::{Builder, Context, Group, Handler, Id, Interest, Ready, DEFAULT_SHARE};
use std::net::SocketAddr;

/// 리슨 소켓마다 그룹을 하나씩 두고, 받은 연결을 그 그룹에 넣는 핸들러.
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
        // 이 연결의 준비 이벤트와 차례는 그 리슨 소켓의 그룹이 가진 몫 안에서 전해진다.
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
    // 두 리슨 소켓의 연결들에 일이 몰리면 스레드의 시간이 1:3으로 나뉜다.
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

대상마다 그룹을 두는 프록시는 `examples/redis_relay.rs`에 있습니다.

## TLS

`corgio::tls::TlsStream`은 핸들러가 가진 논블로킹 소켓 하나와 rustls 세션 하나를 묶습니다. 암호화 백엔드 기능(`aws-lc-rs`나 `ring`)을 켜야 있습니다. 클라이언트의 TLS를 받는 쪽(`TlsStream::server`)과 백엔드에 TLS로 붙는 쪽(`TlsStream::client`)이 같은 타입입니다. 런타임에 등록하는 것은 여전히 소켓입니다(`socket_mut`). 스트림은 런타임을 모르고, 핸들러가 이벤트를 받아 스트림의 메서드를 부를 때만 소켓을 읽고 씁니다. 어느 호출도 블로킹하지 않습니다.

| 메서드 | 하는 일 |
|---|---|
| `server(socket, config, prefix)` / `client(socket, config, name, prefix)` | 소켓 위에서 TLS를 시작합니다. 이때 소켓을 읽거나 쓰지는 않습니다. `prefix`는 TLS를 시작하기 전에 핸들러가 소켓에서 이미 읽은 TLS 바이트입니다(없으면 `&[]`). 실패하면 `StartError`를 돌려주는데, 그 안에 원인(`error()`)과 넘겨받은 소켓(`into_socket()`, `into_parts()`)이 들어 있습니다. 등록된 소켓이었다면 꺼내서 등록을 해제하고, 아니라면 `?`로 `io::Error`로 바꿔 올려도 됩니다. |
| `handshake()` | 핸드셰이크를 블로킹 없이 갈 수 있는 데까지 진행합니다. 끝났으면 `true`입니다. |
| `read(buf)` / `write(buf)` / `flush()` | `std::io::Read`와 `Write`입니다. 평문을 읽고, 평문을 쓰고, 세션에 남은 암호문을 소켓으로 내보냅니다. |
| `close_write()` | 보내기를 끝냅니다. `close_notify`(이쪽은 더 보낼 데이터가 없다는 TLS 알림)와 그 앞의 암호문이 다 나간 뒤에 TCP FIN이 나갑니다. |
| `interest()` | 이 소켓이 지금 받아야 할 이벤트입니다. 언제나 읽기가 들어 있고, 세션에 못 나간 암호문이 있으면 쓰기가 더해집니다. |
| `buffered_plaintext()` | 세션이 복호화해 들고 있지만 아직 `read`로 내주지 않은 평문의 바이트 수입니다. |
| `set_buffer_limit(bytes)` | 소켓이 받아 주지 않을 때 세션이 쌓아 둘 암호문의 한도입니다. 기본값은 64 KiB입니다. |
| `connection()` | rustls 세션입니다. 프로토콜 버전, ALPN, 상대 인증서, SNI 같은 핸드셰이크 결과를 여기서 읽습니다. |
| `socket()` / `socket_mut()` / `into_parts()` | 소켓을 빌리거나, 스트림을 소켓과 세션으로 나눕니다. 나눌 때 읽지 않은 평문과 못 보낸 암호문은 세션에 그대로 남습니다. 사라지는 것은 `close_write`를 어디까지 진행했는지에 대한 정보뿐입니다. `close_write`가 `WouldBlock`을 돌려준 상태에서 나누면, 호출자가 암호문을 다 내보낸 뒤 FIN을 직접 보내야 합니다. |

핸들러는 다음 다섯 가지를 지켜야 합니다.

1. 스트림을 만든 뒤에는 이벤트를 기다리지 말고 `handshake()`를 한 번 부릅니다. `false`를 돌려주면, 그 소켓의 이벤트(읽기든 쓰기든)가 올 때마다 다시 부릅니다. `true`가 되기 전에 `read`, `write`, `close_write`를 부르면 `NotConnected` 오류가 납니다. 스트림에는 타임아웃이 없으니 핸들러가 타이머로 걸어야 합니다.
2. `handshake()`가 처음 `true`를 돌려주면, 그 자리에서 읽기와 쓰기를 한 번씩 해 봅니다. 핸드셰이크의 마지막 바이트와 함께 온 평문이 이미 세션에 들어 있을 수 있는데, 그 이벤트는 다시 오지 않기 때문입니다.
3. 읽기는 소켓과 같은 규칙을 따릅니다. `read`가 `WouldBlock`을 돌려줄 때까지 읽거나, 그 전에 차례 예산을 다 써서 멈추면 `request_turn`으로 차례를 요청합니다. 세션에 평문이 남아 있는데 `read`가 `WouldBlock`을 돌려주는 일은 없습니다. 그러니 소켓에서 더 오는 것이 없어도, 요청한 차례가 오면 남은 평문을 마저 읽습니다.
4. 쓰기 이벤트가 오면 `flush()`를 부릅니다. 세션이 만든 암호문(`write`가 받은 평문, 핸드셰이크 메시지, 읽은 것에 답하는 alert)은 그것을 만든 호출이 곧바로 소켓에 써 봅니다. 소켓이 받아 주지 않을 때만 세션에 남고, 그래서 남았다면 쓰기 이벤트가 옵니다. 남은 암호문은 스트림의 메서드가 불릴 때만 나가므로, 쓸 평문이 없어도 `flush()`를 불러야 합니다.
5. 받을 이벤트는 처음부터 읽기와 쓰기를 함께 등록해 두거나, 스트림을 호출할 때마다 `interest()`를 확인해 등록해 둔 것과 다르면 `reregister`로 바꿉니다.

상대가 `close_notify`를 보냈으면 `read`가 `Ok(0)`을 돌려주고, 이쪽은 계속 쓸 수 있습니다. 상대가 `close_notify` 없이 TCP를 닫았으면 `read`가 `UnexpectedEof` 오류를 돌려줍니다. 이쪽에서 보내기를 끝낼 때는 `close_write()`를 부릅니다. 스트림을 그냥 버리면 `close_notify`도, 아직 소켓에 쓰지 못한 암호문도 나가지 않습니다.

TLS 오류(`rustls::Error`)는 `InvalidData` 종류의 `io::Error`에 싸여 나오고, `downcast_ref::<rustls::Error>()`로 꺼낼 수 있습니다. 다만 `InvalidData`가 모두 `rustls::Error`인 것은 아닙니다. 상대의 메시지가 rustls가 읽어 둘 수 있는 크기(핸드셰이크 중 64 KiB)를 넘었을 때와, 세션이 `prefix`를 끝까지 받지 않았을 때는 원인을 적은 메시지만 들어 있습니다. `read`는 소켓의 쓰기 쪽 오류를 알리지 않습니다. 읽은 평문과 상대의 `close_notify`를 먼저 내주고, 쓰기 쪽 오류는 다음 `write`나 `flush`가 알립니다.

TLS 1.3의 0-RTT 데이터(핸드셰이크가 끝나기 전에 클라이언트가 먼저 보내는 데이터)는 받지 않습니다. 0-RTT 데이터를 받도록 한 설정(`ServerConfig::max_early_data_size`가 0이 아닌 설정)을 주면, `TlsStream::server`는 스트림을 만들지 않고 `InvalidInput` 오류를 돌려줍니다.

컴파일되는 전체 예제는 `corgio::tls` 모듈 문서 첫머리에 있고(`cargo doc -p corgio --features aws-lc-rs --open`), 양쪽 TLS를 모두 쓰는 프록시는 `examples/redis_relay.rs`에 있습니다.

### rustls와 암호화 백엔드

`corgio`는 자기가 쓰는 rustls를 `corgio::tls::rustls`로 re-export합니다. `corgio::rt::tls`도 이 rustls를 씁니다. 설정(`ServerConfig`, `ClientConfig`)과 이름(`pki_types::ServerName`)은 이 버전의 것을 써야 합니다. 인증서와 키를 읽어 설정을 만드는 일은 사용자 코드가 맡습니다.

두 백엔드 모두 빌드할 때 C 컴파일러가 필요합니다. 백엔드 기능(`aws-lc-rs`, `ring`)이 하나만 켜져 있으면 `ServerConfig::builder()`와 `ClientConfig::builder()`가 그 백엔드를 씁니다. 둘 다 켜져 있거나, 백엔드 없이 `tls`만 켰으면, 프로그램이 `rustls::crypto::CryptoProvider::install_default`로 쓸 백엔드를 정해 두어야 합니다.

## 빌드와 테스트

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

`--workspace`로 빌드하면 예제가 켜는 기능(`rt`, `aws-lc-rs`, `tls12`, `logging`)이 `corgio`에도 켜집니다. 기능 조합마다 보려면 `-p corgio`에 기능을 골라 줍니다. CI가 도는 조합은 `.github/workflows/ci.yml`에 있습니다.

TLS 기능의 암호화 백엔드가 C로 되어 있어서 C 컴파일러가 있어야 합니다. 기능을 켜지 않고 `corgio`를 의존성으로 쓴다면 필요 없습니다. 다만 `corgio`의 테스트는 인증서를 만드는 dev-dependency(rcgen, aws-lc-rs) 때문에 기능을 켜지 않아도 C 컴파일러가 있어야 합니다. Windows에서는 aws-lc-rs 빌드에 NASM(어셈블러)도 필요합니다. NASM을 설치하지 않으려면 CI처럼 `AWS_LC_SYS_PREBUILT_NASM=1`을 주면 됩니다.

## 예제 실행

```sh
cargo run --release -p corgio-examples --example redis_relay -- \
    -pair 0.0.0.0:6380=127.0.0.1:6379 -threads 4 -connect-timeout-ms 5000 -idle-timeout-s 60 -stats
```

- `-pair LISTEN=TARGET[@SHARE]`: 여러 번 줄 수 있습니다. `-pair`를 하나 줄 때마다 각 스레드에 그룹이 하나씩 생기고, 그 대상의 연결은 그 그룹에 들어갑니다. `SHARE`는 그 그룹의 몫(1\~`MAX_SHARE`, 곧 10000)이고, 주지 않으면 `DEFAULT_SHARE`(100)입니다. 한 스레드에서 여러 대상의 연결에 일이 몰리면 스레드의 시간이 이 몫에 비례해 나뉩니다.
- `-connect-timeout-ms MS`: 대상과 연결할 때의 타임아웃입니다. 기본값은 5000입니다.
- `-idle-timeout-s S`: 어느 방향으로도 바이트가 오가지 않는 연결을 닫기까지의 시간입니다. 기본값은 0이고, 0이면 닫지 않습니다.
- `-stats`: 1초마다 스레드 수, 스레드별 연결 수, 초당 전달 횟수를 stderr에 찍습니다. 함께 찍히는 `handler_ms`는 그 1초 동안 `-pair`별로 연결을 처리하는 데 쓴 핸들러 시간(밀리초)을 모든 스레드에 걸쳐 더한 값이고, `handler_pct`는 그 비율입니다. 이 값은 예제의 핸들러가 호출마다 시계를 두 번 더 읽어 직접 잰 것이며, 런타임이 몫을 나눌 때 계산한 값이 아닙니다. 몫은 스레드마다 따로 나뉘므로, 스레드마다 연결 구성이 다르면 이 비율은 몫의 비율과 같지 않습니다.
- `-tls-cert FILE -tls-key FILE`: 클라이언트의 TLS를 이 프록시에서 받습니다. 인증서 체인과 개인 키의 PEM 파일이며, 둘을 함께 줍니다. 주지 않으면 클라이언트 쪽은 평문입니다.
- `-backend-tls -backend-ca FILE [-backend-name NAME]`: 대상에 TLS로 붙습니다. `-backend-ca`는 신뢰할 CA의 PEM 파일이며, 꼭 주어야 합니다. `-backend-name`은 대상의 인증서에서 확인할 이름이고, 주지 않으면 `TARGET`의 호스트 부분을 씁니다.
- `-balance fewest`: 수락한 연결을 등록된 소켓(클라이언트 쪽과 대상 쪽 모두)이 가장 적은 스레드에 맡깁니다. 주지 않으면 돌아가며 맡깁니다.

TLS를 켜면 `-connect-timeout-ms`는 대상과의 TCP 연결에 더해, 양쪽의 TLS 핸드셰이크가 끝날 때까지의 시간을 잽니다. 그 안에 다 맺어지지 않은 연결은 닫힙니다.

```sh
cargo run --release -p corgio-examples --example redis_relay -- \
    -pair 0.0.0.0:6380=redis.internal:6379 -threads 4 \
    -tls-cert server.crt -tls-key server.key -backend-tls -backend-ca ca.crt
```
