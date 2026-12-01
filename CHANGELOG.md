# Changelog

## Unreleased

실험용 프록시 바이너리(`ownpool`)를 걷어 내고 라이브러리의 뼈대를 세웠다.

### 있는 것

- `Builder`: 스레드 수(기본값은 `std::thread::available_parallelism`), 이벤트 버퍼 크기(기본 1024), 차례 예산(기본 64 KiB), 듣는 주소.
- `Runtime`: 스레드 N개를 시작할 때 모두 띄운다. 스레드마다 `mio::Poll` 하나와 이벤트 루프 하나가 있다. `stop`으로 멈추고 `join`으로 끝나기를 기다린다. 값을 버리면 멈추고 기다린다.
- `Handler`: 스레드마다 하나씩 그 스레드에서 만들어지고 그 스레드에서만 불린다. 맡겨진 연결(`accepted`), 준비 소식(`ready`), 청한 차례(`turn`), 메시지(`message`), 울린 타이머(`timer`), 연결 받기 오류(`accept_error`)를 받는다.
- `Context`: 소스 등록·관심 변경·등록 해제, 다음 차례 청하기, 타이머, 스레드 번호와 스레드 수, 차례 예산, 메시지 손잡이. 같은 소스를 두 번 등록하거나 번호와 맞지 않는 소스를 주면 오류를 돌려주고 아무것도 바꾸지 않는다.
- 타이머: 스레드마다 따로 있는, 한 번 울리는 타이머. `Context::set_timer`·`set_timer_after`로 걸고, `cancel_timer`로 취소하고, `reset_timer`로 기한을 옮긴다. 걸 때 준 값(`usize`)이 울릴 때 `Handler::timer`로 그대로 돌아온다. 번호(`TimerId`)는 울리거나 취소되면 다시 맞지 않는다. 기한 전에는 울리지 않고, 신호가 poll을 끊어도 밀리지 않는다. 일이 없는 스레드는 가장 가까운 기한까지만 자되 한 번에 100만 초보다 오래 자지는 않는다.
- `Id`: 등록 번호. 자리 번호와 세대로 이뤄져 등록을 푼 뒤에는 다시 맞지 않는다.
- `Handle`: 어느 스레드에서든 런타임의 스레드에 메시지를 보내고 런타임을 멈춘다. 소켓을 다른 스레드로 넘길 때도 이 길을 쓴다.
- 듣기 소켓: 받은 연결을 받은 순서대로 스레드에 돌아가며 맡긴다(`n % 스레드 수`). 파일 디스크립터 부족처럼 연결 하나에 그치지 않는 오류로 받지 못하면 0.5초 쉬었다가 다시 받는다. 새 연결이 더 오지 않아도 대기열의 연결이 받아진다. 받으려던 연결 하나에 그치는 오류(ECONNABORTED, ECONNRESET, ECONNREFUSED, EPERM, 리눅스가 accept로 돌려주는 그 연결의 네트워크 오류)는 건너뛰고 쉬지 않고 계속 받는다.
- TLS 크레이트 `dbcorgi-pool-tls`: 핸들러가 가진 논블로킹 소켓 위의 TLS 스트림 `TlsStream`. rustls의 준비 소식 기반 API 위에 얹었고, 런타임 크레이트 `dbcorgi-pool`이 기대는 것은 여전히 mio 하나다.
  - 서버 쪽(`TlsStream::server`)과 클라이언트 쪽(`TlsStream::client`). 평문으로 시작한 연결을 도중에 TLS로 넘길 때는 이미 읽어 버린 TLS 바이트를 `prefix`로 넘긴다. 만들지 못하면 `StartError`가 까닭과 함께 넘겨받은 소켓을 돌려준다. 0-RTT 데이터를 받게 한 설정(`max_early_data_size`가 0이 아니다)으로는 서버 쪽을 만들지 않는다.
  - `handshake`로 핸드셰이크를 막히지 않게 진행하고, `std::io::Read`와 `Write`로 평문을 읽고 쓴다. 읽기는 소켓과 같은 규칙(`WouldBlock`까지 읽거나 차례를 청한다)이고, 세션에 평문이 남아 있는데 `WouldBlock`을 돌려주지 않는다. 핸드셰이크가 끝나기 전의 읽기와 쓰기는 `NotConnected` 오류다.
  - 소켓이 받지 않아 세션에 남은 암호문은 `flush`가 내보내고, 그때 받아야 할 소식은 `interest`가 알려 준다. 남는 양은 `set_buffer_limit`(기본 64 KiB)으로 묶인다.
  - `close_write`는 `close_notify`와 그 앞의 암호문이 다 나간 뒤에 TCP FIN을 보낸다. 상대의 `close_notify`는 `read`의 `Ok(0)`이고, `close_notify` 없는 TCP 닫힘은 `UnexpectedEof` 오류다. `read`는 소켓의 쓰기 쪽 오류를 알리지 않고 읽은 것을 먼저 내준다. 쓰기 쪽 오류는 쓰는 호출이 알린다.
  - 핸드셰이크의 결과는 `connection`이 내주는 rustls 세션에서 읽는다. `into_parts`는 스트림을 소켓과 세션으로 나누고, 읽지 않은 평문과 못 보낸 암호문은 세션에 남는다. `close_write`를 어디까지 했는지는 남지 않는다.
  - 기능: `aws-lc-rs`(기본), `ring`, `tls12`(기본), `logging`(기본). rustls를 `dbcorgi_pool_tls::rustls`로 다시 내보낸다.
- 예제 `examples/redis_relay.rs`: Redis 바이트 전달 프록시. 연결 제한 시간(`-connect-timeout-ms`)과 유휴 제한 시간(`-idle-timeout-s`)이 있다. 유휴 제한 시간은 전달하는 명령마다 타이머를 건드리지 않는다. `-tls-cert`와 `-tls-key`로 클라이언트의 TLS를 받고, `-backend-tls`와 `-backend-ca`(그리고 `-backend-name`)로 대상에 TLS로 붙는다. TLS를 켜면 연결 제한 시간이 양쪽의 TLS 핸드셰이크까지 잰다. 연결이 오류로 끝나도 TLS 세션이 이미 받아 둔 암호문은 소켓으로 마저 내보낸 뒤에 닫는다.

### 없앤 것

- 스레드 여럿이 Poll 하나를 함께 쓰는 구성(`-groups`/`-threads`)과 깨우는 규칙(`-wake eager|acc|delay`). 재 보고 버린 것이다.
