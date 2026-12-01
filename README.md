# dbcorgi-pool

코어마다 스레드를 하나씩 두고, 그 스레드가 연결의 일을 끝까지 처리하는 스레드 풀이다. dbcorgi Worker(DB 프록시)의 실행 구조로 쓰려고 만든다.

- **입출력**: [mio](https://github.com/tokio-rs/mio) 위에 이벤트 루프를 직접 만든다. 리눅스는 epoll, 맥은 kqueue를 쓴다.
- **상태**: 시험 단계다. 지금 코드는 구조를 재려고 만든 Redis 전달 프록시(`ownpool`)이고, 라이브러리 모양은 아직 아니다.
- **설계 문서**: dbcorgi 저장소의 `design/docs/engine-threading.md`

## 빌드와 실행

```sh
cargo build --release
./target/release/ownpool -pair 0.0.0.0:6380=127.0.0.1:6379 -groups 8 -threads 1 -wake never
```

`-groups N -threads 1 -wake never`가 정한 구조(스레드 N개, 스레드마다 이벤트 루프 하나)다. 스레드 여럿이 이벤트 루프 하나를 함께 쓰는 구성(`-threads`가 2 이상)과 깨우는 규칙(`-wake eager|acc|delay`)은 시험해 보고 버린 것으로, 곧 걷어 낸다.
