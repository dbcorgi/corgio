//! 코어마다 스레드 하나, 스레드마다 이벤트 루프 하나인 완료(completion) 방식 런타임. 기본은 `mio` 위에서 돌고
//! (poll 길: Linux는 epoll, macOS는 kqueue, Windows는 IOCP), `uring` 기능을 켠 Linux에서는 io_uring 위에서도
//! 돈다(io_uring 길). 지원하는 대상은 포인터가 64비트인 Linux, macOS, Windows다. OS마다 다른 점은 아래
//! [플랫폼](#플랫폼)에 모았다.
//!
//! 공개 API에는 `mio`의 타입이 없다. 소켓은 런타임이 갖고 핸들러는 번호 [`Sock`]만 쥔다. 그래서 이 크레이트가
//! 쓰는 `mio`의 주 버전이 바뀌어도 공개 API는 그대로다.
//!
//! # 기능
//!
//! 기본으로 켜진 기능은 없다. 켜지 않으면 핸들러로 쓰는 코어 런타임만 있다.
//!
//! - `aws-lc-rs`, `ring`: TLS 스트림인 [`tls`] 모듈을 켜고 그 암호화 백엔드를 고른다. 둘 가운데 하나만
//!   켠다.
//! - `tls12`, `logging`: TLS 1.2와 `rustls`의 로그를 켠다. TLS 모듈을 켜지는 않는다.
//! - `tls`: 백엔드 없이 `tls` 모듈만 켠다. 백엔드는 프로그램이 정해 둔다(`tls` 모듈 문서).
//! - `uring`: io_uring 길(Linux 6.1 이상, `io-uring` 크레이트). 시작할 때 커널 판을 보고 시험 링을 만들어 쓸 수
//!   있는지 본다. multishot 받기가 깨움을 잃는 커널 버그가 고쳐진 판(6.1.175, 6.6.140, 6.12.86, 6.18.20,
//!   6.19.10 이상이거나 7.0 이상)에서만 쓴다.
//!   기본값 [`Io::Auto`]는 되면 io_uring 길을 고르고 표준 오류에 `corgio: io: io_uring`을, 안 되면 poll 길로
//!   내려가며 `corgio: io: poll (io_uring unavailable: <단계>: <이유>)`를 남긴다. 다른 OS에서 켜면 아무것도
//!   끌려오지 않고 poll 길만 있는 빌드와 같다.
//!
//! # 모델
//!
//! - 스레드 N개를 시작할 때 모두 만들고, 도는 동안 늘리거나 줄이지 않는다.
//! - 스레드는 자기 `Poll`(io_uring 길은 링) 하나를 혼자 쓰며 이벤트 루프 하나를 돈다. 스레드끼리 함께 쓰지
//!   않는다.
//! - 연결은 처음 맡은 스레드에서 끝까지 처리된다. 런타임이 연결을 다른 스레드로 옮기는 일(일 훔치기)은
//!   없다. 옮기려면 사용자가 [`Context::detach`]로 떼어 메시지에 실어 넘기고 [`Context::attach`]로 붙인다.
//! - 핸들러는 [`Context`]에 요청(받기, 보내기, 닫기 등)을 넣고, 런타임이 그 요청을 대신 해서 결과를
//!   [`Handler::completed`]에 넘긴다. 소켓은 런타임이 갖고, 핸들러는 번호 [`Sock`](자리 번호와 세대)만 쥔다.
//!   닫은 소켓의 번호는 죽고, 같은 자리가 다시 쓰여도 세대가 달라 옛 번호로는 새 소켓을 건드리지 못한다.
//! - 받은 바이트와 보낼 바이트는 런타임의 버퍼 [`Buf`]로 오간다. 버퍼 하나의 크기와 스레드마다의 버퍼 메모리는
//!   설정이다([`Builder::buffer_size`], [`Builder::buffer_memory`]). 기본은 16 KiB짜리 8192개(128 MiB)다.
//! - 요청에는 사용자 토큰(`0..=`[`MAX_TOKEN`])을 싣는다. 런타임은 뜻을 모르고 완료와 함께 그대로 돌려준다.
//! - 한 바퀴의 일에는 상한이 있다. 소켓 하나는 루프 한 바퀴에 한 번 읽고(버퍼 하나, 직전 읽기가 버퍼를 꽉
//!   채웠으면 [`Builder::read_size`]만큼 버퍼 여러 개), 한 바퀴에 전하는 완료는 256개까지다(io_uring 길은 다르다.
//!   아래 「길에 따라 달라지는 것」 3번).
//! - 소켓은 그룹([`Group`])에 넣을 수 있고, 그룹마다 몫이 있다. 받기가 걸린 그룹이 둘 이상이면 받는
//!   바이트를 몫에 비례해 나누고, 하나 이하이면 나누지 않는다. 그룹을 만들지 않으면 모든 소켓이 기본 그룹
//!   하나에 있다([`Context`]의 「그룹과 몫」).
//! - 타이머는 스레드마다 따로 있고, 건 스레드에서만 울린다([`Context::set_timer`]).
//! - 일이 없는 스레드는 Poll(io_uring 길은 `io_uring_enter`)에서 잔다. 헛돌지 않고, 주기적으로 깨지도 않는다.
//!   걸어 둔 타이머가 있으면 가장 가까운 기한까지만 잔다.
//!   다만 실제 메모리가 붙은 버퍼가 4 MiB를 넘는 동안에는 10초마다 한 번 깨어 쓰지 않는 메모리를 살피고, 돌려줄
//!   것이 있는 동안에는 10 ms마다 깬다. 4 MiB 이하로 내려가면 다시 깨지 않는다([`Builder::buffer_memory`]).
//!
//! 어느 길로 도는지(poll 길: epoll·kqueue·IOCP 위에서 런타임이 읽고 쓰는 길, io_uring 길: 요청을 링에 넣고
//! 커널이 끝낸 결과를 거두는 길)는 [`Builder::io`]로 고르고 [`Runtime::io`]로 안다. 두 길의 동작 약속은 같다.
//! 다른 것은 아래 「길에 따라 달라지는 것」에 있다.
//!
//! # 길에 따라 달라지는 것
//!
//! 1. **연결 분배.** poll 길은 리슨 소켓을 맡은 스레드가 수락해 [`Balance`]대로 넘긴다. io_uring 길은 스레드마다
//!    같은 주소에 SO_REUSEPORT 리슨 소켓을 열고 커널이 나눈다(`Balance`를 쓰지 않는다).
//! 2. **수락 재시도.** 두 길 모두 수락이 실패하면 0.5초 쉬었다가 다시 수락한다.
//! 3. **한 바퀴의 받기.**
//!    - 흐름 있는 그룹이 하나 이하: poll 길은 소켓마다 한 번 읽기(버퍼 하나, 직전 읽기가 꽉 찼으면
//!      `read_size / buffer_size`개)다. io_uring 길은 그 그룹 묶음에 채운 만큼(지난 바퀴에 쓴 만큼, 묶음이 비면
//!      두 배로, 256개까지)이고, 한 소켓이 한 바퀴에 그 묶음의 버퍼를 여러 개 받을 수 있다.
//!    - 둘 이상: poll 길은 바퀴당 512 KiB까지 읽은 바이트를 매긴다. io_uring 길은 바퀴당 버퍼
//!      `512 KiB / buffer_size`개(기본 32개)까지 채운 버퍼 수를 매긴다. 버퍼 하나에 버퍼 크기보다 적게 담길 수
//!      있어 바이트는 상한만 지켜진다. 받기가 걸렸고 지난 바퀴에 쓴 것이 없는 그룹 묶음에는 이 예산 밖으로 대기용
//!      버퍼 1개를 둔다(쉬던 그룹의 짧은 요청이 예산을 기다리지 않는다). 예산이 다해 못 채운 묶음은 대기용을
//!      받지 않는다.
//!    - io_uring 길에서 그룹 묶음에 넣어 둔 버퍼는 그 묶음으로 걸린 받기가 모두 끝나면(취소, 닫기, EOF) 바퀴
//!      끝에 공용 풀로 돌아온다. 다만 INC(7번)에서 커널이 이어 쓰던 버퍼는 그 그룹의 다음 받기가 이어 쓰도록
//!      묶음에 남는다(묶음마다 많아야 하나, 그룹을 없애면 돌아온다).
//! 4. **그룹 수.** io_uring 길은 스레드마다 만들 수 있는 그룹이 65535개다(기본 그룹 따로, 그룹마다 받기 묶음
//!    하나). 그 이상의 [`Context::create_group`]은 [`OutOfMemory`](std::io::ErrorKind::OutOfMemory)다. 받기가
//!    걸린 그룹마다 대기용 버퍼를 1개 쥐므로, 동시에 받기가 걸린 그룹 수는 스레드의 버퍼 수를 넘을 수 없다(넘는
//!    그룹의 받기는 `ENOBUFS`로 끝난다). poll 길은 한도가 없다.
//! 5. **한 번에 읽는 바이트**([`Builder::read_size`]). poll 길에서만 소켓마다 효과가 있다. io_uring 길은 커널이
//!    그룹 묶음에서 버퍼를 고르고 multishot 받기 하나가 묶음에 있는 만큼 이어 받으므로, 소켓마다 한 번에 받는
//!    버퍼 수를 정할 수 없다.
//! 6. **메모리 돌려주기**([`Builder::buffer_memory`]). Linux는 두 길 모두 쓰지 않는 버퍼의 메모리를
//!    `MADV_DONTNEED`로 OS에 돌려준다(테스트가 확인한다). macOS는 `MADV_FREE_REUSABLE`로 돌려준다. 줄어드는 것은
//!    Activity Monitor가 보여 주는 메모리(phys_footprint)이고, `ps`의 RSS는 줄지 않는다. Windows는 버퍼를 버릴
//!    뿐이고, 그 메모리가 OS에 돌아가는지는 재지 않았다. 페이지가 버퍼보다 큰 스레드(예: 64 KiB 페이지 커널에
//!    16 KiB 버퍼)는 돌려주지 않는다. 돌려주기가 실패하면(예: `mlockall`로 잠긴 프로세스) 그 스레드는 더 돌려주지
//!    않는다(`logging` 기능이 켜져 있으면 표준 오류에 한 줄을 남긴다).
//! 7. **받기 버퍼 이어 쓰기(INC).** io_uring 길은 스레드마다 처음 한 번 받기 묶음을 `IOU_PBUF_RING_INC`(Linux
//!    6.12 이상)로 등록해 보고, 되면 커널이 버퍼 하나를 여러 받기에 이어 쓴다. 그때 받은 [`Buf`]는 버퍼의 한
//!    조각이고 더 채울 수 없으며, 버퍼는 그 조각이 모두 돌아오고 커널이 다 쓴 뒤에 공용 풀로 돌아간다. 그룹
//!    한도와 [`BufferStats::held`]는 조각이 아니라 버퍼 수로 센다. 안 되면 받기마다 버퍼 하나를 쓴다(`logging`
//!    기능이 켜져 있으면 표준 오류에 한 줄). 끄는 설정은 없으므로 INC 없는 길은 6.11 이하 커널에서만 시험된다.
//!    poll 길은 늘 읽기마다 버퍼 하나다.
//!
//! 두 길 모두 받기와 [`Context::alloc`]이 같은 공용 풀을 쓰고, [`Context::free_buffers`]는 공용 풀의 빈 버퍼
//! 수다(io_uring 길은 그룹 묶음에 넣어 둔 버퍼를 빼고 센다).
//!
//! 이 밖에 io_uring 길에서 다른 것:
//!
//! - **맺기 실패.** poll 길은 `connect(2)`를 그 자리에서 불러, 그 자리에서 실패하면 죽은 번호를 돌려준다.
//!   io_uring 길은 소켓 만들기만 그 자리에서 하므로, 맺기 실패는 살아 있는 번호의 `Done(Err)`로 온다.
//! - **완료의 차례.** 한 바퀴 안의 완료는 커널이 낸 차례로 온다. poll 길처럼 「수락이 읽기보다 먼저」가 아니다.
//! - **수락 한도.** io_uring의 accept는 파일 디스크립터 한도(RLIMIT_NOFILE)를 요청을 걸 때 읽어 둔다. 런타임을
//!   띄운 뒤에 한도를 낮추면 수락에는 옛 한도가 쓰인다.
//! - **받기 취소.** [`Context::cancel_recv`] 뒤에도 취소가 커널에 닿기 전에 받은 데이터가 옛 받기의 완료로 올
//!   수 있다.
//! - **떼어 내기.** [`Context::detach`]는 받기를 취소한 직후나 [`Context::shutdown_write`] 직후에도
//!   [`ResourceBusy`](std::io::ErrorKind::ResourceBusy)다. 취소한 받기는 마지막 완료가 올 때까지, 쓰기 닫기는
//!   그 완료가 올 때까지 걸린 요청이다. poll 길은 둘 다 그 자리에서 끝나므로 곧바로 떼어 낼 수 있다.
//! - **받기 묶음 다시 등록 실패.** 받기가 모두 끝난 그룹 묶음의 버퍼를 거둔 뒤 묶음을 다시 등록하지 못하면(커널
//!   메모리 할당 실패) 그 스레드가 그 오류로 끝나고 런타임 전체가 멈춘다([`Runtime::join`]이 그 오류를
//!   돌려준다).
//!
//! 취소된 요청의 오류는 OS의 `ECANCELED`(Windows에서는 `ERROR_OPERATION_ABORTED`)이고, 버퍼가 모자라 끝난
//! 받기의 오류는 `ENOBUFS`(Windows에서는 `WSAENOBUFS`)다. [`std::io::Error::raw_os_error`]로 견준다. 닫았거나
//! 떼어 낸 [`Sock`]으로 한 요청은 패닉하지 않고 [`NotFound`](std::io::ErrorKind::NotFound)로 끝난다.
//!
//! # 쓰는 법
//!
//! [`Handler`]를 구현하고 [`Builder`]로 런타임을 띄운다. 핸들러는 스레드마다 하나씩, 그 스레드에서
//! 만들어지고 그 스레드에서만 불린다. 그래서 핸들러의 상태는 `Send`일 필요도, 잠글 필요도 없다.
//!
//! # 전달에 대한 약속
//!
//! - 요청마다 마지막 완료가 꼭 하나 온다: `more`가 거짓인 [`Completion::Recv`], 또는 [`Completion::Sent`],
//!   [`Completion::Done`].
//! - 완료는 요청 메서드가 돌아간 뒤에 전해진다. 요청 메서드 안에서 핸들러가 다시 불리는 일은 없다.
//! - 루프 한 바퀴에 전하는 완료는 256개까지이고, 남은 것은 기다리지 않고 다음 바퀴에 전한다. 기한이 된
//!   타이머, 메시지, 멈춤은 완료가 아무리 쌓여도 밀리지 않는다.
//!
//! 스레드 사이의 일은 [`Handle::send`]로 보내는 메시지로 한다. 아래는 소켓 없이 메시지만 주고받는
//! 가장 작은 예다. 연결을 수락해 처리하는 예는 저장소의 `README.md`와 `examples/redis_relay.rs`에 있다.
//!
//! ```
//! use corgio::{Builder, Completion, Context, Handler, Sock};
//! use std::sync::mpsc;
//! use std::time::Duration;
//!
//! /// 받은 수를 자기 스레드 번호와 함께 런타임 밖으로 돌려주는 핸들러.
//! struct Reply(mpsc::Sender<(usize, u32)>);
//!
//! impl Handler for Reply {
//!     type Message = u32;
//!
//!     // 리슨 소켓이 없으므로 연결도 요청도 오지 않는다.
//!     fn accepted(&mut self, _cx: &mut Context<'_, u32>, _listener: usize, _sock: Sock) {}
//!
//!     fn completed(&mut self, _cx: &mut Context<'_, u32>, _token: u64, _completion: Completion) {}
//!
//!     fn message(&mut self, cx: &mut Context<'_, u32>, number: u32) {
//!         self.0.send((cx.thread(), number)).unwrap();
//!     }
//! }
//!
//! # fn main() -> std::io::Result<()> {
//! let (tx, rx) = mpsc::channel();
//! // 함수는 스레드마다 한 번씩 불려 그 스레드의 핸들러를 만든다.
//! let runtime = Builder::new().threads(2).start(move |_cx| Reply(tx.clone()))?;
//!
//! runtime.handle().send(1, 7).unwrap();
//! assert_eq!(rx.recv_timeout(Duration::from_secs(10)).unwrap(), (1, 7));
//!
//! runtime.stop();
//! runtime.join()
//! # }
//! ```
//!
//! # 플랫폼
//!
//! Linux, macOS, Windows에서 테스트한다. 포인터가 64비트가 아닌 대상과, 유닉스도 Windows도 아닌 대상에서는
//! 컴파일되지 않는다. 그 밖의 유닉스에서는 컴파일되지만 테스트하지 않는다. 아래는 OS마다 다른 점이다.
//! 여기에 없는 것은 세 OS에서 같다.
//!
//! | | Linux | macOS | Windows |
//! |---|---|---|---|
//! | `mio`가 쓰는 것 | epoll | kqueue | IOCP. 소켓의 준비 이벤트는 `mio`가 그 위에서 흉내 낸다 |
//! | Poll에서 기다릴 시간 | 밀리초로 올림한다 | 그대로 쓴다 | 밀리초로 올림하고, 시스템 타이머의 눈금(보통 15.6밀리초)에 맞춰 깬다 |
//! | 수락에 실패한 연결 | 대기열에 남는다 | OS가 버린다 | 확인하지 못했다 |
//! | 신호가 Poll을 끊는 일 | 있다 | 있다 | 없다 |
//! | io_uring 길 | `uring` 기능, 커널 6.1.175·6.6.140·6.12.86·6.18.20·6.19.10 이상이나 7.0 이상 | 없다 | 없다 |
//!
//! - **준비 이벤트.** Windows에서 `mio`는 소켓의 읽기나 쓰기가 `WouldBlock`을 돌려줄 때마다 등록된 방향을
//!   모두 다시 켜므로, 막힌 쪽을 그 방향의 이벤트가 오기 전에 다시 해 보면 헛돈다. 소켓을 읽고 쓰는 것은
//!   런타임이므로 이 규칙은 런타임이 지킨다. 핸들러가 지킬 것은 없다.
//! - **타이머.** 어느 OS에서든 기한 전에는 울리지 않는다. 늦는 폭이 다르다. 일이 없는 스레드는 Poll에서
//!   기한까지 자는데, Linux는 1밀리초 미만을 올림한 만큼, Windows는 시스템 타이머의 눈금만큼(보통
//!   15.6밀리초까지) 늦게 깬다.
//! - **쓰기가 막히는 때.** Windows의 논블로킹 쓰기는 소켓의 보내는 버퍼(`SO_SNDBUF`)보다 훨씬 많이 받아
//!   줄 수 있다. 테스트에서 버퍼를 4 KiB로 줄인 소켓이 읽지 않는 상대에게 40 KiB를 한 번에 받았다. 그래서
//!   Windows에서는 보내는 버퍼의 크기가 상대가 읽지 않을 때 커널에 쌓이는 양의 상한이 아니다.
//! - **거절된 연결.** 리슨하는 곳이 없는 포트로 논블로킹 연결을 맺으면, Windows에서는 거절이 3초쯤 뒤에야
//!   드러났다(CI에서 본 값이다). 연결 제한 시간이 그보다 짧은 핸들러는 Windows에서 "거절"이 아니라
//!   "시간 초과"로 끝난다.
//! - **수락 오류.** 연결 하나에 그치는 것으로 보고 쉬지 않고 넘어가는 오류([`Handler::accept_error`]가
//!   불리지 않는 오류)가 OS마다 다르다. Linux와 macOS에서는 ECONNABORTED, ECONNRESET, ECONNREFUSED,
//!   EPERM과 Linux가 accept로 돌려주는 그 연결의 네트워크 오류이고, Windows에서는 WSAECONNRESET,
//!   WSAECONNABORTED, WSAECONNREFUSED다.
//! - **오류 번호.** `std::io::Error::raw_os_error`의 값은 OS마다 다르다. `ErrorKind`로 견준다. 취소와 버퍼
//!   부족의 번호는 위에 적었다.
//! - **io_uring.** `uring` 기능을 켠 Linux 6.1 이상에서만 있다. 그 가운데 multishot 받기가 깨움을 잃는 커널
//!   버그가 고쳐지지 않은 판과, seccomp가 io_uring을 막는 환경(Docker의 기본 프로필 등)에서는 [`Io::Auto`]가
//!   poll 길로 내려가며 표준 오류에 한 줄을 남긴다.
//! - **CPU 고정.** [`Placement::Cpus`]와 [`Placement::Auto`]로 스레드를 CPU에 고정하는 것은 Linux와
//!   Windows에서만 된다. macOS에서는 스레드가 고정되지 않은 채로 돈다. CPU 번호를 매기는 법도 OS마다
//!   다르다([`Placement`]). [`Placement::Auto`]는 CPU 배치를 Linux에서는 sysfs(`/sys/devices/system`)에서,
//!   Windows에서는 `GetLogicalProcessorInformationEx`로 읽는다. 이 크레이트에서 `unsafe` 코드는 고정과
//!   CPU 배치 읽기에 쓰는 OS 호출, Linux·macOS 버퍼 메모리(`src/mem.rs`: mmap, `madvise`), 그리고 `uring` 기능의
//!   `src/uring`(받기 묶음의 mmap, 링 제출, 커널이 준 fd 받기, eventfd 읽고 쓰기)에만 있다.

#![deny(unsafe_code)]
#![warn(missing_docs)]

#[cfg(not(any(unix, windows)))]
compile_error!("corgio supports Unix (epoll, kqueue) and Windows (IOCP) only");

mod affinity;
mod buf;
mod builder;
mod flows;
mod handle;
mod handler;
mod listen;
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[allow(unsafe_code)]
mod mem;
mod poll;
mod release;
mod runtime;
mod shares;
mod slab;
mod sock;
mod timers;
#[cfg(feature = "tls")]
pub mod tls;
mod topology;
#[cfg(all(target_os = "linux", feature = "uring"))]
#[allow(unsafe_code)]
mod uring;

pub use buf::{Buf, BufferStats, Buffers};
pub use builder::{Balance, Builder, Io, Numa, Placement};
pub use handle::{Handle, SendError};
pub use handler::{Completion, Context, Handler};
pub use runtime::Runtime;
pub use shares::{Group, DEFAULT_SHARE, MAX_SHARE};
pub use sock::{Sock, MAX_TOKEN};
pub use timers::TimerId;

// README의 예제를 문서 테스트로 컴파일하고 실행해, 코드와 어긋나지 않게 한다.
#[cfg(doctest)]
#[doc = include_str!("../../README.md")]
struct ReadmeDoctests;
