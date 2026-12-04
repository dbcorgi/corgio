//! 파일 디스크립터가 모자라 연결을 수락하지 못한 뒤에는, 새 연결이 더 오지 않아도 런타임이 잠깐 쉬었다가
//! 스스로 다시 수락한다.
//!
//! 수락에 실패한 그 연결이 어떻게 되는지는 OS마다 다르다. Linux는 연결을 대기열에 그대로 두므로
//! 디스크립터가 생기면 모든 연결이 수락된다. macOS는 연결을 대기열에서 꺼낸 뒤에 디스크립터를 잡고,
//! 잡지 못하면 그 연결을 닫는다(xnu `bsd/kern/uipc_syscalls.c`의 accept: "Don't put this back on the
//! socket like we used to, that just causes the client to spin. Drop the socket."). 그래서 macOS에서는
//! 수락에 실패할 때마다 연결 하나가 끊기고, 대기열에 남아 있던 나머지가 수락된다. 어느 쪽이든 런타임이
//! 스스로 다시 수락하지 않으면 남은 연결은 영영 수락되지 않는다.
//!
//! 이 테스트는 프로세스의 파일 디스크립터 한도를 낮춘다. 테스트 파일마다 프로세스가 따로이므로, 다른 테스트에
//! 번지지 않도록 이 파일에는 테스트를 하나만 둔다.

// 유닉스에서만 한다. Windows에는 프로세스가 스스로 낮출 수 있는 소켓 핸들 한도가 없어, 수락이 자원 부족으로
// 실패하는 상황을 테스트에서 만들 수 없다. 쉬었다가 다시 수락하는 길(재시도 타이머)은 OS를 가리지 않는
// 코드라 Linux와 macOS의 이 테스트가 보고, Windows에서 어느 오류가 쉬는 쪽인지는 `src/listen.rs`의 테스트가 본다.
#![cfg(unix)]

use corgio::{Buf, Builder, Completion, Context, Handler, Io, Sock};
use std::fs::File;
use std::io::{self, ErrorKind, Read};
use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(10);

// 대기열에 쌓아 둘 연결 수. macOS에서는 수락에 실패할 때마다 하나씩 줄어드므로 넉넉히 둔다.
const CLIENTS: usize = 16;

// 닫기 요청의 토큰에 더하는 비트. 보내기 토큰(연결 자리)과 겹치지 않는다.
const CLOSE: u64 = 1 << 40;

// 맡은 연결에 인사를 보내고 닫는 핸들러. 수락 오류는 테스트에 알리고, 메시지를 받으면 답한다.
struct Greeter {
    errors: mpsc::Sender<io::Error>,
    replies: mpsc::Sender<()>,
    // 보내는 중인 연결과 그 버퍼. 자리 번호가 보내기 토큰이다.
    sending: Vec<Option<(Sock, Buf)>>,
}

impl Handler for Greeter {
    type Message = ();

    fn accepted(&mut self, cx: &mut Context<'_, ()>, _listener: usize, sock: Sock) {
        let mut buf = cx.alloc().expect("a free buffer");
        cx.spare(&mut buf)[..2].copy_from_slice(b"hi");
        buf.fill(2);
        let token = self.sending.len() as u64;
        cx.send(sock, &buf, token);
        self.sending.push(Some((sock, buf)));
    }

    fn accept_error(&mut self, _cx: &mut Context<'_, ()>, listener: usize, error: io::Error) {
        assert_eq!(listener, 0);
        self.errors.send(error).unwrap();
    }

    fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
        if token & CLOSE != 0 {
            return;
        }
        let (sock, buf) = self.sending[token as usize].take().unwrap();
        let Completion::Sent(result) = completion else {
            panic!("expected Sent, got {completion:?}");
        };
        assert_eq!(result.unwrap(), 2);
        cx.release(buf);
        cx.close(sock, token | CLOSE);
    }

    fn message(&mut self, _cx: &mut Context<'_, ()>, _ping: ()) {
        self.replies.send(()).unwrap();
    }
}

// 런타임에 연결한다. 연결, 읽기, 쓰기에 모두 제한 시간이 걸려 있어, 넘기면 그 호출이 오류로 끝난다.
fn connect(addr: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect_timeout(&addr, TIMEOUT).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(TIMEOUT)).unwrap();
    stream
}

// 이 프로세스가 열어 둘 수 있는 파일 디스크립터 수의 한도(soft limit)를 낮춘다.
fn lower_fd_limit(limit: libc::rlim_t) {
    let mut current = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit은 넘겨받은 구조체에 값을 쓸 뿐이고, 포인터는 살아 있는 지역 변수를 가리킨다.
    let read = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut current) };
    assert_eq!(read, 0);
    current.rlim_cur = limit.min(current.rlim_max);
    // SAFETY: setrlimit은 넘겨받은 구조체를 읽을 뿐이고, 포인터는 살아 있는 지역 변수를 가리킨다.
    let written = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &current) };
    assert_eq!(written, 0);
}

// 클라이언트가 본 연결의 끝.
#[derive(Debug, PartialEq)]
enum Outcome {
    // 런타임이 수락해서 인사를 보냈다.
    Greeted,
    // 수락되지 못하고 끊겼다(OS가 버렸다).
    Dropped,
}

fn outcome(mut client: TcpStream) -> Outcome {
    let mut reply = Vec::new();
    match client.read_to_end(&mut reply) {
        Ok(_) if reply == b"hi" => Outcome::Greeted,
        Ok(_) if reply.is_empty() => Outcome::Dropped,
        Err(error) if error.kind() == ErrorKind::ConnectionReset && reply.is_empty() => {
            Outcome::Dropped
        }
        // 제한 시간까지 아무 일도 없었다면 연결이 대기열에 남은 채 수락되지 않은 것이다.
        other => panic!("client saw {other:?} after {reply:?}"),
    }
}

#[test]
fn accepting_resumes_after_running_out_of_file_descriptors() {
    let (errors, error_reports) = mpsc::channel();
    let (replies, reply_reports) = mpsc::channel();
    // poll 전용: io_uring의 accept는 파일 디스크립터 한도(RLIMIT_NOFILE)를 요청을 걸 때 읽어 둔다(커널
    // `io_accept_prep`의 `accept->nofile`). 런타임이 multishot accept를 건 뒤에 한도를 낮추는 이 테스트에서는
    // 수락이 옛 한도로 계속 되므로 EMFILE이 나지 않는다.
    let runtime = Builder::new()
        .io(Io::Poll)
        .threads(1)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| Greeter {
            errors: errors.clone(),
            replies: replies.clone(),
            sending: Vec::new(),
        })
        .unwrap();
    let addr = runtime.local_addrs()[0];
    // 스레드가 루프를 돌기 시작할 때까지 기다린다. `start`는 스레드가 자리를 다 잡기 전에 돌아오고, 스레드는
    // 루프에 들기 전에 디스크립터를 하나 더 연다(Poll 등록 창구의 복제). 그 전에 디스크립터를 다 써 버리면 스레드가
    // 그 자리에서 오류로 끝난다.
    runtime.handle().send(0, ()).unwrap();
    reply_reports.recv_timeout(TIMEOUT).unwrap();

    // 클라이언트 소켓 몫으로 디스크립터를 따로 쥐어 두고, 남은 디스크립터를 모두 써 버린다.
    lower_fd_limit(64);
    let mut spares: Vec<File> = (0..CLIENTS)
        .map(|_| File::open("/dev/null").unwrap())
        .collect();
    let mut fillers = Vec::new();
    loop {
        match File::open("/dev/null") {
            Ok(file) => fillers.push(file),
            Err(error) => {
                assert_eq!(error.raw_os_error(), Some(libc::EMFILE));
                break;
            }
        }
    }
    // 먼저 연결 하나만 대기열에 넣는다. 쥐어 둔 디스크립터 하나를 놓고 그 자리에 클라이언트 소켓을
    // 만들므로, 연결이 대기열에 들어가는 순간에 프로세스에 남는 디스크립터는 없다.
    let exhausted_at = Instant::now();
    let mut clients = Vec::with_capacity(CLIENTS);
    drop(spares.pop());
    clients.push(connect(addr));

    // 연결은 대기열에 들어갔지만 런타임에는 그것을 수락할 디스크립터가 없다.
    let error = error_reports.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(error.raw_os_error(), Some(libc::EMFILE));

    // 런타임은 이제 0.5초 동안 이 리슨 소켓에서 수락하지 않는다. 그사이에 나머지 연결을 대기열에 쌓는다.
    // 이 순서를 지켜야 한다. 런타임이 처음 수락해 보는 때와 겹치면, 디스크립터 하나를 놓고 클라이언트
    // 소켓을 만드는 사이에 런타임이 그 디스크립터로 연결을 수락해 버릴 수 있다.
    while let Some(spare) = spares.pop() {
        drop(spare);
        clients.push(connect(addr));
    }

    // 모자란 동안에는 0.5초마다 한 번씩만 다시 수락해 본다. 새 연결이 오지 않아도 다시 수락해 보고,
    // 그렇다고 헛돌며 오류를 쏟아 내지는 않는다.
    thread::sleep(Duration::from_millis(1200));
    let retries = error_reports.try_iter().count();
    let at_most = (exhausted_at.elapsed().as_millis() / 500) as usize + 1;
    assert!((1..=at_most).contains(&retries), "{retries} retries");

    // 디스크립터를 돌려준다. 새 연결도, 리슨 소켓의 새 이벤트도 없다. 런타임이 스스로 대기열의 연결을 수락해야 한다.
    drop(fillers);
    let outcomes: Vec<Outcome> = clients.into_iter().map(outcome).collect();
    let greeted = outcomes.iter().filter(|o| **o == Outcome::Greeted).count();
    let dropped = outcomes.len() - greeted;
    // 디스크립터를 돌려주기 직전에 한 번 더 실패했을 수 있다.
    let failures = 1 + retries + error_reports.try_iter().count();

    // Linux는 수락에 실패해도 연결이 대기열에 남으므로 모두 수락된다.
    #[cfg(target_os = "linux")]
    assert_eq!((greeted, dropped), (CLIENTS, 0), "{failures} failures");
    // macOS는 수락에 실패할 때마다 OS가 그 연결 하나를 닫는다. 런타임이 잃는 연결은 그것뿐이어야 하고,
    // 나머지는 모두 수락돼야 한다(수락되지도 끊기지도 않은 연결이 있으면 위의 `outcome`이 실패한다).
    // 실패마다 꼭 하나가 끊긴다는 것은 OS의 일이라 등식으로 못박지 않는다.
    #[cfg(target_os = "macos")]
    assert!(
        dropped <= failures,
        "{dropped} dropped, {failures} failures"
    );
    assert_eq!(greeted + dropped, CLIENTS);
    assert!(greeted >= 1);

    runtime.stop();
    runtime.join().unwrap();
}
