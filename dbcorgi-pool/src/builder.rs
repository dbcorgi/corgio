//! 런타임의 설정.

use crate::handler::{Context, Handler};
use crate::runtime::{Config, Runtime};
use std::io;
use std::net::SocketAddr;
use std::thread;

const DEFAULT_EVENT_CAPACITY: usize = 1024;
const DEFAULT_TURN_BUDGET: usize = 64 * 1024;

/// 런타임의 설정을 모아 [`start`](Builder::start)로 런타임을 띄운다.
#[derive(Clone, Debug)]
pub struct Builder {
    threads: Option<usize>,
    event_capacity: usize,
    turn_budget: usize,
    listen: Vec<SocketAddr>,
}

impl Builder {
    /// 기본 설정: 스레드 수는 [`std::thread::available_parallelism`], 이벤트 버퍼는 1024개,
    /// 차례 예산은 64 KiB, 듣기 소켓은 없음.
    pub fn new() -> Builder {
        Builder {
            threads: None,
            event_capacity: DEFAULT_EVENT_CAPACITY,
            turn_budget: DEFAULT_TURN_BUDGET,
            listen: Vec::new(),
        }
    }

    /// 스레드 수. 스레드는 시작할 때 모두 만들어지고, 도는 동안 늘거나 줄지 않는다.
    pub fn threads(mut self, threads: usize) -> Builder {
        self.threads = Some(threads);
        self
    }

    /// 스레드가 Poll에서 한 번에 받는 이벤트 수의 상한. 넘치는 이벤트는 다음 바퀴에 받는다.
    pub fn event_capacity(mut self, events: usize) -> Builder {
        self.event_capacity = events;
        self
    }

    /// 차례 예산: 한 번의 핸들러 호출에서 한 연결이 처리할 바이트 수의 상한.
    /// 핸들러는 [`Context::turn_budget`]으로 읽어 스스로 지킨다.
    pub fn turn_budget(mut self, bytes: usize) -> Builder {
        self.turn_budget = bytes;
        self
    }

    /// 이 주소에서 TCP 연결을 받는다. 여러 번 부르면 듣기 소켓이 그만큼 생기고, 부른 순서(0부터)가
    /// [`Handler::accepted`]에 오는 듣기 소켓 번호다.
    ///
    /// 런타임이 `n`번째(0부터, 듣기 소켓을 통틀어 센다)로 받은 연결은 `n % 스레드 수`번 스레드에 맡겨진다.
    pub fn listen(mut self, addr: SocketAddr) -> Builder {
        self.listen.push(addr);
        self
    }

    /// 스레드를 띄워 런타임을 시작한다.
    ///
    /// `factory`는 스레드마다 그 스레드에서 한 번씩 불려 그 스레드의 핸들러를 만든다. 그래서 핸들러는
    /// `Send`가 아니어도 된다. `factory`가 받는 [`Context`]로 스레드 번호를 알 수 있고, 처음부터 필요한
    /// 소스를 등록할 수도 있다. 이 함수는 `factory`가 다 불리기를 기다리지 않고 돌아온다.
    ///
    /// # Errors
    ///
    /// 스레드 수·이벤트 버퍼·차례 예산이 0이면 [`InvalidInput`](io::ErrorKind::InvalidInput)을 돌려준다.
    /// 스레드 수를 알아내지 못했거나, Poll을 만들지 못했거나, 주소에 묶지 못했거나, 스레드를 띄우지
    /// 못했으면 그 오류를 돌려준다. 오류를 돌려줄 때 남아 있는 스레드는 없다.
    pub fn start<H, F>(self, factory: F) -> io::Result<Runtime<H::Message>>
    where
        H: Handler + 'static,
        F: Fn(&mut Context<'_, H::Message>) -> H + Send + Sync + 'static,
    {
        let threads = match self.threads {
            Some(threads) => threads,
            None => thread::available_parallelism()?.get(),
        };
        for (name, value) in [
            ("threads", threads),
            ("event_capacity", self.event_capacity),
            ("turn_budget", self.turn_budget),
        ] {
            if value == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{name} must be at least 1"),
                ));
            }
        }
        let config = Config {
            threads,
            event_capacity: self.event_capacity,
            turn_budget: self.turn_budget,
            listen: self.listen,
        };
        Runtime::start(config, factory)
    }
}

impl Default for Builder {
    fn default() -> Builder {
        Builder::new()
    }
}
