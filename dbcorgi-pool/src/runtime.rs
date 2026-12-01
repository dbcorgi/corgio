//! 스레드를 띄우고, 멈추고, 끝나기를 기다린다.

use crate::driver::{self, Driver};
use crate::handle::Handle;
use crate::handler::{Context, Handler};
use crate::net::{self, Listener};
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::panic;
use std::sync::Arc;
use std::thread::{self, JoinHandle};

/// 런타임을 띄우는 데 쓰는, 검사를 마친 설정. 값은 모두 1 이상이다.
pub(crate) struct Config {
    pub(crate) threads: usize,
    pub(crate) event_capacity: usize,
    pub(crate) turn_budget: usize,
    pub(crate) listen: Vec<SocketAddr>,
}

/// 돌고 있는 런타임. [`Builder::start`](crate::Builder::start)가 만든다.
///
/// 스레드 수는 시작할 때 정해지고 바뀌지 않는다. 값을 버리면 런타임을 멈추고 모든 스레드가 끝날 때까지
/// 기다린다.
pub struct Runtime<M> {
    handle: Handle<M>,
    threads: Vec<JoinHandle<io::Result<()>>>,
    local_addrs: Vec<SocketAddr>,
}

// 스레드가 어떻게 끝나든(멈춤, Poll 오류, 핸들러 패닉) 런타임 전체를 멈춘다. 한 스레드만 죽고 나머지가
// 도는 상태로는 남지 않는다.
struct StopOnExit<M>(Handle<M>);

impl<M> Drop for StopOnExit<M> {
    fn drop(&mut self) {
        self.0.stop();
    }
}

impl<M: Send + 'static> Runtime<M> {
    pub(crate) fn start<H, F>(config: Config, factory: F) -> io::Result<Runtime<M>>
    where
        H: Handler<Message = M> + 'static,
        F: Fn(&mut Context<'_, M>) -> H + Send + Sync + 'static,
    {
        // 실패할 수 있는 준비(Poll, 깨우개, 듣기 소켓)는 스레드를 띄우기 전에 여기서 모두 끝낸다.
        let mut seats = Vec::with_capacity(config.threads);
        let mut remotes = Vec::with_capacity(config.threads);
        for _ in 0..config.threads {
            let (seat, remote) = driver::seat()?;
            seats.push(seat);
            remotes.push(remote);
        }
        let handle = Handle::new(remotes);
        let mut drivers: Vec<Driver<M>> = seats
            .into_iter()
            .enumerate()
            .map(|(thread, seat)| {
                Driver::new(
                    seat,
                    handle.clone(),
                    thread,
                    config.event_capacity,
                    config.turn_budget,
                )
            })
            .collect();

        let mut local_addrs = Vec::with_capacity(config.listen.len());
        for (index, addr) in config.listen.into_iter().enumerate() {
            let listener = Listener::bind(index, addr)?;
            local_addrs.push(listener.local_addr()?);
            drivers[net::home(index, config.threads)].listen(listener)?;
        }

        let factory = Arc::new(factory);
        // 여기서부터 실패하면 runtime이 버려지면서 이미 띄운 스레드를 멈추고 기다린다.
        let mut runtime = Runtime {
            handle,
            threads: Vec::with_capacity(config.threads),
            local_addrs,
        };
        for (thread, driver) in drivers.into_iter().enumerate() {
            let factory = Arc::clone(&factory);
            let stop = StopOnExit(runtime.handle.clone());
            let spawned = thread::Builder::new()
                .name(format!("dbcorgi-pool-{thread}"))
                .spawn(move || {
                    let _stop = stop;
                    driver.run(|cx| factory(cx))
                })?;
            runtime.threads.push(spawned);
        }
        Ok(runtime)
    }
}

impl<M> Runtime<M> {
    /// 스레드에 메시지를 보내고 런타임을 멈추는 손잡이. 복제해서 다른 스레드로 넘길 수 있다.
    pub fn handle(&self) -> &Handle<M> {
        &self.handle
    }

    /// 듣기 소켓이 실제로 묶인 주소. [`Builder::listen`](crate::Builder::listen)을 부른 순서대로다.
    /// 포트 0으로 묶었을 때 OS가 고른 포트를 여기서 안다.
    pub fn local_addrs(&self) -> &[SocketAddr] {
        &self.local_addrs
    }

    /// 모든 스레드에 멈추라고 알린다. [`Handle::stop`]과 같다. 끝나기를 기다리려면 이어서
    /// [`join`](Runtime::join)을 부른다.
    pub fn stop(&self) {
        self.handle.stop();
    }

    /// 모든 스레드가 끝날 때까지 기다린다. 누군가 [`stop`](Runtime::stop)을 부르거나 스레드 하나가
    /// 오류나 패닉으로 끝나야 돌아온다.
    ///
    /// # Errors
    ///
    /// 스레드의 Poll이 오류로 끝났으면 그 오류(여럿이면 번호가 가장 작은 스레드의 것)를 돌려준다.
    ///
    /// # Panics
    ///
    /// 핸들러(또는 핸들러를 만드는 함수)가 패닉했으면, 모든 스레드가 끝난 뒤에 그 패닉을 다시 일으킨다.
    pub fn join(mut self) -> io::Result<()> {
        let mut result = Ok(());
        let mut panicked = None;
        for thread in std::mem::take(&mut self.threads) {
            match thread.join() {
                Ok(Ok(())) => {}
                Ok(Err(error)) => result = result.and(Err(error)),
                Err(payload) => panicked = panicked.or(Some(payload)),
            }
        }
        if let Some(payload) = panicked {
            panic::resume_unwind(payload);
        }
        result
    }
}

impl<M> Drop for Runtime<M> {
    fn drop(&mut self) {
        self.handle.stop();
        for thread in self.threads.drain(..) {
            // 스레드의 결과는 join을 부른 쪽만 받는다. 여기서는 끝나기만 기다린다.
            let _ = thread.join();
        }
    }
}

impl<M> fmt::Debug for Runtime<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Runtime")
            .field("handle", &self.handle)
            .field("local_addrs", &self.local_addrs)
            .finish_non_exhaustive()
    }
}
