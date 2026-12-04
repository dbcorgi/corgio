//! 스레드 밖에서 스레드로 들어가는 길: 스레드마다 하나인 메시지 큐와 waker, 그리고 멈춤 표시.

use mio::net::TcpStream;
use mio::Waker;
use std::error::Error;
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::Sender;
use std::sync::Arc;

/// 메시지 큐에 들어가는 것.
pub(crate) enum Mail<M> {
    /// 리슨 소켓을 가진 스레드가 수락해서 이 스레드에 맡긴 연결. 아직 어느 Poll에도 등록된 적이 없다.
    /// io_uring 길에서는 스레드마다 제 리슨 소켓에서 수락하므로 쓰이지 않는다.
    Accepted { listener: usize, stream: TcpStream },
    /// [`Handle::send`]로 보낸 메시지.
    Message(M),
}

/// 스레드 하나의 메시지 큐에 넣는 쪽 끝과, 그 스레드를 깨우는 길.
pub(crate) struct Remote<M> {
    pub(crate) sender: Sender<Mail<M>>,
    pub(crate) waker: Wake,
}

/// 잠든 스레드를 깨우는 길.
pub(crate) enum Wake {
    /// 그 스레드의 Poll에 등록한 mio waker.
    Mio(Waker),
    /// io_uring 길: 그 스레드가 링에 `Read`를 걸어 둔 eventfd.
    #[cfg(all(target_os = "linux", feature = "uring"))]
    EventFd(std::os::fd::OwnedFd),
}

impl Wake {
    /// 그 스레드를 깨운다.
    pub(crate) fn wake(&self) -> io::Result<()> {
        match self {
            Wake::Mio(waker) => waker.wake(),
            #[cfg(all(target_os = "linux", feature = "uring"))]
            Wake::EventFd(fd) => crate::uring::wake(fd),
        }
    }
}

struct Shared<M> {
    remotes: Box<[Remote<M>]>,
    stopped: AtomicBool,
    // 런타임이 받은 연결의 순번.
    accepted: AtomicUsize,
    // 스레드마다 등록된 소켓 수와, 그 스레드로 보냈지만 아직 핸들러에 전하지 않은 연결 수의 합.
    // Balance::FewestSources일 때만 센다.
    sources: Box<[AtomicUsize]>,
}

/// 런타임의 스레드에 메시지를 보내고 런타임을 멈추는 손잡이.
///
/// 복제할 수 있고 어느 스레드로든 옮길 수 있다. 런타임 밖의 스레드에서도 쓸 수 있다.
/// [`Runtime::handle`](crate::Runtime::handle)이나 [`Context::handle`](crate::Context::handle)에서 얻는다.
pub struct Handle<M> {
    shared: Arc<Shared<M>>,
}

impl<M> Handle<M> {
    pub(crate) fn new(remotes: Vec<Remote<M>>) -> Handle<M> {
        let sources = remotes.iter().map(|_| AtomicUsize::new(0)).collect();
        Handle {
            shared: Arc::new(Shared {
                remotes: remotes.into_boxed_slice(),
                stopped: AtomicBool::new(false),
                accepted: AtomicUsize::new(0),
                sources,
            }),
        }
    }

    /// 런타임의 스레드 수.
    pub fn threads(&self) -> usize {
        self.shared.remotes.len()
    }

    /// `thread`번 스레드에 메시지를 보낸다. 그 스레드의 [`Handler::message`](crate::Handler::message)가
    /// 메시지마다 꼭 한 번 불린다. 같은 보낸 쪽에서 같은 스레드로 간 메시지는 보낸 순서대로 도착한다.
    ///
    /// 기다리지 않는다. 메시지 큐에는 상한이 없으므로, 받는 스레드가 처리하는 것보다 빨리 보내면 쌓인다.
    ///
    /// # Errors
    ///
    /// 그 스레드가 이미 끝났으면(런타임이 멈췄으면) 메시지를 [`SendError`]에 담아 돌려준다.
    ///
    /// # Panics
    ///
    /// `thread`가 [`threads`](Handle::threads) 이상이면 패닉한다. 스레드를 깨우지 못했을 때도 패닉한다
    /// (waker가 쓰는 OS 자원이 망가진 경우뿐이다).
    pub fn send(&self, thread: usize, message: M) -> Result<(), SendError<M>> {
        // 돌려받은 것은 방금 넣으려던 그 메시지다.
        if let Err(Mail::Message(message)) = self.post(thread, Mail::Message(message)) {
            return Err(SendError(message));
        }
        Ok(())
    }

    /// 모든 스레드에 멈추라고 알린다. 여러 번 불러도 된다.
    ///
    /// 스레드는 멈춤 표시를 Poll에서 돌아온 직후에만 본다. 그래서 스레드마다 끝나는 때가 다르다.
    ///
    /// - Poll에서 자던 스레드는 깨어나, 핸들러를 더 부르지 않고 끝난다.
    /// - 이벤트 루프의 한 주기를 돌던 스레드는 그 주기를 마저 돈다. 이미 받아 둔 이벤트 묶음의 남은
    ///   이벤트, 메시지 큐의 메시지와 맡겨진 연결(한 주기의 상한까지), 그때 요청돼 있는 차례는 이 호출이
    ///   돌아간 뒤에도 핸들러에 전해질 수 있다. 그 주기가 끝나면 스레드가 끝난다.
    /// - 아직 핸들러를 만들지 않은 스레드는 핸들러를 만들고 나서 곧바로 끝난다.
    ///
    /// 그 밖에 남은 이벤트·차례·메시지·타이머는 버려진다. 이 호출 뒤에 보낸 메시지는 받는 스레드가 아직 끝나지
    /// 않았으면 [`send`](Handle::send)가 성공해도 전해지지 않을 수 있다. 스레드가 끝나면서 그 스레드의
    /// 핸들러가 버려진다. 끝나기를 기다리려면 [`Runtime::join`](crate::Runtime::join)을 쓴다.
    ///
    /// # Panics
    ///
    /// 스레드를 깨우지 못하면 패닉한다(waker가 쓰는 OS 자원이 망가진 경우뿐이다).
    pub fn stop(&self) {
        if !self.shared.stopped.swap(true, Ordering::Release) {
            for thread in 0..self.threads() {
                self.wake(thread);
            }
        }
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.shared.stopped.load(Ordering::Acquire)
    }

    /// 메시지를 넣고 그 스레드를 깨운다. 그 스레드가 이미 끝났으면 메시지를 돌려준다.
    pub(crate) fn post(&self, thread: usize, mail: Mail<M>) -> Result<(), Mail<M>> {
        self.shared.remotes[thread]
            .sender
            .send(mail)
            .map_err(|error| error.0)?;
        self.wake(thread);
        Ok(())
    }

    /// 런타임이 받은 연결의 순번을 하나 뽑는다. 0부터 시작한다.
    pub(crate) fn next_accepted(&self) -> usize {
        self.shared.accepted.fetch_add(1, Ordering::Relaxed)
    }

    /// 스레드마다 센 소켓 수([`Balance::FewestSources`](crate::Balance::FewestSources)). 번호가 스레드 번호다.
    pub(crate) fn sources(&self) -> &[AtomicUsize] {
        &self.shared.sources
    }

    /// `thread`번 스레드의 소켓 수에 하나를 더한다.
    pub(crate) fn add_source(&self, thread: usize) {
        self.shared.sources[thread].fetch_add(1, Ordering::Relaxed);
    }

    /// `thread`번 스레드의 소켓 수에서 하나를 뺀다.
    pub(crate) fn remove_source(&self, thread: usize) {
        self.shared.sources[thread].fetch_sub(1, Ordering::Relaxed);
    }

    fn wake(&self, thread: usize) {
        // waker는 eventfd에 쓰거나, kqueue 사용자 이벤트를 켜거나, Windows의 완료 포트에 완료 하나를 넣는
        // 일이라, 실패는 그 fd나 핸들이 망가졌다는 뜻이다. 넘어가면 그 스레드가 영영 깨지 않을 수
        // 있으므로 여기서 드러낸다.
        self.shared.remotes[thread]
            .waker
            .wake()
            .expect("failed to wake an event-loop thread");
    }
}

impl<M> Clone for Handle<M> {
    fn clone(&self) -> Handle<M> {
        Handle {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<M> fmt::Debug for Handle<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handle")
            .field("threads", &self.threads())
            .field("stopped", &self.is_stopped())
            .finish()
    }
}

/// [`Handle::send`]가 실패했을 때 돌려주는 오류. 받는 스레드가 이미 끝났다는 뜻이고,
/// 보내지 못한 메시지를 담고 있다.
pub struct SendError<M>(pub M);

impl<M> fmt::Debug for SendError<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SendError").finish_non_exhaustive()
    }
}

impl<M> fmt::Display for SendError<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("sending to an event-loop thread that has stopped")
    }
}

impl<M> Error for SendError<M> {}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_send_sync<T: Send + Sync>() {}

    // 소켓을 실은 메시지를 보내는 손잡이를 스레드 사이에 옮기고 함께 쓸 수 있어야 한다.
    #[test]
    fn handle_is_send_and_sync() {
        assert_send_sync::<Handle<std::net::TcpStream>>();
    }
}
