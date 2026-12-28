//! Blocking, single-origin client. Only the calling thread waits for responses.
use crate::{
    driver::Driver,
    h1::{Request, Response},
    Builder, Inspection, Limits, Origin, Runtime,
};
use std::{
    io,
    sync::{
        mpsc::{self, SyncSender},
        Mutex,
    },
    time::Duration,
};

pub(crate) type Call = (Vec<u8>, mpsc::Sender<io::Result<Response>>);

/// A serial HTTP/1.1 GET client with a dedicated worker and one fixed plaintext origin.
///
/// Set [`Limits::idle`](crate::Limits::idle) to zero to open a fresh socket for
/// each call. Otherwise a clean, self-delimited response permits socket reuse.
/// No automatic retries. Dropping the client stops and joins its worker.
pub struct Client {
    runtime: Runtime<()>,
    calls: SyncSender<Call>,
    origin: Origin,
    timeout: Duration,
}

impl Client {
    /// Start one worker. Connections are opened on demand.
    pub fn new(origin: Origin, mut limits: Limits) -> io::Result<Self> {
        limits.check()?;
        limits.idle = limits.idle.min(1);
        let timeout = limits.connect_timeout + limits.exchange_timeout + Duration::from_secs(1);
        let (calls, rx) = mpsc::sync_channel(1);
        let rx = Mutex::new(Some(rx));
        let target = origin.clone();
        let runtime = Builder::new().threads(1).start(move |_| {
            let mut driver = Driver::new(
                limits.clone(),
                Some(target.clone()),
                None,
                |_: &Request, _: &[u8]| -> Inspection { unreachable!() },
            );
            driver.calls = rx.lock().unwrap().take();
            driver
        })?;
        Ok(Self {
            runtime,
            calls,
            origin,
            timeout,
        })
    }

    /// Issue one bounded GET. Do not call on an I/O worker.
    pub fn get(&mut self, path: &str) -> io::Result<Response> {
        let data = encode(&self.origin, path)?;
        let (tx, rx) = mpsc::channel();
        self.calls
            .try_send((data, tx))
            .map_err(|_| io::ErrorKind::BrokenPipe)?;
        if let Err(e) = self.runtime.handle().request_turn(0) {
            self.runtime.stop();
            return Err(e);
        }
        match rx.recv_timeout(self.timeout) {
            Ok(result) => result,
            Err(e) => {
                // A worker that did not reply by the outer deadline cannot
                // safely service another call from this client.
                self.runtime.stop();
                Err(match e {
                    mpsc::RecvTimeoutError::Timeout => io::ErrorKind::TimedOut,
                    mpsc::RecvTimeoutError::Disconnected => io::ErrorKind::BrokenPipe,
                }
                .into())
            }
        }
    }
}
pub(crate) fn encode(origin: &Origin, path: &str) -> io::Result<Vec<u8>> {
    Request::get(path, origin.authority.as_str())
        .and_then(|req| req.forward(&origin.authority))
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid GET"))
}
