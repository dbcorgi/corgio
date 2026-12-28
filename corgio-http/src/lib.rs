//! Experimental HTTP/1.1 streaming proxy and bounded convenience APIs.
#![forbid(unsafe_code)]
pub mod h1;

mod budget;
mod driver;
mod inspection;
#[cfg(feature = "rustls")]
mod secure;
#[cfg(feature = "rustls")]
pub use corgio::tls::rustls;
pub use inspection::{CompletionError, Deferred, Inspection, InspectionLimits, Verdict};
mod wire;
pub use corgio::{Builder, Runtime};
use h1::{Request, Response};
pub use http::{uri::Authority, StatusCode};
use std::{io, net::SocketAddr, time::Duration};

/// A pool belongs to exactly one immutable address and authority on one worker.
#[derive(Clone, Debug)]
pub struct Origin {
    pub address: SocketAddr,
    pub authority: Authority,
}
impl Origin {
    pub fn new(address: SocketAddr, authority: &str) -> Result<Self, h1::Error> {
        Ok(Self {
            address,
            authority: Request::get("/", authority)?.host,
        })
    }
}

#[derive(Clone, Debug)]
pub struct Limits {
    /// Per-worker head, response assembly and queued request storage.
    pub scratch_bytes: usize,
    pub connections: usize,
    pub active: usize,
    pub idle: usize,
    pub waiters: usize,
    pub header_timeout: Duration,
    pub connect_timeout: Duration,
    pub exchange_timeout: Duration,
    pub idle_timeout: Duration,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            scratch_bytes: 32 * 1024 * 1024,
            connections: 4096,
            active: 1024,
            idle: 32,
            waiters: 256,
            header_timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(3),
            exchange_timeout: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(5),
        }
    }
}
impl Limits {
    fn check(&self) -> io::Result<()> {
        if self.scratch_bytes < h1::MAX_WIRE
            || self.connections == 0
            || self.active == 0
            || [
                self.header_timeout,
                self.connect_timeout,
                self.exchange_timeout,
                self.idle_timeout,
            ]
            .iter()
            .any(|d| d.is_zero() || d.as_secs() > 86400)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid HTTP limits",
            ));
        }
        Ok(())
    }
}

pub enum Action {
    Respond(Response),
    Forward,
}
/// The service factory runs on each worker. Callbacks must not block.
pub fn serve<S, F>(
    builder: Builder,
    limits: Limits,
    origin: Option<Origin>,
    factory: F,
) -> io::Result<Runtime<()>>
where
    S: FnMut(&Request) -> Action + 'static,
    F: Fn() -> S + Send + Sync + 'static,
{
    limits.check()?;
    builder.start(move |_| {
        let mut service = factory();
        driver::Driver::new(
            limits.clone(),
            origin.clone(),
            None,
            move |r: &Request, _: &[u8]| Inspection::Ready(service(r)),
        )
    })
}

/// Inspect the complete bounded payload before leasing an origin connection.
/// Chunked uploads are normalized to fixed length. Trailers are rejected.
/// The worker owns all request storage. Copy only bounded input for external work.
pub fn serve_inspected<S, F>(
    builder: Builder,
    limits: Limits,
    origin: Option<Origin>,
    inspection: InspectionLimits,
    factory: F,
) -> io::Result<Runtime<()>>
where
    S: FnMut(&Request, &[u8]) -> Inspection + 'static,
    F: Fn() -> S + Send + Sync + 'static,
{
    check_inspection(&limits, inspection)?;
    builder.start(move |_| {
        driver::Driver::new(limits.clone(), origin.clone(), Some(inspection), factory())
    })
}

fn check_inspection(limits: &Limits, inspection: InspectionLimits) -> io::Result<()> {
    limits.check()?;
    if inspection.slots == 0
        || inspection.resumes_per_turn == 0
        || inspection.body_bytes > h1::MAX_WIRE
        || inspection.timeout.is_zero()
        || inspection.timeout > Duration::from_secs(86400)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid inspection limits",
        ));
    }
    Ok(())
}

#[cfg(feature = "rustls")]
fn check_tls(config: &rustls::ServerConfig) -> io::Result<()> {
    if config.max_early_data_size != 0 || config.alpn_protocols.iter().any(|p| p != b"http/1.1") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "only HTTP/1.1 without early data is supported",
        ));
    }
    Ok(())
}

/// Like [`serve`], with TLS on the client-facing socket.
/// Forward uploads as they arrive. The service receives only the request head.
/// Upstream connections are plaintext. Only HTTP/1.1 without early data is supported.
#[cfg(feature = "rustls")]
pub fn serve_tls<S, F>(
    builder: Builder,
    limits: Limits,
    origin: Option<Origin>,
    config: std::sync::Arc<rustls::ServerConfig>,
    factory: F,
) -> io::Result<Runtime<()>>
where
    S: FnMut(&Request) -> Action + 'static,
    F: Fn() -> S + Send + Sync + 'static,
{
    limits.check()?;
    check_tls(&config)?;
    builder.start(move |_| {
        let mut service = factory();
        let mut driver = driver::Driver::new(
            limits.clone(),
            origin.clone(),
            None,
            move |r: &Request, _: &[u8]| Inspection::Ready(service(r)),
        );
        driver.tls_config = Some(config.clone());
        driver
    })
}

/// Accept TLS directly on the HTTP worker. Only HTTP/1.1 is supported.
/// Configure the certificate and crypto provider before starting the server.
/// The single upstream remains plaintext.
#[cfg(feature = "rustls")]
pub fn serve_inspected_tls<S, F>(
    builder: Builder,
    limits: Limits,
    origin: Option<Origin>,
    inspection: InspectionLimits,
    config: std::sync::Arc<rustls::ServerConfig>,
    factory: F,
) -> io::Result<Runtime<()>>
where
    S: FnMut(&Request, &[u8]) -> Inspection + 'static,
    F: Fn() -> S + Send + Sync + 'static,
{
    check_inspection(&limits, inspection)?;
    check_tls(&config)?;
    builder.start(move |_| {
        let mut driver =
            driver::Driver::new(limits.clone(), origin.clone(), Some(inspection), factory());
        driver.tls_config = Some(config.clone());
        driver
    })
}

/// Convenience client for one request. Blocks the calling thread, never the I/O worker.
/// A proxy uses Action::Forward instead and reuses its worker's pool.
pub fn get(origin: Origin, path: &str, mut limits: Limits) -> io::Result<Response> {
    limits.check()?;
    limits.idle = 0;
    let invalid = |_| io::Error::new(io::ErrorKind::InvalidInput, "invalid GET");
    let data = Request::get(path, origin.authority.as_str())
        .map_err(invalid)?
        .forward(&origin.authority)
        .map_err(invalid)?;
    let (tx, rx) = std::sync::mpsc::channel();
    let timeout = limits.connect_timeout + limits.exchange_timeout + Duration::from_secs(1);
    let runtime = Builder::new().threads(1).start(move |cx| {
        let mut driver = driver::Driver::new(
            limits.clone(),
            Some(origin.clone()),
            None,
            |_: &Request, _: &[u8]| unreachable!(),
        );
        driver.client(cx, data.clone(), tx.clone());
        driver
    })?;
    let result = rx.recv_timeout(timeout);
    runtime.stop();
    runtime.join()?;
    result.map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
}
