//! Usage: reverse_proxy LISTEN ORIGIN [WORKERS] [MAX_IDLE]
use corgio_http::{serve, Action, Builder, Limits, Origin};
fn main() -> std::io::Result<()> {
    let mut args = std::env::args().skip(1);
    let addr = args
        .next()
        .expect("listen")
        .parse()
        .expect("listen address");
    let upstream = args.next().expect("origin address");
    let workers = args.next().map_or(1, |v| v.parse().expect("workers"));
    let limits = Limits {
        idle: args.next().map_or(32, |v| v.parse().expect("idle")),
        ..Limits::default()
    };
    let origin =
        Origin::new(upstream.parse().expect("socket address"), &upstream).expect("authority");
    serve(
        Builder::new().threads(workers).listen(addr),
        limits,
        Some(origin),
        || |_| Action::Forward,
    )?
    .join()
}
