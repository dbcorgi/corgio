use corgio_http::{h1::Response, serve, Action, Builder, Limits, StatusCode};
fn main() -> std::io::Result<()> {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:8080".into())
        .parse()
        .expect("listen address");
    serve(
        Builder::new().threads(1).listen(addr),
        Limits::default(),
        None,
        || |_| Action::Respond(Response::new(StatusCode::OK, b"web\n")),
    )?
    .join()
}
