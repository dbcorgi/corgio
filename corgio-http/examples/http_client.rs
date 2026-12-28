use corgio_http::{get, Limits, Origin};
fn main() -> std::io::Result<()> {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:8080".into());
    let response = get(
        Origin::new(addr.parse().expect("socket address"), &addr).expect("authority"),
        "/",
        Limits::default(),
    )?;
    println!(
        "{} {}",
        response.status,
        String::from_utf8_lossy(&response.body)
    );
    Ok(())
}
