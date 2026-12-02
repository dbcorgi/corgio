//! 받은 바이트를 그대로 돌려보내는 서버. `corgio-async`로 쓴 가장 작은 예다.
//!
//! ```sh
//! async_echo -listen ADDR [-threads N]
//! ```
//!
//! 스레드마다 수락하는 태스크가 하나씩 돌고, 연결마다 태스크를 하나 만든다. 연결 태스크는 읽은 만큼 쓰고,
//! 상대가 보내기를 끝내면 받은 것을 모두 돌려보낸 뒤에 연결을 닫는다. 연결 하나가 한 번에 옮기는 양은
//! 런타임의 차례 예산이 묶으므로, 큰 전송을 하는 연결이 있어도 같은 스레드의 다른 연결이 밀리지 않는다.

use corgio::Builder;
use corgio_async::{accept, spawn, TcpStream};
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};

// 연결마다 하나인 버퍼의 크기.
const BUF: usize = 16 * 1024;

async fn echo(stream: TcpStream) -> io::Result<()> {
    let mut buf = vec![0; BUF];
    loop {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            // 상대가 보내기를 끝냈다. 받은 것은 이미 다 돌려보냈다.
            return Ok(());
        }
        stream.write_all(&buf[..n]).await?;
    }
}

fn usage() -> ! {
    eprintln!("usage: async_echo -listen ADDR [-threads N]");
    std::process::exit(2)
}

fn main() -> io::Result<()> {
    let (mut listen, mut threads) = (None, None);
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-listen" => listen = args.next(),
            "-threads" => {
                threads = Some(
                    args.next()
                        .and_then(|s| s.parse().ok())
                        .filter(|&n: &usize| n >= 1)
                        .unwrap_or_else(|| usage()),
                )
            }
            _ => usage(),
        }
    }
    // 주소를 한 번 해석해 첫 주소를 쓴다.
    let addr: SocketAddr = listen
        .unwrap_or_else(|| usage())
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no address to listen on"))?;
    let mut builder = Builder::new().listen(addr);
    if let Some(threads) = threads {
        builder = builder.threads(threads);
    }

    // 시작 함수는 스레드마다 불린다. 런타임이 받은 연결은 스레드에 돌아가며 맡겨지고, 스레드마다 이
    // 태스크가 제 몫을 받는다.
    let runtime = corgio_async::start(builder, |_thread| async {
        loop {
            match accept(0).await {
                // 손잡이를 버려도 태스크는 끝까지 돈다. 연결의 오류는 그 연결만 끝낸다.
                Ok((stream, _peer)) => drop(spawn(echo(stream))),
                Err(error) => eprintln!("async_echo: accept: {error}"),
            }
        }
    })?;
    eprintln!("async_echo listen={}", runtime.local_addrs()[0]);
    runtime.join()
}
