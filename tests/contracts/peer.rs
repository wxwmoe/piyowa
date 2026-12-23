use super::support::Site;
use anyhow::{Result, ensure};
use piyowa::model::{execute, now};
use std::{io::Write, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

pub async fn listen(site: &Site, host: &str) -> Result<TcpListener> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let proxy = listener.local_addr()?;
    writeln!(
        std::fs::OpenOptions::new()
            .append(true)
            .open(&site.config_path)?,
        "\n[network.proxy]\nurl='http://{proxy}'\nscope='federation'\nmode='proxy-only'"
    )?;
    site.db.migrate(&site.config).await?;
    let mut c = site.db.pool.acquire().await?;
    execute(
        site.db.backend,
        &mut c,
        "insert into piyowa_dns(host,ips,checked_at,lock_until) values(?,'93.184.216.34',?,0)",
        &[host.into(), now().into()],
    )
    .await?;
    Ok(listener)
}

pub async fn request(listener: &TcpListener, expected: &str) -> Result<(TcpStream, Vec<u8>)> {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (socket, _) = listener.accept().await?;
        let mut stream = BufReader::new(socket);
        let mut size = 0;
        for method in ["CONNECT ", expected] {
            let mut line = String::new();
            let mut revalidated = false;
            stream.read_line(&mut line).await?;
            ensure!(
                line.starts_with(method),
                "expected {method}, received {line}"
            );
            loop {
                line.clear();
                ensure!(
                    stream.read_line(&mut line).await? > 0,
                    "incomplete peer request"
                );
                if line == "\r\n" {
                    break;
                }
                if let Some((header, value)) = line.split_once(':') {
                    if header.eq_ignore_ascii_case("content-length") {
                        size = value.trim().parse()?;
                    } else if header.eq_ignore_ascii_case("cache-control")
                        && value.trim() == "no-cache"
                    {
                        revalidated = true;
                    }
                }
            }
            if method.starts_with("GET /users/") {
                ensure!(revalidated, "expected actor cache revalidation");
            }
            if method == "CONNECT " {
                stream
                    .get_mut()
                    .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                    .await?;
            }
        }
        ensure!(size <= 1024 * 1024, "unexpected test body length");
        let mut body = vec![0; size];
        stream.read_exact(&mut body).await?;
        Ok::<_, anyhow::Error>((stream.into_inner(), body))
    })
    .await?
}

pub async fn reply(mut socket: TcpStream, status: &str, body: &str) -> Result<()> {
    let message = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/activity+json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(message.as_bytes()).await?;
    Ok(())
}
