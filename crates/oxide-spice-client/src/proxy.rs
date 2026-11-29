use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use zeroize::Zeroizing;

pub(crate) fn valid_target(target: &str) -> bool {
    !target.is_empty()
        && target.len() <= 1024
        && target
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-:_[]".contains(&b))
}

pub(crate) async fn connect(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    target: &str,
    port: u16,
) -> io::Result<()> {
    if !valid_target(target) || port == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid proxy destination",
        ));
    }
    let request = Zeroizing::new(format!(
        "CONNECT {target}:{port} HTTP/1.1\r\nHost: {target}:{port}\r\n\r\n"
    ));
    stream.write_all(request.as_bytes()).await?;
    // Never consume part of the tunneled transport, or echo a proxy's error body.
    let mut header = Vec::new();
    while header.len() < 16 * 1024 {
        header.push(stream.read_u8().await?);
        if header.ends_with(b"\r\n\r\n") {
            let line = header.split(|b| *b == b'\r').next().unwrap_or_default();
            let mut words = line.split(|b| *b == b' ');
            if matches!(words.next(), Some(b"HTTP/1.0" | b"HTTP/1.1"))
                && words.next().is_some_and(|s| {
                    s.len() == 3 && s[0] == b'2' && s.iter().all(u8::is_ascii_digit)
                })
            {
                return Ok(());
            }
            return Err(io::Error::new(
                io::ErrorKind::ConnectionRefused,
                "proxy rejected SPICE tunnel",
            ));
        }
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "proxy response headers too large",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn proxmox_ticket_is_forwarded_verbatim_before_tls() {
        let (mut client, mut proxy) = tokio::io::duplex(1024);
        let serve = async {
            let expected = b"CONNECT pvespiceproxy:abcd:101:node::sig:61000 HTTP/1.1\r\nHost: pvespiceproxy:abcd:101:node::sig:61000\r\n\r\n";
            let mut received = vec![0; expected.len()];
            proxy.read_exact(&mut received).await.unwrap();
            assert_eq!(received, expected);
            proxy.write_all(b"HTTP/1.0 200 OK\r\n\r\nX").await.unwrap();
        };
        let (result, ()) = tokio::join!(
            connect(&mut client, "pvespiceproxy:abcd:101:node::sig", 61000),
            serve
        );
        result.unwrap();
        assert_eq!(client.read_u8().await.unwrap(), b'X');
    }
}
