use std::fmt;
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use zeroize::Zeroizing;

/// Basic proxy authentication credentials with zeroized storage and redacted Debug.
#[derive(Clone)]
pub struct ProxyCredentials {
    username: Zeroizing<String>,
    password: Zeroizing<String>,
}

impl ProxyCredentials {
    pub fn new(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            username: Zeroizing::new(username.into()),
            password: Zeroizing::new(password.into()),
        }
    }

    fn basic_authorization_value(&self) -> Zeroizing<String> {
        let mut raw = Zeroizing::new(String::with_capacity(
            self.username.len() + 1 + self.password.len(),
        ));
        raw.push_str(&self.username);
        raw.push(':');
        raw.push_str(&self.password);
        Zeroizing::new(encode_base64(raw.as_bytes()))
    }
}

impl fmt::Debug for ProxyCredentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ProxyCredentials([REDACTED])")
    }
}

fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(chunk.get(1).copied().unwrap_or(0));
        let b2 = u32::from(chunk.get(2).copied().unwrap_or(0));
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((triple >> 6) & 0x3F) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(triple & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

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
    credentials: Option<&ProxyCredentials>,
) -> io::Result<()> {
    if !valid_target(target) || port == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid proxy destination",
        ));
    }
    let request = match credentials {
        Some(creds) => {
            let auth = creds.basic_authorization_value();
            Zeroizing::new(format!(
                "CONNECT {target}:{port} HTTP/1.1\r\nHost: {target}:{port}\r\nProxy-Authorization: Basic {}\r\n\r\n",
                auth.as_str()
            ))
        }
        None => Zeroizing::new(format!(
            "CONNECT {target}:{port} HTTP/1.1\r\nHost: {target}:{port}\r\n\r\n"
        )),
    };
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
            connect(&mut client, "pvespiceproxy:abcd:101:node::sig", 61000, None),
            serve
        );
        result.unwrap();
        assert_eq!(client.read_u8().await.unwrap(), b'X');
    }

    #[tokio::test]
    async fn proxy_connect_sends_basic_authorization_when_configured() {
        let (mut client, mut proxy) = tokio::io::duplex(1024);
        let creds = ProxyCredentials::new("alice", "s3cr3t");
        let serve = async {
            let expected = b"CONNECT host.example:5901 HTTP/1.1\r\nHost: host.example:5901\r\nProxy-Authorization: Basic YWxpY2U6czNjcjN0\r\n\r\n";
            let mut received = vec![0; expected.len()];
            proxy.read_exact(&mut received).await.unwrap();
            assert_eq!(received, expected);
            proxy
                .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .unwrap();
        };
        let (result, ()) = tokio::join!(
            connect(&mut client, "host.example", 5901, Some(&creds)),
            serve
        );
        result.unwrap();
    }
}
