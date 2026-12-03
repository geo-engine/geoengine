use std::{io, net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    task::{JoinHandle, JoinSet},
};
use url::Url;

/// A loopback proxy that confines a scoped GDAL read to its configured S3 endpoint.
pub(super) struct S3Tunnel {
    pub address: SocketAddr,
    listener: JoinHandle<()>,
}

impl S3Tunnel {
    pub async fn start(endpoint: &str) -> io::Result<Self> {
        let endpoint = Url::parse(endpoint).map_err(io::Error::other)?;
        if !matches!(endpoint.scheme(), "http" | "https")
            || endpoint.host_str().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.path() != "/"
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || (endpoint.scheme() == "http"
                && !endpoint.host().is_some_and(|host| match host {
                    url::Host::Ipv4(ip) => ip.is_loopback(),
                    url::Host::Ipv6(ip) => ip.is_loopback(),
                    url::Host::Domain(_) => false,
                }))
        {
            return Err(io::Error::other("invalid S3 tunnel endpoint"));
        }
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let listener = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept(), if connections.len() < 64 => {
                        let Ok((socket, _)) = accepted else { break; };
                        let endpoint = endpoint.clone();
                        connections.spawn(async move { let _ = proxy(socket, endpoint).await; });
                    }
                    _ = connections.join_next(), if !connections.is_empty() => {}
                }
            }
        });
        Ok(Self { address, listener })
    }
}

impl Drop for S3Tunnel {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

async fn proxy(socket: TcpStream, endpoint: Url) -> io::Result<()> {
    let mut socket = BufReader::new(socket);
    let request =
        tokio::time::timeout(Duration::from_secs(10), read_headers(&mut socket)).await??;
    let (line, headers) = request
        .split_once("\r\n")
        .ok_or_else(|| io::Error::other("invalid proxy request"))?;
    let fields = line.split(' ').collect::<Vec<_>>();
    let [method, target, version] = fields.as_slice() else {
        return Err(io::Error::other("invalid proxy request"));
    };
    let connect = *method == "CONNECT";
    let target_url = if connect {
        Url::parse(&format!("https://{target}"))
    } else {
        Url::parse(target)
    }
    .map_err(io::Error::other)?;
    if target_url.origin() != endpoint.origin()
        || !target_url.username().is_empty()
        || target_url.password().is_some()
        || (connect
            && (endpoint.scheme() != "https"
                || target_url.path() != "/"
                || target_url.query().is_some()
                || target_url.fragment().is_some()))
        || (!connect && (endpoint.scheme() != "http" || !matches!(*method, "GET" | "HEAD")))
    {
        socket
            .write_all(b"HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
            .await?;
        return Ok(());
    }

    let host = endpoint
        .host_str()
        .ok_or_else(|| io::Error::other("missing S3 hostname"))?;
    let port = endpoint
        .port_or_known_default()
        .ok_or_else(|| io::Error::other("missing S3 port"))?;
    let mut upstream = tokio::time::timeout(
        Duration::from_secs(10),
        TcpStream::connect((host.trim_matches(['[', ']']), port)),
    )
    .await??;
    if connect {
        socket
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await?;
        tokio::io::copy_bidirectional(&mut socket, &mut upstream).await?;
    } else {
        // Plain HTTP is restricted to loopback fixtures, and each connection
        // forwards exactly one request to the configured endpoint.
        let path = &target_url[url::Position::BeforePath..url::Position::AfterQuery];
        upstream
            .write_all(format!("{method} {path} {version}\r\n").as_bytes())
            .await?;
        for header in headers
            .lines()
            .map(str::trim_end)
            .filter(|line| !line.is_empty())
        {
            let (name, _) = header
                .split_once(':')
                .ok_or_else(|| io::Error::other("invalid proxy header"))?;
            if ![
                "connection",
                "proxy-connection",
                "proxy-authorization",
                "content-length",
                "transfer-encoding",
            ]
            .iter()
            .any(|excluded| name.eq_ignore_ascii_case(excluded))
            {
                upstream.write_all(header.as_bytes()).await?;
                upstream.write_all(b"\r\n").await?;
            }
        }
        upstream.write_all(b"Connection: close\r\n\r\n").await?;
        tokio::io::copy(&mut upstream, &mut socket).await?;
    }
    Ok(())
}

async fn read_headers(socket: &mut BufReader<TcpStream>) -> io::Result<String> {
    use tokio::io::AsyncReadExt;
    let mut request = Vec::new();
    let mut limited = socket.take(16 * 1024);
    loop {
        let start = request.len();
        if limited.read_until(b'\n', &mut request).await? == 0 {
            return Err(io::Error::other("incomplete proxy header"));
        }
        if &request[start..] == b"\r\n" {
            return String::from_utf8(request).map_err(io::Error::other);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn it_only_tunnels_to_the_configured_https_endpoint() -> io::Result<()> {
        let trusted = TcpListener::bind("127.0.0.1:0").await?;
        let other = TcpListener::bind("127.0.0.1:0").await?;
        let tunnel = S3Tunnel::start(&format!("https://{}", trusted.local_addr()?)).await?;

        let mut client = TcpStream::connect(tunnel.address).await?;
        client
            .write_all(format!("CONNECT {} HTTP/1.1\r\n\r\n", other.local_addr()?).as_bytes())
            .await?;
        let mut denied = Vec::new();
        client.read_to_end(&mut denied).await?;
        assert!(denied.starts_with(b"HTTP/1.1 403"));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), other.accept())
                .await
                .is_err()
        );

        let mut client = TcpStream::connect(tunnel.address).await?;
        client
            .write_all(format!("CONNECT {} HTTP/1.1\r\n\r\n", trusted.local_addr()?).as_bytes())
            .await?;
        let (mut upstream, _) = trusted.accept().await?;
        let mut established = [0; b"HTTP/1.1 200 Connection Established\r\n\r\n".len()];
        client.read_exact(&mut established).await?;
        assert!(established.starts_with(b"HTTP/1.1 200"));
        client.write_all(b"opaque TLS record").await?;
        let mut transferred = [0; b"opaque TLS record".len()];
        upstream.read_exact(&mut transferred).await?;
        assert_eq!(&transferred, b"opaque TLS record");
        Ok(())
    }
}
