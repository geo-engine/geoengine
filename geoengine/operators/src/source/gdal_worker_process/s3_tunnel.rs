use reqwest::{
    Client, Method, StatusCode,
    header::{HOST, HeaderMap, HeaderName, HeaderValue},
};
use std::{
    io,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    task::{JoinHandle, JoinSet},
};
use url::{Position, Url};

use super::process_common::IpcProcessGdalErrorKind;

/// Forwards a scoped GDAL read to its configured S3 endpoint and observes S3 errors.
pub(super) struct S3Tunnel {
    pub address: SocketAddr,
    pub worker_endpoint: String,
    rejection: Arc<AtomicU8>,
    listener: JoinHandle<()>,
}

struct Upstream {
    client: Client,
    origin: String,
    worker_endpoint: Url,
    rejection: Arc<AtomicU8>,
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
        // SigV4 signs the request target and headers. GDAL sends these over
        // loopback and the proxy negotiates TLS with the configured endpoint.
        let worker_endpoint = format!(
            "http://{}",
            &endpoint[Position::BeforeHost..Position::AfterPort]
        );
        let rejection = Arc::new(AtomicU8::default());
        let upstream = Arc::new(Upstream {
            client: Client::builder()
                .no_proxy()
                .http1_only()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(10))
                .read_timeout(Duration::from_mins(2))
                .no_gzip()
                .no_brotli()
                .no_deflate()
                .no_zstd()
                .build()
                .map_err(io::Error::other)?,
            origin: endpoint.origin().ascii_serialization(),
            worker_endpoint: Url::parse(&worker_endpoint).map_err(io::Error::other)?,
            rejection: rejection.clone(),
        });
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let listener = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept(), if connections.len() < 64 => {
                        let Ok((socket, _)) = accepted else { break; };
                        let upstream = upstream.clone();
                        connections.spawn(async move { let _ = proxy(socket, &upstream).await; });
                    }
                    _ = connections.join_next(), if !connections.is_empty() => {}
                }
            }
        });
        Ok(Self {
            address,
            worker_endpoint,
            rejection,
            listener,
        })
    }

    pub fn rejection(&self) -> Option<IpcProcessGdalErrorKind> {
        match self.rejection.load(Ordering::Acquire) {
            ACCESS_DENIED => Some(IpcProcessGdalErrorKind::AccessDenied),
            EXPIRED_TOKEN => Some(IpcProcessGdalErrorKind::ExpiredS3Token),
            _ => None,
        }
    }
}

impl Drop for S3Tunnel {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

async fn proxy(socket: TcpStream, upstream: &Upstream) -> io::Result<()> {
    let mut socket = BufReader::new(socket);
    let request =
        tokio::time::timeout(Duration::from_secs(10), read_headers(&mut socket)).await??;
    let (line, headers) = request
        .split_once("\r\n")
        .ok_or_else(|| io::Error::other("invalid proxy request"))?;
    let mut fields = line.split(' ');
    let (Some(method), Some(target), Some("HTTP/1.1" | "HTTP/1.0"), None) =
        (fields.next(), fields.next(), fields.next(), fields.next())
    else {
        return Err(io::Error::other("invalid proxy request"));
    };
    let method = match method {
        "GET" => Method::GET,
        "HEAD" => Method::HEAD,
        _ => return respond_empty(&mut socket, StatusCode::FORBIDDEN).await,
    };
    let target_url = Url::parse(target).map_err(io::Error::other)?;
    if target_url.origin() != upstream.worker_endpoint.origin()
        || !target_url.username().is_empty()
        || target_url.password().is_some()
        || target_url.fragment().is_some()
    {
        return respond_empty(&mut socket, StatusCode::FORBIDDEN).await;
    }

    let headers = request_headers(headers)?;
    let host = &upstream.worker_endpoint[Position::BeforeHost..Position::AfterPort];
    if headers.get_all(HOST).iter().count() != 1
        || headers
            .get(HOST)
            .is_none_or(|value| value.as_bytes() != host.as_bytes())
    {
        return respond_empty(&mut socket, StatusCode::FORBIDDEN).await;
    }

    let target = &target_url[Position::BeforePath..Position::AfterQuery];
    let request = upstream
        .client
        .request(method.clone(), format!("{}{target}", upstream.origin))
        .headers(headers);
    let mut response = match request.send().await {
        Ok(response) if !response.status().is_redirection() => response,
        _ => return respond_empty(&mut socket, StatusCode::BAD_GATEWAY).await,
    };

    let status = response.status();
    if status == StatusCode::FORBIDDEN {
        upstream
            .rejection
            .fetch_max(ACCESS_DENIED, Ordering::Release);
    }
    if method == Method::GET && matches!(status, StatusCode::BAD_REQUEST | StatusCode::FORBIDDEN) {
        return relay_s3_error(&mut socket, response, &upstream.rejection).await;
    }

    write_response_headers(&mut socket, status, response.headers()).await?;
    if method != Method::HEAD {
        while let Some(chunk) = response.chunk().await.map_err(io::Error::other)? {
            socket.write_all(&chunk).await?;
        }
    }
    Ok(())
}

fn request_headers(headers: &str) -> io::Result<HeaderMap> {
    let mut result = HeaderMap::new();
    for header in headers.lines().filter(|line| !line.is_empty()) {
        let (name, value) = header
            .split_once(':')
            .ok_or_else(|| io::Error::other("invalid proxy header"))?;
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(io::Error::other)?;
        if !hop_by_hop(name.as_str()) && name != "content-length" {
            let mut value = HeaderValue::from_str(value.trim()).map_err(io::Error::other)?;
            if matches!(name.as_str(), "authorization" | "x-amz-security-token") {
                value.set_sensitive(true);
            }
            result.append(name, value);
        }
    }
    Ok(result)
}

fn hop_by_hop(name: &str) -> bool {
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-connection"
            | "proxy-authorization"
            | "proxy-authenticate"
            | "transfer-encoding"
            | "upgrade"
            | "te"
            | "trailer"
    )
}

const ACCESS_DENIED: u8 = 1;
const EXPIRED_TOKEN: u8 = 2;

async fn relay_s3_error(
    socket: &mut BufReader<TcpStream>,
    mut response: reqwest::Response,
    rejection: &AtomicU8,
) -> io::Result<()> {
    const MAX_ERROR_BODY: usize = 16 * 1024;
    let status = response.status();
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(io::Error::other)? {
        if chunk.len() > MAX_ERROR_BODY - body.len() {
            return respond_empty(socket, status).await;
        }
        body.extend_from_slice(&chunk);
    }
    if is_expired_s3_error(&body) {
        // Publish this before GDAL receives the failure and returns its IPC result.
        rejection.store(EXPIRED_TOKEN, Ordering::Release);
    }
    write_response_headers(socket, status, response.headers()).await?;
    socket.write_all(&body).await
}

fn is_expired_s3_error(body: &[u8]) -> bool {
    use quick_xml::events::Event;

    let mut reader = quick_xml::Reader::from_reader(body);
    reader.config_mut().trim_text(true);
    let mut depth = 0;
    loop {
        match reader.read_event() {
            Ok(Event::Start(tag)) => {
                if depth == 0 && tag.local_name().as_ref() != "Error" {
                    return false;
                }
                if depth == 1 && tag.local_name().as_ref() == "Code" {
                    return reader.read_text(tag.name()).is_ok_and(|code| {
                        matches!(code.trim(), "ExpiredToken" | "RequestExpired")
                    });
                }
                depth += 1;
            }
            Ok(Event::End(_)) => {
                depth -= 1;
                if depth == 0 {
                    return false;
                }
            }
            Ok(Event::Eof) | Err(_) => return false,
            _ => {}
        }
    }
}

async fn respond_empty(socket: &mut BufReader<TcpStream>, status: StatusCode) -> io::Result<()> {
    let mut headers = HeaderMap::new();
    headers.insert("content-length", HeaderValue::from_static("0"));
    write_response_headers(socket, status, &headers).await
}

async fn write_response_headers(
    socket: &mut BufReader<TcpStream>,
    status: StatusCode,
    headers: &HeaderMap,
) -> io::Result<()> {
    let mut reply = format!(
        "HTTP/1.1 {} {}\r\nConnection: close\r\n",
        status.as_u16(),
        status.canonical_reason().unwrap_or_default()
    )
    .into_bytes();
    for (name, value) in headers {
        if !hop_by_hop(name.as_str()) && name != "location" {
            reply.extend_from_slice(name.as_str().as_bytes());
            reply.extend_from_slice(b": ");
            reply.extend_from_slice(value.as_bytes());
            reply.extend_from_slice(b"\r\n");
        }
    }
    reply.extend_from_slice(b"\r\n");
    socket.write_all(&reply).await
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
    async fn it_only_forwards_to_the_configured_https_endpoint() -> io::Result<()> {
        let trusted = TcpListener::bind("127.0.0.1:0").await?;
        let other = TcpListener::bind("127.0.0.1:0").await?;
        let tunnel = S3Tunnel::start(&format!("https://{}", trusted.local_addr()?)).await?;

        let authority = trusted.local_addr()?;
        let untrusted = other.local_addr()?;
        let mut client = TcpStream::connect(tunnel.address).await?;
        client
            .write_all(
                format!(
                    "GET http://{untrusted}/bucket/asset HTTP/1.1\r\nHost: {authority}\r\n\r\n"
                )
                .as_bytes(),
            )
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
            .write_all(
                format!(
                    "GET http://{authority}/bucket/asset HTTP/1.1\r\nHost: {authority}\r\n\r\n"
                )
                .as_bytes(),
            )
            .await?;
        let (mut upstream, _) =
            tokio::time::timeout(Duration::from_secs(2), trusted.accept()).await??;
        let mut tls_record_type = [0];
        upstream.read_exact(&mut tls_record_type).await?;
        assert_eq!(tls_record_type, [22]); // TLS handshake record
        drop(upstream);
        let mut rejected = Vec::new();
        client.read_to_end(&mut rejected).await?;
        assert!(rejected.starts_with(b"HTTP/1.1 502"));
        Ok(())
    }
}
