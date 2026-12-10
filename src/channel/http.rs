//! The HTTP server plumbing the MCP and web channels share: binding (and
//! retrying until the addresses exist), accepting under a connection cap,
//! serving HTTP/1 with a timer, and the small response builders.

use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::header::{CONTENT_TYPE, HeaderValue};
use hyper::{Request, Response, StatusCode};
use serde_json::Value;
use tokio::net::{TcpListener, TcpStream};

/// Connections one listener serves at once. Far above what a person's own
/// devices open, and low enough that a misbehaving peer cannot exhaust file
/// descriptors before an API key or pairing is even asked for.
const MAX_CONNECTIONS: usize = 128;

/// How long a client gets to send a request's headers, which is also how long
/// an idle keep-alive connection is held. hyper only enforces this with a
/// timer set, and without one an idle connection was held forever.
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a failed bind waits before trying again.
const BIND_RETRY: Duration = Duration::from_secs(15);

pub type HttpResponse = Response<Full<Bytes>>;

/// Bind with `bind`, retrying in the background until it works, then hand
/// each listener to `serve`. Returns at once.
///
/// At boot this service can start before tailscaled has an address, and
/// failing the whole bridge for that would take every other channel down
/// with it.
pub fn spawn_bind_loop<B, BFut, S, SFut>(
    name: &'static str,
    label: &'static str,
    port: u16,
    url: fn(SocketAddr) -> String,
    bind: B,
    serve: S,
) where
    B: Fn(u16) -> BFut + Send + 'static,
    BFut: Future<Output = Result<Vec<TcpListener>>> + Send,
    S: Fn(TcpListener) -> SFut + Send + 'static,
    SFut: Future<Output = ()> + Send + 'static,
{
    tokio::spawn(async move {
        let mut warned = false;
        loop {
            match bind(port).await {
                Ok(listeners) => {
                    for listener in listeners {
                        match listener.local_addr() {
                            Ok(addr) => {
                                tracing::info!("{name} ({label}) listening on {}", url(addr))
                            }
                            Err(_) => tracing::info!("{name} ({label}) listening"),
                        }
                        tokio::spawn(serve(listener));
                    }
                    return;
                }
                Err(e) => {
                    if !warned {
                        tracing::warn!("{name} ({label}) not serving yet, retrying: {e:#}");
                        warned = true;
                    }
                    tokio::time::sleep(BIND_RETRY).await;
                }
            }
        }
    });
}

/// Accept on `listener` for as long as it lives, turning away peers that
/// `allowed` refuses and anything past [`MAX_CONNECTIONS`], and running
/// `connection` for the rest, each on a task of its own.
pub async fn accept<A, C, CFut>(
    name: &'static str,
    listener: TcpListener,
    allowed: A,
    connection: C,
) where
    A: Fn(IpAddr) -> bool,
    C: Fn(TcpStream, SocketAddr) -> CFut,
    CFut: Future<Output = ()> + Send + 'static,
{
    let listener = match super::listen::Listener::new(listener) {
        Ok(listener) => listener,
        Err(e) => {
            tracing::warn!("{name}: cannot accept on this listener: {e}");
            return;
        }
    };
    let slots = Arc::new(tokio::sync::Semaphore::new(MAX_CONNECTIONS));
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(pair) => pair,
            Err(e) => {
                tracing::warn!("{name} accept: {e}");
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
        };
        if !allowed(peer.ip()) {
            tracing::warn!(%peer, "{name}: refused a connection from outside the enabled modes");
            continue;
        }
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            tracing::warn!(%peer, "{name}: {MAX_CONNECTIONS} connections already open; refused one");
            continue;
        };
        let served = connection(stream, peer);
        tokio::spawn(async move {
            served.await;
            drop(slot);
        });
    }
}

/// Serve HTTP/1 on `io` until the peer leaves or goes quiet, answering each
/// request with `handler`. `upgrades` keeps the connection usable after a
/// `101 Switching Protocols`, for the web channel's WebSocket.
pub async fn serve_http1<I, H, Fut>(
    name: &'static str,
    peer: SocketAddr,
    io: I,
    upgrades: bool,
    handler: H,
) where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    H: Fn(Request<Incoming>) -> Fut + Send + 'static,
    Fut: Future<Output = HttpResponse> + Send + 'static,
{
    let service = hyper::service::service_fn(move |request| {
        let answer = handler(request);
        async move { Ok::<_, std::convert::Infallible>(answer.await) }
    });
    let io = hyper_util::rt::TokioIo::new(io);
    let mut builder = hyper::server::conn::http1::Builder::new();
    builder
        .timer(hyper_util::rt::TokioTimer::new())
        .header_read_timeout(HEADER_READ_TIMEOUT);
    let served = if upgrades {
        builder.serve_connection(io, service).with_upgrades().await
    } else {
        builder.serve_connection(io, service).await
    };
    if let Err(e) = served {
        tracing::debug!(%peer, "{name} connection: {e}");
    }
}

/// Listeners on this machine's own loopback, for the `local` mode. Both
/// families are tried: a host with IPv6 off refuses `[::1]` and still has
/// `127.0.0.1`, and the reverse is rare but not the failure worth stopping
/// for. An address that will not bind is skipped, not fatal — the mode is
/// up as long as one family answered.
pub async fn bind_loopback(port: u16) -> Result<Vec<TcpListener>> {
    let mut listeners = Vec::new();
    let mut last_error = None;
    for ip in [
        IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
    ] {
        let addr = SocketAddr::new(ip, port);
        match TcpListener::bind(addr).await {
            Ok(listener) => listeners.push(listener),
            Err(e) => {
                tracing::debug!("not listening on {addr}: {e}");
                last_error = Some(e);
            }
        }
    }
    if listeners.is_empty() {
        match last_error {
            Some(e) => bail!("binding loopback port {port}: {e}"),
            None => bail!("no loopback address to bind on port {port}"),
        }
    }
    Ok(listeners)
}

/// A response carrying `body` as `mime`.
pub fn response(status: StatusCode, mime: &str, body: Bytes) -> HttpResponse {
    let mut response = Response::new(Full::new(body));
    *response.status_mut() = status;
    if let Ok(mime) = HeaderValue::from_str(mime) {
        response.headers_mut().insert(CONTENT_TYPE, mime);
    }
    response
}

/// A one-line plain-text answer.
pub fn plain(status: StatusCode, text: &str) -> HttpResponse {
    response(
        status,
        "text/plain; charset=utf-8",
        Bytes::from(format!("{text}\n")),
    )
}

pub fn json(status: StatusCode, value: &Value) -> HttpResponse {
    response(status, "application/json", Bytes::from(value.to_string()))
}

/// The MIME type a file is served as, by its extension.
pub fn mime_for(name: &str) -> &'static str {
    let ext = name
        .rsplit_once('.')
        .map(|(_, ext)| ext.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "svg" => "image/svg+xml",
        "pdf" => "application/pdf",
        "json" => "application/json",
        "txt" | "log" | "md" | "csv" | "rs" | "py" | "sh" | "toml" | "yaml" | "yml" => "text/plain",
        "html" => "text/html",
        "zip" => "application/zip",
        "mp4" => "video/mp4",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    #[test]
    fn a_file_is_typed_by_its_extension_and_a_bare_name_is_not() {
        assert_eq!(mime_for("shot.PNG"), "image/png");
        assert_eq!(mime_for("notes.tar.zip"), "application/zip");
        assert_eq!(mime_for("json"), "application/octet-stream");
        assert_eq!(mime_for("Makefile"), "application/octet-stream");
    }

    /// A peer that connects and never sends a header is let go, rather than
    /// holding a connection slot for good.
    #[tokio::test(start_paused = true)]
    async fn a_silent_connection_is_closed_after_the_header_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(accept(
            "test",
            listener,
            |_| true,
            |stream, peer| {
                serve_http1("test", peer, stream, false, |_| async {
                    plain(StatusCode::OK, "hi")
                })
            },
        ));
        let mut client = TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 256];
        let read = tokio::time::timeout(HEADER_READ_TIMEOUT * 2, client.read(&mut buf))
            .await
            .expect("the server held an idle connection past its timeout");
        // Closed, possibly after a 408: either way the slot is free.
        let read = read.unwrap_or(0);
        let text = String::from_utf8_lossy(&buf[..read]);
        assert!(read == 0 || text.starts_with("HTTP/1.1 408"), "{text}");
    }

    #[tokio::test]
    async fn a_request_is_answered() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(accept(
            "test",
            listener,
            |_| true,
            |stream, peer| {
                serve_http1("test", peer, stream, false, |_| async {
                    plain(StatusCode::OK, "hi")
                })
            },
        ));
        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"GET / HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut answer = String::new();
        client.read_to_string(&mut answer).await.unwrap();
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        assert!(answer.ends_with("hi\n"), "{answer}");
    }

    #[tokio::test]
    async fn a_refused_peer_gets_no_answer() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(accept(
            "test",
            listener,
            |_| false,
            |stream, peer| {
                serve_http1("test", peer, stream, false, |_| async {
                    plain(StatusCode::OK, "hi")
                })
            },
        ));
        let mut client = TcpStream::connect(addr).await.unwrap();
        let _ = client.write_all(b"GET / HTTP/1.1\r\nhost: x\r\n\r\n").await;
        let mut answer = Vec::new();
        let _ = client.read_to_end(&mut answer).await;
        assert!(answer.is_empty());
    }
}
