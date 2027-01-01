//! A pool of HTTP/1 connections to one host, over hyper's client connection,
//! which never has more sockets than its cap: a connect starts only once a
//! permit is had, and the socket keeps the permit until hyper drops it.

use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use hyper::body::Incoming;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use object_store::client::{HttpError, HttpErrorKind, HttpRequest, HttpRequestBody};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::ClientConfig;

use super::socket::Held;

/// The most hyper buffers for one connection.
const MAX_BUF: usize = 64 * 1024;
/// A connection idle this long is closed when next looked at.
const IDLE: Duration = Duration::from_secs(90);

pub(super) fn failed(
    kind: HttpErrorKind,
    error: impl std::error::Error + Send + Sync + 'static,
) -> HttpError {
    HttpError::new(kind, error)
}

struct Conn {
    sender: http1::SendRequest<HttpRequestBody>,
}

/// The pool of one host. The caller has a permit of a share before it asks,
/// and the shares over a pool are no more permits than its cap, so that a
/// request waits here only while a connection is closing.
pub struct Pool {
    cap: usize,
    permits: Arc<Semaphore>,
    /// The newest last, which is taken first.
    idle: Mutex<VecDeque<(Conn, Instant)>>,
    returned: Notify,
    /// Set for `https`.
    tls: Option<Arc<ClientConfig>>,
    connect_within: Duration,
    #[cfg(test)]
    pub(super) sockets: Arc<super::socket::Sockets>,
}

impl std::fmt::Debug for Pool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pool").field("cap", &self.cap).finish()
    }
}

impl Pool {
    pub fn new(cap: usize, tls: Option<Arc<ClientConfig>>, connect_within: Duration) -> Arc<Self> {
        Arc::new(Self {
            cap,
            permits: Arc::new(Semaphore::new(cap)),
            idle: Mutex::default(),
            returned: Notify::new(),
            tls,
            connect_within,
            #[cfg(test)]
            sockets: Arc::default(),
        })
    }

    pub fn cap(&self) -> usize {
        self.cap
    }

    /// Permits that no socket holds.
    pub fn free(&self) -> usize {
        self.permits.available_permits()
    }

    fn idle(&self) -> std::sync::MutexGuard<'_, VecDeque<(Conn, Instant)>> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn take_idle(&self) -> Option<Conn> {
        let mut idle = self.idle();
        idle.retain(|(conn, since)| !conn.sender.is_closed() && since.elapsed() < IDLE);
        idle.pop_back().map(|(conn, _)| conn)
    }

    fn put_back(self: &Arc<Self>, mut conn: Conn) {
        let pool = Arc::downgrade(self);
        tokio::spawn(async move {
            // Ready once the response's body has been read to its end; an
            // error if the connection was closed instead.
            if conn.sender.ready().await.is_ok() {
                if let Some(pool) = pool.upgrade() {
                    pool.idle().push_back((conn, Instant::now()));
                    pool.returned.notify_one();
                }
            }
        });
    }

    async fn handshake(
        stream: impl AsyncRead + AsyncWrite + Send + Unpin + 'static,
    ) -> Result<Conn, HttpError> {
        let (sender, connection) = http1::Builder::new()
            .max_buf_size(MAX_BUF)
            .handshake::<_, HttpRequestBody>(TokioIo::new(stream))
            .await
            .map_err(|error| failed(HttpErrorKind::Connect, error))?;
        // The connection's errors reach the request through `sender`.
        tokio::spawn(connection);
        Ok(Conn { sender })
    }

    async fn connect(
        &self,
        host: String,
        port: u16,
        permit: OwnedSemaphorePermit,
    ) -> Result<Conn, HttpError> {
        let connecting = async {
            let tcp = TcpStream::connect((host.as_str(), port))
                .await
                .map_err(|error| failed(HttpErrorKind::Connect, error))?;
            tcp.set_nodelay(true)
                .map_err(|error| failed(HttpErrorKind::Connect, error))?;
            let held = Held {
                tcp,
                #[cfg(test)]
                _counted: super::socket::Counted::new(&self.sockets),
                _permit: permit,
            };
            let Some(tls) = &self.tls else {
                return Self::handshake(held).await;
            };
            let name = ServerName::try_from(host.clone())
                .map_err(|error| failed(HttpErrorKind::Connect, io::Error::other(error)))?;
            let stream = tokio_rustls::TlsConnector::from(tls.clone())
                .connect(name, held)
                .await
                .map_err(|error| failed(HttpErrorKind::Connect, error))?;
            Self::handshake(stream).await
        };
        tokio::time::timeout(self.connect_within, connecting)
            .await
            .map_err(|error| failed(HttpErrorKind::Connect, error))?
    }

    /// An idle connection, or, once one of the cap's permits is had, a new
    /// one. A request given up while it waits leaves no connect behind.
    async fn acquire(&self, host: &str, port: u16) -> Result<Conn, HttpError> {
        loop {
            let returned = self.returned.notified();
            tokio::pin!(returned);
            returned.as_mut().enable();
            if let Some(conn) = self.take_idle() {
                return Ok(conn);
            }
            tokio::select! {
                _ = returned => continue,
                permit = self.permits.clone().acquire_owned() => {
                    let permit = permit.expect("never closed");
                    return self.connect(host.to_string(), port, permit).await;
                }
            }
        }
    }

    /// Send `request`, whose URL is absolute. `ready` is awaited once a
    /// connection is in hand, right before the request is handed to it: on
    /// `false` it is given up unsent, and the connection kept.
    pub(super) async fn send(
        self: &Arc<Self>,
        mut request: HttpRequest,
        ready: impl Future<Output = bool>,
    ) -> Result<http::Response<Incoming>, HttpError> {
        let uri = request.uri().clone();
        let host = uri.host().unwrap_or_default().to_string();
        let default = if self.tls.is_some() { 443 } else { 80 };
        let port = uri.port_u16().unwrap_or(default);
        // `client::conn` writes neither the path form nor `Host`.
        let authority = uri.authority().map(|a| a.to_string()).unwrap_or_default();
        let path = uri.path_and_query().map(|p| p.as_str()).unwrap_or("/");
        *request.uri_mut() = path
            .parse::<http::Uri>()
            .map_err(|error| failed(HttpErrorKind::Request, error))?;
        let named = http::HeaderValue::from_str(&authority)
            .map_err(|error| failed(HttpErrorKind::Request, error))?;
        request.headers_mut().insert(http::header::HOST, named);
        // A URL may carry a host in IPv6's brackets, which a connect may not.
        let bare = host.trim_start_matches('[').trim_end_matches(']');
        let mut conn = self.acquire(bare, port).await?;
        if !ready.await {
            self.put_back(conn);
            let refused = io::Error::other("given up unsent: the right to send it was lost");
            return Err(failed(HttpErrorKind::Unknown, refused));
        }
        let sent = conn.sender.try_send_request(request).await;
        let response = sent.map_err(|mut error| {
            // Handed back whole, it never left: as on a connection the store
            // had closed while it sat idle. The library tries such again.
            let kind = match error.take_message() {
                Some(_) => HttpErrorKind::Request,
                None => HttpErrorKind::Interrupted,
            };
            failed(kind, error.into_error())
        })?;
        self.put_back(conn);
        Ok(response)
    }
}
