//! PROTOTYPE (DW-1113). A single-host pool over hyper's HTTP/1 client
//! connection and rustls. A connect starts only once a permit is had, and
//! the socket keeps the permit until hyper drops it.

use std::collections::VecDeque;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use http::{header, Method, Uri};
use hyper::body::Incoming;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use object_store::client::{HttpError, HttpErrorKind, HttpRequest, HttpRequestBody};
use tokio::net::TcpStream;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::ClientConfig;

use crate::socket::{Held, Place};

const MAX_BUF: usize = 64 * 1024;
const IDLE: Duration = Duration::from_secs(90);
const CONNECT_WITHIN: Duration = Duration::from_secs(5);

/// A bug planted on purpose, to see rule 1 fail.
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Plant {
    None,
    /// The permit is given back once the response's head has come.
    ReleaseAtResponse,
    /// A connect is started without waiting for a permit, and goes on when
    /// an idle connection served the request.
    DetachedConnect,
    /// Beside each connection, a socket opened outside the counted path and
    /// kept: only the server can see it.
    Uncounted,
}

struct Conn {
    sender: http1::SendRequest<HttpRequestBody>,
    /// Held here only under `ReleaseAtResponse`; otherwise the socket has it.
    permit: Option<OwnedSemaphorePermit>,
}

/// How long requests waited for a connection, and how many at once.
#[derive(Default)]
pub struct Stats {
    waiting: AtomicUsize,
    under_way: AtomicUsize,
    pub most_waiting: AtomicUsize,
    pub most_under_way: AtomicUsize,
    pub waits: Mutex<Vec<Wait>>,
}

impl Stats {
    /// The requests waiting for a connection now.
    pub fn waiting(&self) -> usize {
        self.waiting.load(Ordering::SeqCst)
    }

    pub fn clear(&self) {
        self.waits.lock().unwrap().clear();
        self.most_waiting.store(0, Ordering::SeqCst);
        self.most_under_way.store(0, Ordering::SeqCst);
    }
}

tokio::task_local! {
    /// Set over the shipper's sweep, to tell its requests from the rest.
    pub static SHIPPER: ();
}

/// One request's wait for a connection.
#[derive(Clone)]
pub struct Wait {
    pub method: Method,
    pub shipper: bool,
    /// An upload of one part.
    pub part: bool,
    pub waited: Duration,
}

struct Counted<'a>(&'a AtomicUsize);

impl<'a> Counted<'a> {
    fn new(now: &'a AtomicUsize, most: &AtomicUsize) -> Self {
        most.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
        Self(now)
    }
}

impl Drop for Counted<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

pub fn failed(
    kind: HttpErrorKind,
    error: impl std::error::Error + Send + Sync + 'static,
) -> HttpError {
    HttpError::new(kind, error)
}

pub struct Pool {
    cap: usize,
    permits: Arc<Semaphore>,
    idle: Mutex<VecDeque<(Conn, Instant)>>,
    returned: Notify,
    tls: Arc<ClientConfig>,
    plant: Plant,
    pub stats: Stats,
    /// Held only under `Uncounted`.
    uncounted: Mutex<Vec<TcpStream>>,
}

impl Pool {
    pub fn new(cap: usize, tls: Arc<ClientConfig>, plant: Plant) -> Arc<Self> {
        Arc::new(Self {
            cap,
            permits: Arc::new(Semaphore::new(cap)),
            idle: Mutex::default(),
            returned: Notify::new(),
            tls,
            plant,
            stats: Stats::default(),
            uncounted: Mutex::default(),
        })
    }

    /// Permits no socket holds.
    pub fn free(&self) -> usize {
        self.permits.available_permits()
    }

    pub fn cap(&self) -> usize {
        self.cap
    }

    pub fn close_idle(&self) {
        self.idle.lock().unwrap().clear();
    }

    pub fn idle(&self) -> usize {
        self.idle.lock().unwrap().len()
    }

    fn take_idle(&self) -> Option<Conn> {
        let mut idle = self.idle.lock().unwrap();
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
                    pool.idle.lock().unwrap().push_back((conn, Instant::now()));
                    pool.returned.notify_one();
                }
            }
        });
    }

    async fn connect(
        &self,
        uri: &Uri,
        permit: Option<OwnedSemaphorePermit>,
    ) -> Result<Conn, HttpError> {
        let host = uri.host().unwrap_or_default().to_string();
        let port = uri.port_u16().unwrap_or(443);
        let (socket_permit, kept) = match self.plant {
            Plant::ReleaseAtResponse => (None, permit),
            _ => (permit, None),
        };
        let tls = tokio_rustls::TlsConnector::from(self.tls.clone());
        if self.plant == Plant::Uncounted {
            let tcp = TcpStream::connect((host.as_str(), port))
                .await
                .map_err(|error| failed(HttpErrorKind::Connect, error))?;
            self.uncounted.lock().unwrap().push(tcp);
        }
        let place = Place::new(socket_permit);
        let connecting = async move {
            let tcp = TcpStream::connect((host.as_str(), port)).await?;
            tcp.set_nodelay(true)?;
            let name = ServerName::try_from(host).map_err(io::Error::other)?;
            let held = Held { tcp, _place: place };
            tls.connect(name, held).await
        };
        let stream = tokio::time::timeout(CONNECT_WITHIN, connecting)
            .await
            .map_err(|error| failed(HttpErrorKind::Connect, error))?
            .map_err(|error| failed(HttpErrorKind::Connect, error))?;
        let (sender, connection) = http1::Builder::new()
            .max_buf_size(MAX_BUF)
            .handshake::<_, HttpRequestBody>(TokioIo::new(stream))
            .await
            .map_err(|error| failed(HttpErrorKind::Connect, error))?;
        tokio::spawn(connection);
        Ok(Conn {
            sender,
            permit: kept,
        })
    }

    /// An idle connection, or, once one of the cap's permits is had, a new
    /// one. A request given up while it waits leaves no connect behind.
    async fn acquire(self: &Arc<Self>, uri: &Uri) -> Result<Conn, HttpError> {
        loop {
            let returned = self.returned.notified();
            tokio::pin!(returned);
            returned.as_mut().enable();
            if let Some(conn) = self.take_idle() {
                return Ok(conn);
            }
            if self.plant == Plant::DetachedConnect {
                let (pool, uri) = (self.clone(), uri.clone());
                let (done, connected) = tokio::sync::oneshot::channel();
                tokio::spawn(async move {
                    let made = pool.connect(&uri, None).await;
                    if let Err(Ok(conn)) = done.send(made) {
                        pool.put_back(conn);
                    }
                });
                tokio::select! {
                    biased;
                    _ = returned => continue,
                    made = connected => return made.expect("the connect task answers"),
                }
            }
            tokio::select! {
                _ = returned => continue,
                permit = self.permits.clone().acquire_owned() => {
                    return self.connect(uri, Some(permit.expect("never closed"))).await;
                }
            }
        }
    }

    pub async fn send(
        self: &Arc<Self>,
        mut request: HttpRequest,
        before: Duration,
    ) -> Result<http::Response<Incoming>, HttpError> {
        let uri = request.uri().clone();
        // `client::conn` writes neither the path form nor `Host`.
        let authority = uri.authority().map(|a| a.to_string()).unwrap_or_default();
        let path = uri.path_and_query().map(|p| p.as_str()).unwrap_or("/");
        *request.uri_mut() = path
            .parse::<Uri>()
            .map_err(|e| failed(HttpErrorKind::Request, e))?;
        let host = authority
            .parse()
            .map_err(|e: header::InvalidHeaderValue| failed(HttpErrorKind::Request, e))?;
        request.headers_mut().insert(header::HOST, host);
        let _under_way = Counted::new(&self.stats.under_way, &self.stats.most_under_way);
        let asked = Instant::now();
        let mut conn = {
            let _waiting = Counted::new(&self.stats.waiting, &self.stats.most_waiting);
            self.acquire(&uri).await?
        };
        let waited = Wait {
            method: request.method().clone(),
            shipper: SHIPPER.try_with(|_| ()).is_ok(),
            part: uri.query().is_some_and(|q| q.contains("partNumber")),
            waited: before + asked.elapsed(),
        };
        self.stats.waits.lock().unwrap().push(waited);
        let response = conn
            .sender
            .send_request(request)
            .await
            .map_err(|e| failed(HttpErrorKind::Interrupted, e))?;
        // Under `ReleaseAtResponse`, the fault: given back with the body
        // still to come.
        conn.permit = None;
        self.put_back(conn);
        Ok(response)
    }
}
