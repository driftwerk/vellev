//! A socket and the permit it counts against: the socket is closed first,
//! then the permit is given back.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::OwnedSemaphorePermit;

/// Whatever holds this holds the connection's permit with it, so that the
/// permit lasts as long as hyper keeps the socket, not as long as a request.
pub(super) struct Held {
    // Fields are dropped in this order.
    pub(super) tcp: TcpStream,
    /// Counted apart from the permits, so that a fault in them shows.
    #[cfg(test)]
    pub(super) _counted: Counted,
    pub(super) _permit: OwnedSemaphorePermit,
}

/// The sockets a pool has open or connecting now, and the most it has had.
#[cfg(test)]
#[derive(Debug, Default)]
pub(super) struct Sockets {
    pub(super) open: std::sync::atomic::AtomicUsize,
    pub(super) most: std::sync::atomic::AtomicUsize,
}

#[cfg(test)]
pub(super) struct Counted(std::sync::Arc<Sockets>);

#[cfg(test)]
impl Counted {
    pub(super) fn new(sockets: &std::sync::Arc<Sockets>) -> Self {
        use std::sync::atomic::Ordering::SeqCst;
        sockets
            .most
            .fetch_max(sockets.open.fetch_add(1, SeqCst) + 1, SeqCst);
        Self(sockets.clone())
    }
}

#[cfg(test)]
impl Drop for Counted {
    fn drop(&mut self) {
        self.0
            .open
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl AsyncRead for Held {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_read(cx, buf)
    }
}

impl AsyncWrite for Held {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.tcp).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_shutdown(cx)
    }
}
