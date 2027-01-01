//! PROTOTYPE, NOT TO MERGE (DW-1113). A socket and the permit it counts
//! against: the socket is closed first, then the permit is given back.

use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::OwnedSemaphorePermit;

/// Sockets this process has open or connecting, and the most it has had:
/// counted apart from the permits, so that a fault in them shows.
static OPEN: AtomicUsize = AtomicUsize::new(0);
pub static MOST_OPEN: AtomicUsize = AtomicUsize::new(0);

/// One socket's place. Counted out before its permit is given back.
pub struct Place {
    _open: Open,
    _permit: Option<OwnedSemaphorePermit>,
}

impl Place {
    pub fn new(permit: Option<OwnedSemaphorePermit>) -> Self {
        MOST_OPEN.fetch_max(OPEN.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
        Self {
            _open: Open,
            _permit: permit,
        }
    }
}

struct Open;

impl Drop for Open {
    fn drop(&mut self) {
        OPEN.fetch_sub(1, Ordering::SeqCst);
    }
}

pub struct Held {
    // Fields are dropped in this order.
    pub tcp: TcpStream,
    pub _place: Place,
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
