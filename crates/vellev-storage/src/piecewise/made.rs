//! A frame whose body is written twice over: once to measure it, as its
//! header says how long it is and what it sums to, and once handed on.

use std::io::Write;

use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use tokio::sync::mpsc;

use super::unwritten;
use crate::format::{header, Kind};
use crate::{Result, StorageError};

/// How much of a file is made before it is handed on.
const MADE_AT_ONCE: usize = 1024 * 1024;

/// A file that can be made as often as it is asked for, the same each time.
pub(crate) trait Body: Send + 'static {
    /// What the frame's header says it is.
    fn framed_as(&self) -> (Kind, u16);
    /// Write the body to `to`.
    fn write(&mut self, to: &mut dyn Write) -> Result<()>;
}

/// The length and sum of what is written to it.
#[derive(Default)]
struct Measured {
    length: usize,
    sum: crc32fast::Hasher,
}

impl Measured {
    fn came(&self) -> (usize, u32) {
        (self.length, self.sum.clone().finalize())
    }
}

impl Write for Measured {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.length += bytes.len();
        self.sum.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// What is written to it, handed on a piece at a time, each when the one
/// before has been taken.
struct Sent {
    piece: Vec<u8>,
    to: mpsc::Sender<Result<Bytes>>,
    measured: Measured,
}

impl Sent {
    fn hand_on(&mut self) -> std::io::Result<()> {
        if self.piece.is_empty() {
            return Ok(());
        }
        let next = Vec::with_capacity(MADE_AT_ONCE);
        let piece = Bytes::from(std::mem::replace(&mut self.piece, next));
        let taken = self.to.blocking_send(Ok(piece));
        taken.map_err(|_| std::io::Error::other("the copy is no longer wanted"))
    }
}

impl Write for Sent {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let taken = bytes.len().min(MADE_AT_ONCE - self.piece.len());
        self.piece.extend_from_slice(&bytes[..taken]);
        self.measured.write_all(&bytes[..taken])?;
        if self.piece.len() == MADE_AT_ONCE {
            self.hand_on()?;
        }
        Ok(taken)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.hand_on()
    }
}

/// The frame of the body `learn` says how to make, a piece at a time,
/// measured first and then made as it is taken. One that cannot be made to
/// its end, as it was measured, ends in a failure.
pub(crate) async fn made<B: Body>(
    learn: impl FnOnce() -> Result<B> + Send + 'static,
) -> Result<BoxStream<'static, Result<Bytes>>> {
    let (mut body, measured) = blocking(move || {
        let mut body = learn()?;
        let mut measured = Measured::default();
        body.write(&mut measured)?;
        Ok((body, measured))
    })
    .await?;
    let (to, pieces) = mpsc::channel(1);
    let failed = to.clone();
    let make = move || {
        let (kind, version) = body.framed_as();
        let mut sent = Sent {
            piece: header(kind, version, measured.length, &measured.sum).to_vec(),
            to,
            measured: Measured::default(),
        };
        body.write(&mut sent)?;
        // Before the last piece, so that a file that is not the one measured
        // is never whole.
        if sent.measured.came() != measured.came() {
            let other = "a file read twice did not make the same copy";
            return Err(StorageError::Background(other.into()));
        }
        sent.flush().map_err(unwritten)
    };
    tokio::spawn(async move {
        if let Err(error) = blocking(make).await {
            // Nobody to tell if the copy is no longer wanted.
            let _ = failed.send(Err(error)).await;
        }
    });
    let pieces = stream::unfold(pieces, |mut pieces| async move {
        let piece = pieces.recv().await?;
        Some((piece, pieces))
    });
    Ok(pieces.boxed())
}

/// Run `work` off the async threads.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(crate::account::carried(work))
        .await
        .map_err(StorageError::unjoined)?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn work_that_panics_as_a_copy_is_made_says_that_it_panicked() {
        let failed = blocking::<()>(|| panic!("a copy's making panics, as a test asks")).await;

        assert!(
            matches!(failed, Err(StorageError::Panicked(_))),
            "{failed:?}"
        );
    }
}
