//! A framed file read, rewritten and handed on a piece at a time (DW-1125):
//! for the copies a backup makes leaving collections out, which would
//! otherwise hold each file whole, decoded and encoded again.

mod made;

pub(crate) use made::{made, Body};

use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use bytes::{Buf, Bytes};
use futures::stream::{BoxStream, StreamExt};
use serde::de::DeserializeOwned;
use serde::Serialize;
use tokio::runtime::Handle;

use crate::backups::local_parts;
use crate::blobs::Blobs;
use crate::format::{kind_of_header, stamp, Framed, Kind, BODY, FORMAT_VERSION};
use crate::{Result, StorageError};

/// The format `frame` is stamped as.
pub(crate) fn stamped(frame: &[u8]) -> u16 {
    stamp(frame).unwrap_or(FORMAT_VERSION)
}

/// One try at one copy, shared by the files it is made from.
#[derive(Debug)]
pub(crate) struct Attempt {
    /// Whether to read the copies on local disk, where there are any.
    local: bool,
    at_fault: AtomicBool,
    given_up: AtomicBool,
}

impl Attempt {
    pub fn reading_local(local: bool) -> Arc<Self> {
        Arc::new(Self {
            local,
            at_fault: AtomicBool::new(false),
            given_up: AtomicBool::new(false),
        })
    }

    /// Whether a copy on local disk did not read: the try is then to be made
    /// again from the store. It is not gone back on here, as part of the
    /// copy may be written by then.
    pub fn local_at_fault(&self) -> bool {
        self.at_fault.load(Ordering::SeqCst)
    }

    /// Stops the reading when dropped, as whoever waits for the copy is:
    /// the places it was made in are free from then.
    pub fn while_wanted(self: &Arc<Self>) -> Wanted {
        Wanted(self.clone())
    }
}

pub(crate) struct Wanted(Arc<Attempt>);

impl Drop for Wanted {
    fn drop(&mut self) {
        self.0.given_up.store(true, Ordering::SeqCst);
    }
}

/// A file to be read through as often as it takes.
pub(crate) struct Source {
    primary: Arc<dyn Blobs>,
    pub key: String,
    kind: Kind,
    attempt: Arc<Attempt>,
}

impl Source {
    pub fn new(primary: Arc<dyn Blobs>, key: &str, kind: Kind, attempt: Arc<Attempt>) -> Self {
        Self {
            primary,
            key: key.to_string(),
            kind,
            attempt,
        }
    }

    /// Whether a copy on local disk did not read, in this file or another
    /// of the same try.
    pub fn local_at_fault(&self) -> bool {
        self.attempt.local_at_fault()
    }

    /// Read the file through to see that it is one whole frame, holding only
    /// the part that has come, and give its format. Asked before anything is
    /// decoded from it: a value is gathered to the length it says it has, so
    /// a damaged length would have all the rest of the file held before the
    /// sum at its end told of the damage. No limit on a length would do, as
    /// none holds of every row.
    pub fn checked(&mut self) -> Result<u16> {
        self.read(|input, version| {
            input.skip_rest()?;
            Ok(version)
        })
    }

    /// Read the file through, giving `read` its body and format, and see
    /// that it was one whole frame. From its copy on local disk if the try
    /// reads those and there is one, and from the store if not.
    /// Waits where it stands: for a blocking thread.
    pub fn read<T>(&mut self, mut read: impl FnMut(&mut Input<'_>, u16) -> Result<T>) -> Result<T> {
        if self.attempt.local {
            let local = Handle::current().block_on(self.primary.local(&self.key));
            if let Ok(Some(local)) = local {
                let done = self.through(local_parts(local, &self.key), &mut read);
                // A failure to write is not the file's.
                if let Err(error) = &done {
                    if !matches!(error, StorageError::Background(_)) {
                        tracing::warn!(key = self.key, %error, "a cache entry could not be read; reading the store");
                        self.attempt.at_fault.store(true, Ordering::SeqCst);
                        if matches!(error, StorageError::Corrupt { .. }) {
                            Handle::current().block_on(self.primary.forget_damaged(&self.key));
                        }
                    }
                }
                return done;
            }
        }
        self.through(self.primary.parts(&self.key), &mut read)
    }

    fn through<T>(
        &self,
        parts: BoxStream<'_, Result<Bytes>>,
        read: &mut impl FnMut(&mut Input<'_>, u16) -> Result<T>,
    ) -> Result<T> {
        let mut input = Input {
            key: &self.key,
            parts,
            part: Bytes::new(),
            framed: Framed::default(),
            failed: None,
            given_up: &self.attempt.given_up,
        };
        let header = input.next_bytes::<BODY>()?;
        if kind_of_header(&self.key, &header)? != self.kind {
            return Err(input.said("not the kind of file it is named for"));
        }
        let read = read(&mut input, stamped(&header))?;
        if input.skip_rest()? > 0 {
            return Err(input.said("bytes follow the encoded value"));
        }
        input.framed.came_whole(&self.key)?;
        Ok(read)
    }
}

/// A file as it is read, a part at a time, summed as it goes.
pub(crate) struct Input<'a> {
    pub key: &'a str,
    parts: BoxStream<'a, Result<Bytes>>,
    /// What has come and not been read.
    part: Bytes,
    framed: Framed,
    /// Why no more came, kept for [`Self::said`] to say.
    failed: Option<StorageError>,
    given_up: &'a AtomicBool,
}

impl Input<'_> {
    /// The length of the body, as the header says it is.
    pub fn body_length(&self) -> u64 {
        let whole = self.framed.declared().unwrap_or(0);
        whole.saturating_sub(BODY as u64)
    }

    /// Whether anything is left to read, waiting for the next part if so.
    fn more(&mut self) -> std::io::Result<bool> {
        while self.part.is_empty() {
            if self.given_up.load(Ordering::SeqCst) {
                let unwanted = "the copy is no longer wanted";
                self.failed = Some(StorageError::Background(unwanted.into()));
                return Err(std::io::Error::other(unwanted));
            }
            match Handle::current().block_on(self.parts.next()) {
                Some(Ok(part)) => {
                    self.framed.update(&part);
                    self.part = part;
                }
                Some(Err(error)) => {
                    self.failed = Some(error);
                    return Err(std::io::Error::other("the file did not read"));
                }
                None => return Ok(false),
            }
        }
        Ok(true)
    }

    /// Why the file did not read, if it did not; `error` of it otherwise.
    pub fn said(&mut self, error: impl ToString) -> StorageError {
        self.failed
            .take()
            .unwrap_or_else(|| StorageError::corrupt(self.key, error.to_string()))
    }

    pub fn next_bytes<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut bytes = [0; N];
        self.read_exact(&mut bytes).map_err(|e| self.said(e))?;
        Ok(bytes)
    }

    /// The next `count` bytes, to `to`.
    pub fn pass(&mut self, mut count: u64, to: &mut dyn Write) -> Result<()> {
        while count > 0 {
            if !self.more().map_err(|e| self.said(e))? {
                return Err(self.said("shorter than it says"));
            }
            let taken = count.min(self.part.len() as u64) as usize;
            to.write_all(&self.part[..taken]).map_err(unwritten)?;
            self.part.advance(taken);
            count -= taken as u64;
        }
        Ok(())
    }

    pub fn skip_rest(&mut self) -> Result<u64> {
        let mut skipped = 0;
        while self.more().map_err(|e| self.said(e))? {
            skipped += self.part.len() as u64;
            self.part.clear();
        }
        Ok(skipped)
    }

    /// The next encoded value, decoded.
    pub fn value<T: DeserializeOwned>(&mut self) -> Result<T> {
        let value = T::deserialize(&mut rmp_serde::Deserializer::new(&mut *self));
        value.map_err(|e| self.said(e))
    }

    /// The next encoded value, passed over.
    pub fn skip_value(&mut self) -> Result<()> {
        self.pass_value(&mut std::io::sink())
    }

    /// The next encoded value, to `to` as it is, never held whole.
    pub fn pass_value(&mut self, to: &mut dyn Write) -> Result<()> {
        let mut left = 1u64;
        while left > 0 {
            left -= 1;
            let [marker] = self.next_bytes::<1>()?;
            to.write_all(&[marker]).map_err(unwritten)?;
            // The bytes of a length that follow, the bytes besides them, and
            // how many values each one of the length stands for.
            let (sized, mut plain, each) = match marker {
                0x00..=0x7f | 0xe0..=0xff | 0xc0 | 0xc2 | 0xc3 => (0, 0, 0),
                0x80..=0x8f => {
                    left += 2 * u64::from(marker & 0x0f);
                    (0, 0, 0)
                }
                0x90..=0x9f => {
                    left += u64::from(marker & 0x0f);
                    (0, 0, 0)
                }
                0xa0..=0xbf => (0, u64::from(marker & 0x1f), 0),
                0xc4 | 0xd9 => (1, 0, 0),
                0xc5 | 0xda => (2, 0, 0),
                0xc6 | 0xdb => (4, 0, 0),
                0xc7 => (1, 1, 0),
                0xc8 => (2, 1, 0),
                0xc9 => (4, 1, 0),
                0xcc | 0xd0 => (0, 1, 0),
                0xcd | 0xd1 => (0, 2, 0),
                0xca | 0xce | 0xd2 => (0, 4, 0),
                0xcb | 0xcf | 0xd3 => (0, 8, 0),
                0xd4 => (0, 2, 0),
                0xd5 => (0, 3, 0),
                0xd6 => (0, 5, 0),
                0xd7 => (0, 9, 0),
                0xd8 => (0, 17, 0),
                0xdc => (2, 0, 1),
                0xdd => (4, 0, 1),
                0xde => (2, 0, 2),
                0xdf => (4, 0, 2),
                0xc1 => return Err(self.said("a marker that means nothing")),
            };
            let mut length = 0u64;
            for _ in 0..sized {
                let [byte] = self.next_bytes::<1>()?;
                to.write_all(&[byte]).map_err(unwritten)?;
                length = length << 8 | u64::from(byte);
            }
            match each {
                0 => plain += length,
                each => left += each * length,
            }
            self.pass(plain, to)?;
        }
        Ok(())
    }

    /// The length of the map or array that comes next, whose markers are
    /// `fixed` and the fifteen after, `wide` and the one after.
    fn length(&mut self, fixed: u8, wide: u8) -> Result<u32> {
        let [marker] = self.next_bytes::<1>()?;
        match marker {
            _ if marker & 0xf0 == fixed => Ok(u32::from(marker & 0x0f)),
            _ if marker == wide => Ok(u32::from(u16::from_be_bytes(self.next_bytes()?))),
            _ if marker == wide + 1 => Ok(u32::from_be_bytes(self.next_bytes()?)),
            _ => Err(self.said("not what was to come")),
        }
    }

    pub fn map(&mut self) -> Result<u32> {
        self.length(0x80, 0xde)
    }

    pub fn array(&mut self) -> Result<u32> {
        self.length(0x90, 0xdc)
    }
}

impl Read for Input<'_> {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        if into.is_empty() || !self.more()? {
            return Ok(0);
        }
        let taken = into.len().min(self.part.len());
        self.part.copy_to_slice(&mut into[..taken]);
        Ok(taken)
    }
}

pub(crate) fn unwritten(error: std::io::Error) -> StorageError {
    StorageError::Background(error.to_string())
}

pub(crate) fn put_value<T: Serialize + ?Sized>(to: &mut dyn Write, value: &T) -> Result<()> {
    let bytes = rmp_serde::to_vec_named(value).map_err(|e| StorageError::Encode(e.to_string()))?;
    to.write_all(&bytes).map_err(unwritten)
}

fn put_length(to: &mut dyn Write, fixed: u8, wide: u8, length: u32) -> Result<()> {
    let written = match u16::try_from(length) {
        Ok(length) if length < 16 => to.write_all(&[fixed | length as u8]),
        Ok(length) => to
            .write_all(&[wide])
            .and_then(|()| to.write_all(&length.to_be_bytes())),
        Err(_) => to
            .write_all(&[wide + 1])
            .and_then(|()| to.write_all(&length.to_be_bytes())),
    };
    written.map_err(unwritten)
}

pub(crate) fn put_map(to: &mut dyn Write, length: u32) -> Result<()> {
    put_length(to, 0x80, 0xde, length)
}

pub(crate) fn put_array(to: &mut dyn Write, length: u32) -> Result<()> {
    put_length(to, 0x90, 0xdc, length)
}
