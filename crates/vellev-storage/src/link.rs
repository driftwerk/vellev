//! Links: what continuous backup ships for each committed head, one per
//! position, to the backup store (DW-668, amendment 1).
//!
//! A link is created once, under its position alone, by
//! [`crate::blobs::Blobs::put_new`], at
//! `_backups/{tenant}/ship/{lineage}/{cluster}/{incarnation}/{partition}/links/{position:020}.link`.
//! It is a header, which says what was committed there, and the head's
//! frame, byte for byte as the primary holds it:
//!
//! - **inline**, after the header in the link itself, when both fit in
//!   [`inline_most`] (every ordinary commit);
//! - or **spilled**: shipped first, as an ordinary file under
//!   `frames/{original key}` beside `links/`, which the link then names
//!   by the key in its header. A log has no bound on its size (a patch
//!   logs the whole object it patched), so a frame of any size is shipped.
//!
//! A link is framed by its own magic, [`LINK_VERSION`] and a CRC32 over
//! the header, not as a file of `format::Kind`: it is read only by backup
//! code, and its version is not the cluster's file format (see
//! docs/compatibility.md).
//!
//! Two links of one position are of the same commit when every field of
//! their headers but `body` is the same ([`Header::differs`]); one shipped
//! inline by one node and spilled by another, whose stores create files
//! of different sizes at most, is one commit. Anything else at a position
//! is a fork.
//!
//! A manifest's header lists its checkpoint files only: its segments,
//! their indexes and vectors files. The logs it replays are the positions
//! just after `replay_after` up to just before its own, each with a link
//! of its own.
//!
//! `before` names the position and frame sum of the commit before. A link
//! with none has no predecessor in its timeline: what that may be (the
//! first commit, or a base the timeline starts from) is for the reader of
//! a chain to judge, not for a link alone.

use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use vellev_core::{Partition as PartitionNumber, TenantId};

use crate::blobs::Layout;
use crate::coordinator::{ClusterId, Generation, Incarnation, Lineage, LogPosition, PartitionKey};
use crate::{Result, StorageError};

/// The newest form of link this release reads.
///
/// Version 1 is every link before a gap could be declared; version 2 adds
/// [`Header::gap`], and is written only for a link that declares one
/// (DW-1031): a link that declares none is written as version 1, byte for
/// byte as it always was. See docs/compatibility.md, "Links".
pub const LINK_VERSION: u16 = 2;

/// The first link version, and the one written for a link with no gap.
const FIRST_VERSION: u16 = 1;

/// The most a link with its frame inline may be, whatever its store
/// creates.
pub const INLINE_MOST: usize = 8 * 1024 * 1024;

const MAGIC: [u8; 4] = *b"VLNK";
/// Magic, version, the header's length and the CRC32 over the version,
/// the length and the header.
const PREAMBLE: usize = 4 + 2 + 4 + 4;

/// A SHA-256, as lowercase hex.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Sum(pub String);

impl Sum {
    /// The SHA-256 of `bytes`.
    pub fn of(bytes: &[u8]) -> Self {
        let digest = Sha256::digest(bytes);
        Self(digest.iter().map(|byte| format!("{byte:02x}")).collect())
    }
}

/// What kind of head a link ships.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Head {
    Log,
    Manifest,
}

impl Head {
    /// The directory of a partition its files lie in.
    fn kind(self) -> &'static str {
        match self {
            Head::Log => "log",
            Head::Manifest => "manifest",
        }
    }
}

/// The commit before a link's: its position and its frame's sum.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Before {
    pub position: LogPosition,
    pub sum: Sum,
}

/// Commits that were made and lost, declared by the link that starts a run
/// again after them (DW-1031): the partition's files were lost with its
/// store, and it was put back from what was shipped, which reached only
/// as far as `after`. The positions after `after`, up to the one before the
/// link's own, were committed and are in no link; they are not a point to
/// restore to, and nothing is replayed across them.
///
/// Only a base link, which has no commit before it, may declare one, and
/// only over at least one position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Gap {
    /// The newest position shipped before the gap.
    pub after: LogPosition,
}

impl Gap {
    /// The positions lost before a link at `position` that declares it:
    /// the first and the last, none if there are none.
    pub fn lost(&self, position: LogPosition) -> Option<(LogPosition, LogPosition)> {
        let (first, last) = (self.after.0.checked_add(1)?, position.0.checked_sub(1)?);
        (first <= last).then_some((LogPosition(first), LogPosition(last)))
    }
}

/// A checkpoint file a manifest needs: a segment, its index or its
/// vectors file, by its key in the primary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Needed {
    pub key: String,
    pub size: u64,
    pub sum: Sum,
}

/// Where a link's frame is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Body {
    /// After the header, in the link.
    Inline,
    /// Under `frames/{key}` beside the link, shipped before it.
    Spilled,
}

/// What a link says was committed at its position.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Header {
    pub tenant: TenantId,
    pub lineage: Lineage,
    pub cluster: ClusterId,
    pub incarnation: Incarnation,
    pub partition: PartitionNumber,
    pub position: LogPosition,
    /// The head's key in the primary.
    pub key: String,
    pub head: Head,
    pub generation: Generation,
    /// When the commit was made, by the database's clock, as
    /// `vellev.commits` has it.
    pub committed_at: DateTime<Utc>,
    /// The frame's SHA-256 and size.
    pub sum: Sum,
    pub size: u64,
    pub before: Option<Before>,
    /// A manifest's checkpoint files; none for a log.
    pub files: Vec<Needed>,
    pub body: Body,
    /// The commits lost before this one, if it declares any: a link of
    /// version 2. Left out of the encoding when none, so that a link
    /// without one is the bytes it was before there was one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gap: Option<Gap>,
}

impl Header {
    /// The fields in which `other` says another commit was made than this
    /// one: every field but `body`, by name. None if they are of one
    /// commit, however each was shipped. A field added to the header is
    /// compared unless it is named here as not: the fields are taken
    /// apart whole, so that one cannot be left out by forgetting it.
    pub fn differs(&self, other: &Header) -> Vec<&'static str> {
        let Header {
            tenant,
            lineage,
            cluster,
            incarnation,
            partition,
            position,
            key,
            head,
            generation,
            committed_at,
            sum,
            size,
            before,
            files,
            body: _,
            gap,
        } = self;
        [
            ("tenant", *tenant == other.tenant),
            ("lineage", *lineage == other.lineage),
            ("cluster", *cluster == other.cluster),
            ("incarnation", *incarnation == other.incarnation),
            ("partition", *partition == other.partition),
            ("position", *position == other.position),
            ("key", *key == other.key),
            ("head", *head == other.head),
            ("generation", *generation == other.generation),
            ("committed_at", *committed_at == other.committed_at),
            ("sum", *sum == other.sum),
            ("size", *size == other.size),
            ("before", *before == other.before),
            ("files", *files == other.files),
            // A link of version 1 cannot say what a link of version 2
            // does of the same commit, which a node that took the tenant
            // over may have shipped again: the gap is a difference only
            // where both say one.
            (
                "gap",
                gap.is_none() || other.gap.is_none() || *gap == other.gap,
            ),
        ]
        .into_iter()
        .filter(|(_, same)| !same)
        .map(|(field, _)| field)
        .collect()
    }

    fn encoded(&self) -> Vec<u8> {
        rmp_serde::to_vec_named(self).expect("a header is strings, numbers and lists of them")
    }

    /// The version of link this header is written as: the first, unless it
    /// declares a gap, which only the second can say.
    pub fn version(&self) -> u16 {
        match self.gap {
            Some(_) => 2,
            None => FIRST_VERSION,
        }
    }
}

/// Where one timeline of a partition's history is shipped: one cluster's
/// history of one incarnation of one tenant of one lineage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Timeline {
    pub tenant: TenantId,
    pub lineage: Lineage,
    pub cluster: ClusterId,
    pub incarnation: Incarnation,
    pub partition: PartitionNumber,
}

impl Timeline {
    /// The timeline a header says its link is of.
    pub fn of(header: &Header) -> Self {
        Self {
            tenant: header.tenant.clone(),
            lineage: header.lineage,
            cluster: header.cluster,
            incarnation: header.incarnation,
            partition: header.partition,
        }
    }

    pub fn prefix(&self) -> String {
        let Self {
            tenant,
            lineage,
            cluster,
            incarnation,
            partition,
        } = self;
        format!(
            "_backups/{tenant}/ship/{lineage}/{cluster}/{}/{}/",
            incarnation.0, partition.0
        )
    }

    /// Where the link of `position` is.
    pub fn link(&self, position: LogPosition) -> String {
        format!("{}links/{:020}.link", self.prefix(), position.0)
    }

    /// Where the declaration is that every checkpoint link of the timeline
    /// has a marker (DW-668 retention, [`Self::marker`]): put once, before
    /// the timeline's first link, and only by a shipper that finds the
    /// timeline holding no link at all. It says what it declares and a
    /// position no link is below: see [`markers_declared`].
    pub fn markers(&self) -> String {
        format!("{}markers", self.prefix())
    }

    /// Where the marker of the checkpoint link at `position` is: put before
    /// the link is, so that every checkpoint link a shipper that writes
    /// markers has made has one. A directory of its own, so that listing it
    /// lists the checkpoints and no log. Readers of the links never list it.
    pub fn marker(&self, position: LogPosition) -> String {
        format!("{}manifests/{:020}", self.prefix(), position.0)
    }

    /// Where the checkpoint file under `key` in the primary is copied to.
    pub fn file(&self, key: &str) -> String {
        format!("{}files/{key}", self.prefix())
    }

    /// Where the frame of the head under `key` in the primary is spilled.
    pub fn frame(&self, key: &str) -> String {
        format!("{}frames/{key}", self.prefix())
    }
}

/// What a timeline's `markers` object holds, which says the marker format
/// it declares and a position **no link is below**: where the timeline's
/// first link was about to be put, which a stall before it, then a re-base
/// to another checkpoint, can leave lower than the link that is first (it is
/// put once). Whoever reads it takes `first` as a lower bound, never as the
/// first link. Text, never empty, so that no store is asked for a file of no
/// bytes.
///
/// The declaration only excludes a timeline begun by code that wrote no
/// markers: a shipper that does not write them can still put links after
/// it, so that every checkpoint link has a marker is for whoever clears the
/// log to verify, not to take from this.
pub fn markers_declared(first: LogPosition) -> Bytes {
    Bytes::from(format!("vellev-markers 1\nfirst {:020}\n", first.0))
}

/// What a checkpoint link's marker holds: the position, as its key has it.
/// Never empty, for the same reason.
pub fn marker_body(position: LogPosition) -> Bytes {
    Bytes::from(format!("{:020}", position.0))
}

/// The most a link with its frame inline may be in a store that creates
/// files of `creates_at_most` bytes at most.
pub fn inline_most(creates_at_most: usize) -> usize {
    INLINE_MOST.min(creates_at_most)
}

/// Why a link cannot be made for a head.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unlinkable {
    /// The store creates no file only if none is there.
    NoCreate,
    /// Even with its frame spilled, the header is larger than the store
    /// creates.
    HeaderTooLarge { bytes: usize, most: usize },
}

/// How the head `header` describes is shipped to a store that creates
/// files of `creates_at_most` bytes at most: inline if the link with its
/// frame fits `inlined` bytes, held to [`inline_most`] of the store, else
/// spilled. Its `body` is not read.
///
/// A known limit: a checkpoint's header lists every file of the
/// checkpoint, about 170 bytes each, and is never spilled. One whose
/// header with its frame spilled is larger than the store creates cannot
/// be linked: the node stops shipping the run there with an alarm (a stall
/// of its own store's, [`crate::shipper::Stall::is_local`]), and so does
/// any node shipping to such a store, for as long as the partition holds
/// that many files. At a store's 16 MiB a part that is about 98,000
/// files, where a partition of a hundred million rows has a few hundred. Were stores of far smaller creates to be met, the
/// list of files could be spilled beside the frame, as a new link
/// version.
pub fn shape(
    header: &Header,
    creates_at_most: Option<usize>,
    inlined: usize,
) -> std::result::Result<Body, Unlinkable> {
    let most = creates_at_most.ok_or(Unlinkable::NoCreate)?;
    let link = |body| {
        let header = Header {
            body,
            ..header.clone()
        };
        PREAMBLE + header.encoded().len()
    };
    let size = usize::try_from(header.size).unwrap_or(usize::MAX);
    if link(Body::Inline).saturating_add(size) <= inlined.min(inline_most(most)) {
        return Ok(Body::Inline);
    }
    match link(Body::Spilled) {
        bytes if bytes <= most => Ok(Body::Spilled),
        bytes => Err(Unlinkable::HeaderTooLarge { bytes, most }),
    }
}

/// A link: its header and, if inline, its frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Link {
    pub header: Header,
    pub frame: Option<Bytes>,
}

/// Whether `frame` is the one `header` sums.
fn summed(header: &Header, frame: &[u8]) -> bool {
    frame.len() as u64 == header.size && Sum::of(frame) == header.sum
}

/// The link of `header`, with `frame` after it if its body is inline. The
/// frame must be the one the header sums, and given exactly when inline.
pub fn encode(header: &Header, frame: Option<&[u8]>) -> Result<Bytes> {
    let refused =
        |reason: &str| StorageError::Encode(format!("the link of {}: {reason}", header.key));
    let frame = match (header.body, frame) {
        (Body::Inline, Some(frame)) if summed(header, frame) => frame,
        (Body::Inline, Some(_)) => return Err(refused("the frame is not the one its header sums")),
        (Body::Inline, None) => return Err(refused("an inline link was given no frame")),
        (Body::Spilled, None) => &[],
        (Body::Spilled, Some(_)) => return Err(refused("a spilled link was given its frame")),
    };
    let encoded = header.encoded();
    let length = u32::try_from(encoded.len()).map_err(|_| refused("its header is too large"))?;
    let mut link = Vec::with_capacity(PREAMBLE + encoded.len() + frame.len());
    link.extend_from_slice(&MAGIC);
    link.extend_from_slice(&header.version().to_le_bytes());
    link.extend_from_slice(&length.to_le_bytes());
    let mut crc = crc32fast::Hasher::new();
    crc.update(&link[MAGIC.len()..]);
    crc.update(&encoded);
    link.extend_from_slice(&crc.finalize().to_le_bytes());
    link.extend_from_slice(&encoded);
    link.extend_from_slice(frame);
    Ok(Bytes::from(link))
}

/// The link read from under `key`, trusted only so far: refused unless it
/// is whole, of a version this release reads, lies where its header says
/// it does, names a head of its own partition at its own position, lists
/// only checkpoint files of that partition (none for a log), and, if
/// inline, carries the frame its header sums.
///
/// The version is read before the CRC is checked, as a later version may
/// frame its header otherwise: so a link whose version bytes are damaged
/// into a later version is refused as `UnsupportedVersion`, one this
/// release does not read, rather than as corrupt.
pub fn decode(key: &str, bytes: &[u8]) -> Result<Link> {
    decode_as(LINK_VERSION, key, bytes)
}

/// As [`decode`], by a release that reads links up to version `reads`: how
/// the release before is told to read what this one wrote, as far as the
/// version goes. For tests: it is this code with a lower limit, not the
/// other release's.
#[doc(hidden)]
pub fn decode_as(reads: u16, key: &str, bytes: &[u8]) -> Result<Link> {
    let corrupt = |reason: String| StorageError::corrupt(key, reason);
    let Some(preamble) = bytes.get(..PREAMBLE) else {
        return Err(corrupt("shorter than a link's preamble".into()));
    };
    if preamble[..4] != MAGIC {
        return Err(corrupt("not a link".into()));
    }
    let version = u16::from_le_bytes([preamble[4], preamble[5]]);
    if version == 0 {
        return Err(corrupt("link version zero".into()));
    }
    if version > reads {
        return Err(StorageError::UnsupportedVersion {
            key: key.to_string(),
            found: version,
            supported: reads,
        });
    }
    let length = u32::from_le_bytes(preamble[6..10].try_into().expect("four bytes")) as usize;
    let expected = u32::from_le_bytes(preamble[10..14].try_into().expect("four bytes"));
    let Some(encoded) = bytes.get(PREAMBLE..PREAMBLE.saturating_add(length)) else {
        return Err(corrupt("shorter than its header".into()));
    };
    let mut crc = crc32fast::Hasher::new();
    crc.update(&preamble[MAGIC.len()..10]);
    crc.update(encoded);
    if crc.finalize() != expected {
        return Err(corrupt("its header's checksum does not hold".into()));
    }
    let header: Header = crate::format::parse(key, encoded)?;
    let rest = &bytes[PREAMBLE + length..];
    let frame = match header.body {
        Body::Inline if summed(&header, rest) => Some(Bytes::copy_from_slice(rest)),
        Body::Inline => return Err(corrupt("its frame is not the one its header sums".into())),
        Body::Spilled if rest.is_empty() => None,
        Body::Spilled => return Err(corrupt("bytes follow a spilled link's header".into())),
    };
    // What a version says is what the header holds: a gap is declared by a
    // version 2 link and by no other.
    if header.version() != version {
        return Err(corrupt(format!(
            "it is a version {version} link, and its header is of version {}",
            header.version()
        )));
    }
    trusted(&header).map_err(corrupt)?;
    if Timeline::of(&header).link(header.position) != key {
        return Err(corrupt(format!(
            "it says it is the link of {} at position {}",
            Timeline::of(&header).prefix(),
            header.position.0
        )));
    }
    Ok(Link { header, frame })
}

/// Why `header` names what no link of its partition may name, if it does:
/// keys are read exactly as the partition lays them out, as restore puts
/// the frame back under the head's own key.
fn trusted(header: &Header) -> std::result::Result<(), String> {
    let partition = PartitionKey {
        tenant: header.tenant.clone(),
        partition: header.partition,
    };
    let layout = Layout(&partition);
    let named = |key| layout.named_by(key);
    let head = named(&header.key);
    let laid_out = head.is_some_and(|named| {
        named.kind == header.head.kind()
            && named.position == header.position
            && named.generation == header.generation
    });
    if !laid_out {
        return Err(format!(
            "it names {} as its partition's {} at position {} of generation {}",
            header.key,
            header.head.kind(),
            header.position.0,
            header.generation.0
        ));
    }
    if let Some(before) = &header.before {
        if before.position >= header.position {
            return Err(format!(
                "it says the commit before it is at position {}",
                before.position.0
            ));
        }
    }
    if let Some(gap) = &header.gap {
        if header.before.is_some() {
            return Err("it declares a gap, and names a commit before it".into());
        }
        if gap.lost(header.position).is_none() {
            return Err(format!(
                "it declares a gap after position {}, which loses none before {}",
                gap.after.0, header.position.0
            ));
        }
    }
    if header.head == Head::Log && !header.files.is_empty() {
        return Err("it is a log's, and lists files".into());
    }
    let checkpoint =
        |key| named(key).is_some_and(|named| matches!(named.kind, "segment" | "index" | "vectors"));
    match header.files.iter().find(|file| !checkpoint(&file.key)) {
        Some(file) => Err(format!(
            "it lists {}, no checkpoint file of its partition",
            file.key
        )),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use uuid::Uuid;

    use super::*;
    use crate::format::{self, Kind, LogSegment};

    const WRITER: &str = "8560994bc5f64972b4d9de1d3358753b";

    fn log_key(position: u64) -> String {
        format!("tenant-a/0/log/{position:020}-00000000000000000002-{WRITER}.log")
    }

    fn frame(position: u64) -> Bytes {
        let log = LogSegment {
            position: LogPosition(position),
            prev: Some(log_key(position - 1)),
            ops: Vec::new(),
            answered: Vec::new(),
        };
        format::encode(Kind::Log, &log).unwrap()
    }

    /// The header of the log at position 7 whose frame is `frame`.
    fn header(frame: &[u8]) -> Header {
        Header {
            tenant: TenantId::new("tenant-a").unwrap(),
            lineage: Lineage(Uuid::from_u128(1)),
            cluster: ClusterId(Uuid::from_u128(2)),
            incarnation: Incarnation(3),
            partition: PartitionNumber(0),
            position: LogPosition(7),
            key: log_key(7),
            head: Head::Log,
            generation: Generation(2),
            committed_at: Utc.with_ymd_and_hms(2026, 10, 12, 9, 0, 0).unwrap()
                + chrono::Duration::microseconds(123_456),
            sum: Sum::of(frame),
            size: frame.len() as u64,
            before: Some(Before {
                position: LogPosition(6),
                sum: Sum::of(b"the frame at six"),
            }),
            files: Vec::new(),
            body: Body::Inline,
            gap: None,
        }
    }

    fn manifest_header() -> Header {
        let prefix = "tenant-a/0";
        let at = format!("00000000000000000007-00000000000000000002-{WRITER}");
        let needed = |kind: &str| Needed {
            key: format!("{prefix}/{kind}/{at}.{kind}"),
            size: 10,
            sum: Sum::of(kind.as_bytes()),
        };
        Header {
            key: format!("{prefix}/manifest/{at}.manifest"),
            head: Head::Manifest,
            files: vec![needed("segment"), needed("index"), needed("vectors")],
            ..header(b"a manifest")
        }
    }

    #[test]
    fn a_sum_is_the_sha256_of_the_bytes_in_lowercase_hex() {
        assert_eq!(
            Sum::of(b"abc").0,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn a_timeline_lies_under_the_tenant_by_lineage_cluster_incarnation_and_partition() {
        let timeline = Timeline::of(&header(b"x"));
        let at = format!(
            "_backups/tenant-a/ship/{}/{}/3/0/",
            Uuid::from_u128(1).simple(),
            Uuid::from_u128(2).simple()
        );
        assert_eq!(timeline.prefix(), at);
        assert_eq!(
            timeline.link(LogPosition(7)),
            format!("{at}links/00000000000000000007.link")
        );
        assert_eq!(
            timeline.frame(&log_key(7)),
            format!("{at}frames/{}", log_key(7))
        );
    }

    #[test]
    fn a_link_is_inline_up_to_what_the_store_creates_and_never_more_than_inline_most() {
        assert_eq!(inline_most(16 * 1024 * 1024), INLINE_MOST);
        assert_eq!(inline_most(5 * 1024 * 1024), 5 * 1024 * 1024);
        assert_eq!(inline_most(INLINE_MOST), INLINE_MOST);
    }

    #[test]
    fn a_frame_goes_inline_exactly_while_the_link_fits_and_spills_one_byte_over() {
        let frame = Bytes::from(vec![7u8; 1000]);
        let mut header = header(&frame);
        // The link of a 1000-byte frame inline, its exact length.
        let inline_len = encode(&header, Some(&frame)).unwrap().len();
        // A store that creates exactly that much takes it inline.
        assert_eq!(
            shape(&header, Some(inline_len), INLINE_MOST),
            Ok(Body::Inline)
        );
        // One byte less, and the frame is spilled.
        assert_eq!(
            shape(&header, Some(inline_len - 1), INLINE_MOST),
            Ok(Body::Spilled)
        );
        // A store that creates more is held to INLINE_MOST.
        header.size = INLINE_MOST as u64;
        assert_eq!(
            shape(&header, Some(16 * 1024 * 1024), INLINE_MOST),
            Ok(Body::Spilled)
        );
        // A store that creates less than INLINE_MOST holds it to that.
        header.size = 4 * 1024 * 1024;
        assert_eq!(
            shape(&header, Some(16 * 1024 * 1024), INLINE_MOST),
            Ok(Body::Inline)
        );
        assert_eq!(
            shape(&header, Some(4 * 1024 * 1024), INLINE_MOST),
            Ok(Body::Spilled)
        );
    }

    #[test]
    fn a_store_that_creates_nothing_or_too_little_for_the_header_takes_no_link() {
        let header = manifest_header();
        assert_eq!(shape(&header, None, INLINE_MOST), Err(Unlinkable::NoCreate));
        let spilled = Header {
            body: Body::Spilled,
            ..header.clone()
        };
        let bytes = encode(&spilled, None).unwrap().len();
        assert_eq!(shape(&header, Some(bytes), INLINE_MOST), Ok(Body::Spilled));
        assert_eq!(
            shape(&header, Some(bytes - 1), INLINE_MOST),
            Err(Unlinkable::HeaderTooLarge {
                bytes,
                most: bytes - 1
            })
        );
    }

    #[test]
    fn two_headers_are_of_one_commit_when_every_field_but_the_body_is_the_same() {
        let one = manifest_header();
        let spilled = Header {
            body: Body::Spilled,
            ..one.clone()
        };
        assert_eq!(one.differs(&spilled), Vec::<&str>::new());
        assert_eq!(one.differs(&one.clone()), Vec::<&str>::new());

        let other = Uuid::from_u128(9);
        let changed: Vec<(&str, Header)> = vec![
            (
                "tenant",
                Header {
                    tenant: TenantId::new("tenant-b").unwrap(),
                    ..one.clone()
                },
            ),
            (
                "lineage",
                Header {
                    lineage: Lineage(other),
                    ..one.clone()
                },
            ),
            (
                "cluster",
                Header {
                    cluster: ClusterId(other),
                    ..one.clone()
                },
            ),
            (
                "incarnation",
                Header {
                    incarnation: Incarnation(4),
                    ..one.clone()
                },
            ),
            (
                "partition",
                Header {
                    partition: PartitionNumber(1),
                    ..one.clone()
                },
            ),
            (
                "position",
                Header {
                    position: LogPosition(8),
                    ..one.clone()
                },
            ),
            (
                "key",
                Header {
                    key: format!("{}x", one.key),
                    ..one.clone()
                },
            ),
            (
                "head",
                Header {
                    head: Head::Log,
                    ..one.clone()
                },
            ),
            (
                "generation",
                Header {
                    generation: Generation(5),
                    ..one.clone()
                },
            ),
            (
                "committed_at",
                Header {
                    committed_at: one.committed_at + chrono::Duration::microseconds(1),
                    ..one.clone()
                },
            ),
            (
                "sum",
                Header {
                    sum: Sum::of(b"another frame"),
                    ..one.clone()
                },
            ),
            (
                "size",
                Header {
                    size: one.size + 1,
                    ..one.clone()
                },
            ),
            (
                "before",
                Header {
                    before: None,
                    ..one.clone()
                },
            ),
            (
                "files",
                Header {
                    files: one.files[1..].to_vec(),
                    ..one.clone()
                },
            ),
        ];
        for (field, header) in changed {
            assert_eq!(one.differs(&header), vec![field], "{field}");
            assert_eq!(header.differs(&one), vec![field], "{field}");
        }
    }

    #[test]
    fn a_link_reads_back_as_it_was_written_inline_and_spilled() {
        let frame = frame(7);
        let inline = header(&frame);
        let key = Timeline::of(&inline).link(LogPosition(7));
        let bytes = encode(&inline, Some(&frame)).unwrap();
        let read = decode(&key, &bytes).unwrap();
        assert_eq!(read.header, inline);
        assert_eq!(read.frame.as_deref(), Some(&frame[..]));
        // Its time comes back to the microsecond.
        assert_eq!(read.header.committed_at.timestamp_subsec_micros(), 123_456);

        let spilled = Header {
            body: Body::Spilled,
            ..manifest_header()
        };
        let bytes = encode(&spilled, None).unwrap();
        let read = decode(&key, &bytes).unwrap();
        assert_eq!(read.header, spilled);
        assert_eq!(read.frame, None);
    }

    #[test]
    fn a_frame_is_given_with_a_link_exactly_when_inline_and_must_be_the_one_summed() {
        let frame = frame(7);
        let inline = header(&frame);
        assert!(encode(&inline, None).is_err());
        assert!(encode(&inline, Some(b"another frame")).is_err());
        let spilled = Header {
            body: Body::Spilled,
            ..inline
        };
        assert!(encode(&spilled, Some(&frame)).is_err());
    }

    /// What `decode` says of `bytes` read from under the link key of
    /// position 7.
    fn read(bytes: &[u8]) -> Result<Link> {
        let key = Timeline::of(&header(b"x")).link(LogPosition(7));
        decode(&key, bytes)
    }

    fn corrupt(result: Result<Link>, what: &str) {
        assert!(
            matches!(result, Err(StorageError::Corrupt { .. })),
            "{what}: {result:?}"
        );
    }

    /// The link of `header` with its preamble's CRC made right again, so
    /// that only what was changed in it is wrong.
    fn framed(header: &Header, frame: Option<&[u8]>) -> Vec<u8> {
        framed_as(header.version(), header, frame)
    }

    /// As [`framed`], saying it is of `version` whatever the header holds.
    fn framed_as(version: u16, header: &Header, frame: Option<&[u8]>) -> Vec<u8> {
        let body = rmp_serde::to_vec_named(header).unwrap();
        let mut link = Vec::new();
        link.extend_from_slice(&MAGIC);
        link.extend_from_slice(&version.to_le_bytes());
        link.extend_from_slice(&(body.len() as u32).to_le_bytes());
        let mut crc = crc32fast::Hasher::new();
        crc.update(&link[4..10]);
        crc.update(&body);
        link.extend_from_slice(&crc.finalize().to_le_bytes());
        link.extend_from_slice(&body);
        link.extend_from_slice(frame.unwrap_or_default());
        link
    }

    #[test]
    fn a_link_as_this_test_frames_it_is_read_so_the_refusals_below_are_of_one_fault_each() {
        let frame = frame(7);
        let header = header(&frame);
        assert_eq!(
            framed(&header, Some(&frame)),
            encode(&header, Some(&frame)).unwrap()
        );
        assert!(read(&framed(&header, Some(&frame))).is_ok());
    }

    /// `link` with its CRC made right again for whatever was changed in
    /// its version, length or header.
    fn resummed(mut link: Vec<u8>) -> Vec<u8> {
        let length = u32::from_le_bytes(link[6..10].try_into().unwrap()) as usize;
        let mut crc = crc32fast::Hasher::new();
        crc.update(&link[4..10]);
        crc.update(&link[PREAMBLE..PREAMBLE + length]);
        link[10..14].copy_from_slice(&crc.finalize().to_le_bytes());
        link
    }

    #[test]
    fn a_damaged_or_unknown_link_is_refused() {
        let frame = frame(7);
        let good = encode(&header(&frame), Some(&frame)).unwrap().to_vec();

        let mut magic = good.clone();
        magic[0] ^= 1;
        corrupt(read(&magic), "magic");

        let mut flipped = good.clone();
        flipped[PREAMBLE + 3] ^= 1;
        corrupt(read(&flipped), "a header byte");

        // A change that leaves the header readable and trusted, which only
        // its CRC tells: a digit of the sum it names of the commit before.
        let before = Sum::of(b"the frame at six").0;
        let at = good
            .windows(before.len())
            .position(|window| window == before.as_bytes())
            .unwrap();
        let mut other = good.clone();
        other[at] = if other[at] == b'0' { b'1' } else { b'0' };
        corrupt(read(&other), "another sum of the commit before");
        let read_so = read(&resummed(other)).unwrap();
        assert_ne!(read_so.header.before, header(&frame).before);

        corrupt(read(&good[..PREAMBLE - 1]), "shorter than a preamble");
        corrupt(read(&good[..PREAMBLE + 5]), "shorter than its header");

        let mut zero = good.clone();
        zero[4..6].copy_from_slice(&0u16.to_le_bytes());
        corrupt(read(&resummed(zero)), "version zero");

        // Its CRC is left as it was, now wrong: a later version is told
        // before the CRC is, as `decode` says.
        let mut newer = good.clone();
        newer[4..6].copy_from_slice(&(LINK_VERSION + 1).to_le_bytes());
        assert!(
            matches!(read(&newer), Err(StorageError::UnsupportedVersion { found, supported: LINK_VERSION, .. }) if found == LINK_VERSION + 1),
            "{:?}",
            read(&newer)
        );
    }

    /// A base link at position 9, spilled, that declares positions 5 to 8
    /// lost: nothing was shipped after 4.
    fn gapped() -> Header {
        Header {
            position: LogPosition(7),
            before: None,
            gap: Some(Gap {
                after: LogPosition(3),
            }),
            ..header(&frame(7))
        }
    }

    #[test]
    fn a_link_that_declares_no_gap_is_version_1_byte_for_byte_and_one_that_does_is_version_2() {
        let frame = frame(7);
        let plain = header(&frame);
        assert_eq!(plain.version(), 1);
        let link = encode(&plain, Some(&frame)).unwrap();
        assert_eq!(link[4..6], 1u16.to_le_bytes());
        // The header has no field for it: what is stored is what it was.
        let fields = |header: &Header| -> Vec<String> {
            let encoded = rmp_serde::to_vec_named(header).unwrap();
            let named: std::collections::BTreeMap<String, serde::de::IgnoredAny> =
                rmp_serde::from_slice(&encoded).unwrap();
            named.into_keys().collect()
        };
        assert!(!fields(&plain).contains(&"gap".to_string()));
        assert!(fields(&gapped()).contains(&"gap".to_string()));

        let gapped = Header {
            sum: Sum::of(&frame),
            size: frame.len() as u64,
            ..gapped()
        };
        assert_eq!(gapped.version(), 2);
        let link = encode(&gapped, Some(&frame)).unwrap();
        assert_eq!(link[4..6], 2u16.to_le_bytes());
        assert_eq!(read(&link).unwrap().header, gapped);
    }

    #[test]
    fn a_release_that_reads_up_to_version_1_reads_version_1_and_refuses_version_2() {
        let frame = frame(7);
        let key = Timeline::of(&header(&frame)).link(LogPosition(7));
        let plain = encode(&header(&frame), Some(&frame)).unwrap();
        let gapped = Header {
            sum: Sum::of(&frame),
            size: frame.len() as u64,
            ..gapped()
        };
        let newer = encode(&gapped, Some(&frame)).unwrap();
        // The release before reads what it always read.
        assert_eq!(
            decode_as(1, &key, &plain).unwrap(),
            decode(&key, &plain).unwrap()
        );
        // And refuses what it does not read, as one it does not read, not
        // as one that is damaged.
        let refused = decode_as(1, &key, &newer);
        assert!(
            matches!(
                refused,
                Err(StorageError::UnsupportedVersion {
                    found: 2,
                    supported: 1,
                    ..
                })
            ),
            "{refused:?}"
        );
        // This release reads both.
        assert!(decode(&key, &plain).is_ok() && decode(&key, &newer).is_ok());
    }

    #[test]
    fn a_gap_is_declared_by_a_version_2_link_and_by_no_other() {
        let frame = frame(7);
        let gapped = Header {
            sum: Sum::of(&frame),
            size: frame.len() as u64,
            ..gapped()
        };
        assert!(read(&framed(&gapped, Some(&frame))).is_ok());
        corrupt(
            read(&framed_as(1, &gapped, Some(&frame))),
            "a gap in a link of version 1",
        );
        corrupt(
            read(&framed_as(2, &header(&frame), Some(&frame))),
            "a link of version 2 that declares none",
        );
    }

    #[test]
    fn a_gap_is_declared_only_by_a_base_and_only_over_positions_that_are_lost() {
        let frame = frame(7);
        let base = |gap: Gap, before: Option<Before>| Header {
            sum: Sum::of(&frame),
            size: frame.len() as u64,
            before,
            gap: Some(gap),
            ..gapped()
        };
        let after = |position| Gap {
            after: LogPosition(position),
        };
        // Positions 4 to 6 are lost before 7: the link is read, and says so.
        let read_back = read(&framed(&base(after(3), None), Some(&frame))).unwrap();
        let lost = read_back.header.gap.unwrap().lost(LogPosition(7));
        assert_eq!(lost, Some((LogPosition(4), LogPosition(6))));
        // One position, and none: nothing is lost where the commit before
        // is the one just before, and a gap cannot go the wrong way.
        assert_eq!(
            read(&framed(&base(after(5), None), Some(&frame)))
                .unwrap()
                .header
                .gap
                .unwrap()
                .lost(LogPosition(7)),
            Some((LogPosition(6), LogPosition(6)))
        );
        for none in [6, 7, 100, u64::MAX] {
            corrupt(
                read(&framed(&base(after(none), None), Some(&frame))),
                "a gap that loses nothing",
            );
        }
        // A link that follows a commit has no gap before it.
        let before = Some(Before {
            position: LogPosition(6),
            sum: Sum::of(b"the frame at six"),
        });
        corrupt(
            read(&framed(&base(after(3), before), Some(&frame))),
            "a gap, and a commit before",
        );
    }

    #[test]
    fn a_gap_is_a_difference_between_two_links_only_where_both_say_one() {
        let frame = frame(7);
        let none = Header {
            before: None,
            ..header(&frame)
        };
        let gap = |after| Header {
            gap: Some(Gap {
                after: LogPosition(after),
            }),
            ..none.clone()
        };
        // A commit shipped at version 1 and shipped again at version 2, by
        // a node that took the tenant over, is one commit.
        assert!(none.differs(&gap(3)).is_empty());
        assert!(gap(3).differs(&none).is_empty());
        assert!(gap(3).differs(&gap(3)).is_empty());
        // Two that say where the gap is, and say another, are a fork.
        assert_eq!(gap(3).differs(&gap(4)), ["gap"]);
    }

    #[test]
    fn an_inline_link_must_carry_exactly_the_frame_its_header_sums() {
        let frame = frame(7);
        let header = header(&frame);
        let mut longer = framed(&header, Some(&frame));
        longer.push(0);
        corrupt(read(&longer), "a byte after the frame");
        let wrong_size = Header {
            size: header.size + 1,
            ..header.clone()
        };
        corrupt(
            read(&framed(&wrong_size, Some(&frame))),
            "the frame it sums, of another size than it says",
        );
        corrupt(
            read(&framed(&header, Some(&frame[..frame.len() - 1]))),
            "a byte short",
        );
        let mut other = frame.to_vec();
        let last = other.len() - 1;
        other[last] ^= 1;
        corrupt(
            read(&framed(&header, Some(&other))),
            "another frame of its size",
        );
        let spilled = Header {
            body: Body::Spilled,
            ..header
        };
        corrupt(
            read(&framed(&spilled, Some(b"x"))),
            "a byte after a spilled header",
        );
    }

    #[test]
    fn a_link_must_lie_where_its_header_says_and_name_a_head_of_its_own_partition() {
        let frame = frame(7);
        let good = header(&frame);
        let refused =
            |header: Header, what: &str| corrupt(read(&framed(&header, Some(&frame))), what);
        refused(
            Header {
                position: LogPosition(8),
                key: log_key(8),
                ..good.clone()
            },
            "under another position's key",
        );
        refused(
            Header {
                incarnation: Incarnation(4),
                ..good.clone()
            },
            "of another timeline",
        );
        refused(
            Header {
                key: log_key(6),
                ..good.clone()
            },
            "a key of another position",
        );
        refused(
            Header {
                key: good.key.replace("tenant-a/0/", "tenant-b/0/"),
                ..good.clone()
            },
            "a key of another tenant",
        );
        refused(
            Header {
                key: good.key.replace("tenant-a/0/", "tenant-a/1/"),
                ..good.clone()
            },
            "a key of another partition",
        );
        refused(
            Header {
                key: format!("{}/..", good.key),
                ..good.clone()
            },
            "a key that is not plain",
        );
        refused(
            Header {
                head: Head::Manifest,
                ..good.clone()
            },
            "a log's key named as a manifest",
        );
        refused(
            Header {
                key: good.key.replace("/log/", "/segment/"),
                ..good.clone()
            },
            "a segment named as a log",
        );
        let needed = manifest_header().files;
        refused(
            Header {
                files: needed.clone(),
                ..good.clone()
            },
            "a log listing files",
        );
    }

    #[test]
    fn a_manifest_lists_only_checkpoint_files_of_its_own_partition() {
        let good = Header {
            body: Body::Spilled,
            ..manifest_header()
        };
        assert!(read(&framed(&good, None)).is_ok());
        let with = |key: String| {
            let mut files = good.files.clone();
            files[0].key = key;
            Header {
                files,
                ..good.clone()
            }
        };
        corrupt(
            read(&framed(&with(log_key(6)), None)),
            "a log among its files",
        );
        let elsewhere = good.files[0].key.replace("tenant-a/0/", "tenant-a/1/");
        corrupt(
            read(&framed(&with(elsewhere), None)),
            "a file of another partition",
        );
        let manifest = good.key.clone();
        corrupt(
            read(&framed(&with(manifest), None)),
            "a manifest among its files",
        );
        let unplain = format!("{}//x", good.files[0].key);
        corrupt(
            read(&framed(&with(unplain), None)),
            "a key that is not plain",
        );
    }

    #[test]
    fn a_head_key_must_be_laid_out_exactly_and_of_the_generation_its_header_says() {
        let frame = frame(7);
        let good = header(&frame);
        let refused = |header: Header, what: &str| {
            corrupt(read(&framed(&header, Some(&frame))), what);
        };
        refused(
            Header {
                key: "tenant-a/0/log/00000000000000000007-x/y".into(),
                ..good.clone()
            },
            "a key read by its first twenty characters alone",
        );
        refused(
            Header {
                key: good
                    .key
                    .replace("-00000000000000000002-", "-00000000000000000003-"),
                ..good.clone()
            },
            "a key of another generation than the header's",
        );
        refused(
            Header {
                generation: Generation(3),
                ..good.clone()
            },
            "a header of another generation than its key's",
        );
        refused(
            Header {
                key: good.key.replace(".log", "-merged.log"),
                ..good.clone()
            },
            "a merged log",
        );
        assert!(read(&framed(&good, Some(&frame))).is_ok());
    }

    #[test]
    fn a_checkpoint_file_must_be_laid_out_exactly() {
        let good = Header {
            body: Body::Spilled,
            ..manifest_header()
        };
        let with = |key: String| {
            let mut files = good.files.clone();
            files[0].key = key;
            Header {
                files,
                ..good.clone()
            }
        };
        let merged = good.files[0].key.replace(".segment", "-merged.segment");
        assert!(read(&framed(&with(merged), None)).is_ok());
        let loose = "tenant-a/0/segment/00000000000000000007-x/y".to_string();
        corrupt(read(&framed(&with(loose), None)), "a loosely laid out file");
        let other = good.files[0].key.replace(".segment", ".index");
        corrupt(
            read(&framed(&with(other), None)),
            "another kind as its extension",
        );
    }

    #[test]
    fn the_commit_before_a_link_is_at_an_earlier_position() {
        let frame = frame(7);
        let good = header(&frame);
        for position in [7, 8, u64::MAX] {
            let before = Header {
                before: Some(Before {
                    position: LogPosition(position),
                    sum: Sum::of(b"x"),
                }),
                ..good.clone()
            };
            corrupt(
                read(&framed(&before, Some(&frame))),
                "a commit before at or after it",
            );
        }
        let first = Header {
            before: None,
            ..good.clone()
        };
        assert!(read(&framed(&first, Some(&frame))).is_ok());
        assert!(read(&framed(&good, Some(&frame))).is_ok());
    }
}
