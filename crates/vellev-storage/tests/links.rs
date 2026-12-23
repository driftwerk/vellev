//! Links written by released link versions, read by this one. A released
//! version's fixtures are never written again: they stand for what is in a
//! backup store somewhere. `write_link_fixtures` writes those of the newest
//! version, and only into a directory that does not exist yet, when
//! `VELLEV_WRITE_FIXTURES` is set.

use std::path::{Path, PathBuf};

use chrono::{TimeZone, Utc};
use uuid::Uuid;
use vellev_core::{Partition, TenantId};
use vellev_storage::coordinator::{ClusterId, Generation, Incarnation, Lineage, LogPosition};
use vellev_storage::format::{self, Kind, LogSegment};
use vellev_storage::link::{
    self, Before, Body, Gap, Head, Header, Needed, Sum, Timeline, LINK_VERSION,
};

const WRITER: &str = "8560994bc5f64972b4d9de1d3358753b";

fn fixtures(version: u16) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(format!("link-{version}"))
}

fn key(kind: &str, position: u64) -> String {
    format!("tenant-a/0/{kind}/{position:020}-00000000000000000002-{WRITER}.{kind}")
}

/// The frame of the log at position 7.
fn frame() -> bytes::Bytes {
    let log = LogSegment {
        position: LogPosition(7),
        prev: Some(key("log", 6)),
        ops: Vec::new(),
        answered: Vec::new(),
    };
    // Link version 1's fixtures carry a log of format 1, as a writer
    // stamped them then.
    format::encode_as(Kind::Log, 1, &log).unwrap()
}

/// The header of the log at position 7, inline.
fn inline() -> Header {
    let frame = frame();
    Header {
        tenant: TenantId::new("tenant-a").unwrap(),
        lineage: Lineage(Uuid::from_u128(1)),
        cluster: ClusterId(Uuid::from_u128(2)),
        incarnation: Incarnation(3),
        partition: Partition(0),
        position: LogPosition(7),
        key: key("log", 7),
        head: Head::Log,
        generation: Generation(2),
        committed_at: Utc.with_ymd_and_hms(2026, 10, 12, 9, 0, 0).unwrap()
            + chrono::Duration::microseconds(123_456),
        sum: Sum::of(&frame),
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

/// The header of a manifest at position 8, spilled.
fn spilled() -> Header {
    let needed = |kind: &str| Needed {
        key: key(kind, 8),
        size: 10,
        sum: Sum::of(kind.as_bytes()),
    };
    Header {
        position: LogPosition(8),
        key: key("manifest", 8),
        head: Head::Manifest,
        sum: Sum::of(b"the manifest at eight"),
        size: 21,
        before: Some(Before {
            position: LogPosition(7),
            sum: Sum::of(&frame()),
        }),
        files: vec![needed("segment"), needed("index"), needed("vectors")],
        body: Body::Spilled,
        ..inline()
    }
}

/// The log at position 7 as a link of version 2 has it, the first after a
/// gap: nothing was shipped after 3, so 4 to 6 were committed and lost.
fn inline_after_a_gap() -> Header {
    Header {
        before: None,
        gap: Some(Gap {
            after: LogPosition(3),
        }),
        ..inline()
    }
}

/// The manifest at position 8 as a link of version 2 has it, the first
/// after a gap: nothing was shipped after 4, so 5 to 7 were lost.
fn spilled_after_a_gap() -> Header {
    Header {
        before: None,
        gap: Some(Gap {
            after: LogPosition(4),
        }),
        ..spilled()
    }
}

#[test]
fn write_link_fixtures() {
    if std::env::var_os("VELLEV_WRITE_FIXTURES").is_none() {
        return;
    }
    let dir = fixtures(LINK_VERSION);
    assert!(
        !dir.exists(),
        "{} exists; a released version's fixtures are never written again",
        dir.display()
    );
    std::fs::create_dir_all(&dir).unwrap();
    // Version 1's fixtures declare no gap; every later version's are what
    // that version added, which a link of version 1 cannot say.
    let (inline, spilled) = match LINK_VERSION {
        1 => (inline(), spilled()),
        _ => (inline_after_a_gap(), spilled_after_a_gap()),
    };
    let inline = link::encode(&inline, Some(&frame())).unwrap();
    std::fs::write(dir.join("inline.link"), inline).unwrap();
    std::fs::write(
        dir.join("spilled.link"),
        link::encode(&spilled, None).unwrap(),
    )
    .unwrap();
}

#[test]
fn links_of_version_1_are_read_as_they_were_written() {
    let dir = fixtures(1);
    let header = inline();
    let at = Timeline::of(&header);

    let bytes = std::fs::read(dir.join("inline.link")).unwrap();
    let read = link::decode(&at.link(LogPosition(7)), &bytes).unwrap();
    assert_eq!(read.header, header);
    assert_eq!(read.frame.as_deref(), Some(&frame()[..]));
    assert_eq!(read.header.committed_at.timestamp_subsec_micros(), 123_456);
    // This release writes it byte for byte as it was.
    assert_eq!(link::encode(&header, Some(&frame())).unwrap(), bytes);

    let bytes = std::fs::read(dir.join("spilled.link")).unwrap();
    let read = link::decode(&at.link(LogPosition(8)), &bytes).unwrap();
    assert_eq!(read.header, spilled());
    assert_eq!(read.frame, None);
    assert_eq!(link::encode(&spilled(), None).unwrap(), bytes);
}

#[test]
fn links_of_version_2_are_read_as_they_were_written() {
    let dir = fixtures(2);
    let header = inline_after_a_gap();
    let at = Timeline::of(&header);

    let bytes = std::fs::read(dir.join("inline.link")).unwrap();
    assert_eq!(bytes[4..6], 2u16.to_le_bytes());
    let read = link::decode(&at.link(LogPosition(7)), &bytes).unwrap();
    assert_eq!(read.header, header);
    assert_eq!(read.frame.as_deref(), Some(&frame()[..]));
    let gap = read.header.gap.unwrap();
    assert_eq!(
        gap.lost(read.header.position),
        Some((LogPosition(4), LogPosition(6)))
    );
    assert_eq!(link::encode(&header, Some(&frame())).unwrap(), bytes);

    let bytes = std::fs::read(dir.join("spilled.link")).unwrap();
    assert_eq!(bytes[4..6], 2u16.to_le_bytes());
    let read = link::decode(&at.link(LogPosition(8)), &bytes).unwrap();
    assert_eq!(read.header, spilled_after_a_gap());
    assert_eq!(read.frame, None);
    assert_eq!(link::encode(&spilled_after_a_gap(), None).unwrap(), bytes);
}

/// The other direction: a node of the release before reads links up to
/// version 1. It reads every one it always read, and refuses version 2 as
/// one it does not read, not as damage.
#[test]
fn a_release_that_reads_links_to_version_1_reads_those_of_version_1_and_refuses_those_of_version_2()
{
    let at = Timeline::of(&inline());
    for (name, position) in [("inline.link", 7), ("spilled.link", 8)] {
        let key = at.link(LogPosition(position));
        let first = std::fs::read(fixtures(1).join(name)).unwrap();
        let read = link::decode_as(1, &key, &first);
        assert!(read.is_ok(), "{name} of version 1: {read:?}");
        let second = std::fs::read(fixtures(2).join(name)).unwrap();
        let refused = link::decode_as(1, &key, &second);
        assert!(
            matches!(
                refused,
                Err(vellev_storage::StorageError::UnsupportedVersion {
                    found: 2,
                    supported: 1,
                    ..
                })
            ),
            "{name} of version 2: {refused:?}"
        );
    }
}

/// A link version 1's header, as the release that reads links to version 1
/// has it: every field it had, and no `gap`.
#[derive(Debug, PartialEq, serde::Deserialize)]
struct FirstHeader {
    tenant: TenantId,
    lineage: Lineage,
    cluster: ClusterId,
    incarnation: Incarnation,
    partition: Partition,
    position: LogPosition,
    key: String,
    head: Head,
    generation: Generation,
    committed_at: chrono::DateTime<Utc>,
    sum: Sum,
    size: u64,
    before: Option<Before>,
    files: Vec<Needed>,
    body: Body,
}

/// How the release before reads a link, written out from its code, not from
/// this release's: the version is read before the CRC, and a later one is
/// refused; the rest is the header it knew.
fn the_release_before_reads(bytes: &[u8]) -> Result<FirstHeader, String> {
    if bytes.get(..4) != Some(b"VLNK") {
        return Err("not a link".into());
    }
    let version = u16::from_le_bytes([bytes[4], bytes[5]]);
    if version == 0 || version > 1 {
        return Err(format!("version {version}"));
    }
    let length = u32::from_le_bytes(bytes[6..10].try_into().unwrap()) as usize;
    let expected = u32::from_le_bytes(bytes[10..14].try_into().unwrap());
    let header = &bytes[14..14 + length];
    let mut crc = crc32fast::Hasher::new();
    crc.update(&bytes[4..10]);
    crc.update(header);
    if crc.finalize() != expected {
        return Err("crc".into());
    }
    rmp_serde::from_slice(header).map_err(|error| error.to_string())
}

#[test]
fn the_release_before_reads_every_link_of_version_1_and_none_of_version_2() {
    for (name, header) in [("inline.link", inline()), ("spilled.link", spilled())] {
        let bytes = std::fs::read(fixtures(1).join(name)).unwrap();
        let read = the_release_before_reads(&bytes).unwrap();
        assert_eq!(
            (read.position, read.key, read.sum, read.before, read.files),
            (
                header.position,
                header.key,
                header.sum,
                header.before,
                header.files
            ),
            "{name}"
        );
        let bytes = std::fs::read(fixtures(2).join(name)).unwrap();
        assert_eq!(
            the_release_before_reads(&bytes),
            Err("version 2".to_string()),
            "{name}"
        );
        // Were the version not there to say so, it would read a link that
        // declares a gap as one that has none: so the version is what refuses it.
        let mut stamped = bytes.clone();
        stamped[4..6].copy_from_slice(&1u16.to_le_bytes());
        let length = u32::from_le_bytes(stamped[6..10].try_into().unwrap()) as usize;
        let mut crc = crc32fast::Hasher::new();
        crc.update(&stamped[4..10]);
        crc.update(&stamped[14..14 + length]);
        stamped[10..14].copy_from_slice(&crc.finalize().to_le_bytes());
        assert!(the_release_before_reads(&stamped).is_ok(), "{name}");
        let at =
            Timeline::of(&inline()).link(LogPosition(if name == "inline.link" { 7 } else { 8 }));
        assert!(
            link::decode(&at, &stamped).is_err(),
            "{name}: this release refuses it"
        );
    }
}
