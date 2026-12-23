//! What held the secrets read off a supervisor's pipe is wiped before it is
//! freed. Told by an allocator that looks through every block given back,
//! so this is a test binary of its own, with one test.
#![cfg(unix)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::Write;
use std::os::fd::{AsRawFd, IntoRawFd};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use vellev::inherited::Inherited;
use zeroize::Zeroize;

/// In every made-up secret below.
const MARK: &[u8] = b"wiped-fixture";

static WATCHING: AtomicBool = AtomicBool::new(false);
static FREED_WITH_A_SECRET: AtomicUsize = AtomicUsize::new(0);

struct Looking;

// SAFETY: hands every call to `System`; `realloc` is left as the default,
// which gives the old block back through `dealloc`.
unsafe impl GlobalAlloc for Looking {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // Zeroed, so that every byte looked at has been written.
        // SAFETY: passed on from the caller.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        if WATCHING.load(Ordering::SeqCst) {
            // SAFETY: the block is the caller's until it is freed below, and
            // was zeroed when allocated.
            let bytes = unsafe { std::slice::from_raw_parts(block, layout.size()) };
            if bytes.windows(MARK.len()).any(|window| window == MARK) {
                FREED_WITH_A_SECRET.fetch_add(1, Ordering::SeqCst);
            }
        }
        // SAFETY: passed on from the caller.
        unsafe { System.dealloc(block, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Looking = Looking;

/// How many blocks were freed still holding a secret while `payload` was
/// read from an inherited pipe and what came of it was dropped.
fn freed_reading(payload: &str, taken: bool) -> usize {
    let (reader, mut writer) = std::io::pipe().unwrap();
    writer
        .write_all(&(payload.len() as u32).to_be_bytes())
        .unwrap();
    writer.write_all(payload.as_bytes()).unwrap();
    drop(writer);
    // SAFETY: clears close-on-exec on a descriptor this test owns, as a
    // supervisor's `dup2` leaves it.
    assert_eq!(
        unsafe { libc::fcntl(reader.as_raw_fd(), libc::F_SETFD, 0) },
        0
    );
    let fd = reader.into_raw_fd();
    FREED_WITH_A_SECRET.store(0, Ordering::SeqCst);
    WATCHING.store(true, Ordering::SeqCst);
    // SAFETY: the test gives `fd` up here.
    let read = unsafe { Inherited::from_descriptor(fd) };
    assert_eq!(read.is_ok(), taken);
    drop(read);
    WATCHING.store(false, Ordering::SeqCst);
    FREED_WITH_A_SECRET.load(Ordering::SeqCst)
}

#[test]
fn nothing_is_freed_still_holding_a_secret() {
    for (payload, taken) in [
        (
            r#"{"VELLEV_DATABASE_URL":"postgres://u:wiped-fixture@h/db","VELLEV_API_KEYS":" a-wiped-fixture,b-wiped-fixture"}"#,
            true,
        ),
        (
            r#"{"VELLEV_DATABASE_URL":"postgres://u:wiped-fixture@h/db","wiped-fixture":"x"}"#,
            false,
        ),
        (
            r#"{"VELLEV_API_KEYS":"a-wiped-fixture","VELLEV_DATABASE_URL":1}"#,
            false,
        ),
    ] {
        assert_eq!(freed_reading(payload, taken), 0, "{payload}");
    }
    for url in [
        "postgres://u:wiped-fixture@h/db",
        "postgres://wiped-fixture@h/db",
    ] {
        assert_eq!(freed_making_the_url_stand_alone(url), 0, "{url}");
    }
}

/// Nor is the URL handed over freed unwiped where it is made to stand alone,
/// with a password or without one. Run by the test above, as this binary
/// watches one thing at a time.
fn freed_making_the_url_stand_alone(url: &str) -> usize {
    let mut url = url.to_owned();
    FREED_WITH_A_SECRET.store(0, Ordering::SeqCst);
    WATCHING.store(true, Ordering::SeqCst);
    vellev::database_url::alone(&mut url, |_| false).unwrap();
    url.zeroize();
    drop(url);
    WATCHING.store(false, Ordering::SeqCst);
    FREED_WITH_A_SECRET.load(Ordering::SeqCst)
}
