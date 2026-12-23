//! What an account is booked with (node memory note, M6b).

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;

use vellev_storage::account::{current, note, unbooked, Account, Loads, FLOOR};

struct Noting;

// SAFETY: every call goes to the system's allocator as it came.
unsafe impl GlobalAlloc for Noting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout.size() as isize);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        note(-(layout.size() as isize));
        unsafe { System.dealloc(at, layout) }
    }
}

#[global_allocator]
static NOTING: Noting = Noting;

const BIG: usize = 1 << 20;

/// Within what a test's own small allocations come to of `of`.
#[track_caller]
fn about(account: &Account, of: usize) {
    let held = account.held();
    assert!(
        held.abs_diff(of as isize) < 4_096,
        "{held} booked, {of} expected"
    );
}

#[test]
fn what_a_thread_holds_is_booked_while_it_works_for_the_account() {
    let account = Account::new();
    let before = vec![0u8; BIG];
    let held = {
        let _entered = account.enter();
        vec![0u8; 2 * BIG]
    };
    let after = vec![0u8; BIG];
    about(&account, 2 * BIG);
    drop((before, after));
    about(&account, 2 * BIG);
    let entered = account.enter();
    drop(held);
    drop(entered);
    about(&account, 0);
}

#[test]
fn accounts_nest_and_are_put_back() {
    let (outer, inner) = (Account::new(), Account::new());
    let _outer = outer.enter();
    let held = {
        let _inner = inner.enter();
        vec![0u8; BIG]
    };
    let more = vec![0u8; 2 * BIG];
    about(&inner, BIG);
    about(&outer, 2 * BIG);
    drop((held, more));
}

#[test]
fn another_thread_books_what_it_is_handed() {
    let account = Account::new();
    let _entered = account.enter();
    let handed = current().expect("an account");
    assert!(Arc::ptr_eq(&handed, &account));
    let held = std::thread::spawn(move || {
        let _entered = handed.enter();
        vec![0u8; BIG]
    })
    .join()
    .unwrap();
    about(&account, BIG);
    drop(held);
}

#[test]
fn what_is_done_unbooked_is_not_booked() {
    let account = Account::new();
    let made_elsewhere = vec![0u8; BIG];
    let _entered = account.enter();
    unbooked(|| drop(made_elsewhere));
    let kept = unbooked(|| vec![0u8; BIG]);
    about(&account, 0);
    unbooked(|| drop(kept));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_future_is_booked_wherever_it_is_polled_and_dropped() {
    let account = Account::new();
    let (send, receive) = tokio::sync::oneshot::channel::<()>();
    let held = account.of(async {
        let held = vec![0u8; BIG];
        tokio::task::yield_now().await;
        let more = vec![0u8; BIG];
        receive.await.ok();
        drop((held, more));
    });
    let mut held = Box::pin(held);
    assert!(futures::poll!(&mut held).is_pending());
    tokio::task::yield_now().await;
    assert!(futures::poll!(&mut held).is_pending());
    about(&account, 2 * BIG);
    // Given up: what it held is freed to the account, not left on it.
    drop(held);
    drop(send);
    about(&account, 0);
}

/// What [`Loads`] says beyond the floors of `loads` accounts.
#[track_caller]
fn loading(loads: &Loads, accounts: u64, of: usize) {
    let said = loads.loading().expect("this allocator books") - accounts * FLOOR;
    assert!(
        said.abs_diff(of as u64) < 8_192,
        "{said} loading, {of} expected"
    );
}

#[tokio::test]
async fn a_load_is_counted_while_it_runs_and_while_work_of_it_does() {
    let loads = Loads::default();
    let (go, gone) = tokio::sync::oneshot::channel::<()>();
    let mut load = std::pin::pin!(loads.of(async {
        let held = vec![0u8; BIG];
        gone.await.unwrap();
        held
    }));
    assert!(futures::poll!(load.as_mut()).is_pending());
    loading(&loads, 1, BIG);
    go.send(()).unwrap();
    let held = load.await;
    // Its load over, it is what it made that holds its memory.
    loading(&loads, 0, 0);
    drop(held);

    let mut work = None;
    let mut load = Box::pin(loads.of(async {
        work = current();
        std::future::pending::<()>().await;
    }));
    assert!(futures::poll!(load.as_mut()).is_pending());
    drop(load);
    // Given up, yet counted until the work that holds its account ends.
    loading(&loads, 1, 0);
    drop(work);
    loading(&loads, 0, 0);
}
