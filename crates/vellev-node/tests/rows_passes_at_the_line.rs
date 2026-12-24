//! The rows passes of a round whose merge the hard line stops (DW-1178).
//!
//! A rows pass is one at a time on the node, so a round that finds another
//! tenant's pass under way makes none and counts none. These tests count
//! the passes of their own tenant, so they live in a file of their own, where
//! no test but these makes a rows pass, and run one at a time in it.

mod line_support;

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use line_support::*;
use vellev_storage::Holding;

/// Held by each test: one at a time, so that none's pass is another's.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// A round whose merge the line stops, its tenant kept, does not count as
/// made: the tenant has a merge due still. Cleaned up lately, it runs no
/// clean or rows pass, as the stop may be for memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_whose_merge_the_line_stops_leaves_its_tenant_unsettled() {
    let _alone = ONE_AT_A_TIME.lock().await;
    let (listed, rows_passes) =
        a_round_stopped_at_the_line(Duration::from_secs(60 * 60), false, Wait::Grace).await;
    assert_eq!((listed, rows_passes), (0, 0), "cleaned up all the same");
}

/// One not cleaned up for [`Settings::clean_at_least_every`] is, though its
/// merge was stopped, or a tenant whose merges are all stopped never would be.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_whose_merge_the_line_stops_cleans_up_if_overdue() {
    let _alone = ONE_AT_A_TIME.lock().await;
    let (listed, rows_passes) =
        a_round_stopped_at_the_line(Duration::ZERO, false, Wait::ForPass).await;
    assert!(listed > 0, "never cleaned up");
    assert!(rows_passes > 0, "no rows pass");
}

/// A spared tenant's round runs no clean or rows pass, overdue or not: they
/// would keep the tenant past its merge.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spared_tenant_s_round_stopped_at_the_line_does_not_clean_up() {
    let _alone = ONE_AT_A_TIME.lock().await;
    let (listed, rows_passes) =
        a_round_stopped_at_the_line(Duration::ZERO, true, Wait::Grace).await;
    assert_eq!((listed, rows_passes), (0, 0), "cleaned up all the same");
}

/// What a round stopped at the line is waited for until.
#[derive(Clone, Copy)]
enum Wait {
    /// Its rows pass is counted, for as long as it takes (30 s at most).
    /// No pass is made while the permit is held before the stop, and the
    /// tenant's next round is a minute off at the soonest unless a flush
    /// told of is still waiting to start one. Two narrow windows remain
    /// where a pass that is not the stopped round's could be counted: a
    /// clean beside the merge already under way when the permit is let go,
    /// and that stored flush notice. Either can only hide a fault, never
    /// fail a round that made its pass.
    ForPass,
    /// Its clean has listed (30 s at most), and a while longer, for the
    /// pass that follows the clean at once to have been tried. Meant for a
    /// round that makes no pass: a wait too short can only read too few.
    ForClean,
    /// A while, for a round that does nothing to have ended. Meant for a
    /// round that makes no clean or pass: a wait too short can only read
    /// too few.
    Grace,
}

/// The listings and rows passes of a round from the line's stop of its
/// merge on, the tenant held, and spared if `spared`, on a node that cleans
/// at least every `every`, waited for as `wait` says.
async fn a_round_stopped_at_the_line(every: Duration, spared: bool, wait: Wait) -> (u64, u64) {
    let measure = Arc::new(Measure::default());
    let store = HeldPuts::new();
    let node = node_with(
        store.clone(),
        &measure,
        Duration::from_secs(60),
        |settings| settings.clean_at_least_every = every,
    );
    node.merge_builds().hold(Some(Holding::UntilStopped));
    four_flushes(&node, "busy").await;
    until(30, "the merge never came to build", || {
        node.merge_builds().held() == 1
    })
    .await;
    // Held, so that it is kept.
    let kept = node.tenant(&tenant("busy")).await.unwrap();
    // Cleaning beside the merge is at most once a second: not yet, but on a
    // slow runner it may come before the stop, and its pass would be read as
    // the stopped round's. So no pass is made, nor counted, until the stop.
    let before_the_stop = match wait {
        Wait::ForPass => Some(vellev_node::hold_rows_passes().await),
        _ => None,
    };
    let listed = store.listings.load(Ordering::SeqCst);
    let rows_passes = kept.rows_passes();
    if spared {
        kept.writer().spare_merges();
    }
    drop(before_the_stop);
    measure.says(OVER);
    assert!(node.check_hard_line());
    measure.says(0);
    until(10, "the stopped merge never ended", || {
        node.merge_builds().under_way() == 0
    })
    .await;
    match wait {
        Wait::ForPass => {
            until(30, "the stopped round never made its rows pass", || {
                kept.rows_passes() > rows_passes
            })
            .await;
        }
        Wait::ForClean => {
            until(30, "the stopped round never cleaned up", || {
                store.listings.load(Ordering::SeqCst) > listed
            })
            .await;
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        Wait::Grace => tokio::time::sleep(Duration::from_millis(500)).await,
    }
    assert!(segments(&kept) > 1, "merged after all");
    assert_eq!(node.unsettled(), 1, "counted as having no merge due");
    (
        store.listings.load(Ordering::SeqCst) - listed,
        kept.rows_passes() - rows_passes,
    )
}

/// A round that finds another tenant's rows pass under way makes none, and
/// counts none, with the clean beside it made all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_makes_no_rows_pass_while_another_tenants_is_under_way() {
    let _alone = ONE_AT_A_TIME.lock().await;
    let passing = vellev_node::hold_rows_passes().await;
    let (listed, rows_passes) =
        a_round_stopped_at_the_line(Duration::ZERO, false, Wait::ForClean).await;
    assert!(listed > 0, "never cleaned up");
    assert_eq!(rows_passes, 0, "a pass made while another's was under way");
    drop(passing);
}
