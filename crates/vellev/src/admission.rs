//! Which requests a node takes on, once it has begun to hand over.
//!
//! Every request is admitted while the node serves as usual. Once draining
//! begins none is, and the node waits for those admitted to end: within a
//! bound, past which they are cut.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{watch, Notify};

const DRAINING: usize = 1 << (usize::BITS - 1);

#[derive(Debug)]
pub(crate) struct Admission {
    state: AtomicUsize,
    ended: Notify,
    cut: watch::Sender<bool>,
}

/// A request admitted, for as long as this is held.
#[derive(Debug)]
pub(crate) struct Admitted(Arc<Admission>);

impl Default for Admission {
    fn default() -> Self {
        Self {
            state: AtomicUsize::new(0),
            ended: Notify::new(),
            cut: watch::channel(false).0,
        }
    }
}

impl Admission {
    pub(crate) fn admit(self: &Arc<Self>) -> Option<Admitted> {
        self.state
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |state| {
                (state & DRAINING == 0).then_some(state + 1)
            })
            .ok()
            .map(|_| Admitted(self.clone()))
    }

    pub(crate) fn drain(&self) {
        self.state.fetch_or(DRAINING, Ordering::SeqCst);
    }

    pub(crate) fn open(&self) -> usize {
        self.state.load(Ordering::SeqCst) & !DRAINING
    }

    async fn idle(&self) {
        loop {
            let ended = self.ended.notified();
            if self.open() == 0 {
                return;
            }
            ended.await;
        }
    }

    /// Cut what is open: each request is dropped where it is.
    pub(crate) fn cut(&self) {
        self.cut.send_replace(true);
    }

    /// Resolves once the cut has been made, however late it is first polled.
    pub(crate) async fn cut_made(&self) {
        let _ = self.cut.subscribe().wait_for(|made| *made).await;
    }

    /// Wait for the requests admitted to end, for at most `within`; past
    /// that, cut them, and wait for at most `within` again for each to be
    /// dropped.
    pub(crate) async fn emptied(&self, within: Duration) {
        if tokio::time::timeout(within, self.idle()).await.is_err() {
            tracing::warn!(
                open = self.open(),
                "stopping with requests still open: cutting them"
            );
            self.cut_within(within).await;
        }
    }

    /// Cut what is open, and wait for at most `within` for each to be
    /// dropped.
    pub(crate) async fn cut_within(&self, within: Duration) {
        self.cut();
        let _ = tokio::time::timeout(within, self.idle()).await;
    }
}

impl Drop for Admitted {
    fn drop(&mut self) {
        if self.0.state.fetch_sub(1, Ordering::SeqCst) == DRAINING | 1 {
            self.0.ended.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WITHIN: Duration = Duration::from_secs(5);

    fn admission() -> Arc<Admission> {
        Arc::default()
    }

    async fn made(admission: &Admission) {
        let waited = tokio::time::timeout(Duration::from_millis(1), admission.cut_made());
        waited.await.expect("the cut has been made");
    }

    fn emptying(admission: &Arc<Admission>, within: Duration) -> tokio::task::JoinHandle<()> {
        let admission = admission.clone();
        tokio::spawn(async move { admission.emptied(within).await })
    }

    #[test]
    fn requests_are_admitted_until_draining_begins_and_none_after() {
        let admission = admission();
        let first = admission.admit();
        assert!(first.is_some());
        admission.drain();
        assert!(admission.admit().is_none());
        drop(first);
        assert!(
            admission.admit().is_none(),
            "draining does not end with them"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn with_nothing_open_it_is_emptied_at_once() {
        let admission = admission();
        admission.drain();
        let started = tokio::time::Instant::now();
        admission.emptied(WITHIN).await;
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn it_is_emptied_when_the_last_request_ends_and_not_before() {
        let admission = admission();
        let (first, second) = (admission.admit().unwrap(), admission.admit().unwrap());
        admission.drain();
        let waiting = emptying(&admission, WITHIN);
        tokio::time::sleep(Duration::from_secs(1)).await;
        drop(first);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!waiting.is_finished());
        drop(second);
        waiting.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_that_ends_between_draining_and_the_wait_is_not_missed() {
        let admission = admission();
        let request = admission.admit().unwrap();
        admission.drain();
        drop(request);
        let started = tokio::time::Instant::now();
        admission.emptied(WITHIN).await;
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_open_at_the_bound_is_cut_at_exactly_the_bound() {
        let admission = admission();
        let request = admission.admit().unwrap();
        admission.drain();
        let started = tokio::time::Instant::now();
        let waiting = emptying(&admission, WITHIN);
        tokio::time::sleep(WITHIN - Duration::from_millis(1)).await;
        let early = tokio::time::timeout(Duration::ZERO, admission.cut_made()).await;
        assert!(early.is_err(), "not cut before the bound");
        tokio::time::sleep(Duration::from_millis(1)).await;
        made(&admission).await;
        assert!(
            !waiting.is_finished(),
            "it waits for the cut request to end"
        );
        drop(request);
        waiting.await.unwrap();
        assert_eq!(started.elapsed(), WITHIN);
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_that_is_never_dropped_holds_up_the_wait_for_no_longer_than_the_bound_again()
    {
        let admission = admission();
        let _request = admission.admit().unwrap();
        admission.drain();
        let started = tokio::time::Instant::now();
        admission.emptied(WITHIN).await;
        assert_eq!(started.elapsed(), WITHIN * 2);
    }

    #[tokio::test(start_paused = true)]
    async fn with_no_bound_what_is_open_is_cut_at_once() {
        let admission = admission();
        let _request = admission.admit().unwrap();
        admission.drain();
        admission.emptied(Duration::ZERO).await;
        made(&admission).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_wait_for_the_cut_that_begins_after_it_was_made_sees_it() {
        let admission = admission();
        admission.drain();
        admission.cut();
        made(&admission).await;
    }
}
