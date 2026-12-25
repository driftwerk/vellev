//! Freeing off the async threads, as what a merge built or replaced must
//! be: a segment of a million rows takes seconds to free, all of it small
//! allocations, and the thread that does it does nothing else meanwhile.

use std::cell::RefCell;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use tokio::sync::watch;

use crate::merge_builds::MergeBuild;

/// Held by a state and by every free still to be made of what it was made
/// of: it closes once all of them are done. Nothing is sent on it. See
/// [`crate::Partition::closing_once_freed`].
pub(crate) type Whole = Arc<watch::Sender<()>>;

thread_local! {
    /// What the frees this thread sends off are to hold.
    static CARRIED: RefCell<Option<Whole>> = const { RefCell::new(None) };
}

/// Have every free sent off from this thread hold `whole`, until
/// [`carried_again`] is given what was held before, which this answers.
pub(crate) fn carry(whole: Option<Whole>) -> Option<Whole> {
    CARRIED.with(|carried| carried.replace(whole))
}

/// Run `free` with `whole` held by every free it sends off.
pub(crate) fn carrying<T>(whole: Option<Whole>, free: impl FnOnce() -> T) -> T {
    /// Puts back what was carried however `free` ends: a thread of the
    /// blocking pool outlives a task that panics, and would hold `whole`.
    struct Before(Option<Whole>);
    impl Drop for Before {
        fn drop(&mut self) {
            carry(self.0.take());
        }
    }
    let _before = Before(carry(whole));
    free()
}

/// Run `free` off the async threads, if this is a runtime's thread at all.
/// Sent off without a turn among the work there, and not waited for: what
/// lets it go may have given up waiting for that very turn, may hold a
/// lock that other work waits for, or may be past waiting for anything.
pub(crate) fn off_the_async_threads(free: impl FnOnce() + Send + 'static) {
    match tokio::runtime::Handle::try_current() {
        Ok(runtime) => {
            let whole = CARRIED.with(|carried| carried.borrow().clone());
            let free = move || carrying(whole, free);
            drop(runtime.spawn_blocking(crate::account::carried(free)));
        }
        Err(_) => free(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::sync::watch;

    use super::{carrying, off_the_async_threads};

    /// DW-1214. What a free sent off holds closes only once it has run.
    #[tokio::test]
    async fn a_free_sent_off_holds_what_is_carried_until_it_is_done() {
        let whole = Arc::new(watch::Sender::new(()));
        let mut gone = whole.subscribe();
        let (release, released) = std::sync::mpsc::channel::<()>();
        carrying(Some(whole), || {
            off_the_async_threads(move || released.recv().unwrap())
        });
        let early = tokio::time::timeout(std::time::Duration::from_millis(200), gone.changed());
        assert!(early.await.is_err(), "closed before the free was done");
        release.send(()).unwrap();
        assert!(gone.changed().await.is_err());
    }

    /// DW-1214. A free that panics leaves nothing held by its thread.
    #[test]
    fn a_free_that_panics_holds_nothing_after_it() {
        let whole = Arc::new(watch::Sender::new(()));
        let gone = whole.subscribe();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            carrying(Some(whole), || panic!("a free that fails"))
        }));
        assert!(panicked.is_err());
        assert!(gone.has_changed().is_err(), "still held");
    }
}

/// `T`, sent [`off_the_async_threads`] should it be let go, as by a merge
/// stopped or dropped: for what is destructured to be used, which so cannot
/// be `Drop` itself.
pub(crate) struct FreedOff<T: Send + 'static> {
    value: Option<T>,
    /// The build it is what's left of, if it is: the turn and the reckoning
    /// go with the last of what the build made, wherever that is freed.
    build: Option<Arc<MergeBuild>>,
}

impl<T: Send + 'static> FreedOff<T> {
    pub(crate) fn new(value: T) -> Self {
        Self {
            value: Some(value),
            build: None,
        }
    }

    /// As what's left of `build`, if it is.
    pub(crate) fn of(mut self, build: Option<Arc<MergeBuild>>) -> Self {
        self.build = build;
        self
    }

    /// The build it is what's left of, if it is.
    pub(crate) fn build(&self) -> Option<Arc<MergeBuild>> {
        self.build.clone()
    }

    /// `T` itself, which is then for the caller to free.
    pub(crate) fn into_inner(mut self) -> T {
        self.value.take().expect("held until let go")
    }
}

impl<T: Send + 'static> Deref for FreedOff<T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.value.as_ref().expect("held until let go")
    }
}

impl<T: Send + 'static> DerefMut for FreedOff<T> {
    fn deref_mut(&mut self) -> &mut T {
        self.value.as_mut().expect("held until let go")
    }
}

impl<T: Send + 'static> Drop for FreedOff<T> {
    fn drop(&mut self) {
        if let Some(value) = self.value.take() {
            let build = self.build.take();
            off_the_async_threads(move || {
                drop(value);
                drop(build);
            });
        }
    }
}
