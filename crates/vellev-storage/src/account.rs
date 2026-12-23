//! The account an open's memory is booked to (node memory note, §2.6,
//! M6b): every allocation and free made while working for the open, as the
//! process's allocator tells [`note`] of it. Nothing is estimated.
//!
//! A thread works for an account while it holds what [`Account::enter`]
//! gives, and a future while it is [`Account::of`]'s. Buffers other threads
//! make, which this one only frees, are dropped [`unbooked`].

use std::cell::Cell;
use std::future::Future;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::sync::atomic::{AtomicIsize, AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

/// How many counts an account is split among, a thread to one, so that the
/// threads of an open do not contend on a line of cache.
const COUNTS: usize = 64;

#[derive(Debug, Default)]
#[repr(align(128))]
struct Count(AtomicIsize);

/// What an account's net comes to.
#[derive(Debug)]
pub struct Account {
    counts: [Count; COUNTS],
}

thread_local! {
    // Both `const` and with nothing to drop, so that an allocator may ask
    // at any time in a thread's life, and asking allocates nothing.
    static CURRENT: Cell<*const Account> = const { Cell::new(std::ptr::null()) };
    static PLACE: Cell<usize> = const { Cell::new(usize::MAX) };
}

fn place() -> usize {
    static PLACES: AtomicUsize = AtomicUsize::new(0);
    PLACE.with(|place| {
        if place.get() == usize::MAX {
            place.set(PLACES.fetch_add(1, Ordering::Relaxed) % COUNTS);
        }
        place.get()
    })
}

impl Account {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            counts: std::array::from_fn(|_| Count::default()),
        })
    }

    /// The bytes booked and not yet freed: below zero if more was freed
    /// under it than was allocated.
    pub fn held(&self) -> isize {
        let counts = self.counts.iter();
        counts.map(|count| count.0.load(Ordering::Relaxed)).sum()
    }

    /// Have this thread work for the account until what is given back goes.
    pub fn enter(self: &Arc<Self>) -> Entered {
        Entered::of(Some(self.clone()))
    }

    /// `future`, every poll and its drop booked to the account.
    pub fn of<F: Future>(self: &Arc<Self>, future: F) -> Accounted<F> {
        Accounted {
            future: ManuallyDrop::new(Box::pin(future)),
            account: self.clone(),
        }
    }
}

/// The account this thread works for, to hand on to another.
pub fn current() -> Option<Arc<Account>> {
    let account = CURRENT.with(Cell::get);
    // SAFETY: a thread's current account is kept alive by the `Entered`
    // that set it, for as long as it is current.
    (!account.is_null()).then(|| unsafe {
        Arc::increment_strong_count(account);
        Arc::from_raw(account)
    })
}

/// Tell the account this thread works for, if it works for one, that `by`
/// bytes were allocated, or freed if below zero. For a global allocator: it
/// allocates nothing.
#[inline]
pub fn note(by: isize) {
    let account = CURRENT.with(Cell::get);
    // SAFETY: as in [`current`].
    if let Some(account) = unsafe { account.as_ref() } {
        account.counts[place()].0.fetch_add(by, Ordering::Relaxed);
    }
}

/// Whether this thread works for an account: for an allocator, to ask a
/// size only then.
#[inline]
pub fn booking() -> bool {
    !CURRENT.with(Cell::get).is_null()
}

/// Run `f` booking nothing.
pub fn unbooked<T>(f: impl FnOnce() -> T) -> T {
    let _nothing = Entered::of(None);
    f()
}

/// While held, its thread works for an account, or for none; and then for
/// whichever it worked for before. Kept to the thread that made it.
#[must_use]
pub struct Entered {
    _account: Option<Arc<Account>>,
    before: *const Account,
}

impl Entered {
    fn of(account: Option<Arc<Account>>) -> Self {
        let set = account.as_ref().map_or(std::ptr::null(), Arc::as_ptr);
        let before = CURRENT.with(|current| current.replace(set));
        Self {
            _account: account,
            before,
        }
    }
}

impl Drop for Entered {
    fn drop(&mut self) {
        // Before the account is let go of, with the fields.
        CURRENT.with(|current| current.set(self.before));
    }
}

/// See [`Account::of`].
pub struct Accounted<F> {
    future: ManuallyDrop<Pin<Box<F>>>,
    account: Arc<Account>,
}

impl<F: Future> Future for Accounted<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> {
        let _entered = self.account.enter();
        self.future.as_mut().poll(context)
    }
}

impl<F> Drop for Accounted<F> {
    fn drop(&mut self) {
        let _entered = Entered::of(Some(self.account.clone()));
        // SAFETY: dropped once, here, and not used after.
        unsafe { ManuallyDrop::drop(&mut self.future) }
    }
}
