//! The turns a node has for answering reads, and who gets the next one.
//!
//! A node answers so many reads at once, and a tenant's share of them is
//! half. A free turn is given to whichever read asks for it first, with
//! one exception: while a read waits whose tenant has less than its
//! share, a tenant that has its share or more is given none. So a tenant
//! with the node to itself may have every turn; one that comes while
//! another has them all is given those that come free until it has its
//! share, the oldest read that may have it first; and no turn is left
//! free while a read waits for one, since where every tenant waiting has
//! its share already, any of them may have it.
//!
//! A turn given back is told to one waiting read, not to all of them:
//! a node with many reads waiting would otherwise wake every one of them for
//! each turn, and all but one would wait again.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use prometheus_client::metrics::histogram::Histogram;
use tokio::sync::Notify;
use vellev_core::TenantId;

/// The turns of one node.
#[derive(Debug)]
pub(crate) struct Turns {
    most: usize,
    taken: Mutex<Taken>,
    /// How many reads had a turn, its own included, as each read was
    /// given one: what a gauge read at a scrape cannot show, a burst that
    /// is over before the next scrape.
    at_start: Histogram,
}

#[derive(Debug, Default)]
struct Taken {
    /// How many turns each tenant has, and how many of its reads wait for
    /// one. A tenant with neither is not kept.
    held: HashMap<TenantId, usize>,
    waiting: HashMap<TenantId, usize>,
    /// The reads that wait, by the number each was given as it began to,
    /// so oldest first.
    queue: BTreeMap<u64, Waiter>,
    numbered: u64,
}

/// A read that waits for a turn, and the word that tells it to look.
#[derive(Debug)]
struct Waiter {
    tenant: TenantId,
    told: Arc<Notify>,
    /// Whether it has been told to look, and has not yet looked. Each turn
    /// that is free has one read told at most, so that a turn given back is
    /// one read's to take and not every waiting read's to look for.
    woken: bool,
}

impl Taken {
    fn all(&self) -> usize {
        self.held.values().sum()
    }

    fn has(&self, tenant: &TenantId) -> usize {
        self.held.get(tenant).copied().unwrap_or(0)
    }

    /// Whether `tenant` may have a turn now: there is one free, and the
    /// tenant has less than its share, or no tenant with less than its
    /// share is waiting for one. A tenant that has its share is not such a
    /// tenant itself, so only others' waiting keeps it back.
    fn may_give(&self, tenant: &TenantId, most: usize, share: usize) -> bool {
        self.all() < most && !(self.has(tenant) >= share && self.owed_to_another(share))
    }

    /// Whether a tenant with less than its share waits for a turn.
    fn owed_to_another(&self, share: usize) -> bool {
        self.waiting.keys().any(|waiting| self.has(waiting) < share)
    }

    /// Tell to look, oldest first, the reads that may have a turn, for as
    /// many turns as are free beyond those whose reads are told already.
    /// Called wherever that may have changed: a turn given back, a read
    /// that stopped waiting (told or not), a read told that found nothing.
    fn tell(&mut self, most: usize, share: usize) {
        let free = most.saturating_sub(self.all());
        if free == 0 {
            return;
        }
        // A read told that has since become one who may not have the turn
        // still counts, until it looks and says so, which it will.
        let told = self.queue.values().filter(|waiter| waiter.woken).count();
        if told >= free {
            return;
        }
        let owed = self.owed_to_another(share);
        let to_tell: Vec<u64> = self
            .queue
            .iter()
            .filter(|(_, waiter)| !waiter.woken && !(self.has(&waiter.tenant) >= share && owed))
            .map(|(number, _)| *number)
            .take(free.saturating_sub(told))
            .collect();
        for number in to_tell {
            if let Some(waiter) = self.queue.get_mut(&number) {
                waiter.woken = true;
                waiter.told.notify_one();
            }
        }
    }

    fn less(counted: &mut HashMap<TenantId, usize>, tenant: &TenantId) {
        if let Some(count) = counted.get_mut(tenant) {
            *count -= 1;
            if *count == 0 {
                counted.remove(tenant);
            }
        }
    }
}

/// One turn, given back when dropped.
#[derive(Debug)]
pub(crate) struct Turn {
    turns: Arc<Turns>,
    tenant: TenantId,
}

impl Drop for Turn {
    fn drop(&mut self) {
        let mut taken = self.turns.taken.lock().expect("turns lock");
        Taken::less(&mut taken.held, &self.tenant);
        taken.tell(self.turns.most, self.turns.share());
    }
}

impl Turn {
    /// How many parts this turn's read may split its search into, by how
    /// busy the node is now: see [`split_for`].
    pub fn split(&self) -> usize {
        let (taken, waiting) = self.turns.counts();
        split_for(rayon::current_num_threads(), taken, waiting)
    }
}

/// How many parts a read may split its search into on `threads` threads
/// while `taken` turns are held, its own among them, and `waiting` reads
/// wait for one: the threads the other reads leave it, one at least, and
/// one whenever a read waits. Split, a search is faster alone but costs
/// more in all, so a node that is busy answers more by not splitting.
///
/// An index build does not stop a read splitting (#146). Measured on
/// 4-thread runners during a 300,000-row build (the `split_during_build`
/// bench, runs 40669806629 and 40676350644), a read's search took p50 13
/// ms split against 20 ms unsplit at 30 reads a second, and 9 against 14
/// back to back. The build took longer: about 5% at 30 reads a second,
/// where both read alike, and 27% back to back, where the split reader
/// read twice as much.
pub(crate) fn split_for(threads: usize, taken: usize, waiting: usize) -> usize {
    if waiting > 0 {
        return 1;
    }
    (threads / taken.max(1)).max(1)
}

/// A read counted as waiting for a turn until this is dropped, whether
/// it got one or stopped waiting.
struct Waiting<'a> {
    turns: &'a Turns,
    tenant: &'a TenantId,
    number: u64,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let mut taken = self.turns.taken.lock().expect("turns lock");
        taken.queue.remove(&self.number);
        Taken::less(&mut taken.waiting, self.tenant);
        // With this read gone, another tenant may no longer be held to
        // its share, and a read told to look that never did has its word
        // passed on.
        taken.tell(self.turns.most, self.turns.share());
    }
}

impl Turns {
    /// `most` turns, and one at least.
    pub fn new(most: usize) -> Arc<Self> {
        Arc::new(Self {
            most: most.max(1),
            taken: Mutex::default(),
            at_start: Histogram::new([1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0]),
        })
    }

    /// The histogram of how many reads had a turn as each was given one.
    pub fn at_start(&self) -> Histogram {
        self.at_start.clone()
    }

    /// How many turns there are.
    pub fn most(&self) -> usize {
        self.most
    }

    /// How many turns are taken, and how many reads wait for one.
    pub fn counts(&self) -> (usize, usize) {
        let taken = self.taken.lock().expect("turns lock");
        (taken.all(), taken.waiting.values().sum())
    }

    /// How many turns a tenant may have while another tenant waits for
    /// one.
    pub fn share(&self) -> usize {
        (self.most / 2).max(1)
    }

    /// A turn for `tenant` if it may have one now, without waiting: see
    /// [`Taken::may_give`]. For the tests, which take a turn this way to
    /// hold one; a read waits with [`Self::take`].
    #[cfg(test)]
    fn free(self: &Arc<Self>, tenant: &TenantId) -> Option<Turn> {
        let mut taken = self.taken.lock().expect("turns lock");
        let held = self.grant(&mut taken, tenant)?;
        drop(taken);
        Some(self.given(tenant, held))
    }

    /// Count a turn as `tenant`'s if it may have one, and say how many are
    /// held then.
    fn grant(&self, taken: &mut Taken, tenant: &TenantId) -> Option<usize> {
        if !taken.may_give(tenant, self.most, self.share()) {
            return None;
        }
        *taken.held.entry(tenant.clone()).or_default() += 1;
        Some(taken.all())
    }

    /// The turn counted by [`Self::grant`], with `held` held.
    fn given(self: &Arc<Self>, tenant: &TenantId, held: usize) -> Turn {
        self.at_start.observe(held as f64);
        Turn {
            turns: self.clone(),
            tenant: tenant.clone(),
        }
    }

    /// A turn for `tenant`, waited for as long as it takes. Whoever stops
    /// waiting is no longer counted as waiting. A read waits to be told to
    /// look, which is said of one read for each turn given back; one told
    /// that finds the turn taken is told again at once if a turn is still
    /// free for it, else when one is given back, and one told that stops
    /// waiting first passes the word on.
    ///
    /// The future must be polled or dropped: a read that is told to look
    /// and is kept but never polled holds the turn's word, and the reads
    /// behind it are not told until it looks or is dropped.
    pub async fn take(self: &Arc<Self>, tenant: &TenantId) -> Turn {
        let told = Arc::new(Notify::new());
        let number = {
            let mut taken = self.taken.lock().expect("turns lock");
            // Looked for under the lock that queues it, so that a turn
            // given back between the look and the queue is not missed.
            if let Some(held) = self.grant(&mut taken, tenant) {
                drop(taken);
                return self.given(tenant, held);
            }
            taken.numbered += 1;
            let number = taken.numbered;
            *taken.waiting.entry(tenant.clone()).or_default() += 1;
            taken.queue.insert(
                number,
                Waiter {
                    tenant: tenant.clone(),
                    told: told.clone(),
                    woken: false,
                },
            );
            number
        };
        let _waiting = Waiting {
            turns: self,
            tenant,
            number,
        };
        loop {
            // A word sent before this waits is kept for it.
            told.notified().await;
            let mut taken = self.taken.lock().expect("turns lock");
            if let Some(held) = self.grant(&mut taken, tenant) {
                drop(taken);
                return self.given(tenant, held);
            }
            // Beaten to it: to be told again, and the turn's other
            // claimants looked at again, as this one no longer holds the
            // word.
            if let Some(waiter) = taken.queue.get_mut(&number) {
                waiter.woken = false;
            }
            taken.tell(self.most, self.share());
        }
    }
}

#[cfg(test)]
mod tests {

    use std::future::Future;
    use std::time::Duration;

    use super::*;

    /// A read splits its search over the threads no other read is using,
    /// and never when every thread is busy or reads wait: split, a search
    /// is faster alone and slower among others (see #141's measurements).
    #[test]
    fn a_read_splits_only_over_threads_others_leave_idle() {
        // Alone on three threads: all three.
        assert_eq!(split_for(3, 1, 0), 3);
        // Two reads on four threads: two each.
        assert_eq!(split_for(4, 2, 0), 2);
        // As many reads as threads, or more: one each.
        assert_eq!(split_for(3, 3, 0), 1);
        assert_eq!(split_for(3, 8, 0), 1);
        // Reads waiting for a turn: one, whatever is free.
        assert_eq!(split_for(8, 1, 1), 1);
        // One thread: one.
        assert_eq!(split_for(1, 1, 0), 1);
        // Never none, even counted oddly.
        assert_eq!(split_for(0, 0, 0), 1);
    }

    /// `(observations, their sum)` of the turns' histogram.
    fn started(turns: &Turns) -> (u64, f64) {
        let mut registry = prometheus_client::registry::Registry::default();
        registry.register("started", "reads", turns.at_start());
        let mut text = String::new();
        prometheus_client::encoding::text::encode(&mut text, &registry).unwrap();
        let value = |suffix: &str| -> f64 {
            text.lines()
                .find_map(|line| line.strip_prefix(&format!("started_{suffix} ")))
                .unwrap_or_else(|| panic!("no started_{suffix} in\n{text}"))
                .parse()
                .unwrap()
        };
        (value("count") as u64, value("sum"))
    }

    #[tokio::test(start_paused = true)]
    async fn each_read_counts_the_reads_that_had_a_turn_when_it_was_given_its_own() {
        let turns = Turns::new(8);
        let acme = tenant("acme");
        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(given(&turns, &acme).await.unwrap());
        }
        // Alone, then with one, two, three: 1 + 2 + 3 + 4.
        assert_eq!(started(&turns), (4, 10.0));
        // One given back, another taken: three held, and its own.
        held.pop();
        held.push(given(&turns, &acme).await.unwrap());
        assert_eq!(started(&turns), (5, 14.0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_that_waits_is_counted_when_it_is_given_a_turn_not_before() {
        let turns = Turns::new(1);
        let acme = tenant("acme");
        let first = given(&turns, &acme).await.unwrap();
        assert_eq!(started(&turns), (1, 1.0));
        // A second finds none: not counted while it waits, nor if it gives up.
        assert!(given(&turns, &acme).await.is_none());
        assert_eq!(started(&turns), (1, 1.0));
        let waiting = tokio::spawn({
            let (turns, acme) = (turns.clone(), acme.clone());
            async move { turns.take(&acme).await }
        });
        tokio::task::yield_now().await;
        assert_eq!(started(&turns), (1, 1.0));
        drop(first);
        let second = waiting.await.unwrap();
        // Given its turn with none else held: its own, 1.
        assert_eq!(started(&turns), (2, 2.0));
        drop(second);
    }

    fn tenant(name: &str) -> TenantId {
        TenantId::new(name).unwrap()
    }

    /// Whether `tenant` is given a turn without anything coming free.
    async fn given(turns: &Arc<Turns>, tenant: &TenantId) -> Option<Turn> {
        tokio::time::timeout(Duration::from_secs(1), turns.take(tenant))
            .await
            .ok()
    }

    #[tokio::test(start_paused = true)]
    async fn a_tenant_alone_has_every_turn_and_no_more() {
        let turns = Turns::new(4);
        let acme = tenant("acme");
        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(given(&turns, &acme).await.expect("a turn"));
        }
        assert!(given(&turns, &acme).await.is_none(), "there are four");
        // What it gives back it may take again.
        held.pop();
        held.push(given(&turns, &acme).await.expect("the one given back"));
    }

    #[tokio::test(start_paused = true)]
    async fn while_another_tenant_waits_none_is_given_more_than_its_share() {
        let turns = Turns::new(4);
        let (acme, beta) = (tenant("acme"), tenant("beta"));
        let mut acmes = Vec::new();
        for _ in 0..4 {
            acmes.push(given(&turns, &acme).await.expect("a turn"));
        }
        // Both wait: three reads of the tenant that has every turn, which
        // asked first, and three of another.
        let asking = |tenant: &TenantId| {
            let (turns, tenant) = (turns.clone(), tenant.clone());
            tokio::spawn(async move { turns.take(&tenant).await })
        };
        let more: Vec<_> = (0..3).map(|_| asking(&acme)).collect();
        tokio::task::yield_now().await;
        let betas: Vec<_> = (0..3).map(|_| asking(&beta)).collect();
        tokio::time::sleep(Duration::from_millis(1)).await;

        // Each turn that comes free goes to the other tenant until it has
        // its share, and the first keeps no more than its own.
        acmes.pop();
        acmes.pop();
        tokio::time::sleep(Duration::from_millis(1)).await;
        let had = |asked: &[tokio::task::JoinHandle<Turn>]| {
            asked.iter().filter(|asked| asked.is_finished()).count()
        };
        assert_eq!((had(&more), had(&betas)), (0, 2));
        // Nor does the other take more than its share while the first
        // waits.
        acmes.pop();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!((had(&more), had(&betas)), (1, 2));
        assert_eq!(turns.taken.lock().unwrap().all(), 4);

        // Once nobody else waits, a tenant may go past its share again.
        for waiting in &more {
            waiting.abort();
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
        acmes.pop();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(had(&betas), 3, "the turn nobody else waits for");
    }

    #[tokio::test(start_paused = true)]
    async fn no_turn_is_left_free_while_a_read_waits_for_one() {
        // Five turns, and a share of two: two tenants with their shares
        // leave one over, which neither is owed and either may have.
        let turns = Turns::new(5);
        let (acme, beta) = (tenant("acme"), tenant("beta"));
        let mut held = Vec::new();
        for _ in 0..5 {
            held.push(given(&turns, &acme).await.expect("a turn"));
        }
        let asking = |tenant: &TenantId| {
            let (turns, tenant) = (turns.clone(), tenant.clone());
            tokio::spawn(async move { turns.take(&tenant).await })
        };
        // The first to come free goes to the tenant with none, though
        // the other asked first.
        let more = asking(&acme);
        tokio::task::yield_now().await;
        let other: Vec<_> = (0..3).map(|_| asking(&beta)).collect();
        tokio::time::sleep(Duration::from_millis(1)).await;
        let had = |asked: &[tokio::task::JoinHandle<Turn>]| {
            asked.iter().filter(|asked| asked.is_finished()).count()
        };
        held.pop();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!((more.is_finished(), had(&other)), (false, 1));
        // So does the next, which gives that tenant its share. The one
        // after is owed to neither: both have their shares, both wait,
        // and it is not kept from both.
        held.pop();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!((more.is_finished(), had(&other)), (false, 2));
        held.pop();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(usize::from(more.is_finished()) + had(&other), 3);
        assert_eq!(turns.taken.lock().unwrap().all(), 5);
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_that_stops_waiting_is_counted_no_longer() {
        let turns = Turns::new(2);
        let (acme, beta) = (tenant("acme"), tenant("beta"));
        let first = given(&turns, &acme).await.expect("a turn");
        let second = given(&turns, &acme).await.expect("a turn");
        // Another tenant waits and gives up.
        assert!(given(&turns, &beta).await.is_none());
        {
            let taken = turns.taken.lock().unwrap();
            assert!(taken.waiting.is_empty(), "{taken:?}");
        }
        // So the first is held to no share: it takes back what it frees.
        drop(first);
        let again = given(&turns, &acme).await.expect("past its share of one");
        drop((second, again));
        let taken = turns.taken.lock().unwrap();
        assert!(taken.held.is_empty(), "{taken:?}");
    }

    /// Counts how often whoever polls with it is told to look again.
    #[derive(Default)]
    struct Told(std::sync::atomic::AtomicUsize);

    impl std::task::Wake for Told {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[test]
    fn a_read_kept_back_for_one_that_then_stops_waiting_is_told_to_look_again() {
        use std::sync::atomic::Ordering;
        use std::task::{Context, Poll};
        // One tenant has both turns and asks for another; a second asks
        // too. Each is looked at by hand, so that nothing but the order
        // written here decides who looks when.
        let turns = Turns::new(2);
        let (acme, beta) = (tenant("acme"), tenant("beta"));
        let mut held: Vec<Turn> = (0..2).map(|_| turns.free(&acme).expect("a turn")).collect();
        let told = Arc::new(Told::default());
        let waker = std::task::Waker::from(told.clone());
        let mut looking = Context::from_waker(&waker);
        let mut more = Box::pin(turns.take(&acme));
        let mut other = Box::pin(turns.take(&beta));
        assert!(more.as_mut().poll(&mut looking).is_pending());
        assert!(other.as_mut().poll(&mut looking).is_pending());

        // A turn comes free. The first looks before the second does, and
        // is kept back on its account: the second has less than its
        // share.
        held.pop();
        assert!(more.as_mut().poll(&mut looking).is_pending());
        // The second stops waiting, never having looked. The turn is
        // free and nobody is owed it: the first must be told, for
        // nothing else will ever have it look again.
        let before = told.0.load(Ordering::SeqCst);
        drop(other);
        assert!(told.0.load(Ordering::SeqCst) > before, "told to look again");
        assert!(matches!(more.as_mut().poll(&mut looking), Poll::Ready(_)));
    }

    /// A read waiting for a turn, looked at by hand, counting how often it
    /// is told to look again.
    struct Watching {
        told: Arc<Told>,
        waker: std::task::Waker,
        take: std::pin::Pin<Box<dyn std::future::Future<Output = Turn>>>,
    }

    impl Watching {
        fn new(turns: &Arc<Turns>, tenant: &TenantId) -> Self {
            let told = Arc::new(Told::default());
            let (turns, tenant) = (turns.clone(), tenant.clone());
            Self {
                waker: std::task::Waker::from(told.clone()),
                told,
                take: Box::pin(async move { turns.take(&tenant).await }),
            }
        }

        fn poll(&mut self) -> std::task::Poll<Turn> {
            let mut looking = std::task::Context::from_waker(&self.waker);
            self.take.as_mut().poll(&mut looking)
        }

        fn told(&self) -> usize {
            self.told.0.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    /// One turn given back is one for one read to take: told to
    /// every read that waits, each would look, and all but one would wait
    /// again, for as many reads as wait at once.
    #[test]
    fn one_turn_given_back_tells_one_read_to_look_not_every_one_that_waits() {
        let turns = Turns::new(1);
        let acme = tenant("acme");
        let held = turns.free(&acme).expect("a turn");
        let mut waiting: Vec<Watching> = (0..5).map(|_| Watching::new(&turns, &acme)).collect();
        for read in &mut waiting {
            assert!(read.poll().is_pending());
        }
        drop(held);
        let told: Vec<usize> = waiting.iter().map(Watching::told).collect();
        assert_eq!(told, [1, 0, 0, 0, 0], "the one that asked first");
        assert!(waiting[0].poll().is_ready());
    }

    /// The read told to look gives up before it does: the word goes
    /// on to the next, never lost, or the turn would stay free with a read
    /// waiting for it.
    #[test]
    fn a_read_told_to_look_that_gives_up_first_passes_the_word_on() {
        let turns = Turns::new(1);
        let acme = tenant("acme");
        let held = turns.free(&acme).expect("a turn");
        let mut waiting: Vec<Watching> = (0..3).map(|_| Watching::new(&turns, &acme)).collect();
        for read in &mut waiting {
            assert!(read.poll().is_pending());
        }
        drop(held);
        assert_eq!(waiting[0].told(), 1);
        // Gives up, never having looked.
        drop(waiting.remove(0));
        let told: Vec<usize> = waiting.iter().map(Watching::told).collect();
        assert_eq!(told, [1, 0], "the next, and only the next");
        assert!(waiting[0].poll().is_ready());
    }

    /// A read told to look may find the turn taken by one that came
    /// after, which asks for none by waiting. It waits again, and is told
    /// again when the turn is given back.
    #[test]
    fn a_read_told_to_look_that_finds_the_turn_taken_is_told_again_when_it_is_given_back() {
        let turns = Turns::new(1);
        let acme = tenant("acme");
        let held = turns.free(&acme).expect("a turn");
        let mut waiting = Watching::new(&turns, &acme);
        assert!(waiting.poll().is_pending());
        drop(held);
        assert_eq!(waiting.told(), 1);
        let newcomer = turns.free(&acme).expect("free, for one that did not wait");
        assert!(waiting.poll().is_pending());
        drop(newcomer);
        assert_eq!(waiting.told(), 2);
        assert!(waiting.poll().is_ready());
    }

    /// Who is told is who may have the turn, as who is given it
    /// is: a tenant that has its share, while another with less waits, is
    /// not, though it asked first.
    #[test]
    fn the_read_told_to_look_is_one_that_may_have_the_turn() {
        let turns = Turns::new(2);
        let (acme, beta) = (tenant("acme"), tenant("beta"));
        let mut held: Vec<Turn> = (0..2).map(|_| turns.free(&acme).expect("a turn")).collect();
        let mut first = Watching::new(&turns, &acme);
        let mut other = Watching::new(&turns, &beta);
        assert!(first.poll().is_pending());
        assert!(other.poll().is_pending());

        held.pop();
        assert_eq!((first.told(), other.told()), (0, 1), "the tenant owed it");
        let beta_turn = match other.poll() {
            std::task::Poll::Ready(turn) => turn,
            std::task::Poll::Pending => panic!("the turn was free for it"),
        };
        assert!(first.poll().is_pending());
        // Given back by the tenant that has the other: nobody else waits,
        // and the first may have it.
        held.pop();
        assert_eq!(first.told(), 1);
        assert!(first.poll().is_ready());
        drop(beta_turn);
    }

    #[tokio::test(start_paused = true)]
    async fn a_node_has_one_turn_at_least() {
        let turns = Turns::new(0);
        assert_eq!((turns.most(), turns.share()), (1, 1));
        assert!(given(&turns, &tenant("acme")).await.is_some());
    }
}
