//! VEL-87 probe, DO NOT MERGE. What `std::sync::RwLock` lets past a waiting
//! writer, on the toolchain the repository pins. Readers mark nothing but a
//! flag the writer sets while it holds the lock: a read that finds the flag
//! unset got in ahead of the writer.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{RwLock, TryLockError};
use std::thread;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq)]
enum Readers {
    /// Try again at once.
    Spinning(usize),
    /// As `Published::readable` and then a read: 100us doubling to 10ms,
    /// then `try_read`, and `read` if that would block.
    Polling(usize),
}

#[derive(Default)]
struct Tally {
    rounds: usize,
    rounds_passed: usize,
    reads_ahead: usize,
    most_ahead: usize,
    passed_while_held: usize,
    longest_wait: Duration,
}

/// One holder, one writer seen waiting, and readers; then the holder lets go.
fn handoff(readers: Readers, rounds: usize, held: Duration, asleep: bool, tally: &mut Tally) {
    for _ in 0..rounds {
        let lock = RwLock::new(());
        let written = AtomicBool::new(false);
        let released = AtomicBool::new(false);
        let ahead = AtomicUsize::new(0);
        let early = AtomicUsize::new(0);
        let waited = AtomicU64::new(0);
        let holder = lock.read().unwrap();
        let start = Instant::now();
        let (count, polling) = match readers {
            Readers::Spinning(count) => (count, false),
            Readers::Polling(count) => (count, true),
        };
        thread::scope(|scope| {
            scope.spawn(|| {
                let guard = lock.write().unwrap();
                written.store(true, SeqCst);
                let now = start.elapsed().as_nanos() as u64;
                waited.store(now - waited.load(SeqCst), SeqCst);
                drop(guard);
            });
            // Seen waiting: only a waiting writer refuses a second reader.
            while !matches!(lock.try_read(), Err(TryLockError::WouldBlock)) {
                thread::yield_now();
            }
            // And given the time to go to sleep.
            thread::sleep(Duration::from_millis(1));
            // A reader asleep in the lock, as one in `read` is.
            if asleep {
                scope.spawn(|| {
                    let _guard = lock.read().unwrap();
                });
                thread::sleep(Duration::from_millis(1));
            }
            for _ in 0..count {
                scope.spawn(|| {
                    let mut wait = Duration::from_micros(100);
                    while !written.load(SeqCst) {
                        match lock.try_read() {
                            Ok(guard) => {
                                if !released.load(SeqCst) {
                                    early.fetch_add(1, SeqCst);
                                }
                                if polling {
                                    // `readable` has answered; then the read.
                                    drop(guard);
                                    let guard = match lock.try_read() {
                                        Ok(guard) => guard,
                                        Err(_) => lock.read().unwrap(),
                                    };
                                    if !written.load(SeqCst) {
                                        ahead.fetch_add(1, SeqCst);
                                    }
                                    drop(guard);
                                    return;
                                }
                                if !written.load(SeqCst) {
                                    ahead.fetch_add(1, SeqCst);
                                }
                            }
                            Err(_) if polling => {
                                thread::sleep(wait);
                                wait = (wait * 2).min(Duration::from_millis(10));
                            }
                            Err(_) => std::hint::spin_loop(),
                        }
                    }
                });
            }
            thread::sleep(held);
            waited.store(start.elapsed().as_nanos() as u64, SeqCst);
            released.store(true, SeqCst);
            drop(holder);
        });
        let ahead = ahead.load(SeqCst);
        tally.rounds += 1;
        tally.rounds_passed += usize::from(ahead > 0);
        tally.reads_ahead += ahead;
        tally.most_ahead = tally.most_ahead.max(ahead);
        tally.passed_while_held += early.load(SeqCst);
        tally.longest_wait = tally
            .longest_wait
            .max(Duration::from_nanos(waited.load(SeqCst)));
    }
}

/// Readers that go on reading, each holding the lock for `read`, and a writer
/// that asks `writes` times: how long it waits.
fn steady(readers: Readers, read: Duration, writes: usize) {
    let lock = RwLock::new(());
    let done = AtomicBool::new(false);
    let reads = AtomicU64::new(0);
    let mut waits = Vec::with_capacity(writes);
    let mut most_past = 0;
    let (count, polling) = match readers {
        Readers::Spinning(count) => (count, false),
        Readers::Polling(count) => (count, true),
    };
    thread::scope(|scope| {
        for _ in 0..count {
            scope.spawn(|| {
                let mut wait = Duration::from_micros(100);
                while !done.load(SeqCst) {
                    match lock.try_read() {
                        Ok(guard) => {
                            reads.fetch_add(1, SeqCst);
                            let from = Instant::now();
                            while from.elapsed() < read {
                                std::hint::spin_loop();
                            }
                            drop(guard);
                            wait = Duration::from_micros(100);
                        }
                        Err(_) if polling => {
                            thread::sleep(wait);
                            wait = (wait * 2).min(Duration::from_millis(10));
                        }
                        Err(_) => std::hint::spin_loop(),
                    }
                }
            });
        }
        thread::sleep(Duration::from_millis(50));
        for _ in 0..writes {
            let before = reads.load(SeqCst);
            let from = Instant::now();
            let guard = lock.write().unwrap();
            waits.push(from.elapsed());
            most_past = most_past.max(reads.load(SeqCst) - before);
            drop(guard);
            thread::sleep(Duration::from_millis(2));
        }
        done.store(true, SeqCst);
    });
    waits.sort();
    println!(
        "  {writes} writes, read held {read:?}: wait median {:?}, p99 {:?}, longest {:?}; \
         most reads begun during one wait {most_past}; {} reads in all",
        waits[writes / 2],
        waits[writes * 99 / 100],
        waits[writes - 1],
        reads.load(SeqCst)
    );
}

fn report(name: &str, readers: Readers, rounds: usize, held: Duration, asleep: bool) {
    let mut tally = Tally::default();
    handoff(readers, rounds, held, asleep, &mut tally);
    println!(
        "{name}: {} rounds, a read got ahead in {}, {} reads ahead in all, most ahead of one \
         writer {}, passed while the holder held {}, longest release to write {:?}",
        tally.rounds,
        tally.rounds_passed,
        tally.reads_ahead,
        tally.most_ahead,
        tally.passed_while_held,
        tally.longest_wait
    );
}

fn main() {
    let cpus = thread::available_parallelism().map_or(0, |n| n.get());
    println!("cpus {cpus}");
    let ms = Duration::from_millis;
    for busy in [0, 2 * cpus] {
        let stop = AtomicBool::new(false);
        thread::scope(|scope| {
            for _ in 0..busy {
                scope.spawn(|| {
                    while !stop.load(SeqCst) {
                        std::hint::spin_loop();
                    }
                });
            }
            println!("== with {busy} busy threads beside");
            let rounds = if busy == 0 { 5_000 } else { 300 };
            report(
                "handoff, 4 spinning readers",
                Readers::Spinning(4),
                rounds,
                ms(1),
                false,
            );
            let rounds = if busy == 0 { 1_500 } else { 200 };
            report(
                "handoff, 40 polling readers",
                Readers::Polling(40),
                rounds,
                ms(30),
                false,
            );
            report(
                "handoff, 4 spinning, one reader asleep",
                Readers::Spinning(4),
                300,
                ms(1),
                true,
            );
            println!("steady, 8 spinning readers");
            steady(Readers::Spinning(8), ms(1), 500);
            println!("steady, 40 polling readers");
            steady(Readers::Polling(40), ms(1), 500);
            stop.store(true, SeqCst);
        });
    }
}
