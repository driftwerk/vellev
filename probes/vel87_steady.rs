//! VEL-87 probe, DO NOT MERGE. Forty readers that poll as
//! `Published::readable` does and keep coming back: how long a writer of a
//! `std::sync::RwLock` waits, and how many reads begin while it does.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{RwLock, TryLockError};
use std::thread;
use std::time::{Duration, Instant};

const READERS: usize = 40;
const WRITES: usize = 500;
const LIMIT: Duration = Duration::from_secs(60);

fn case(name: &str, held: Duration, spins: bool, busy: usize) {
    let lock = RwLock::new(());
    let done = AtomicBool::new(false);
    let finished = AtomicBool::new(false);
    let reads = AtomicU64::new(0);
    let mut waits = Vec::new();
    let mut past = Vec::new();
    thread::scope(|scope| {
        for _ in 0..busy {
            scope.spawn(|| {
                while !done.load(SeqCst) {
                    std::hint::spin_loop();
                }
            });
        }
        for _ in 0..READERS {
            scope.spawn(|| {
                let mut wait = Duration::from_micros(100);
                while !done.load(SeqCst) {
                    if matches!(lock.try_read(), Err(TryLockError::WouldBlock)) {
                        thread::sleep(wait);
                        wait = (wait * 2).min(Duration::from_millis(10));
                        continue;
                    }
                    wait = Duration::from_micros(100);
                    let guard = match lock.try_read() {
                        Ok(guard) => guard,
                        Err(_) => lock.read().unwrap(),
                    };
                    reads.fetch_add(1, SeqCst);
                    if spins {
                        let from = Instant::now();
                        while from.elapsed() < held {
                            std::hint::spin_loop();
                        }
                    } else {
                        thread::sleep(held);
                    }
                    drop(guard);
                }
            });
        }
        // Ends the case at its limit: with the readers gone, a writer still
        // waiting gets in and its wait is counted.
        scope.spawn(|| {
            let from = Instant::now();
            while !finished.load(SeqCst) && from.elapsed() < LIMIT {
                thread::sleep(Duration::from_millis(100));
            }
            done.store(true, SeqCst);
        });
        thread::sleep(Duration::from_millis(50));
        while waits.len() < WRITES && !done.load(SeqCst) {
            let before = reads.load(SeqCst);
            let from = Instant::now();
            let guard = lock.write().unwrap();
            waits.push(from.elapsed());
            past.push(reads.load(SeqCst) - before);
            drop(guard);
            thread::sleep(Duration::from_millis(2));
        }
        finished.store(true, SeqCst);
    });
    let writes = waits.len();
    let with_reads = past.iter().filter(|&&n| n > 0).count();
    waits.sort();
    past.sort();
    println!(
        "steady {name}, {busy} busy: {writes} of {WRITES} writes{}; wait median {:?}, \
         p99 {:?}, longest {:?}; reads begun during a wait: median {}, p99 {}, most {}, \
         writes with any {with_reads}; {} reads in all",
        if writes < WRITES { " (time limit)" } else { "" },
        waits[writes / 2],
        waits[writes * 99 / 100],
        waits[writes - 1],
        past[writes / 2],
        past[writes * 99 / 100],
        past[writes - 1],
        reads.load(SeqCst)
    );
}

fn main() {
    let cpus = thread::available_parallelism().map_or(0, |n| n.get());
    println!("cpus {cpus}, {READERS} polling readers");
    let ms = Duration::from_millis;
    for busy in [0, 2 * cpus] {
        case("read works 100us", Duration::from_micros(100), true, busy);
        case("read works 1ms", ms(1), true, busy);
        case("read sleeps 10ms", ms(10), false, busy);
    }
}
