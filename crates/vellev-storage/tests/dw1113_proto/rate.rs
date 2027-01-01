//! PROTOTYPE (DW-1113). The stand-in's bandwidth: one link each way, and no
//! request faster than its own share. Nothing is paced where a rate is 0.

use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

pub const MIB: usize = 1024 * 1024;

/// A rate in bytes a second, and when the next byte may go.
pub struct Rate {
    per_second: f64,
    next: Mutex<Instant>,
}

impl Rate {
    pub fn mib(per_second: usize) -> Self {
        Self {
            per_second: (per_second * MIB) as f64,
            next: Mutex::new(Instant::now()),
        }
    }

    /// When `bytes` more will have gone.
    fn after(&self, bytes: usize) -> Instant {
        let mut next = self.next.lock().unwrap();
        let start = (*next).max(Instant::now());
        if self.per_second > 0.0 {
            *next = start + Duration::from_secs_f64(bytes as f64 / self.per_second);
        }
        *next
    }
}

pub async fn paced(link: &Rate, own: &Rate, bytes: usize) {
    let (shared, alone) = (link.after(bytes), own.after(bytes));
    tokio::time::sleep_until(shared.max(alone)).await;
}
