//! How many requests to the object store and to the coordinator's database
//! a process has had fail, by what was asked and how it failed: counted
//! where the request is bounded, so that a store that has gone quiet or
//! slow shows as a rate, and not only as the errors a caller happens to
//! log. A missing file is counted apart as `missing`, since a caller often
//! asks for what may not be there.
//!
//! The counts are the process's, as [`crate::blobs::Aborts::process`]'s
//! are, so that nothing has to be handed to every store and coordinator a
//! node opens; a node reads them for its metrics.

use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(not(test))]
use std::sync::OnceLock;

/// What was asked of the object store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreOp {
    Get,
    Put,
    Head,
    List,
    Delete,
    /// Giving up a multipart upload.
    Abort,
}

impl StoreOp {
    pub const ALL: [StoreOp; 6] = [
        StoreOp::Get,
        StoreOp::Put,
        StoreOp::Head,
        StoreOp::List,
        StoreOp::Delete,
        StoreOp::Abort,
    ];

    pub fn name(self) -> &'static str {
        match self {
            StoreOp::Get => "get",
            StoreOp::Put => "put",
            StoreOp::Head => "head",
            StoreOp::List => "list",
            StoreOp::Delete => "delete",
            StoreOp::Abort => "abort",
        }
    }
}

/// How a request to the object store failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreFault {
    /// The file asked for was not there: often a normal answer.
    Missing,
    /// The store did not answer within the bound.
    Timeout,
    /// Any other error the store gave.
    Other,
}

impl StoreFault {
    pub const ALL: [StoreFault; 3] = [StoreFault::Missing, StoreFault::Timeout, StoreFault::Other];

    pub fn name(self) -> &'static str {
        match self {
            StoreFault::Missing => "missing",
            StoreFault::Timeout => "timeout",
            StoreFault::Other => "other",
        }
    }
}

/// What was asked of the coordinator. The calls a writer's life is made of
/// are named; every other is `Other`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CoordinatorOp {
    Acquire,
    Renew,
    Release,
    Commit,
    /// Reading what is committed or cleaned.
    Read,
    Other,
}

impl CoordinatorOp {
    pub const ALL: [CoordinatorOp; 6] = [
        CoordinatorOp::Acquire,
        CoordinatorOp::Renew,
        CoordinatorOp::Release,
        CoordinatorOp::Commit,
        CoordinatorOp::Read,
        CoordinatorOp::Other,
    ];

    pub fn name(self) -> &'static str {
        match self {
            CoordinatorOp::Acquire => "acquire",
            CoordinatorOp::Renew => "renew",
            CoordinatorOp::Release => "release",
            CoordinatorOp::Commit => "commit",
            CoordinatorOp::Read => "read",
            CoordinatorOp::Other => "other",
        }
    }
}

/// How a request to the coordinator failed. Only a backend failure, the
/// database's, counts: a fenced lease or a refused commit is a definite
/// answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CoordinatorFault {
    /// The database did not answer within the bound.
    Timeout,
    /// Any other backend failure.
    Other,
}

impl CoordinatorFault {
    pub const ALL: [CoordinatorFault; 2] = [CoordinatorFault::Timeout, CoordinatorFault::Other];

    pub fn name(self) -> &'static str {
        match self {
            CoordinatorFault::Timeout => "timeout",
            CoordinatorFault::Other => "other",
        }
    }
}

const _: () = {
    assert!(StoreOp::Abort as usize + 1 == StoreOp::ALL.len());
    assert!(StoreFault::Other as usize + 1 == StoreFault::ALL.len());
    assert!(CoordinatorOp::Other as usize + 1 == CoordinatorOp::ALL.len());
    assert!(CoordinatorFault::Other as usize + 1 == CoordinatorFault::ALL.len());
};

#[derive(Debug, Default)]
pub struct Failures {
    store: [[AtomicU64; StoreFault::ALL.len()]; StoreOp::ALL.len()],
    coordinator: [[AtomicU64; CoordinatorFault::ALL.len()]; CoordinatorOp::ALL.len()],
}

impl Failures {
    /// The counts of this process.
    #[cfg(not(test))]
    pub fn process() -> &'static Failures {
        static PROCESS: OnceLock<Failures> = OnceLock::new();
        PROCESS.get_or_init(Failures::default)
    }

    /// The counts of this test's thread: a test counts alone, whatever
    /// else runs in the process.
    #[cfg(test)]
    pub fn process() -> &'static Failures {
        thread_local! {
            static OF_THIS_TEST: &'static Failures = Box::leak(Box::default());
        }
        OF_THIS_TEST.with(|failures| *failures)
    }

    pub fn store(&self, op: StoreOp, fault: StoreFault) -> u64 {
        self.store[op as usize][fault as usize].load(Ordering::Relaxed)
    }

    pub fn coordinator(&self, op: CoordinatorOp, fault: CoordinatorFault) -> u64 {
        self.coordinator[op as usize][fault as usize].load(Ordering::Relaxed)
    }

    pub(crate) fn store_failed(&self, op: StoreOp, fault: StoreFault) {
        self.store[op as usize][fault as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn coordinator_failed(&self, op: CoordinatorOp, fault: CoordinatorFault) {
        self.coordinator[op as usize][fault as usize].fetch_add(1, Ordering::Relaxed);
    }
}

/// How an error of the object store is counted.
pub(crate) fn store_fault(error: &object_store::Error) -> StoreFault {
    match error {
        object_store::Error::NotFound { .. } => StoreFault::Missing,
        _ => StoreFault::Other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_enumerated_name_is_distinct_and_the_counts_are_laid_out_by_them() {
        let names: std::collections::HashSet<_> = StoreOp::ALL.iter().map(|op| op.name()).collect();
        assert_eq!(names.len(), StoreOp::ALL.len());
        let names: std::collections::HashSet<_> =
            CoordinatorOp::ALL.iter().map(|op| op.name()).collect();
        assert_eq!(names.len(), CoordinatorOp::ALL.len());
        for (at, op) in StoreOp::ALL.iter().enumerate() {
            assert_eq!(*op as usize, at, "{op:?} is not at its place in ALL");
        }
        for (at, fault) in StoreFault::ALL.iter().enumerate() {
            assert_eq!(*fault as usize, at);
        }
        for (at, op) in CoordinatorOp::ALL.iter().enumerate() {
            assert_eq!(*op as usize, at);
        }
        for (at, fault) in CoordinatorFault::ALL.iter().enumerate() {
            assert_eq!(*fault as usize, at);
        }
    }

    #[test]
    fn a_missing_file_is_counted_as_missing_and_any_other_error_as_other() {
        let missing = object_store::Error::NotFound {
            path: "a".into(),
            source: "gone".into(),
        };
        assert_eq!(store_fault(&missing), StoreFault::Missing);
        let other = object_store::Error::Generic {
            store: "s3",
            source: "boom".into(),
        };
        assert_eq!(store_fault(&other), StoreFault::Other);
        let precondition = object_store::Error::Precondition {
            path: "a".into(),
            source: "no".into(),
        };
        assert_eq!(store_fault(&precondition), StoreFault::Other);
    }
}
