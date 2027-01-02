//! Log segments, segments and manifests on object storage, and the commit coordinator.

pub mod account;
mod answers;
pub mod backups;
pub mod blobs;
pub mod breaks;
pub mod budget;
pub mod cache_counts;
mod catalog;
pub mod chain;
mod column;
pub mod coordinator;
mod decodes;
#[doc(hidden)]
pub use decodes::Decodes;
mod draft;
mod error;
pub mod exact;
pub mod failures;
#[doc(hidden)]
pub mod format;
mod freed;
mod gate;
mod group;
mod hybrid;
mod keyword;
mod lean;
pub mod link;
#[doc(hidden)]
pub mod measure;
mod merge_builds;
mod mutation;
mod partition;
mod piecewise;
pub mod prefix;
mod published;
pub mod restore_shipped;
pub mod retention;
mod search;
pub mod shipper;
mod spill;
mod state;
mod stopping;
pub mod summaries;
pub mod timings;
mod work;

pub use answers::KEPT_FOR as ANSWERS_KEPT_FOR;
pub use blobs::{Disk, Local, Transfers};
pub use error::{Capped, Lacking, Over, Refusal, Refused, Result, StorageError};
pub use exact::ExactScan;
pub use group::{GroupCommitter, Kept, GROUP_MOST};
pub use hybrid::{
    default_oversample, Fused, Hybrid, VectorLeg, DEFAULT_ALPHA, DEFAULT_CANDIDATES,
    HYBRID_DEFAULT_RESCORE,
};
pub use keyword::{Keywords, Scored, MAX_WEIGHT};
pub use merge_builds::{
    sections_ran_on, Holding, MergeBuilds, Probed, Room, SectionRan, MERGE_BUILDS,
    TURN_IDLE_AT_MOST,
};
pub use mutation::{
    Batch, Condition, Mutation, Outcome, Receipt, Unembedded, Vectorize, Weight, DELETED_AT_MOST,
};
#[doc(hidden)]
pub use partition::RECLAIMED_STALE;
pub use partition::{backlog, Backlog};
pub use partition::{
    BuildingHeld, CaughtUp, Embedded, FlushFirst, Follower, MergeGate, MergeOutcome, MergesEnded,
    Observer, Partition, RestoreFrom, Stood, StoppedPlanned, Stuck, WalkRoom, Writer,
    GATHERED_AT_ONCE,
};
pub use published::{off_the_runtime, FreesHeld};
pub use search::{Hit, Query, DEFAULT_OVERSAMPLE};
/// What a merge reckons a frame or index file holds as it is encoded, times
/// its length: for the rule that measures it. Not for use.
#[doc(hidden)]
pub use state::ENCODED_AT_PEAK;
pub use state::{merge_builds_for, CLUSTERED_ABOVE, MERGE_ROW_BYTES, PLANNED_FACTOR};
pub use state::{
    Figures, Live, MemtableCoding, Merging, Probes, State, TextsApplied, CODE_FROM,
    TOKENIZED_AT_ONCE,
};
pub use stopping::{tokenize_at_once, MergeStage};
pub use vellev_index::curve;
pub use vellev_index::filter::{Filter, FilterError};
pub use vellev_index::fusion::Fusion;
pub use vellev_index::pool::merge_slots;
pub use vellev_index::stop::Stop;
pub use work::Work;
