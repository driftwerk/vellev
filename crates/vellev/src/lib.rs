//! The vellev node: its HTTP API over the tenants it writes for.

/// The commit the program was built from, as the build was told it in
/// `VELLEV_COMMIT`; "unknown" where it was not told.
pub const COMMIT: &str = match option_env!("VELLEV_COMMIT") {
    Some(commit) if !commit.is_empty() => commit,
    _ => "unknown",
};

mod admission;
pub mod allocator;
mod api;
pub mod audit;
pub mod cache_watch;
mod changed;
pub mod config;
pub mod database_url;
mod handovers;
pub mod identity;
pub mod import;
pub mod inherited;
pub mod memory;
pub mod metrics;
mod problem;
pub mod sampler;
pub mod server;
mod turns;
mod weighed;
