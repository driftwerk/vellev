//! What connections to an object store hold, bounded (DW-1113): a capped pool
//! of HTTP/1 connections for the store's own host, shares of permits taken
//! before it, and the `object_store` connector that puts them together.
//!
//! No store is built with it yet: that waits for the work it meets to merge.

mod connector;
mod pool;
mod share;
mod socket;

#[cfg(test)]
mod tests;

pub use connector::{Side, StoreConnector};
pub use pool::Pool;
pub use share::{Permit, Share};

pub(crate) use connector::{BulkCall, BULK};
