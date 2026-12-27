//! Vector and keyword indexes, and the filter engine.

pub mod clustered;
pub mod curve;
mod fastscan;
pub mod filter;
pub mod fusion;
pub mod heap;
pub mod pool;
mod rotation;
#[cfg(test)]
mod scan_cost;
pub mod stop;
pub mod text;
pub mod vector;
