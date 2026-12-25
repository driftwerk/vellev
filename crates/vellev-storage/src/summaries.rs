//! What a node remembers of backup records between passes (DW-1005). Not
//! yet written: these are the seams its tests need, and remember nothing.

use vellev_core::TenantId;

/// What has been remembered and not, since the node started.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Counts {
    pub held_back_gone: u64,
    pub held_back_differed: u64,
    pub held_back_listing: u64,
    pub unfit: u64,
    pub unproven: u64,
    pub bytes: usize,
}

#[derive(Debug, Clone, Default)]
pub struct Summaries;

impl Summaries {
    pub fn new(_most: usize) -> Self {
        Self
    }

    pub fn counts(&self) -> Counts {
        Counts::default()
    }

    pub fn bytes(&self) -> usize {
        0
    }

    pub fn retain(&self, _keep: impl Fn(&TenantId) -> bool) {}
}
