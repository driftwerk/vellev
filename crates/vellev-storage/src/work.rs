//! What a search did, counted as it does it, so that its cost can be told
//! apart from the time it took: the time depends on what else the node is
//! doing, and the work does not.

/// The work of one or more searches, summed over their layers and legs.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Work {
    /// Rows of the memtable scored exactly against the query's vector:
    /// every allowed live row of it while it is too few to shortlist or not
    /// yet coded; once coded, those its codes shortlist and the first
    /// [`crate::CODE_FROM`] rows, which are never coded.
    pub exact_memtable: u64,
    /// Rows of the memtable a search ranked by their one-bit codes before
    /// scoring the nearest of them exactly, once the memtable is coded.
    pub coded_memtable: u64,
    /// Rows of segments scored exactly against the query's vector: those
    /// a small layer offers whole, those its index shortlisted, and those
    /// it has no estimate for.
    pub exact_segments: u64,
    /// Rows a segment's clustered index estimated a distance for and
    /// offered, before the nearest of them were picked to score exactly.
    pub estimated: u64,
    /// Postings a keyword search read where it scored, or passed over, a
    /// row, and those it counted to weigh each term.
    pub postings: u64,
    /// Rows a keyword search scored.
    pub keyword_rows: u64,
    /// The rows of the layers a filtered leg searched, and how many of
    /// them its filter allowed. Their ratio is the filter's selectivity;
    /// a hybrid search counts both legs, which leaves it unchanged.
    pub filtered: u64,
    pub allowed: u64,
    /// How many parts a vector search was split into on the read pool: 1
    /// unsplit, 0 where no vector search ran.
    pub split_parts: u64,
    /// How many layers a vector search let their index or their codes cut
    /// the rows to score down to a shortlist. Where it is 0, every allowed
    /// live row of every layer was scored exactly, and the vector search's
    /// answer is the exact one (a hybrid search's is that of its vector leg,
    /// fused with the keyword leg's).
    pub shortlisted: u64,
}

impl Work {
    /// `other`'s counts added to these.
    pub fn add(&mut self, other: &Work) {
        let Work {
            exact_memtable,
            coded_memtable,
            exact_segments,
            estimated,
            postings,
            keyword_rows,
            filtered,
            allowed,
            split_parts,
            shortlisted,
        } = other;
        self.exact_memtable += exact_memtable;
        self.coded_memtable += coded_memtable;
        self.exact_segments += exact_segments;
        self.estimated += estimated;
        self.postings += postings;
        self.keyword_rows += keyword_rows;
        self.filtered += filtered;
        self.allowed += allowed;
        self.split_parts = self.split_parts.max(*split_parts);
        self.shortlisted += shortlisted;
    }

    /// The share of the rows a filter allowed, or `None` where no leg was
    /// filtered.
    pub fn selectivity(&self) -> Option<f64> {
        (self.filtered > 0).then(|| self.allowed as f64 / self.filtered as f64)
    }
}
