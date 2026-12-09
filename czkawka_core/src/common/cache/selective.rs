//! A6 shared result contract. A stale entry is distinct from an absent one:
//! a new-cache record with stale metadata must not fall back to an older record.
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum LookupStrategy {
    #[default]
    None,
    Binary,
    Merge,
    Segments,
}

#[derive(Debug, Default)]
pub(crate) struct LookupStats {
    pub(crate) strategy: LookupStrategy,
    /// Bytes fetched into index pages, not OS/device physical I/O.
    pub(crate) index_bytes: u64,
    /// Encoded record bytes decoded (legacy) or selected segment lengths.
    /// Excludes source fingerprint samples and buffered read-ahead.
    pub(crate) source_bytes: u64,
    pub(crate) records_decoded: u64,
    pub(crate) segments_read: u64,
}

pub(crate) struct Selected<T> {
    pub(crate) entries: BTreeMap<String, T>,
    pub(crate) stale: BTreeSet<String>,
    pub(crate) stats: LookupStats,
}

impl<T> Default for Selected<T> {
    fn default() -> Self {
        Self { entries: BTreeMap::new(), stale: BTreeSet::new(), stats: LookupStats::default() }
    }
}
