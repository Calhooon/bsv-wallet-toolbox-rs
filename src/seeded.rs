//! bsv-rs 0.9 holds every public map keyed by outside text under its
//! per-process hasher (`bsv_rs::SeededIndexMap`); this crate's own public
//! types keep `IndexMap` with the default hasher. A map crosses between the
//! two by collecting into the other (MIGRATION-0.9 row 10).

use indexmap::IndexMap;
use std::hash::BuildHasher;

/// A text map under the default hasher, from one under any hasher.
pub(crate) fn plain<S: BuildHasher>(map: &IndexMap<String, String, S>) -> IndexMap<String, String> {
    map.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

/// A text map under bsv-rs's per-process hasher.
pub(crate) fn seeded<S: BuildHasher>(
    map: &IndexMap<String, String, S>,
) -> bsv_rs::SeededIndexMap<String, String> {
    map.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}
