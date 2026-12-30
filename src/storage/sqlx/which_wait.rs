//! WHICH PAYMENTS WAIT, as the words of `contested_change::withheld_of_line`
//! say it, step after step over all that is left: what the tests of it hold its
//! answer to. The square of what it is given, and more.

use std::collections::{BTreeMap, BTreeSet};

/// One transaction of a store.
#[derive(Debug, Clone)]
pub(super) struct One<Coin> {
    /// Its row reads `failed`, and no proof of it was checked.
    pub ended: bool,
    /// It is `completed`, or its proof was checked.
    pub proven: bool,
    /// The same of it or of one built on it.
    pub mined: bool,
    pub spends: BTreeSet<Coin>,
    /// What it is built on, of what the store holds.
    pub on: BTreeSet<i64>,
}

/// Those of `all` that wait, the ended ones among them; `place` is the place of
/// one at a coin, the least ahead, and its place among all at `None`.
pub(super) fn which_wait<Coin: Ord, Place: Ord>(
    all: &BTreeMap<i64, One<Coin>>,
    place: impl Fn(i64, Option<&Coin>) -> Place,
) -> BTreeSet<i64> {
    let ended = all.iter().filter(|(_, one)| one.ended);
    let mut waits: BTreeSet<i64> = ended.map(|(id, _)| *id).collect();
    let mut offered: BTreeSet<i64> = BTreeSet::new();
    let mut held: BTreeSet<&Coin> = BTreeSet::new();
    for one in all.values().filter(|one| one.mined) {
        held.extend(&one.spends);
    }
    loop {
        let mut more = true;
        while more {
            more = false;
            for (id, one) in all.iter().filter(|(_, one)| !one.proven) {
                let settled = waits.contains(id) || offered.contains(id);
                let lost = !one.mined && one.spends.iter().any(|coin| held.contains(coin));
                if !settled && (lost || one.on.iter().any(|on| waits.contains(on))) {
                    more |= waits.insert(*id);
                }
            }
        }
        let is_open = |id: &i64| !(all[id].mined || waits.contains(id) || offered.contains(id));
        let open: BTreeSet<i64> = all.keys().copied().filter(is_open).collect();
        let grounded = |id: &&i64| all[id].on.iter().all(|on| !open.contains(on));
        let mut grounded: Vec<i64> = open.iter().filter(grounded).copied().collect();
        grounded.sort_by_key(|id| place(*id, None));
        let is_first = |id: &&i64| {
            all[id].spends.iter().all(|coin| {
                let by = open.iter().filter(|by| all[by].spends.contains(coin));
                by.min_by_key(|by| place(**by, Some(coin))) == Some(id)
            })
        };
        let next = grounded.iter().find(is_first).or(grounded.first());
        let Some(id) = next.copied() else {
            return waits;
        };
        held.extend(&all[&id].spends);
        offered.insert(id);
    }
}
