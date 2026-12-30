//! [`Gathered`] answers as the merges one at a time do, whatever is gathered,
//! in whatever order, and whatever is asked midway: the same steps are taken
//! both ways, and every answer and the bundle compared.

use super::super::*;
use super::bundle_bytes::whole;
use super::bundle_shapes::*;
use crate::proof_leaf::{tx_of_len, unlink_unprovable};
use crate::storage::sqlx::create_action::gathered::{one_at_a_time, Gathered};
use bsv_rs::primitives::sha256d;
use bsv_rs::transaction::{MerkleHash, MerklePath, MerklePathLeaf};
use bsv_rs::Txid;
use std::cell::Cell;

/// A small generator of its own: the same steps on every run.
struct Dice(Cell<u64>);

impl Dice {
    fn below(&self, n: usize) -> usize {
        let mut x = self.0.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0.set(x);
        (x >> 11) as usize % n
    }

    fn one_in(&self, n: usize) -> bool {
        self.below(n) == 0
    }

    fn of<'a, T>(&self, all: &'a [T]) -> &'a T {
        &all[self.below(all.len())]
    }
}

const PLACES: usize = 8;

/// The transactions the steps draw on, some of them spending others, one of
/// them of 64 bytes, and blocks of eight places they are mined in.
struct World {
    txs: Vec<(Vec<u8>, Txid)>,
    /// Each block's height and its levels, the transactions at level 0.
    blocks: Vec<(u32, Vec<Vec<Hash>>)>,
}

fn world() -> World {
    let mut raws: Vec<Vec<u8>> = (0..6).map(parent).collect();
    for i in 0..5 {
        let on = [sha256d(&raws[i]), sha256d(&raws[i + 1])];
        raws.push(tx(&on, 1 + i as u64));
    }
    raws.push(tx_of_len(64, 9));
    let txs: Vec<(Vec<u8>, Txid)> = raws
        .into_iter()
        .map(|raw| (raw.clone(), Txid::from_wire_bytes(sha256d(&raw))))
        .collect();
    let block = |height: u32, first: usize, doubled: bool| {
        let mut level: Vec<Hash> = (0..PLACES)
            .map(|at| *txs[(first + at) % txs.len()].1.as_wire_bytes())
            .collect();
        if doubled {
            // An odd last node, its copy beside it.
            level[PLACES - 1] = level[PLACES - 2];
        }
        let mut levels = vec![level];
        while levels[levels.len() - 1].len() > 2 {
            let pairs = levels[levels.len() - 1].chunks(2);
            let next = pairs.map(|pair| sha256d(&pair.concat())).collect();
            levels.push(next);
        }
        (height, levels)
    };
    let blocks = vec![
        block(100, 0, false),
        block(100, 3, false),
        block(101, 5, true),
        block(102, 0, false),
        block(103, 4, true),
    ];
    World { txs, blocks }
}

impl World {
    /// A path of one block: of one place or of several, now and then with more
    /// than it needs, less than it needs, or nothing flagged.
    fn path(&self, dice: &Dice) -> MerklePath {
        let (height, levels) = dice.of(&self.blocks);
        let mut flagged: Vec<usize> = vec![dice.below(PLACES)];
        while dice.one_in(3) {
            flagged.push(dice.below(PLACES));
        }
        let mut known: Vec<usize> = flagged.clone();
        let mut path = Vec::new();
        for (h, level) in levels.iter().enumerate() {
            let mut held: Vec<usize> = known.iter().map(|at| at ^ 1).collect();
            if h == 0 {
                held.extend(&known);
            } else {
                held.retain(|at| !known.contains(at));
                if dice.one_in(12) {
                    held.push(dice.below(level.len()));
                }
            }
            if h == 0 && dice.one_in(12) {
                held.extend([dice.below(PLACES), dice.below(PLACES)]);
            }
            held.sort_unstable();
            held.dedup();
            if h > 0 && dice.one_in(40) {
                held.clear();
            }
            let copies = dice.one_in(2);
            let leaf = |at: &usize| {
                let copy = at % 2 == 1 && level[*at] == level[at - 1];
                let hash = MerkleHash::from_wire_bytes(level[*at]);
                if h == 0 && flagged.contains(at) && !(copy && copies) {
                    MerklePathLeaf::new_txid(*at as u64, Txid::from_wire_bytes(level[*at]))
                } else if copy && copies {
                    MerklePathLeaf::new_duplicate(*at as u64)
                } else {
                    MerklePathLeaf::new(*at as u64, hash)
                }
            };
            path.push(held.iter().map(leaf).collect());
            known = known.iter().map(|at| at >> 1).collect();
        }
        if dice.one_in(20) {
            flagged.clear();
            for leaf in path
                .iter_mut()
                .take(1)
                .flat_map(|level: &mut Vec<MerklePathLeaf>| level)
            {
                if let Some(hash) = leaf.hash() {
                    *leaf = MerklePathLeaf::new(leaf.offset, hash);
                }
            }
        }
        MerklePath {
            block_height: *height,
            path,
        }
    }

    /// A bundle as a store may hold one.
    fn bundle(&self, dice: &Dice) -> Beef {
        let mut beef = Beef::new();
        for _ in 0..dice.below(4) {
            beef.merge_bump(self.path(dice));
        }
        for _ in 0..dice.below(5) {
            let (raw, txid) = dice.of(&self.txs);
            if dice.one_in(5) {
                beef.merge_txid_only(*txid);
            } else {
                beef.merge_raw_tx(raw.clone(), None).unwrap();
            }
        }
        beef.sort_txs();
        beef
    }

    /// Some steps, each answer said, and the bundle they end in.
    fn steps(&self, dice: &Dice, first: Beef, said: &mut Vec<String>) -> Beef {
        let mut gathered = Gathered::of(first);
        for _ in 0..1 + dice.below(12) {
            let (raw, txid) = dice.of(&self.txs);
            match dice.below(7) {
                0 | 1 => {
                    let at = gathered.add_path(self.path(dice)).unwrap();
                    said.push(format!("path at {at}"));
                }
                2 => {
                    let at = gathered.add_proof(self.path(dice), *txid).unwrap();
                    said.push(format!("proof at {at:?}"));
                    gathered.add_raw(raw.clone(), at).unwrap();
                }
                3 => gathered.add_raw(raw.clone(), None).unwrap(),
                4 => {
                    if let Some(at) = gathered.path_of(*txid) {
                        gathered.flag(at, *txid);
                        gathered.add_raw(raw.clone(), Some(at)).unwrap();
                    }
                }
                _ => {
                    let answer = gathered.merge(&self.bundle(dice));
                    said.push(format!("{:?}", answer.map_err(|e| e.to_string())));
                }
            }
            for (_, txid) in &self.txs {
                let held = gathered.find(*txid);
                let held = held.map(|held| (held.proven, held.raw.map(<[u8]>::len)));
                said.push(format!("{:?} {held:?}", gathered.path_of(*txid)));
            }
        }
        gathered.build().unwrap()
    }
}

fn dice(seed: u64) -> Dice {
    Dice(Cell::new(
        seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x2545_f491_4f6c_dd1d,
    ))
}

#[test]
fn what_is_gathered_is_what_is_merged_one_at_a_time() {
    let world = world();
    for seed in 1..=20_000 {
        let run = |merged: bool, few: usize| {
            one_at_a_time::ASKED.set(merged);
            let few = one_at_a_time::FEW.replace(few);
            let dice = dice(seed);
            let first = if dice.one_in(3) {
                world.bundle(&dice)
            } else {
                Beef::new()
            };
            let mut said = Vec::new();
            let mut beef = world.steps(&dice, first, &mut said);
            // The library names a path on a transaction no path proves until
            // it is told otherwise (`proof_leaf.rs`).
            unlink_unprovable(&mut beef);
            // A path alone added to a sorted bundle leaves the library's mark
            // that it is sorted; every caller here sorts what it built.
            if let Some((txid, path)) = beef
                .txs()
                .first()
                .map(|held| (held.txid(), held.bump_index_as_written()))
            {
                beef.set_bump_index(txid, path).unwrap();
            }
            one_at_a_time::ASKED.set(false);
            one_at_a_time::FEW.set(few);
            (said, whole(&beef))
        };
        let one_by_one = run(true, 0);
        assert_eq!(run(false, usize::MAX), one_by_one, "seed {seed}");
        assert_eq!(run(false, 0), one_by_one, "seed {seed}, read back");
    }
}

/// Bytes that are no transaction are refused, or taken, in the same words.
#[test]
fn bytes_that_are_no_transaction_are_answered_as_a_merge_answers_them() {
    let whole = parent(1);
    let longer = [&whole[..], &[0]].concat();
    let cuts = (0..whole.len()).map(|n| whole[..n].to_vec());
    let mut refused = 0;
    for raw in cuts.chain([longer, vec![0xff; 80]]) {
        let answer = |merged: bool| {
            one_at_a_time::ASKED.set(merged);
            let mut gathered = Gathered::of(Beef::new());
            one_at_a_time::ASKED.set(false);
            let answer = gathered.add_raw(raw.clone(), None);
            answer.map_err(|e| e.to_string())
        };
        let once = answer(false);
        assert_eq!(once, answer(true), "{} bytes", raw.len());
        refused += usize::from(once.is_err());
    }
    assert!(refused >= whole.len(), "{refused}");
}

/// The link as it was made, one search of every path for each transaction.
fn link_one_at_a_time(beef: &mut Beef) {
    unlink_unprovable(beef);
    let unlinked: Vec<Txid> = beef
        .txs()
        .iter()
        .filter(|tx| tx.bump_index().is_none())
        .filter(|tx| tx.raw_tx().is_none_or(crate::proof_leaf::path_can_prove))
        .map(|tx| tx.txid())
        .collect();
    let mut linked = false;
    for txid in unlinked {
        if let Some(bump_idx) = beef.bumps().iter().rposition(|b| b.contains(txid)) {
            let _ = beef.edit_bump(bump_idx, |b| b.contains_and_mark(txid));
            linked |= beef.set_bump_index(txid, Some(bump_idx)).is_ok();
        }
    }
    if linked {
        beef.sort_txs();
    }
}

#[test]
fn the_link_is_that_of_one_search_for_each_transaction() {
    let world = world();
    let mut linked = 0;
    for seed in 1..=20_000 {
        let dice = dice(seed);
        let mut beef = world.bundle(&dice);
        beef.merge_beef(&world.bundle(&dice)).ok();
        for (_, txid) in &world.txs {
            if dice.one_in(2) {
                let _ = beef.set_bump_index(*txid, None);
            }
        }
        let mut by_search = beef.clone();
        link_one_at_a_time(&mut by_search);
        link_txids_carried_by_bumps(&mut beef);
        assert_eq!(whole(&beef), whole(&by_search), "seed {seed}");
        linked += beef.txs().iter().filter(|tx| tx.has_proof()).count();
    }
    assert!(linked > 20_000, "{linked}");
}
