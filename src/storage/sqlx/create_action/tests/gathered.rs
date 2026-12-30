//! [`Gathered`] answers as the merges one at a time do, whatever is gathered,
//! in whatever order, and whatever is asked midway: the same steps are taken
//! both ways, and every answer and the bundle compared.

use super::super::*;
use super::bundle_bytes::whole;
use super::bundle_shapes::*;
use crate::proof_leaf::{tx_of_len, unlink_unprovable};
use crate::storage::sqlx::create_action::gathered::one_at_a_time::{with_few, MERGED_PATHS};
use crate::storage::sqlx::create_action::gathered::{Gathered, FEW};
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

    /// A bundle, its entries in any order: built in hand, sorted, read from its
    /// bytes, or read and then given one more path.
    fn bundle(&self, dice: &Dice) -> Beef {
        let mut beef = Beef::new();
        for _ in 0..dice.below(4) {
            beef.merge_bump(self.path(dice));
        }
        for _ in 0..dice.below(9) {
            let (raw, txid) = dice.of(&self.txs);
            if dice.one_in(5) {
                beef.merge_txid_only(*txid);
            } else {
                beef.merge_raw_tx(raw.clone(), None).unwrap();
            }
        }
        let kind = dice.below(4);
        if kind == 0 {
            beef.sort_txs();
        }
        if kind < 2 {
            return beef;
        }
        let mut bytes = bsv_rs::primitives::Writer::new();
        beef.to_writer(&mut bytes).unwrap();
        // Not every path here is one a reader takes.
        let Ok(mut read) = Beef::from_binary(&bytes.into_bytes()) else {
            return beef;
        };
        if kind == 3 {
            read.merge_bump(self.path(dice));
        }
        read
    }

    /// Some steps, each answer said, and the bundle they end in.
    fn steps(&self, dice: &Dice, first: Beef, said: &mut Vec<String>, met: &mut Met) -> Beef {
        let mut gathered = Gathered::of(first);
        let count = 1 + dice.below(12);
        // One of them merges a bundle that is not in the sort's order.
        let unsorted = dice.below(count);
        for step in 0..count {
            let (raw, txid) = dice.of(&self.txs);
            // A refused merge changes nothing.
            let mut more = true;
            let which = if step == unsorted { 7 } else { dice.below(7) };
            match which {
                0 | 1 => {
                    let at = gathered.add_path(self.path(dice)).unwrap();
                    said.push(format!("path at {at}"));
                    more = false;
                }
                2 => {
                    let at = gathered.add_proof(self.path(dice), *txid).unwrap();
                    said.push(format!("proof at {at:?}"));
                    gathered.add_raw(raw.clone(), at).unwrap();
                }
                3 => gathered.add_raw(raw.clone(), None).unwrap(),
                4 => {
                    let at = gathered.path_of(*txid);
                    more = at.is_some();
                    if let Some(at) = at {
                        gathered.flag(at, *txid);
                        gathered.add_raw(raw.clone(), Some(at)).unwrap();
                    }
                }
                _ => {
                    let mut bundle = self.bundle(dice);
                    while step == unsorted && !is_unsorted(&bundle) {
                        bundle = self.bundle(dice);
                    }
                    let answer = gathered.merge(&bundle);
                    more = answer.is_ok();
                    met.unsorted |= more && step == unsorted;
                    said.push(format!("{:?}", answer.map_err(|e| e.to_string())));
                }
            }
            met.touched |= more;
            for (_, txid) in &self.txs {
                let held = gathered.find(*txid);
                let held = held.map(|held| (held.proven, held.raw.map(<[u8]>::len)));
                said.push(format!("{:?} {held:?}", gathered.path_of(*txid)));
            }
        }
        gathered.build().unwrap()
    }
}

/// What the steps came to.
#[derive(Default)]
struct Met {
    /// One of them was more than a path.
    touched: bool,
    /// The bundle not in the sort's order was merged, not refused.
    unsorted: bool,
}

fn is_unsorted(beef: &Beef) -> bool {
    let txids = |beef: &Beef| -> Vec<Txid> { beef.txs().iter().map(|tx| tx.txid()).collect() };
    let mut sorted = beef.clone();
    sorted.sort_txs();
    txids(&sorted) != txids(beef)
}

fn dice(seed: u64) -> Dice {
    Dice(Cell::new(
        seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x2545_f491_4f6c_dd1d,
    ))
}

/// The first `few` paths and entries are merged as they come: all, none, and
/// a few, after which what stands is taken apart.
fn gathered_is_merged(seeds: std::ops::RangeInclusive<u64>) {
    let world = world();
    let mut unsorted = 0;
    let count = seeds.end() - seeds.start() + 1;
    for seed in seeds {
        let run = |few: usize, merged_paths: usize| {
            let before = MERGED_PATHS.replace(merged_paths);
            let answer = with_few(few, || {
                let dice = dice(seed);
                let first = if dice.one_in(3) {
                    world.bundle(&dice)
                } else {
                    Beef::new()
                };
                let (mut said, mut met) = (Vec::new(), Met::default());
                let mut beef = world.steps(&dice, first, &mut said, &mut met);
                // The library names a path on a transaction no path proves
                // until it is told otherwise (`proof_leaf.rs`).
                unlink_unprovable(&mut beef);
                // Paths alone, added to a sorted bundle, leave the library's
                // mark that it is sorted. No caller adds a path alone.
                let first = beef.txs().first();
                let first = first.map(|held| (held.txid(), held.bump_index_as_written()));
                if let (false, Some((txid, path))) = (met.touched, first) {
                    beef.set_bump_index(txid, path).unwrap();
                }
                (said, whole(&beef), met.unsorted)
            });
            MERGED_PATHS.set(before);
            answer
        };
        let one_by_one = run(usize::MAX, 0);
        assert_eq!(run(0, usize::MAX), one_by_one, "seed {seed}");
        assert_eq!(run(0, 0), one_by_one, "seed {seed}, read back");
        let few = 1 + seed as usize % 12;
        assert_eq!(run(few, 0), one_by_one, "seed {seed}, after {few}");
        unsorted += usize::from(one_by_one.2);
    }
    println!("{unsorted} of {count} sequences merge an unsorted bundle");
    assert!(unsorted as u64 > count / 2, "{unsorted} of {count}");
}

#[test]
fn what_is_gathered_is_what_is_merged_one_at_a_time() {
    gathered_is_merged(1..=7_000);
}

#[test]
fn what_is_gathered_is_what_is_merged_one_at_a_time_second_part() {
    gathered_is_merged(7_001..=14_000);
}

#[test]
fn what_is_gathered_is_what_is_merged_one_at_a_time_third_part() {
    gathered_is_merged(14_001..=20_000);
}

/// Bytes that are no transaction are refused, or taken, in the same words.
#[test]
fn bytes_that_are_no_transaction_are_answered_as_a_merge_answers_them() {
    let whole = parent(1);
    let longer = [&whole[..], &[0]].concat();
    let cuts = (0..whole.len()).map(|n| whole[..n].to_vec());
    let mut refused = 0;
    for raw in cuts.chain([longer, vec![0xff; 80]]) {
        let answer = |few: usize| {
            let answer = with_few(few, || Gathered::of(Beef::new()).add_raw(raw.clone(), None));
            answer.map_err(|e| e.to_string())
        };
        let once = answer(0);
        assert_eq!(once, answer(usize::MAX), "{} bytes", raw.len());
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

/// Links `beef` by a search for each transaction, and by the link's two ways:
/// the search it makes of a few, and the map it makes of more. All three
/// bundles are one.
fn link_both_ways(beef: &Beef, what: &str) -> Beef {
    let mut by_search = beef.clone();
    link_one_at_a_time(&mut by_search);
    let expected = whole(&by_search);
    for few in [0, FEW] {
        let mut linked = beef.clone();
        with_few(few, || link_txids_carried_by_bumps(&mut linked));
        assert_eq!(whole(&linked), expected, "{what}, at most {few} by search");
    }
    by_search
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
        let proven = |beef: &Beef| beef.txs().iter().filter(|tx| tx.has_proof()).count();
        let by_search = link_both_ways(&beef, &format!("seed {seed}"));
        linked += proven(&by_search) - proven(&beef).min(proven(&by_search));
    }
    println!("{linked} transactions linked");
    assert!(linked > 20_000, "{linked}");
}

/// Past the few, with nothing set for the test: a bundle of many proofs, two
/// in three of its transactions without their path, half of the leaves plain
/// hashes, and some transactions in two paths, the last of which is theirs.
#[test]
fn the_link_of_many_transactions_is_that_of_one_search_for_each() {
    for (shape, n) in [
        (Shape::OwnHeights, 30),
        (Shape::OwnHeights, 200),
        (Shape::OneApart, 200),
        (Shape::OneFolded, 200),
        (Shape::TwoBlocks, 200),
    ] {
        let (mut paths, mut entries, _) = fan_in(n, shape, vec![stray()]);
        for i in (0..n).step_by(5) {
            paths.push(lone(sha256d(&parent(i)), BASE + 5_000 + i as u32));
        }
        // Children first, so that a link has them to sort.
        entries.reverse();
        let mut beef = held(paths, entries);
        let mut unlinked = 0;
        for i in (0..n).filter(|i| i % 3 != 0) {
            let txid = Txid::from_wire_bytes(sha256d(&parent(i)));
            beef.set_bump_index(txid, None).unwrap();
            unlinked += 1;
            for at in (0..beef.bumps().len()).filter(|_| i % 2 == 0) {
                let plain = |path: &mut MerklePath| {
                    for leaf in &mut path.path[0] {
                        if leaf.hash() == Some(MerkleHash::from_wire_bytes(*txid.as_wire_bytes())) {
                            *leaf = MerklePathLeaf::new(leaf.offset, leaf.hash().unwrap());
                        }
                    }
                };
                beef.edit_bump(at, plain).unwrap();
            }
        }
        let looks = unlinked * beef.bumps().len();
        assert!(looks > FEW, "{shape:?} {n}: {looks} looks are a few");
        let linked = link_both_ways(&beef, &format!("{shape:?} {n}"));
        let without = linked.txs().iter().filter(|tx| !tx.has_proof()).count();
        assert_eq!(without, 2, "{shape:?} {n}: all but the root and the stray");
    }
}
