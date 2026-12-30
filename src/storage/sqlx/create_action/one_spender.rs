//! AN ACTION NEVER HOLDS TWO TRANSACTIONS THAT SPEND ONE COIN, and the pick
//! sees to it. The wallet may hold several received payments of one coin,
//! each on a node's word, and only one of them can be mined. Where what the
//! picked coins stand on holds two of them, one is kept, the coins that stand
//! on the others are passed over, and the pick goes on (`Door::precheck`).
//!
//! WHICH ARE KEPT: the transactions are walked in one order, and each is kept
//! unless a coin it spends, or something it stands on spends, is spent by one
//! kept before it. One that is not kept wins nothing, so none is passed over
//! but for one that is kept. The order: what the call itself brings or names,
//! then one a proof proves, then by what the coins met so far that stand on it
//! are worth, the most first, and between equals the first picked. What the
//! call brings is never picked around: two spenders of one coin in it, or a
//! proven one against it, are refused (`beef::judge_caller_beef`).
//!
//! WHAT THE ORDER DOES NOT FIND: one that is kept may conflict with several
//! that are worth more together. No search is made for the best set, and the
//! answer is then short of funds.

use super::beef_verification::{Coin, CoinSpends};
use super::AllocatedChangeInput;
use crate::txid_text::txid_of;
use bsv_rs::transaction::beef_stream::Hash32;
use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};

/// A coin and the transaction that spends it.
type Spend = (Coin, Hash32);

/// A picked coin met beside a rival.
struct Met {
    output_id: i64,
    satoshis: u64,
    /// The transaction whose coin it is.
    of: Hash32,
    /// Every spend among the transactions it stands on, each transaction's
    /// together and after those of what it is built on, a proven one the first
    /// of its line.
    stands_on: Vec<Spend>,
    /// It stands on two spenders of one coin itself: nothing makes it good.
    never: bool,
}

/// The coins one call's pick has met beside a rival, and those it passes over.
#[derive(Default)]
pub(super) struct Rivals {
    met: Vec<Met>,
    proven: HashSet<Hash32>,
    passed: HashSet<i64>,
}

impl Rivals {
    /// The coins the pick passes over.
    pub(super) fn passed(&self) -> impl Iterator<Item = i64> + '_ {
        self.passed.iter().copied()
    }

    /// Passes over the `picked` coins that stand on a rival of what is kept.
    /// `spends` is what the assembly and the caller's bundle spend, `brought`
    /// the transactions the call names or its bundle carries. `false` where
    /// no pick can mend it: the rivals are in what the call brings.
    ///
    /// Each `true` met a coin not met before, so the pick's loop ends within
    /// the number of coins: of the coins already met, those not passed over
    /// all stand on what is kept.
    pub(super) fn pass_over(
        &mut self,
        spends: &CoinSpends,
        brought: &[Hash32],
        picked: &[&AllocatedChangeInput],
    ) -> bool {
        let lines = Lines::of(spends);
        self.proven.extend(&lines.proven);
        let Some(brought) = self.brought(&lines, brought) else {
            return false;
        };
        for coin in picked {
            let Some(txid) = txid_of(&coin.txid) else {
                continue;
            };
            let of = *txid.as_wire_bytes();
            let stands_on = lines.under([of]);
            let contested = |(coin, _): &Spend| lines.contested.contains(coin);
            let new = self.met.iter().all(|met| met.output_id != coin.output_id);
            if new && stands_on.iter().any(contested) {
                let mut one = HashMap::new();
                let never = stands_on.iter().any(|(coin, by)| {
                    let other = *one.entry(*coin).or_insert(*by);
                    other != *by && !(self.proven.contains(by) && self.proven.contains(&other))
                });
                self.met.push(Met {
                    output_id: coin.output_id,
                    satoshis: coin.satoshis,
                    of,
                    stands_on,
                    never,
                });
            }
        }
        self.passed = self.falling(&brought);
        picked.iter().any(|c| self.passed.contains(&c.output_id))
    }

    /// Who spends each coin under what the call brings; `None` where two do,
    /// or where a proven transaction has a coin one of them spends.
    fn brought(&self, lines: &Lines, brought: &[Hash32]) -> Option<HashMap<Coin, Hash32>> {
        let mut kept = HashMap::new();
        for (coin, by) in lines.under(brought.iter().copied()) {
            let other = *kept.entry(coin).or_insert(by);
            let beaten = !self.proven.contains(&by)
                && lines.proven_spender.get(&coin).is_some_and(|p| *p != by);
            if beaten || (other != by && !self.proven.contains(&by)) {
                return None;
            }
        }
        Some(kept)
    }

    /// The transactions the met coins stand on, each with the coins it spends,
    /// in the order they are walked: a proven one first, then by worth, then
    /// as they were met. What one is built on is worth no less than it and was
    /// met no later, so it comes first.
    fn ranked(&self) -> Vec<(Hash32, Vec<Coin>)> {
        let mut at: HashMap<Hash32, usize> = HashMap::new();
        let mut ranked: Vec<(u64, Hash32, Vec<Coin>)> = Vec::new();
        for met in self.met.iter().filter(|met| !met.never) {
            for spends in met.stands_on.chunk_by(|a, b| a.1 == b.1) {
                let by = spends[0].1;
                let new = ranked.len();
                let place = *at.entry(by).or_insert_with(|| {
                    let coins = spends.iter().map(|(coin, _)| *coin).collect();
                    ranked.push((0, by, coins));
                    new
                });
                let worth = &mut ranked[place].0;
                *worth = worth.saturating_add(met.satoshis);
            }
        }
        ranked.sort_by_key(|(worth, by, _)| Reverse((self.proven.contains(by), *worth)));
        let walked = ranked.into_iter().map(|(_, by, coins)| (by, coins));
        walked.collect()
    }

    /// The met coins to pass over beside `brought`, who spends each coin under
    /// what the call brings.
    fn falling(&self, brought: &HashMap<Coin, Hash32>) -> HashSet<i64> {
        let lost = |kept: &HashMap<Coin, Hash32>, coin: &Coin, by: &Hash32| {
            kept.get(coin).is_some_and(|other| other != by) && !self.proven.contains(by)
        };
        let ranked = self.ranked();
        let (mut kept, mut fell) = (brought.clone(), HashSet::new());
        for (by, coins) in &ranked {
            let falls = |coin: &Coin| fell.contains(&coin.0) || lost(&kept, coin, by);
            if !self.proven.contains(by) && coins.iter().any(falls) {
                fell.insert(*by);
            } else {
                kept.extend(coins.iter().map(|coin| (*coin, *by)));
            }
        }
        // One kept for the worth of coins that all fell in the end is spent by
        // nothing, and wins nothing: the coins that stand are taken first, and
        // each that fell is asked again beside them alone.
        let place: HashMap<Hash32, usize> = ranked.iter().map(|(by, _)| *by).zip(0..).collect();
        let mut coins: Vec<&Met> = self.met.iter().collect();
        coins.sort_by_key(|met| {
            let falls = met.stands_on.iter().any(|(_, by)| fell.contains(by));
            (falls, place.get(&met.of))
        });
        let (mut kept, mut passed) = (brought.clone(), HashSet::new());
        for met in coins {
            if met.never || met.stands_on.iter().any(|(coin, by)| lost(&kept, coin, by)) {
                passed.insert(met.output_id);
            } else {
                kept.extend(met.stands_on.iter().copied());
            }
        }
        passed
    }
}

/// The transactions of an assembly by what they spend.
struct Lines {
    spent: HashMap<Hash32, Vec<Coin>>,
    proven: HashSet<Hash32>,
    proven_spender: HashMap<Coin, Hash32>,
    /// The coins two of the transactions spend.
    contested: HashSet<Coin>,
}

impl Lines {
    fn of(spends: &CoinSpends) -> Self {
        let proven_spender: HashMap<Coin, Hash32> = spends.proven().collect();
        let proven: HashSet<Hash32> = spends.proven().map(|(_, by)| by).collect();
        let mut spent: HashMap<Hash32, Vec<Coin>> = HashMap::new();
        let mut spender = HashMap::new();
        let mut contested = HashSet::new();
        for (coin, by) in spends.proven().chain(spends.unproven()) {
            spent.entry(by).or_default().push(coin);
            if *spender.entry(coin).or_insert(by) != by {
                contested.insert(coin);
            }
        }
        Self {
            spent,
            proven,
            proven_spender,
            contested,
        }
    }

    /// Every spend among `roots` and what they stand on, down to a proven one:
    /// each transaction's together, after those of what it is built on.
    fn under(&self, roots: impl IntoIterator<Item = Hash32>) -> Vec<Spend> {
        // Each is come to twice: for what it is built on, then for itself.
        let mut next: Vec<(Hash32, bool)> = roots.into_iter().map(|by| (by, false)).collect();
        let mut seen = HashSet::new();
        let mut spends = Vec::new();
        while let Some((by, below_done)) = next.pop() {
            let coins = self.spent.get(&by).into_iter().flatten();
            if below_done {
                spends.extend(coins.map(|coin| (*coin, by)));
            } else if seen.insert(by) {
                next.push((by, true));
                if !self.proven.contains(&by) {
                    next.extend(coins.map(|coin| (coin.0, false)));
                }
            }
        }
        spends
    }
}

#[cfg(test)]
#[path = "tests/linked_payments.rs"]
mod tests;
