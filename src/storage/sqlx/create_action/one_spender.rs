//! AN ACTION NEVER HOLDS TWO TRANSACTIONS THAT SPEND ONE COIN, and the pick
//! sees to it. The wallet may hold several received payments of one coin,
//! each on a node's word, and only one of them can be mined. Where what the
//! picked coins stand on holds two of them, one is kept, the coins that stand
//! on the others are passed over, and the pick goes on (`Door::precheck`).
//!
//! WHICH ONE IS KEPT: the one the call itself brings or names, else one a
//! proof proves, else the one whose coins met so far are worth the most
//! (between equals the first picked), so a payment that one of them covers is
//! made. What the call brings is never picked around: two spenders of one
//! coin in it, or a proven one against it, are refused
//! (`beef::judge_caller_beef`).

use super::beef_verification::{Coin, CoinSpends};
use super::AllocatedChangeInput;
use crate::txid_text::txid_of;
use bsv_rs::transaction::beef_stream::Hash32;
use std::collections::{HashMap, HashSet};

/// A coin and the transaction that spends it.
type Spend = (Coin, Hash32);

/// A picked coin met beside a rival.
struct Met {
    output_id: i64,
    satoshis: u64,
    /// Every spend among the transactions it stands on, a proven one the last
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
            let stands_on = lines.under([*txid.as_wire_bytes()]);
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
                    stands_on,
                    never,
                });
            }
        }
        let kept = self.kept(brought);
        let falls = |met: &&Met| {
            let rival = |(coin, by): &Spend| {
                kept.get(coin).is_some_and(|kept| kept != by) && !self.proven.contains(by)
            };
            met.never || met.stands_on.iter().any(rival)
        };
        self.passed = self.met.iter().filter(falls).map(|m| m.output_id).collect();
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

    /// `brought`, and who is kept of each other coin the met ones stand on.
    fn kept(&self, brought: HashMap<Coin, Hash32>) -> HashMap<Coin, Hash32> {
        let mut worth: HashMap<Spend, u64> = HashMap::new();
        for met in self.met.iter().filter(|met| !met.never) {
            for spend in &met.stands_on {
                let sum = worth.entry(*spend).or_default();
                *sum = sum.saturating_add(met.satoshis);
            }
        }
        let rank = |spend: &Spend| (self.proven.contains(&spend.1), worth.get(spend));
        let mut kept: HashMap<Coin, Hash32> = HashMap::new();
        for spend in self.met.iter().flat_map(|met| &met.stands_on) {
            let (coin, by) = *spend;
            let now = kept.entry(coin).or_insert(by);
            if rank(spend) > rank(&(coin, *now)) {
                *now = by;
            }
        }
        kept.extend(brought);
        kept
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

    /// Every spend among `roots` and what they stand on, down to a proven one.
    fn under(&self, roots: impl IntoIterator<Item = Hash32>) -> Vec<Spend> {
        let mut next: Vec<Hash32> = roots.into_iter().collect();
        let mut seen = HashSet::new();
        let mut spends = Vec::new();
        while let Some(by) = next.pop() {
            if !seen.insert(by) {
                continue;
            }
            for coin in self.spent.get(&by).into_iter().flatten() {
                spends.push((*coin, by));
                if !self.proven.contains(&by) {
                    next.push(coin.0);
                }
            }
        }
        spends
    }
}
