//! AN ACTION NEVER HOLDS TWO TRANSACTIONS THAT SPEND ONE COIN, and the pick
//! sees to it. The wallet may hold several received payments of one coin,
//! each on a node's word, and only one of them can be mined. Where what the
//! picked coins stand on holds two of them, one is kept, the coins that stand
//! on the others are passed over, and the pick goes on (`Door::precheck`).
//!
//! WHICH ARE KEPT (`Rivals::kept`): the transactions are walked once, in one
//! order, and one is kept unless it spends a coin that one kept before it
//! spends, or is built on one not kept. The order: what the call itself
//! brings or names; then one a proof proves; then as they came to stand in the
//! store, the lower row of `transactions` first. This is the order of #1090:
//! of several spenders of one coin the one that stood first has it, and the
//! later one's coins wait, until a proof decides. What a transaction is built
//! on stands no later than it does: one that came later, or that the store
//! holds no row of, is walked just ahead of the first that is built on it.
//!
//! One not kept wins nothing, and one kept has its coins whatever becomes of
//! what is built on it. What the call brings is never picked around: two
//! spenders of one coin in it, or a proven one against it, are refused
//! (`beef::judge_caller_beef`).
//!
//! WHAT THE ORDER DOES NOT FIND: one that is kept may conflict with several
//! that cover more together. No search is made for the best set, and the
//! answer is then short of funds.

use super::beef_verification::{Coin, CoinSpends};
use super::AllocatedChangeInput;
use crate::error::Result;
use crate::storage::sqlx::stored_rows::get;
use crate::txid_text::txid_of;
use bsv_rs::transaction::beef_stream::Hash32;
use bsv_rs::transaction::Txid;
use sqlx::sqlite::SqliteConnection;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// What one call's pick has met since it first met two spenders of one coin,
/// and the coins it passes over.
#[derive(Default)]
pub(super) struct Rivals {
    /// The coins each transaction met spends.
    spent: HashMap<Hash32, Vec<Coin>>,
    proven: HashSet<Hash32>,
    /// The row of each that stands in the store.
    stood: HashMap<Hash32, i64>,
    /// The wallet's coins met, each with its transaction.
    coins: BTreeMap<i64, Hash32>,
    passed: BTreeSet<i64>,
}

impl Rivals {
    /// The coins the pick passes over.
    pub(super) fn passed(&self) -> impl Iterator<Item = i64> + '_ {
        self.passed.iter().copied()
    }

    pub(super) fn has_met(&self, output_id: i64) -> bool {
        self.coins.contains_key(&output_id)
    }

    /// Takes in `coins` and what they stand on, `spends`.
    pub(super) fn meet(&mut self, spends: &CoinSpends, coins: &[AllocatedChangeInput]) {
        self.proven.extend(spends.proven().map(|(_, by)| by));
        let known: HashSet<Hash32> = self.spent.keys().copied().collect();
        let spends = spends.proven().chain(spends.unproven());
        for (coin, by) in spends.filter(|(_, by)| !known.contains(by)) {
            self.spent.entry(by).or_default().push(coin);
        }
        let of = |coin: &AllocatedChangeInput| Some((coin.output_id, wire(&coin.txid)?));
        self.coins.extend(coins.iter().filter_map(of));
    }

    /// Reads when the transactions met came to stand.
    pub(super) async fn read_stood(&mut self, conn: &mut SqliteConnection) -> Result<()> {
        let asked = self.spent.keys().filter(|by| !self.stood.contains_key(*by));
        let asked: Vec<String> = asked
            .map(|by| Txid::from_wire_bytes(*by).to_string())
            .collect();
        let rows = sqlx::query(
            "SELECT txid, MIN(transaction_id) AS stood FROM transactions \
             WHERE txid IN (SELECT value FROM json_each(?)) AND status <> 'failed' GROUP BY txid",
        )
        .bind(serde_json::to_string(&asked)?)
        .fetch_all(conn)
        .await?;
        for row in rows {
            if let Some(by) = wire(&get::<String>(&row, "txid")?) {
                self.stood.insert(by, get(&row, "stood")?);
            }
        }
        Ok(())
    }

    /// Passes over the coins met that stand on a rival of what is kept beside
    /// `brought`, the transactions the call names or its bundle carries.
    /// `true` where that changed which are passed over, so the pick is made
    /// again; it changes only once more is met, so the pick's loop ends.
    /// `false` too where what the call brings holds the rivals itself.
    pub(super) fn pass_over(&mut self, brought: &[Hash32]) -> bool {
        let Some(kept) = self.kept(brought) else {
            return false;
        };
        let falls = |(_, of): &(&i64, &Hash32)| self.spent.contains_key(*of) && !kept.contains(*of);
        let passed = self.coins.iter().filter(falls).map(|(id, _)| *id).collect();
        std::mem::replace(&mut self.passed, passed) != self.passed
    }

    /// The transactions kept, by the order at the head of this file; `None`
    /// where two of what the call brings, or one and a proven one, spend one
    /// coin.
    fn kept(&self, brought: &[Hash32]) -> Option<HashSet<Hash32>> {
        let (mut kept, mut has) = (HashSet::new(), HashMap::new());
        let mut keeps = |by: &Hash32| {
            let coins = &self.spent[by];
            let free = |coin: &Coin| {
                has.get(coin).is_none_or(|other: &Hash32| other == by)
                    && (kept.contains(&coin.0) || !self.spent.contains_key(&coin.0))
            };
            let keeps = self.proven.contains(by) || coins.iter().all(free);
            if keeps {
                has.extend(coins.iter().map(|coin| (*coin, *by)));
                kept.insert(*by);
            }
            keeps
        };
        // What is brought is never beside a proven rival, so either goes first.
        for by in self.spent.keys().filter(|by| self.proven.contains(*by)) {
            keeps(by);
        }
        if !self.lines(brought).iter().all(&mut keeps) {
            return None;
        }
        let met: Vec<Hash32> = self.coins.values().copied().collect();
        let mut standing = self.lines(&met);
        standing.sort_by_key(|by| self.stood.get(by).copied().unwrap_or(i64::MAX));
        for by in self.lines(&standing) {
            keeps(&by);
        }
        Some(kept)
    }

    /// `of` in their order, each just after what it is built on, down to a
    /// proven one.
    fn lines(&self, of: &[Hash32]) -> Vec<Hash32> {
        // Each is come to twice: for what it is built on, then for itself.
        let mut next: Vec<(Hash32, bool)> = of.iter().rev().map(|by| (*by, false)).collect();
        let (mut seen, mut lines) = (HashSet::new(), Vec::new());
        while let Some((by, below_done)) = next.pop() {
            let Some(coins) = self.spent.get(&by) else {
                continue;
            };
            if below_done {
                lines.push(by);
            } else if seen.insert(by) {
                next.push((by, true));
                if !self.proven.contains(&by) {
                    next.extend(coins.iter().rev().map(|coin| (coin.0, false)));
                }
            }
        }
        lines
    }
}

fn wire(txid: &str) -> Option<Hash32> {
    Some(*txid_of(txid)?.as_wire_bytes())
}

#[cfg(test)]
#[path = "tests/linked_payments.rs"]
mod tests;
