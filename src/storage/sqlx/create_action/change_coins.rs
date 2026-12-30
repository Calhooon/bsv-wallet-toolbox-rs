//! The change coins of an action that spends many.
//!
//! Each pick is the nearest coin to what the action still lacks, so the target
//! moves with every coin taken. The first [`BY_QUERY`] picks are one query
//! each over the coins on offer ([`allocate_change_input_by`]). An action that
//! wants more reads the coins on offer once, in order, and finds each further
//! one there: N coins cost one read of the basket and N seeks, not N reads of
//! it. The coin found is the query's: the same order, and its row is read
//! again by its id before it is taken. That reading asks every clause the one
//! reading asked ([`free_change`], what is withheld, and whether it is now
//! picked last), so a coin that is no longer on offer is passed over.

use super::allocation::{
    allocate_change_input_by, free_change, release_change_input, take_coin, AllocatedChangeInput,
    ChangePick, COIN_COLUMNS,
};
use crate::error::Result;
use crate::storage::sqlx::amounts;
use crate::storage::sqlx::contested_change::{withheld_change_on, ANY_RECORD};
use crate::storage::sqlx::kept_script::KeptScripts;
use crate::storage::sqlx::received_rule::{ReceivedRule, RECEIVED_BELOW_PROOF};
use crate::storage::sqlx::stored_rows::get;
use sqlx::sqlite::{SqliteConnection, SqliteRow};
use std::collections::{BTreeSet, HashSet};

/// The picks an action makes by query. A small action over a large basket
/// never pays for reading the basket into memory.
pub(super) const BY_QUERY: usize = 16;

/// Coins by amount, then id.
type ByAmount = BTreeSet<(i64, i64)>;

/// The coins on offer that are not picked yet.
#[derive(Default)]
struct OnOffer {
    completed: ByAmount,
    unproven: ByAmount,
    /// Received coins below their proof, where the rule picks them last;
    /// elsewhere they are among the unproven.
    last: ByAmount,
}

/// The change coins of one action, as it picks them.
pub(super) struct ChangeCoins {
    by_query: usize,
    on_offer: Option<OnOffer>,
}

impl Default for ChangeCoins {
    fn default() -> Self {
        Self::after(BY_QUERY)
    }
}

impl ChangeCoins {
    /// The first `by_query` picks are a query each.
    pub(super) fn after(by_query: usize) -> Self {
        Self {
            by_query,
            on_offer: None,
        }
    }

    /// The coin [`allocate_change_input_by`] picks, for the user, the basket
    /// and the transaction of `ids`.
    pub(super) async fn pick(
        &mut self,
        conn: &mut SqliteConnection,
        ids: (i64, i64, i64),
        target_satoshis: u64,
        covered: bool,
        pick: &mut ChangePick<'_>,
        scripts: &mut KeptScripts,
    ) -> Result<Option<AllocatedChangeInput>> {
        let (user_id, basket_id, transaction_id) = ids;
        if self.by_query > 0 {
            self.by_query = self.by_query.saturating_sub(1);
            return allocate_change_input_by(
                conn,
                user_id,
                basket_id,
                transaction_id,
                target_satoshis,
                covered,
                pick,
                scripts,
            )
            .await;
        }
        let target = amounts::signed("the amount to pick coins for", target_satoshis)?;
        let rule = pick.rule();
        if self.on_offer.is_none() {
            self.on_offer = Some(OnOffer::read(conn, user_id, basket_id, pick).await?);
        }
        let Some(on_offer) = &mut self.on_offer else {
            return Ok(None);
        };
        let sql = format!(
            "SELECT {COIN_COLUMNS}, {RECEIVED_BELOW_PROOF} AS received, \
             {ANY_RECORD} AS may_withhold {} AND o.output_id = ?",
            free_change(rule)
        );
        while let Some(taken) = on_offer.take(target, covered && rule.is_default()) {
            let (_, output_id) = taken.coin;
            // Another call of this process holds it.
            if let ChangePick::DryRun { reserved, .. } = pick {
                if !reserved.try_take(output_id) {
                    continue;
                }
            }
            let row = sqlx::query(sqlx::AssertSqlSafe(sql.clone()))
                .bind(user_id)
                .bind(basket_id)
                .bind(output_id)
                .fetch_optional(&mut *conn)
                .await?;
            if let Some(row) = row {
                let last = rule.is_default() && get(&row, "received")?;
                if last && !taken.last {
                    // Below its proof again since: among the last from here on.
                    on_offer.last.insert(taken.coin);
                } else if !withheld_now(conn, user_id, &row)
                    .await?
                    .contains(&output_id)
                {
                    return take_coin(conn, transaction_id, &row, pick, scripts)
                        .await
                        .map(Some);
                }
            }
            // Not on offer since the coins were read; a dry run lets it go.
            if let ChangePick::DryRun { .. } = pick {
                release_change_input(conn, output_id, pick).await?;
            }
        }
        Ok(None)
    }
}

impl OnOffer {
    async fn read(
        conn: &mut SqliteConnection,
        user_id: i64,
        basket_id: i64,
        pick: &ChangePick<'_>,
    ) -> Result<Self> {
        let mut on_offer = Self::default();
        let Some((clause, ids)) = pick.offers() else {
            return Ok(on_offer);
        };
        let rule: ReceivedRule = pick.rule();
        let sql = format!(
            "SELECT o.output_id, o.satoshis, t.status = 'completed' AS completed, \
             {RECEIVED_BELOW_PROOF} AS received, {ANY_RECORD} AS may_withhold {} {clause}",
            free_change(rule)
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(user_id)
            .bind(basket_id);
        for id in ids {
            query = query.bind(id);
        }
        #[cfg(test)]
        note_basket_read();
        let rows = query.fetch_all(&mut *conn).await?;
        let withheld = match rows.first() {
            Some(row) => withheld_now(conn, user_id, row).await?,
            None => HashSet::new(),
        };
        for row in &rows {
            let coin: (i64, i64) = (get(row, "satoshis")?, get(row, "output_id")?);
            if withheld.contains(&coin.1) {
                continue;
            }
            let among = if get(row, "completed")? {
                &mut on_offer.completed
            } else if rule.is_default() && get(row, "received")? {
                &mut on_offer.last
            } else {
                &mut on_offer.unproven
            };
            among.insert(coin);
        }
        Ok(on_offer)
    }

    /// Takes out the coin the query's order puts first for `target`: one that
    /// covers it before one that does not, a completed one before an unproven
    /// one, the nearest amount, the lower id; the last ones after them all, or
    /// not at all.
    fn take(&mut self, target: i64, not_last: bool) -> Option<Taken> {
        let first = take_among([&mut self.completed, &mut self.unproven], target);
        if let Some(coin) = first {
            return Some(Taken { coin, last: false });
        }
        let last = (!not_last).then_some(&mut self.last)?;
        take_among([last], target).map(|coin| Taken { coin, last: true })
    }
}

/// A coin taken out of those on offer, and whether from the last ones.
struct Taken {
    coin: (i64, i64),
    last: bool,
}

/// The change withheld now, read where `row` says that there may be any.
async fn withheld_now(
    conn: &mut SqliteConnection,
    user_id: i64,
    row: &SqliteRow,
) -> Result<HashSet<i64>> {
    if !get(row, "may_withhold")? {
        return Ok(HashSet::new());
    }
    Ok(withheld_change_on(conn, user_id)
        .await?
        .into_iter()
        .collect())
}

/// Takes out of `sets`, each preferred to the next at one side of `target`,
/// the first coin at it or above, else the nearest below it.
fn take_among<const N: usize>(mut sets: [&mut ByAmount; N], target: i64) -> Option<(i64, i64)> {
    let covers = |coins: &ByAmount| coins.range((target, i64::MIN)..).next().copied();
    let short = |coins: &ByAmount| {
        let (amount, _) = *coins.range(..(target, i64::MIN)).next_back()?;
        coins.range((amount, i64::MIN)..).next().copied()
    };
    let covering = sets.iter().find_map(|coins| covers(coins));
    let coin = covering.or_else(|| sets.iter().find_map(|coins| short(coins)))?;
    sets.iter_mut().any(|coins| coins.remove(&coin));
    Some(coin)
}

#[cfg(test)]
thread_local! {
    /// The statements on this thread that went over a whole basket.
    pub(super) static BASKET_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Notes one of them (`tests/bundle_work.rs`).
#[cfg(test)]
pub(super) fn note_basket_read() {
    BASKET_READS.set(BASKET_READS.get() + 1);
}

#[cfg(test)]
#[path = "tests/change_coins.rs"]
mod tests;
