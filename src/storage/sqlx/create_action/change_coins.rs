//! The change coins of an action that spends many.
//!
//! Each pick is the nearest coin to what the action still lacks, so the target
//! moves with every coin taken. The first [`BY_QUERY`] picks are one query
//! each over the coins on offer ([`allocate_change_input_by`]). An action that
//! wants more reads the coins on offer once, in order, and finds each further
//! one there: N coins cost one read of the basket and N seeks, not N reads of
//! it. The coin found is the query's: the same order, and its row is read
//! again by its id before it is taken. That reading asks every clause the one
//! reading asked ([`free_change`], what is withheld, and its [`Rank`]), so a
//! coin that is no longer on offer is passed over, and one whose proof was
//! taken back since waits its turn among those with none. What is withheld is
//! read once for the action's pass (`contested_change::WithheldOnce`), the
//! first time a reading says that there may be any.
//!
//! WHAT THE PRE-CHECK DOES NOT SEE. It holds no lock, and the one reading is of
//! one moment: a coin that arrives after it, or that another call lets go, is
//! not picked, one proven after it keeps its place among the unproven, and one
//! withheld after what is withheld was read is refused by the write alone. The
//! coins picked are on offer all the same; another might have come first. Under
//! the write nothing moves: its one reading is of the coins as they stand, and
//! its pick is the query's, among the coins the pre-check took. A coin the
//! pre-check did not see is the next action's.

use super::allocation::{
    allocate_change_input_by, free_change, release_change_input, take_coin, AllocatedChangeInput,
    ChangePick, COIN_COLUMNS,
};
use crate::error::Result;
use crate::storage::sqlx::amounts;
use crate::storage::sqlx::contested_change::{WithheldOnce, ANY_RECORD};
use crate::storage::sqlx::kept_script::KeptScripts;
use crate::storage::sqlx::received_rule::{ReceivedRule, RECEIVED_BELOW_PROOF};
use crate::storage::sqlx::stored_rows::get;
use sqlx::sqlite::{SqliteConnection, SqliteRow};
use std::collections::BTreeSet;

/// The picks an action makes by query. A small action over a large basket
/// never pays for reading the basket into memory.
pub(super) const BY_QUERY: usize = 16;

/// Coins by amount, then id.
type ByAmount = BTreeSet<(i64, i64)>;

/// Where a coin stands in the order of the pick, the first ahead.
#[derive(Clone, Copy, PartialEq, PartialOrd)]
enum Rank {
    Completed,
    Unproven,
    /// A received coin below its proof, where the rule picks it last; elsewhere
    /// it is among the unproven.
    Last,
}

impl Rank {
    /// That of the coin of `row`, which reads `completed` and `received`.
    fn of(row: &SqliteRow, rule: ReceivedRule) -> Result<Self> {
        Ok(if get(row, "completed")? {
            Self::Completed
        } else if rule.is_default() && get(row, "received")? {
            Self::Last
        } else {
            Self::Unproven
        })
    }
}

/// The coins on offer that are not picked yet, by their rank.
#[derive(Default)]
struct OnOffer {
    completed: ByAmount,
    unproven: ByAmount,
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
    /// and the transaction of `ids`, for an amount and whether the action is
    /// `covered`. Past the first picks a dry run, which
    /// holds no lock, does not see a coin that arrived, was let go or was
    /// proven since the one reading; the pick under the write does, among the
    /// coins it may take (see the module).
    pub(super) async fn pick(
        &mut self,
        conn: &mut SqliteConnection,
        ids: (i64, i64, i64),
        wanted: (u64, bool),
        pick: &mut ChangePick<'_>,
        scripts: &mut KeptScripts,
        withheld: &mut WithheldOnce,
    ) -> Result<Option<AllocatedChangeInput>> {
        let (user_id, basket_id, transaction_id) = ids;
        let (target_satoshis, covered) = wanted;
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
                withheld,
            )
            .await;
        }
        let target = amounts::signed("the amount to pick coins for", target_satoshis)?;
        let rule = pick.rule();
        if self.on_offer.is_none() {
            self.on_offer = Some(OnOffer::read(conn, user_id, basket_id, pick, withheld).await?);
        }
        let Some(on_offer) = &mut self.on_offer else {
            return Ok(None);
        };
        let sql = format!(
            "SELECT {COIN_COLUMNS}, t.status = 'completed' AS completed, \
             {RECEIVED_BELOW_PROOF} AS received, {ANY_RECORD} AS may_withhold {} \
             AND o.output_id = ?",
            free_change(rule)
        );
        while let Some((rank, coin)) = on_offer.take(target, covered && rule.is_default()) {
            let (_, output_id) = coin;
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
                let now = Rank::of(&row, rule)?;
                if now > rank {
                    // Its proof was taken back since: its turn is a later one.
                    on_offer.of_rank(now).insert(coin);
                } else if withheld_now(conn, user_id, &row, withheld)
                    .await?
                    .binary_search(&output_id)
                    .is_err()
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
        withheld: &mut WithheldOnce,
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
        note_statement();
        let rows = query.fetch_all(&mut *conn).await?;
        let withheld = match rows.first() {
            Some(row) => withheld_now(conn, user_id, row, withheld).await?,
            None => &[],
        };
        for row in &rows {
            let coin: (i64, i64) = (get(row, "satoshis")?, get(row, "output_id")?);
            if withheld.binary_search(&coin.1).is_ok() {
                continue;
            }
            on_offer.of_rank(Rank::of(row, rule)?).insert(coin);
        }
        Ok(on_offer)
    }

    fn of_rank(&mut self, rank: Rank) -> &mut ByAmount {
        match rank {
            Rank::Completed => &mut self.completed,
            Rank::Unproven => &mut self.unproven,
            Rank::Last => &mut self.last,
        }
    }

    /// Takes out the coin the query's order puts first for `target`: one that
    /// covers it before one that does not, a completed one before an unproven
    /// one, the nearest amount, the lower id; the last ones after them all, or
    /// not at all.
    fn take(&mut self, target: i64, not_last: bool) -> Option<(Rank, (i64, i64))> {
        let ahead = [
            (Rank::Completed, &mut self.completed),
            (Rank::Unproven, &mut self.unproven),
        ];
        if let Some(taken) = take_among(ahead, target) {
            return Some(taken);
        }
        let last = (!not_last).then_some((Rank::Last, &mut self.last))?;
        take_among([last], target)
    }
}

/// The change withheld, by `output_id` in order, where `row` says that there may
/// be any: read once for the action's pass ([`WithheldOnce`]).
async fn withheld_now<'w>(
    conn: &mut SqliteConnection,
    user_id: i64,
    row: &SqliteRow,
    withheld: &'w mut WithheldOnce,
) -> Result<&'w [i64]> {
    if !get(row, "may_withhold")? {
        return Ok(&[]);
    }
    #[cfg(test)]
    if withheld.known().is_none() {
        note_statement();
    }
    withheld.read(conn, user_id).await
}

/// Takes out of `sets`, each preferred to the next at one side of `target`,
/// the first coin at it or above, else the nearest below it, and its rank.
fn take_among<const N: usize>(
    mut sets: [(Rank, &mut ByAmount); N],
    target: i64,
) -> Option<(Rank, (i64, i64))> {
    let covers = |coins: &ByAmount| coins.range((target, i64::MIN)..).next().copied();
    let short = |coins: &ByAmount| {
        let (amount, _) = *coins.range(..(target, i64::MIN)).next_back()?;
        coins.range((amount, i64::MIN)..).next().copied()
    };
    let covering = sets.iter().find_map(|(_, coins)| covers(coins));
    let coin = covering.or_else(|| sets.iter().find_map(|(_, coins)| short(coins)))?;
    let mut from = sets.iter_mut();
    let rank = from.find_map(|(rank, coins)| coins.remove(&coin).then_some(*rank))?;
    Some((rank, coin))
}

#[cfg(test)]
thread_local! {
    /// The statements on this thread that went over a whole basket, and the
    /// readings of what is withheld, which go over every record of it.
    pub(super) static STATEMENTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Notes one of them (`tests/bundle_work.rs`).
#[cfg(test)]
pub(super) fn note_statement() {
    STATEMENTS.set(STATEMENTS.get() + 1);
}

#[cfg(test)]
#[path = "tests/change_coins.rs"]
mod tests;
