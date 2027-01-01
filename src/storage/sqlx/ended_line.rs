//! THE ONE END OF A PAYMENT AND OF WHAT IS BUILT ON IT (#944). A transaction
//! that ends takes with it, in the write that ends it, every transaction
//! built on it: a coin of an ended payment does not exist, so nothing that
//! spends one can be sent or mined. Every road that writes a transaction
//! `failed` calls [`end_on`] on its own connection; what the road knows of the
//! payment itself (its outputs, its request, its inputs) it writes beside it.
//!
//! WHAT IS LEFT. Where one of the line is `completed`, all of it but the
//! payment itself: the chain disagrees with the end. Without evidence that the
//! payment is dead ([`With`]), each one a broadcaster may hold (`held.rs`): a
//! proof settles it, its own or a competitor's.
//!
//! THE COINS THE ENDED ONES HELD from outside the line stay locked in that
//! write, and one another transaction's checked proof spends (`held::lost_on`)
//! is marked `spent-proven` in it: no later ask offers it. Where the end stands
//! on such a proof ([`With::All`]) the others come back in that write, on that
//! proof ([`give_back_on`]); so do those of an action never signed, whatever
//! ends it with what it is built on ([`never_signed_on`]). After what is still held
//! [`StorageSqlx::settle_ended`] asks once it is committed: a service is never
//! asked while the write is held.

use crate::storage::sqlx::amounts::{and_held, IS_COIN};
use crate::storage::sqlx::stored_rows::{self, counted, get, one_more_attempt};
use std::collections::{BTreeMap, HashMap, HashSet};

use chrono::{DateTime, Utc};
use sqlx::SqliteConnection;

use super::contested_change::shown_mined_on;
use super::end_record::{record_ends_on, Turned, Why};
use super::held::{beaten_for_good_on, lost_on, Lost};
use super::kept_script::KeptScripts;
use super::locked_inputs::{
    locked_verdict_label, LOCKED_VERDICT_SPENT_PROVEN, LOCKED_VERDICT_UNKNOWN,
};
use super::poisoned_chain::{coin_verdict, UtxoVerdict};
use super::spends::Line;
use super::storage_sqlx::StorageSqlx;
use crate::error::Result;
use crate::services::WalletServices;

/// Which of the transactions built on an ended one end with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum With {
    /// Every one: the end stands on a competitor's checked proof.
    All,
    /// Those no broadcaster may hold, and those shown dead (`held.rs`).
    WhatNobodyHolds,
    /// The same, where a sync brings the end: another store may have signed an
    /// action this one reads as not signed, so none is taken for never signed.
    WhatNobodyHoldsBySync,
}

/// What an end wrote beyond the payment itself, for the steps after its
/// commit.
#[derive(Debug, Default)]
pub(crate) struct Ended {
    /// The transactions ended with it.
    pub with_it: Vec<i64>,
    /// Those of the line that had ended before, but by a checked double spend.
    pub before: Vec<i64>,
    /// Every ended transaction of the line, by row and by txid: a coin of one
    /// is no coin.
    dead: HashSet<i64>,
    dead_txids: HashSet<String>,
    /// The coins of the actions never signed, free in the write of the end.
    given_back: Settled,
}

impl Ended {
    /// A payment whose coins are no coins, held by a row or by its txid alone.
    pub fn and_dead(&mut self, txid: &str) {
        self.dead_txids.insert(txid.to_ascii_lowercase());
    }

    /// The payment `id` itself, for a caller that settles its coins too.
    pub fn and_itself(&mut self, id: i64) {
        self.with_it.push(id);
    }
}

/// What became of the coins the ended ones held.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Settled {
    pub restored: u32,
    pub restored_sats: i64,
    pub kept: u32,
}

/// Ends `roots` and what is built on them, on the caller's write. `line` holds
/// them (`spends::built_on`), and says afterwards that they have ended.
///
/// Of a root: its row `failed`, its request stamped where that reads ended
/// already, the record that it ended and `why` (`end_record`), the mark of
/// each coin it holds that a proof shows lost, and the end of the words by
/// which services had it. Of each one ended
/// with it: also its free outputs closed and its request `invalid`, one that
/// reads `doubleSpend` or `completed` as it is. One that had ended before is
/// written the same, but one a checked double spend ended: that proof's marks
/// and word stay.
pub(crate) async fn end_on(
    storage: &StorageSqlx,
    conn: &mut SqliteConnection,
    line: &mut Line,
    roots: &[i64],
    with: With,
    why: Why<'_>,
    now: DateTime<Utc>,
) -> Result<Ended> {
    let walked: Vec<i64> = line.walk(roots).into_iter().map(|(id, _)| id).collect();
    end_these_on(storage, conn, line, (roots, &walked), with, why, now).await
}

/// [`end_on`], `built` the transactions built on `roots`: for a payment the
/// store holds no row of, whose spenders are known.
pub(crate) async fn end_these_on(
    storage: &StorageSqlx,
    conn: &mut SqliteConnection,
    line: &mut Line,
    (roots, built): (&[i64], &[i64]),
    with: With,
    why: Why<'_>,
    now: DateTime<Utc>,
) -> Result<Ended> {
    let ending = ending_of(storage, conn, line, roots, built, with).await?;
    end_rows_on(conn, line, roots, ending, why, now).await
}

/// What ends with a payment.
#[derive(Debug, Default)]
pub(crate) struct Ending {
    /// Those that stand.
    pub standing: Vec<i64>,
    /// Those that had ended before.
    before: Vec<i64>,
    /// Those of `standing` never signed.
    never_signed: Vec<i64>,
}

/// Which of `built`, the transactions built on `roots`, end with them.
pub(crate) async fn ending_of(
    storage: &StorageSqlx,
    conn: &mut SqliteConnection,
    line: &Line,
    roots: &[i64],
    built: &[i64],
    with: With,
) -> Result<Ending> {
    let word = |id: &i64| line.members.get(id).map(|m| m.status.as_str());
    if let Some(proven) = built.iter().find(|id| word(id) == Some("completed")) {
        tracing::error!(
            ended = ?roots,
            proven = ?line.members[proven].txid,
            marker = "ended_below_a_proven_one",
            "a transaction built on an ended one is PROVEN: what is built on it is left as it is"
        );
        return Ok(Ending::default());
    }
    let (before, mut standing): (Vec<i64>, Vec<i64>) =
        built.iter().partition(|id| word(id) == Some("failed"));
    if with != With::All && !standing.is_empty() {
        let held = storage.held_on(conn, line, &standing).await?;
        standing.retain(|id| !held.contains_key(id));
    }
    let never_signed = match with {
        With::WhatNobodyHoldsBySync => Vec::new(),
        With::All | With::WhatNobodyHolds => never_signed_on(conn, line, &standing).await?,
    };
    Ok(Ending {
        standing,
        before,
        never_signed,
    })
}

/// Those of `ids` that were NEVER SIGNED, so that no bytes of them exist
/// outside the store: the row reads `unsigned` and holds neither a txid, nor
/// bytes, nor a proof. The write that signs an action, ahead of any answer and
/// any post, gives its row its txid and its bytes and turns that word
/// (`process_action_writes`), and no write takes the txid back: one that was
/// returned to its caller (`noSend`), queued or posted is none of these. Read in
/// the write that ends them: a signature that comes later is refused.
async fn never_signed_on(
    conn: &mut SqliteConnection,
    line: &Line,
    ids: &[i64],
) -> Result<Vec<i64>> {
    let unsigned = |id: &&i64| {
        let member = line.members.get(*id);
        member.is_some_and(|m| m.status == "unsigned")
    };
    let asked: Vec<i64> = ids.iter().filter(unsigned).copied().collect();
    if asked.is_empty() {
        return Ok(asked);
    }
    Ok(sqlx::query_scalar(
        "SELECT t.transaction_id FROM json_each(?) j \
         CROSS JOIN transactions t ON t.transaction_id = j.value \
         WHERE t.status = 'unsigned' AND COALESCE(t.txid, '') = '' \
           AND COALESCE(length(t.raw_tx), 0) = 0 AND t.proven_tx_id IS NULL",
    )
    .bind(serde_json::to_string(&asked)?)
    .fetch_all(&mut *conn)
    .await?)
}

/// [`end_these_on`] of what [`ending_of`] answered in the same write.
pub(crate) async fn end_rows_on(
    conn: &mut SqliteConnection,
    line: &mut Line,
    roots: &[i64],
    ending: Ending,
    why: Why<'_>,
    now: DateTime<Utc>,
) -> Result<Ended> {
    let Ending {
        standing: ending,
        mut before,
        never_signed,
    } = ending;
    let mut ended = Ended::default();
    let all: Vec<i64> = roots.iter().chain(&ending).copied().collect();
    if all.is_empty() {
        return Ok(ended);
    }
    let turned: Vec<Turned> = sqlx::query_as(
        "UPDATE transactions SET status = 'failed', updated_at = ? \
         WHERE transaction_id IN (SELECT value FROM json_each(?)) AND status <> 'failed' \
         RETURNING transaction_id, txid",
    )
    .bind(now)
    .bind(serde_json::to_string(&all)?)
    .fetch_all(&mut *conn)
    .await?;
    stamp_ended_requests_on(conn, &turned, now).await?;
    ended.dead = all.iter().chain(&before).copied().collect();
    let shown = double_spends_of(conn, &before).await?;
    before.retain(|id| !shown.contains(id));
    let closing: Vec<i64> = ending.iter().chain(&before).copied().collect();
    if !closing.is_empty() {
        close_on(conn, &closing, now).await?;
    }
    let holders: Vec<i64> = roots.iter().chain(&closing).copied().collect();
    let lost = mark_lost_of(conn, line, &holders, &ended.dead).await?;
    record_ends_on(conn, line, (roots, &ending), &turned, why, &lost, now).await?;
    for id in &all {
        if let Some(member) = line.members.get_mut(id) {
            member.status = "failed".to_string();
        }
    }
    super::contested_change::record_ended_with(conn, line, &all, now).await?;
    let txid_of = |id: &i64| line.members.get(id).and_then(|m| m.txid.clone());
    let of = |ids: &[i64]| -> Vec<String> { ids.iter().filter_map(txid_of).collect() };
    let (paid, with_it) = (of(roots), of(&closing));
    let with_it: Vec<&str> = with_it.iter().map(String::as_str).collect();
    let over: Vec<&str> = paid
        .iter()
        .map(String::as_str)
        .chain(with_it.iter().copied())
        .collect();
    super::broadcast_seen::end_words_on(conn, &over).await?;
    super::broadcast_seen::network_rejects_on(conn, &with_it).await?;

    let txids = ended.dead.iter().filter_map(txid_of);
    ended.dead_txids = txids.map(|txid| txid.to_ascii_lowercase()).collect();
    ended.with_it = ending;
    ended.before = before;
    if !never_signed.is_empty() {
        // One of the line that was signed may be out, so none is over for them.
        let given = free_others_on(conn, &never_signed, &HashSet::new(), now).await?;
        ended.given_back = given;
        tracing::info!(
            ended = ?never_signed,
            given_back = given.restored,
            held = given.kept,
            marker = "given_back_never_signed",
            "an action never signed ended with what it is built on: its other coins are free in that write"
        );
    }
    Ok(ended)
}

/// The request of each of `turned`, the rows this write turned `failed`, that reads ended already is stamped `now`, once no row of its txid
/// is live: the unfail pass counts its turn from the end of the payment. One that reads another word is
/// stamped by the write that ends it.
async fn stamp_ended_requests_on(
    conn: &mut SqliteConnection,
    turned: &[Turned],
    now: DateTime<Utc>,
) -> Result<()> {
    let txids: Vec<&String> = turned
        .iter()
        .filter_map(|(_, txid)| txid.as_ref())
        .collect();
    if txids.is_empty() {
        return Ok(());
    }
    sqlx::query(
        "UPDATE proven_tx_reqs SET updated_at = ? \
         WHERE txid IN (SELECT value FROM json_each(?)) \
           AND status IN ('failed', 'invalid', 'doubleSpend') \
           AND NOT EXISTS (SELECT 1 FROM transactions t \
             WHERE t.txid = proven_tx_reqs.txid AND t.status NOT IN ('failed', 'completed'))",
    )
    .bind(now)
    .bind(serde_json::to_string(&txids)?)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The free outputs of `ids` closed and their requests ended, one while no row
/// of its txid stands.
async fn close_on(conn: &mut SqliteConnection, ids: &[i64], now: DateTime<Utc>) -> Result<()> {
    let ids = serde_json::to_string(ids)?;
    sqlx::query(
        "UPDATE outputs SET spendable = 0, updated_at = ? \
         WHERE transaction_id IN (SELECT value FROM json_each(?)) AND spendable = 1",
    )
    .bind(now)
    .bind(&ids)
    .execute(&mut *conn)
    .await?;
    sqlx::query(concat!(
        "UPDATE proven_tx_reqs SET status = 'invalid', ",
        one_more_attempt!(),
        ", updated_at = ? \
         WHERE txid IN (SELECT t.txid FROM json_each(?) j \
                        CROSS JOIN transactions t ON t.transaction_id = j.value) \
           AND status NOT IN ('completed', 'doubleSpend') \
           AND NOT EXISTS (SELECT 1 FROM transactions s \
                           WHERE s.txid = proven_tx_reqs.txid AND s.status <> 'failed')"
    ))
    .bind(now)
    .bind(&ids)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Marks each coin that `holders`, ended, hold from outside the line and that
/// another transaction's checked proof spends; one such coin of each holder
/// that lost one.
async fn mark_lost_of(
    conn: &mut SqliteConnection,
    line: &Line,
    holders: &[i64],
    dead: &HashSet<i64>,
) -> Result<HashMap<i64, i64>> {
    let held: Vec<(i64, i64, i64)> = sqlx::query_as(
        "SELECT o.spent_by, o.output_id, o.transaction_id FROM json_each(?) j \
         CROSS JOIN outputs o ON o.spent_by = j.value",
    )
    .bind(serde_json::to_string(holders)?)
    .fetch_all(&mut *conn)
    .await?;
    let mut coins: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    for (holder, output_id, maker) in held {
        if !dead.contains(&maker) {
            coins.entry(holder).or_default().push(output_id);
        }
    }
    let mut lost_by = HashMap::new();
    for (holder, coins) in coins {
        let txid = line.members.get(&holder).and_then(|m| m.txid.as_deref());
        let lost = lost_on(conn, txid.unwrap_or_default(), &coins, false).await?;
        mark_lost_on(conn, &lost).await?;
        let to_another = lost.iter().find(|(_, why)| *why == Lost::ToAnother);
        lost_by.extend(to_another.map(|(output_id, _)| (holder, *output_id)));
    }
    Ok(lost_by)
}

/// THE OTHER COINS OF A PAYMENT A COMPETING SPEND'S CHECKED PROOF HAS ENDED,
/// back on that same proof, in the write that ends it (#989): each coin that
/// `roots` and what ended with them, `ended`, hold is set free, and no service
/// is asked about it, then or later. `height` is the proof's.
///
/// Left as it is, for the re-check of locked inputs (`locked_inputs`):
/// - a coin a checked proof has marked lost;
/// - a coin that a transaction spends which does not stand here and which no
///   proof shows dead: a stranger's, or one that ended on a word. It is mined,
///   or may still be;
/// - every coin, where the proof is not as deep as this store asks, or where the
///   store holds bytes it cannot read and so does not know all that is spent.
///
/// One that a transaction which stands spends is that one's
/// (`stored_spenders::close_if_spent_here`); an ended one that the chain shows
/// stands, and keeps its own.
pub(crate) async fn give_back_on(
    conn: &mut SqliteConnection,
    roots: &[i64],
    ended: &Ended,
    height: u32,
    now: DateTime<Utc>,
) -> Result<()> {
    if height > super::monitor_state::read_proof_gate_on(conn).await? {
        return Ok(());
    }
    let holders = roots.iter().chain(&ended.with_it).chain(&ended.before);
    let holders: Vec<i64> = holders.copied().collect();
    let given = free_others_on(conn, &holders, &ended.dead_txids, now).await?;
    if given != Settled::default() {
        tracing::info!(
            ended = ?holders,
            given_back = given.restored,
            held = given.kept,
            marker = "given_back_on_a_rivals_proof",
            "a checked proof of a competing spend ended a payment: its other coins are free on that proof"
        );
    }
    Ok(())
}

/// THE ONE QUESTION of both gifts, "may anything still spend this coin?", asked
/// of each coin that `holders`, ended and over for good, hold from outside what
/// ended, and the coin set free where the answer is no: what is left as it is,
/// [`give_back_on`] says. `dead` are the txids (lower case) that are over with
/// them. Those set free, and as `kept` those that are not.
async fn free_others_on(
    conn: &mut SqliteConnection,
    holders: &[i64],
    dead: &HashSet<String>,
    now: DateTime<Utc>,
) -> Result<Settled> {
    let mut given = Settled::default();
    let unread = sqlx::query_scalar(super::unread_bytes::ANY_NOTE);
    if unread.fetch_one(&mut *conn).await? {
        return Ok(given);
    }
    let mut coins: Vec<(i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT o.output_id, o.satoshis FROM json_each(?) j \
         CROSS JOIN outputs o ON o.spent_by = j.value \
         CROSS JOIN transactions m ON m.transaction_id = o.transaction_id \
         WHERE o.spendable = 0 AND m.status <> 'failed' AND {IS_COIN} \
           AND NOT EXISTS (SELECT 1 FROM locked_input_checks c \
                           WHERE c.output_id = o.output_id AND c.last_verdict = ?)"
    )))
    .bind(serde_json::to_string(holders)?)
    .bind(LOCKED_VERDICT_SPENT_PROVEN)
    .fetch_all(&mut *conn)
    .await?;
    let ids: Vec<i64> = coins.iter().map(|(output_id, _)| *output_id).collect();
    let held = may_go_to_another_on(conn, &ids, dead).await?;
    given.kept = counted(held.len());
    coins.retain(|(output_id, _)| !held.contains(output_id));
    if coins.is_empty() {
        return Ok(given);
    }
    let ids: Vec<i64> = coins.iter().map(|(output_id, _)| *output_id).collect();
    let free = serde_json::to_string(&ids)?;
    sqlx::query(
        "UPDATE outputs SET spendable = 1, spent_by = NULL, spending_description = NULL, \
           updated_at = ? WHERE output_id IN (SELECT value FROM json_each(?))",
    )
    .bind(now)
    .bind(&free)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "DELETE FROM locked_input_checks WHERE output_id IN (SELECT value FROM json_each(?))",
    )
    .bind(&free)
    .execute(&mut *conn)
    .await?;
    let taken = super::stored_spenders::close_if_spent_here(conn, &ids, None).await?;
    for (output_id, satoshis) in &coins {
        if taken.contains(output_id) {
            given.kept = given.kept.saturating_add(1);
        } else {
            given.restored = given.restored.saturating_add(1);
            given.restored_sats = and_held(given.restored_sats, *satoshis);
        }
    }
    Ok(given)
}

/// Those of `coins` that a transaction spends which does not stand in this
/// store and may still be mined: by the index of inputs, none of `dead` (txids
/// in lower case) and none a checked proof shows dead.
async fn may_go_to_another_on(
    conn: &mut SqliteConnection,
    coins: &[i64],
    dead: &HashSet<String>,
) -> Result<HashSet<i64>> {
    let named: Vec<(i64, String)> = sqlx::query_as(
        "SELECT o.output_id, i.txid FROM json_each(?) j \
         CROSS JOIN outputs o ON o.output_id = j.value \
         CROSS JOIN transactions m ON m.transaction_id = o.transaction_id \
         CROSS JOIN tx_inputs i ON i.source_txid = lower(COALESCE(NULLIF(o.txid, ''), m.txid)) \
           AND i.source_vout = o.vout AND i.vin IS NOT NULL \
         WHERE NOT EXISTS (SELECT 1 FROM transactions t \
           WHERE t.txid IN (i.txid, upper(i.txid)) AND t.status <> 'failed')",
    )
    .bind(serde_json::to_string(coins)?)
    .fetch_all(&mut *conn)
    .await?;
    let mut over: HashMap<String, bool> = HashMap::new();
    let mut held = HashSet::new();
    for (output_id, txid) in named {
        if dead.contains(&txid) {
            continue;
        }
        let is_over = match over.get(&txid) {
            Some(is_over) => *is_over,
            None => beaten_for_good_on(conn, &txid).await?,
        };
        if !is_over {
            held.insert(output_id);
        }
        over.insert(txid, is_over);
    }
    Ok(held)
}

/// The terminal mark of each of `lost` that another transaction's checked
/// proof spends, on the caller's write.
pub(super) async fn mark_lost_on(conn: &mut SqliteConnection, lost: &[(i64, Lost)]) -> Result<()> {
    let spent = lost.iter().filter(|(_, why)| *why == Lost::ToAnother);
    let spent: Vec<i64> = spent.map(|(output_id, _)| *output_id).collect();
    if spent.is_empty() {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO locked_input_checks \
         (output_id, attempts, last_verdict, last_checked_at, next_check_at) \
         SELECT value, 1, ?2, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP FROM json_each(?1) WHERE true \
         ON CONFLICT(output_id) DO UPDATE SET \
         last_verdict = excluded.last_verdict, last_checked_at = CURRENT_TIMESTAMP",
    )
    .bind(serde_json::to_string(&spent)?)
    .bind(LOCKED_VERDICT_SPENT_PROVEN)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Those of `ids`, which read `failed`, that a checked double spend ended:
/// with a `spent-proven` verdict at a coin they spend.
pub(crate) async fn double_spends_of(
    conn: &mut SqliteConnection,
    ids: &[i64],
) -> Result<HashSet<i64>> {
    if ids.is_empty() {
        return Ok(HashSet::new());
    }
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT DISTINCT o.spent_by FROM json_each(?) j \
         CROSS JOIN outputs o ON o.spent_by = j.value \
         JOIN locked_input_checks c ON c.output_id = o.output_id AND c.last_verdict = ?",
    )
    .bind(serde_json::to_string(ids)?)
    .bind(LOCKED_VERDICT_SPENT_PROVEN)
    .fetch_all(&mut *conn)
    .await?;
    Ok(ids.into_iter().collect())
}

impl StorageSqlx {
    /// AFTER THE COMMIT of an end: each coin an ended transaction held from
    /// outside the line is asked after. It
    /// is given back where an explorer lists it unspent, and else stays locked
    /// and is asked again (`locked_inputs`); without `services` every one is.
    /// The answer counts with them the coins the end gave back itself, of the
    /// actions never signed.
    ///
    /// The end is written, so no fault here is the caller's: it is logged, and
    /// the re-check adopts a coin left out.
    pub(crate) async fn settle_ended(
        &self,
        services: Option<&dyn WalletServices>,
        ended: &Ended,
    ) -> Settled {
        // What is held is counted where it is asked after.
        let mut settled = Settled {
            kept: 0,
            ..ended.given_back
        };
        for id in ended.with_it.iter().chain(&ended.before) {
            if let Err(e) = self
                .settle_coins_of(services, *id, ended, &mut settled)
                .await
            {
                not_settled(*id, &e);
            }
        }
        settled
    }

    /// The coins `id`, ended, still holds from outside the line.
    async fn settle_coins_of(
        &self,
        services: Option<&dyn WalletServices>,
        id: i64,
        ended: &Ended,
        settled: &mut Settled,
    ) -> Result<()> {
        let inputs = sqlx::query(
            "SELECT o.output_id, o.transaction_id AS maker, t.txid AS source_txid, \
                    o.vout, o.locking_script, o.satoshis \
             FROM outputs o JOIN transactions t ON o.transaction_id = t.transaction_id \
             WHERE o.spent_by = ?",
        )
        .bind(id)
        .fetch_all(self.pool())
        .await?;
        let mut unspent: Vec<(i64, i64)> = Vec::new();
        let mut scripts = KeptScripts::default();
        for input in &inputs {
            let output_id: i64 = get(input, "output_id")?;
            let coin = stored_rows::vout(input).and_then(|vout| {
                let satoshis: i64 = get(input, "satoshis")?;
                let source: Option<String> = get(input, "source_txid")?;
                let script: Option<Vec<u8>> = get(input, "locking_script")?;
                Ok((vout, satoshis, source.unwrap_or_default(), script))
            });
            let (vout, satoshis, source, script) = match coin {
                Ok(coin) => coin,
                // Asked of nobody and given back by nothing.
                Err(e) => {
                    settled.kept = settled.kept.saturating_add(1);
                    not_settled(id, &e);
                    self.schedule_locked_input_check(output_id, LOCKED_VERDICT_UNKNOWN)
                        .await;
                    continue;
                }
            };
            if ended.dead.contains(&get(input, "maker")?)
                || ended.dead_txids.contains(&source.to_ascii_lowercase())
            {
                continue;
            }
            // With no services there is no one to ask, and no script to read.
            let script = match services {
                Some(_) => {
                    self.script_to_ask_with(&mut scripts, output_id, script)
                        .await?
                }
                None => None,
            };
            let verdict = coin_verdict(services, &source, vout, script.as_deref()).await;
            if verdict == UtxoVerdict::UnspentHint {
                unspent.push((output_id, satoshis));
                continue;
            }
            settled.kept = settled.kept.saturating_add(1);
            // Only a proven spend is written as terminal; a hint and an
            // unknown are asked again.
            self.schedule_locked_input_check(output_id, locked_verdict_label(verdict))
                .await;
        }
        if unspent.is_empty() {
            return Ok(());
        }
        let given = match self.give_back(id, &unspent).await {
            Ok(given) => given,
            Err(e) => {
                not_settled(id, &e);
                for (output_id, _) in &unspent {
                    self.schedule_locked_input_check(*output_id, LOCKED_VERDICT_UNKNOWN)
                        .await;
                }
                HashSet::new()
            }
        };
        for (output_id, satoshis) in &unspent {
            if given.contains(output_id) {
                settled.restored = settled.restored.saturating_add(1);
                settled.restored_sats = and_held(settled.restored_sats, *satoshis);
            } else {
                settled.kept = settled.kept.saturating_add(1);
            }
        }
        tracing::warn!(
            transaction_id = id,
            unspent = unspent.len(),
            restored = given.len(),
            "ended: coins in an explorer's unspent set (a hint), given back unless a proof or another transaction that stands spends them"
        );
        Ok(())
    }

    /// Gives back each coin of `unspent` that `id` still holds, `failed` in
    /// this write too, but one a checked proof shows spent (`held::lost_on`;
    /// marked so here, where that proof came since the end) or another
    /// standing transaction spends; none where a proof that came since the
    /// end shows `id` itself in the chain. Those given back.
    async fn give_back(&self, id: i64, unspent: &[(i64, i64)]) -> Result<HashSet<i64>> {
        let mut write = self.write_tx().await?;
        if !shown_mined_on(&mut write, &[id]).await?.is_empty() {
            write.rollback().await?;
            return Ok(HashSet::new());
        }
        let txid: Option<String> =
            sqlx::query_scalar("SELECT txid FROM transactions WHERE transaction_id = ?")
                .bind(id)
                .fetch_one(&mut *write)
                .await?;
        let asked: Vec<i64> = unspent.iter().map(|(output_id, _)| *output_id).collect();
        let lost = lost_on(&mut write, &txid.unwrap_or_default(), &asked, false).await?;
        mark_lost_on(&mut write, &lost).await?;
        let lost: HashSet<i64> = lost.into_iter().map(|(output_id, _)| output_id).collect();
        let mut released = Vec::new();
        for output_id in asked.iter().filter(|output_id| !lost.contains(output_id)) {
            let freed = sqlx::query(
                "UPDATE outputs SET spendable = 1, spent_by = NULL, updated_at = ?1 \
                 WHERE output_id = ?2 AND spent_by = ?3 \
                   AND EXISTS (SELECT 1 FROM transactions t \
                               WHERE t.transaction_id = ?3 AND t.status = 'failed') \
                   AND NOT EXISTS (SELECT 1 FROM locked_input_checks c \
                                   WHERE c.output_id = outputs.output_id AND c.last_verdict = ?4)",
            )
            .bind(Utc::now())
            .bind(output_id)
            .bind(id)
            .bind(LOCKED_VERDICT_SPENT_PROVEN)
            .execute(&mut *write)
            .await?
            .rows_affected();
            if freed > 0 {
                released.push(*output_id);
            }
        }
        let spent =
            super::stored_spenders::close_if_spent_here(&mut write, &released, Some(id)).await?;
        super::storage_sqlx::commit(write).await?;
        released.retain(|output_id| !spent.contains(output_id));
        Ok(released.into_iter().collect())
    }
}

fn not_settled(id: i64, error: &crate::Error) {
    tracing::warn!(
        transaction_id = id,
        error = %error,
        marker = "ended_coins_not_settled",
        "ended: the coins it held were not all asked after; the locked-input re-check adopts them"
    );
}
