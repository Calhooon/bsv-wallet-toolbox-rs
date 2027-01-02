//! A RECEIVED PAYMENT THAT A PROOF IN THIS STORE HAS BEATEN: another
//! transaction spends a coin it spends, and that one's proof was checked here.
//!
//! WHAT IT MEANS. While the proof stands on record the payment is not taken
//! on a node's word and its coin is reached by no action
//! (`held_receipts::taken_condition`, `reachable_condition`); one that was
//! counted is held again (`sending`). Its own checked proof takes it all the
//! same. Once the other's proof is stored, at the depth the store asks of
//! every proof, the payment ends as one a named competitor has beaten does
//! ([`StorageSqlx::end_beaten_received`], `RetireBasis::CompetitorProven`).
//!
//! WHO IS ASKED. Nobody: what each transaction spends is in the store's own
//! index of inputs (`tx_inputs`), and whose proof was checked in
//! `proof_root_checks`. A transaction that spends the same coin and has no
//! checked proof, stored or named by a broadcaster, means nothing here.
//!
//! WHERE IT IS WRITTEN. One row of `action_relations` ([`BEATEN_BY`]) for the
//! payment and the other: in the write that records the other's checked proof
//! ([`proven_on`]), in the write that stores the payment ([`withhold_on`]) or
//! takes its own proof back ([`withhold_held_on`]), and, for rows a sync or an
//! earlier version wrote, ahead of the proof pass and of a change of the word
//! the store asks.
//! The row says only that the two spend one coin, which stays true; whether
//! the other's proof stands is read beside it each time, so a proof taken
//! away withholds nothing any more.
//!
//! The wallet's own payments are not read here: a txid with an outgoing row
//! is left as it is.

use std::collections::{HashMap, HashSet};

use chrono::Utc;
use futures::TryStreamExt;
use sqlx::SqliteConnection;

use super::held_receipts::{checked_proof_condition, write_by_definition_on, CHECKED_PROOF_JOIN};
use super::spends::Outpoint;
use super::storage_sqlx::competitors::CheckedCompetitorProof;
use super::storage_sqlx::{commit, RetireBasis, RetireOutcome};
use super::stored_rows::{attempts_of, get, Unreadable};
use super::StorageSqlx;
use crate::storage::entities::ProvenTxReqStatus;
use crate::storage::traits::{MonitorStorage, TxSynchronizedStatus, WalletStorageReader};
use crate::Result;

/// `action_relations.kind`: the received payment spends a coin that the other
/// transaction spends.
pub(super) const BEATEN_BY: &str = "beatenBy";

/// A live received row of a txid the wallet has no row of its own of. An
/// expression over `transactions t`.
const LIVE_RECEIVED: &str = "t.is_outgoing = 0 AND t.status IN ('sending', 'unproven') \
     AND NOT EXISTS (SELECT 1 FROM transactions own WHERE own.txid = t.txid AND own.is_outgoing = 1)";

/// "The proof of `txid_expr` was checked, and what the store holds of it, if
/// it holds a proof row, is that proof." A proof the proof gate defers was
/// checked and has no row yet.
pub(super) fn proof_checked(txid_expr: &str) -> String {
    format!(
        "(EXISTS (SELECT 1 FROM {CHECKED_PROOF_JOIN} WHERE p.txid = {txid_expr}) \
          OR (EXISTS (SELECT 1 FROM proof_root_checks c WHERE c.txid = {txid_expr}) \
              AND NOT EXISTS (SELECT 1 FROM proven_txs p WHERE p.txid = {txid_expr})))"
    )
}

/// The SQL condition "a proof in this store has beaten the received payment
/// `txid_expr`".
pub(crate) fn beaten_condition(txid_expr: &str) -> String {
    format!("EXISTS (SELECT 1 {})", beaten_rows(txid_expr))
}

/// The rows `b` that say so, one for each transaction whose proof has beaten
/// the received payment `txid_expr`.
fn beaten_rows(txid_expr: &str) -> String {
    format!(
        "FROM transactions lost CROSS JOIN action_relations b \
           ON b.transaction_id = lost.transaction_id \
         WHERE lost.txid = {txid_expr} AND lost.is_outgoing = 0 AND b.kind = '{BEATEN_BY}' \
           AND {}",
        proof_checked("b.other_txid")
    )
}

/// Who has beaten the received payment `txid` with a proof in this store
/// ([`beaten_condition`]), each txid once.
pub(super) async fn beaten_by_on(conn: &mut SqliteConnection, txid: &str) -> Result<Vec<String>> {
    let sql = format!(
        "SELECT DISTINCT b.other_txid {} ORDER BY 1",
        beaten_rows("?1")
    );
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(txid)
        .fetch_all(&mut *conn)
        .await?)
}

/// Of the coins `?1` (`[txid, vout]` each), each with the transactions the
/// index names at it whose proof was checked. That a proof was checked is one
/// read a row of the index, ahead of what the store holds of the proof.
fn proven_at_sql() -> String {
    format!(
        "SELECT i.source_txid, i.source_vout, i.txid FROM json_each(?1) coin \
           CROSS JOIN tx_inputs i ON i.source_txid = coin.value ->> 0 \
             AND i.source_vout = coin.value ->> 1 AND i.vin IS NOT NULL \
           CROSS JOIN proof_root_checks checked ON checked.txid = i.txid \
         WHERE {}",
        proof_checked("i.txid")
    )
}

/// Who spends each of `coins` by a proof that was checked, with a row of it or
/// with none: `(txid, vout, the spender)`.
pub(super) async fn proven_at(
    conn: &mut SqliteConnection,
    coins: &[Outpoint],
) -> Result<Vec<(String, u32, String)>> {
    Ok(sqlx::query_as(sqlx::AssertSqlSafe(proven_at_sql()))
        .bind(serde_json::to_string(coins)?)
        .fetch_all(&mut *conn)
        .await?)
}

/// Whether another transaction than `txid` spends one of `coins`, those `txid`
/// spends, by a proof that was checked, at whatever depth.
pub(super) async fn is_beaten_at(
    conn: &mut SqliteConnection,
    txid: &str,
    coins: &[Outpoint],
) -> Result<bool> {
    let proven = proven_at(conn, coins).await?;
    Ok(proven.iter().any(|(.., by)| !by.eq_ignore_ascii_case(txid)))
}

/// The payments of `spends` (each with the coins it spends, its txid in lower
/// case) and who has beaten each, once. Each coin is looked up once, however
/// many of the payments spend it, and none is held against another: the cost
/// grows with their inputs.
async fn rivals_on(
    conn: &mut SqliteConnection,
    spends: &[(String, Vec<Outpoint>)],
) -> Result<HashSet<(String, String)>> {
    let mut spent_by: HashMap<&Outpoint, Vec<&str>> = HashMap::new();
    for (by, coins) in spends {
        for coin in coins {
            spent_by.entry(coin).or_default().push(by);
        }
    }
    if spent_by.is_empty() {
        return Ok(HashSet::new());
    }
    let coins: Vec<Outpoint> = spent_by.keys().map(|coin| (*coin).clone()).collect();
    let proven = proven_at(conn, &coins).await?;
    let mut rivals = HashSet::new();
    for (source, vout, winner) in proven {
        for lost in spent_by.get(&(source, vout)).into_iter().flatten() {
            if *lost != winner {
                rivals.insert(((*lost).to_string(), winner.clone()));
            }
        }
    }
    Ok(rivals)
}

/// The received payment `txid`, which spends `coins`: where a proof in this
/// store has beaten it, that is written down and it is held, on the caller's
/// write.
pub(crate) async fn withhold_on(
    conn: &mut SqliteConnection,
    txid: &str,
    coins: &[Outpoint],
) -> Result<()> {
    let spends = [(txid.to_ascii_lowercase(), coins.to_vec())];
    let rivals = rivals_on(conn, &spends).await?;
    hold_on(conn, &rivals).await
}

/// [`withhold_on`] of a payment whose bytes the store holds.
pub(crate) async fn withhold_held_on(conn: &mut SqliteConnection, txid: &str) -> Result<()> {
    let coins = coins_held_on(conn, txid).await?;
    withhold_on(conn, txid, &coins).await
}

/// Writes down each payment of `rivals` with who has beaten it, and holds it.
async fn hold_on(conn: &mut SqliteConnection, rivals: &HashSet<(String, String)>) -> Result<()> {
    if rivals.is_empty() {
        return Ok(());
    }
    let rivals = serde_json::to_string(rivals)?;
    let live = "json_each(?1) pair CROSS JOIN transactions t \
         ON t.txid IN (pair.value ->> 0, upper(pair.value ->> 0))";
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT OR IGNORE INTO action_relations (transaction_id, other_txid, kind, holds) \
         SELECT t.transaction_id, pair.value ->> 1, '{BEATEN_BY}', 1 FROM {live} \
         WHERE {LIVE_RECEIVED}"
    )))
    .bind(&rivals)
    .execute(&mut *conn)
    .await?;
    let counted: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT t.transaction_id FROM {live} WHERE {LIVE_RECEIVED} AND t.status = 'unproven'"
    )))
    .bind(&rivals)
    .fetch_all(&mut *conn)
    .await?;
    let held = write_by_definition_on(conn, &counted).await?;
    if held > 0 {
        tracing::warn!(
            rivals = %rivals,
            held,
            marker = "received_payment_beaten",
            "a checked proof in this store is of another transaction that spends a coin of a received payment: the payment is held"
        );
    }
    Ok(())
}

/// The live received payments, by txid in lower case, that the index names at
/// a coin of `coins`, those `txid` spends.
async fn received_beside_on(
    conn: &mut SqliteConnection,
    txid: &str,
    coins: &[Outpoint],
) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT DISTINCT i.txid FROM json_each(?1) coin \
           CROSS JOIN tx_inputs i ON i.source_txid = coin.value ->> 0 \
             AND i.source_vout = coin.value ->> 1 AND i.vin IS NOT NULL AND i.txid <> ?2 \
           CROSS JOIN transactions t ON t.txid IN (i.txid, upper(i.txid)) \
         WHERE {LIVE_RECEIVED}"
    )))
    .bind(serde_json::to_string(coins)?)
    .bind(txid.to_ascii_lowercase())
    .fetch_all(&mut *conn)
    .await?)
}

/// What `txid` spends, by the store's own copy of its bytes.
async fn coins_held_on(conn: &mut SqliteConnection, txid: &str) -> Result<Vec<Outpoint>> {
    let held = super::abort_recovery::held_transaction_on(conn, txid).await?;
    Ok(held.map_or_else(Vec::new, |tx| super::competitor_proof::inputs_of(&tx)))
}

/// Whether `txid` spends a coin that a live received payment spends too.
pub(crate) async fn is_beside_a_received(conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
    let coins = coins_held_on(conn, txid).await?;
    Ok(!received_beside_on(conn, txid, &coins).await?.is_empty())
}

/// The proof of `txid` was checked and that is on record: each received
/// payment it has beaten is held, on the same write. `raw_tx` is its bytes,
/// where the caller has them.
pub(crate) async fn proven_on(
    conn: &mut SqliteConnection,
    txid: &str,
    raw_tx: Option<&[u8]>,
) -> Result<()> {
    let winner = txid.to_ascii_lowercase();
    let coins = match raw_tx.and_then(|raw| super::abort_recovery::transaction_of(txid, raw)) {
        Some(tx) => super::competitor_proof::inputs_of(&tx),
        None => coins_held_on(conn, txid).await?,
    };
    let beaten = received_beside_on(conn, txid, &coins).await?.into_iter();
    let pairs: HashSet<(String, String)> = beaten.map(|lost| (lost, winner.clone())).collect();
    hold_on(conn, &pairs).await
}

/// A payment to end: its request, its attempts, its txid, and who has beaten
/// it with a proof that is stored.
type Beaten = (i64, i64, String, String);

impl StorageSqlx {
    /// Holds each live received payment a proof in this store has beaten that
    /// no write has met: one a sync brought, one an earlier version counted,
    /// one that ended and lives again. Any of them may be old, and a sync keeps the times of the
    /// store it reads, so no mark of the last pass names them: the pass reads
    /// every live received payment, at a read of its bytes and of each coin.
    pub(super) async fn hold_beaten_received(&self) -> Result<()> {
        let rivals = {
            let mut conn = self.pool().acquire().await?;
            let live = format!(
                "SELECT t.txid, t.raw_tx FROM transactions t \
                 WHERE {LIVE_RECEIVED} AND t.txid IS NOT NULL AND t.raw_tx IS NOT NULL"
            );
            let mut spends: Vec<(String, Vec<Outpoint>)> = Vec::new();
            {
                let mut live = sqlx::query_as::<_, (String, Vec<u8>)>(sqlx::AssertSqlSafe(live))
                    .fetch(&mut *conn);
                while let Some((txid, raw)) = live.try_next().await? {
                    if let Some(tx) = super::abort_recovery::transaction_of(&txid, &raw) {
                        let coins = super::competitor_proof::inputs_of(&tx);
                        spends.push((txid.to_ascii_lowercase(), coins));
                    }
                }
            }
            rivals_on(&mut conn, &spends).await?
        };
        // Written once: the rows it has met are held and say so.
        let known: HashSet<(String, String)> = sqlx::query_as(
            "SELECT lower(t.txid), b.other_txid FROM transactions t \
               CROSS JOIN action_relations b ON b.transaction_id = t.transaction_id \
             WHERE b.kind = ? AND t.is_outgoing = 0 AND t.status = 'sending'",
        )
        .bind(BEATEN_BY)
        .fetch_all(self.pool())
        .await?
        .into_iter()
        .collect();
        let fresh: HashSet<_> = rivals.difference(&known).cloned().collect();
        if fresh.is_empty() {
            return Ok(());
        }
        let mut tx = self.write_tx().await?;
        hold_on(&mut tx, &fresh).await?;
        commit(tx).await
    }

    /// Ends each received payment beaten by a transaction whose proof this
    /// store holds, at the depth it asks of every proof, and whose root our
    /// headers carry now. It is the end a named competitor's checked proof
    /// makes (`RetireBasis::CompetitorProven`), with what is built on it.
    /// Made by the proof pass and not in the write that stores the proof: the
    /// headers are asked, and nothing is awaited under a write.
    pub(super) async fn end_beaten_received(&self) -> Result<Vec<TxSynchronizedStatus>> {
        self.hold_beaten_received().await?;
        let gate = self.max_acceptable_proof_height().await?;
        let beaten = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT DISTINCT r.proven_tx_req_id, r.attempts, t.txid, b.other_txid \
             FROM transactions t \
               CROSS JOIN action_relations b ON b.transaction_id = t.transaction_id \
               CROSS JOIN {CHECKED_PROOF_JOIN} \
               CROSS JOIN proven_tx_reqs r ON r.txid = t.txid \
             WHERE {LIVE_RECEIVED} AND b.kind = '{BEATEN_BY}' \
               AND p.txid = b.other_txid AND p.height <= ? AND NOT {}",
            checked_proof_condition("t.txid")
        )))
        .bind(i64::from(gate))
        .fetch_all(self.pool())
        .await?;
        if beaten.is_empty() {
            return Ok(Vec::new());
        }
        let services = self.get_services()?;
        let mut left = Unreadable::default();
        let beaten: Vec<Beaten> = left.each(&beaten, |row| {
            let id = get(row, "proven_tx_req_id")?;
            let attempts = attempts_of(row)?.into();
            Ok((id, attempts, get(row, "txid")?, get(row, "other_txid")?))
        })?;
        let mut ended: Vec<TxSynchronizedStatus> = Vec::new();
        let mut judged: HashSet<String> = HashSet::new();
        for (request, attempts, txid, competitor) in beaten {
            if judged.contains(&txid) {
                continue;
            }
            let against = self.stored_proof_against(&txid, &competitor).await;
            let Some((lost, proof)) = left.or_left(against)?.flatten() else {
                continue;
            };
            let basis = RetireBasis::CompetitorProven {
                competitor: &competitor,
                lost: &lost,
                proof: &proof,
            };
            let outcome = self
                .retire_undeliverable_tx(
                    services.as_ref(),
                    &txid,
                    request,
                    attempts,
                    "doubleSpend",
                    basis,
                    None,
                    Utc::now(),
                )
                .await?;
            if matches!(outcome, RetireOutcome::Retired { .. }) {
                judged.insert(txid.clone());
                ended.push(TxSynchronizedStatus {
                    txid,
                    status: ProvenTxReqStatus::DoubleSpend,
                    block_height: None,
                    block_hash: None,
                    merkle_root: None,
                    merkle_path: None,
                });
            }
        }
        left.warn();
        Ok(ended)
    }

    /// The coins of `txid` that `competitor` spends, and the proof the store
    /// holds of that one, where our headers carry its root now; an error that
    /// names the proof's row where it cannot be read.
    async fn stored_proof_against(
        &self,
        txid: &str,
        competitor: &str,
    ) -> Result<Option<(Vec<Outpoint>, CheckedCompetitorProof)>> {
        let (ours, theirs, row) = {
            let mut conn = self.pool().acquire().await?;
            let ours = super::abort_recovery::held_transaction_on(&mut conn, txid).await?;
            let theirs = super::abort_recovery::held_transaction_on(&mut conn, competitor).await?;
            let row = sqlx::query(
                "SELECT proven_tx_id, height, idx, merkle_path FROM proven_txs WHERE txid = ?",
            )
            .bind(competitor)
            .fetch_optional(&mut *conn)
            .await?;
            (ours, theirs, row)
        };
        let (Some(ours), Some(theirs), Some(row)) = (ours, theirs, row) else {
            return Ok(None);
        };
        let idx: i64 = get(&row, "idx")?;
        let merkle_path: Vec<u8> = get(&row, "merkle_path")?;
        let Ok(height) = u32::try_from(get::<i64>(&row, "height")?) else {
            return Ok(None);
        };
        let taken = super::competitor_proof::inputs_of(&theirs);
        let mut lost = super::competitor_proof::inputs_of(&ours);
        lost.retain(|coin| taken.contains(coin));
        let root = self.root_now(competitor, height, &merkle_path).await;
        Ok(root.filter(|_| !lost.is_empty()).map(|root| {
            let proof = CheckedCompetitorProof {
                raw_tx: theirs.to_binary(),
                merkle_path,
                height,
                root,
                idx,
            };
            (lost, proof)
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::WalletStorageWriter;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    fn id(kind: u8, n: usize) -> String {
        format!("{kind:02x}{n:062x}")
    }

    /// `n` payments that spend the same five coins, one transaction beside
    /// them that spends the first with its proof checked. Who has beaten
    /// whom, and the steps SQLite took to say so.
    async fn steps_over(n: usize) -> (HashSet<(String, String)>, u64) {
        let store = StorageSqlx::in_memory().await.unwrap();
        store.migrate("beaten", &"1".repeat(64)).await.unwrap();
        store.make_available().await.unwrap();
        let coins: Vec<Outpoint> = (0..5).map(|vout| (id(1, 0), vout)).collect();
        let spends: Vec<_> = (0..n).map(|p| (id(2, p), coins.clone())).collect();
        let mut conn = store.write_tx().await.unwrap();
        let rows = spends.iter().map(|(by, coins)| (by, &coins[..]));
        let winner = id(3, 0);
        for (by, coins) in rows.chain([(&winner, &coins[..1])]) {
            for (vin, (source, vout)) in coins.iter().enumerate() {
                sqlx::query("INSERT INTO tx_inputs VALUES (?, ?, ?, ?)")
                    .bind(source)
                    .bind(vout)
                    .bind(by)
                    .bind(vin as i64)
                    .execute(&mut *conn)
                    .await
                    .unwrap();
            }
        }
        super::super::proof_root_checks::record_root_checked_on(&mut conn, &winner, 9, &winner)
            .await
            .unwrap();
        let steps = Arc::new(AtomicU64::new(0));
        let count = steps.clone();
        let mut handle = conn.lock_handle().await.unwrap();
        handle.set_progress_handler(1, move || {
            count.fetch_add(1, Ordering::Relaxed);
            true
        });
        drop(handle);
        let rivals = rivals_on(&mut conn, &spends).await.unwrap();
        (rivals, steps.load(Ordering::Relaxed))
    }

    /// Payments that spend one coin are not held against each other: ten
    /// times as many cost ten times as much, and the one checked proof beats
    /// each of them.
    #[tokio::test]
    async fn the_cost_of_finding_who_has_beaten_a_payment_grows_with_the_payments() {
        let (few, some_steps) = steps_over(40).await;
        let (many, more_steps) = steps_over(400).await;
        assert_eq!((few.len(), many.len()), (40, 400));
        assert!(many.iter().all(|(_, winner)| *winner == id(3, 0)));
        assert!(
            more_steps < 12 * some_steps,
            "{some_steps} steps over 40, {more_steps} over 400"
        );
    }
}
