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

use chrono::Utc;
use sqlx::SqliteConnection;

use super::held_receipts::{checked_proof_condition, write_by_definition_on, CHECKED_PROOF_JOIN};
use super::spends::Outpoint;
use super::storage_sqlx::competitors::CheckedCompetitorProof;
use super::storage_sqlx::{commit, RetireBasis, RetireOutcome};
use super::StorageSqlx;
use crate::storage::entities::ProvenTxReqStatus;
use crate::storage::traits::{MonitorStorage, TxSynchronizedStatus, WalletStorageReader};
use crate::Result;

/// `action_relations.kind`: the received payment spends a coin that the other
/// transaction spends.
const BEATEN_BY: &str = "beatenBy";

/// A live received row of a txid the wallet has no row of its own of. An
/// expression over `transactions t`.
const LIVE_RECEIVED: &str = "t.is_outgoing = 0 AND t.status IN ('sending', 'unproven') \
     AND NOT EXISTS (SELECT 1 FROM transactions own WHERE own.txid = t.txid AND own.is_outgoing = 1)";

/// "The proof of `txid_expr` was checked, and what the store holds of it, if
/// it holds a proof row, is that proof." A proof the proof gate defers was
/// checked and has no row yet.
fn proof_checked(txid_expr: &str) -> String {
    format!(
        "(EXISTS (SELECT 1 FROM {CHECKED_PROOF_JOIN} WHERE p.txid = {txid_expr}) \
          OR (EXISTS (SELECT 1 FROM proof_root_checks c WHERE c.txid = {txid_expr}) \
              AND NOT EXISTS (SELECT 1 FROM proven_txs p WHERE p.txid = {txid_expr})))"
    )
}

/// The SQL condition "a proof in this store has beaten the received payment
/// `txid_expr`".
pub(crate) fn beaten_condition(txid_expr: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM transactions lost CROSS JOIN action_relations b \
           ON b.transaction_id = lost.transaction_id \
         WHERE lost.txid = {txid_expr} AND lost.is_outgoing = 0 AND b.kind = '{BEATEN_BY}' \
           AND {})",
        proof_checked("b.other_txid")
    )
}

/// Of the coins `?1` (`[txid, vout, spender]` each), the spender and each
/// other transaction the index names at the coin whose proof was checked.
fn rivals_sql() -> String {
    format!(
        "SELECT DISTINCT coin.value ->> 2, i.txid FROM json_each(?1) coin \
           CROSS JOIN tx_inputs i ON i.source_txid = coin.value ->> 0 \
             AND i.source_vout = coin.value ->> 1 AND i.vin IS NOT NULL \
             AND i.txid <> coin.value ->> 2 \
         WHERE {}",
        proof_checked("i.txid")
    )
}

/// The payments of `spends` (each with the coins it spends, its txid in lower
/// case) and who has beaten each.
async fn rivals_on(
    conn: &mut SqliteConnection,
    spends: &[(String, Vec<Outpoint>)],
) -> Result<Vec<(String, String)>> {
    let coins: Vec<(&str, u32, &str)> = spends
        .iter()
        .flat_map(|(by, coins)| {
            coins
                .iter()
                .map(move |(t, v)| (t.as_str(), *v, by.as_str()))
        })
        .collect();
    if coins.is_empty() {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_as(sqlx::AssertSqlSafe(rivals_sql()))
        .bind(serde_json::to_string(&coins)?)
        .fetch_all(&mut *conn)
        .await?)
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
async fn hold_on(conn: &mut SqliteConnection, rivals: &[(String, String)]) -> Result<()> {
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
    let pairs: Vec<(String, String)> = beaten.map(|lost| (lost, winner.clone())).collect();
    hold_on(conn, &pairs).await
}

/// A payment to end: its request, its attempts, its txid, and who has beaten
/// it with a proof that is stored.
type Beaten = (i64, i64, String, String);

impl StorageSqlx {
    /// Holds each live received payment a proof in this store has beaten that
    /// no write has met: one a sync brought, or an earlier version counted.
    pub(super) async fn hold_beaten_received(&self) -> Result<()> {
        let rivals = {
            let mut conn = self.pool().acquire().await?;
            let live: Vec<(String, Option<Vec<u8>>)> =
                sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "SELECT t.txid, t.raw_tx FROM transactions t \
                 WHERE {LIVE_RECEIVED} AND t.txid IS NOT NULL"
                )))
                .fetch_all(&mut *conn)
                .await?;
            let spends: Vec<(String, Vec<Outpoint>)> = live
                .into_iter()
                .filter_map(|(txid, raw)| {
                    let tx = super::abort_recovery::transaction_of(&txid, &raw?)?;
                    Some((
                        txid.to_ascii_lowercase(),
                        super::competitor_proof::inputs_of(&tx),
                    ))
                })
                .collect();
            rivals_on(&mut conn, &spends).await?
        };
        // Written once: the rows it has met are held and say so.
        let known: Vec<(String, String)> = sqlx::query_as(
            "SELECT lower(t.txid), b.other_txid FROM transactions t \
               CROSS JOIN action_relations b ON b.transaction_id = t.transaction_id \
             WHERE b.kind = ? AND t.is_outgoing = 0 AND t.status = 'sending'",
        )
        .bind(BEATEN_BY)
        .fetch_all(self.pool())
        .await?;
        let fresh: Vec<_> = rivals.into_iter().filter(|r| !known.contains(r)).collect();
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
        let beaten: Vec<Beaten> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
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
        let mut ended: Vec<TxSynchronizedStatus> = Vec::new();
        for (request, attempts, txid, competitor) in beaten {
            if ended.iter().any(|e| e.txid == txid) {
                continue;
            }
            let Some((lost, proof)) = self.stored_proof_against(&txid, &competitor).await? else {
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
        Ok(ended)
    }

    /// The coins of `txid` that `competitor` spends, and the proof the store
    /// holds of that one, where our headers carry its root now.
    async fn stored_proof_against(
        &self,
        txid: &str,
        competitor: &str,
    ) -> Result<Option<(Vec<Outpoint>, CheckedCompetitorProof)>> {
        let (ours, theirs, row) = {
            let mut conn = self.pool().acquire().await?;
            let ours = super::abort_recovery::held_transaction_on(&mut conn, txid).await?;
            let theirs = super::abort_recovery::held_transaction_on(&mut conn, competitor).await?;
            let row: Option<(i64, i64, Vec<u8>)> =
                sqlx::query_as("SELECT height, idx, merkle_path FROM proven_txs WHERE txid = ?")
                    .bind(competitor)
                    .fetch_optional(&mut *conn)
                    .await?;
            (ours, theirs, row)
        };
        let (Some(ours), Some(theirs), Some((height, idx, merkle_path))) = (ours, theirs, row)
        else {
            return Ok(None);
        };
        let Ok(height) = u32::try_from(height) else {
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
