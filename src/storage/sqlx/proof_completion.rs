//! A CHECKED PROOF COMPLETES EVERY ROW OF ITS TXID IN THE STORE, A
//! `failed` ONE INCLUDED (the keeper's readings 19 and 20 of section 30).
//!
//! The proof is evidence; no word stands against it. THE KEEPING COMPLETES: the
//! one funnel that stores a checked proof (`store_validated_proof_on`) calls
//! [`complete_stored_on`] in its write, so no road keeps one and leaves its
//! transaction as it was. It writes the request and calls
//! [`complete_on_proof`], which the status review's check 3 calls itself.
//! That is written only with a [`CheckedProof`]: the one value that names a
//! stored proof whose root this store checked, made by reading the root-check
//! record in that write ([`CheckedProof::read_on`]), so a completion on a
//! proof this store has not checked cannot be written. It writes every row
//! of the txid `completed` with the proof linked, and for each row that read
//! `failed` or `unfail` before the proof (both gave their coins back):
//!
//! - its inputs marked spent by it (they are, on chain), through the one
//!   recovery of a failed transaction's inputs
//!   (`abort_recovery::remark_inputs_spent_on`): each row at an input
//!   outpoint still free, or consumed with no spender recorded, becomes
//!   spent by its owner's own row of the txid;
//! - its own outputs that nothing spent spendable again (counted);
//! - the cause on the request's history (`provenOverFailed`, the rows).
//!
//! Another action of the wallet that spends one of its inputs has lost to the
//! proof. One on its way (`unsigned`, `unprocessed`, `sending`, `unproven`) ends
//! in the same write with what is built on it ([`end_what_it_beats_on`]), but
//! where a block holds that one too, on its own checked proof
//! ([`held_by_a_block_on`]). Of any other, a `nosend` one among them, the proven
//! txid is queued on its request as a competitor (`competitorsQueued`): the
//! caller of a `nosend` one aborts it, and the proof pass asks about the rest.
//!
//! NO PAYMENT IS COMPLETED WHILE ANOTHER `completed` ONE OF THE STORE SPENDS A
//! COIN IT SPENDS ([`Completion::Waits`]): of two proofs of one coin one is no
//! longer in the chain, and only the headers say which. No word moves; the proof
//! stays kept, and the proof pass, which finds the two by their rows, asks the
//! headers outside any write (`StorageSqlx::settle_proofs_of_one_coin`). A merge
//! of another store's rows writes the words that store wrote, and is not here.
//!
//! Every completion, a `failed` row or none, then tells `contested_change`
//! (`record_standing_on`): the change of whatever shares a coin with it is
//! withheld, and what it is built on is shown to be in the chain.
//!
//! The coins of a row that ended are read from the store's own copy of the
//! transaction that hashes to the txid (`abort_recovery::
//! held_transaction_on`). With no such copy the row stays as it is and the
//! proof is kept ([`Completion::NoBytes`]: no row, no coin and no request
//! moves). A row that did not fail holds its coins already: the proof alone
//! completes it, whatever bytes are held.

use std::collections::HashSet;

use sqlx::SqliteConnection;

use super::storage_sqlx::StorageSqlx;
use crate::Result;

/// A stored proof whose root this store checked: the `proven_txs` row
/// `proven_tx_id` of `txid`, whose stored path computes a root that
/// `proof_root_checks` records at its height (the definition of a checked
/// row, `proof_root_checks::stored_proof_checked_on`). Made only by
/// [`CheckedProof::read_on`], on the write that completes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CheckedProof {
    txid: String,
    proven_tx_id: i64,
    height: u32,
    /// The bytes the row holds.
    raw_tx: Vec<u8>,
}

impl CheckedProof {
    /// Read, on the caller's write, whether the proof row `proven_tx_id` of
    /// `txid` is one this store checked. `None`: no such row, a path that
    /// does not parse, or no root-check record for the root its path
    /// computes.
    pub(crate) async fn read_on(
        conn: &mut SqliteConnection,
        txid: &str,
        proven_tx_id: i64,
    ) -> Result<Option<Self>> {
        let row: Option<(Vec<u8>, Vec<u8>)> = sqlx::query_as(
            "SELECT merkle_path, COALESCE(raw_tx, x'') FROM proven_txs WHERE proven_tx_id = ? AND txid = ?",
        )
        .bind(proven_tx_id)
        .bind(txid)
        .fetch_optional(&mut *conn)
        .await?;
        let Some((path, raw_tx)) = row else {
            return Ok(None);
        };
        let Ok(path) = bsv_rs::transaction::MerklePath::from_binary(&path) else {
            return Ok(None);
        };
        let checked = super::proof_root_checks::stored_proof_checked_on(
            &mut *conn,
            txid,
            &path,
            Some(&raw_tx),
        )
        .await?;
        Ok(checked.then(|| Self {
            txid: txid.to_string(),
            proven_tx_id,
            height: path.block_height,
            raw_tx,
        }))
    }

    /// The other payments of the store that are `completed` and spend a coin
    /// this one spends, by txid; `None` where the store holds no bytes of it that
    /// say what it spends.
    pub(crate) async fn completed_rivals_on(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<Option<Vec<String>>> {
        let tx = match super::abort_recovery::transaction_of(&self.txid, &self.raw_tx) {
            Some(tx) => Some(tx),
            None => super::abort_recovery::held_transaction_on(conn, &self.txid).await?,
        };
        match tx.map(|tx| super::spends::coins_of(&tx)).transpose()? {
            Some(Some(coins)) => {
                let rivals = super::spends::completed_at(conn, &coins, &self.txid).await?;
                Ok(Some(rivals))
            }
            _ => Ok(None),
        }
    }
}

/// What a checked proof made of its transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Completion {
    /// Its rows are completed, but one that failed with no such copy: this
    /// many by this write, none where each was already.
    Completed(usize),
    /// Every row of it failed and the store holds no copy of it that
    /// hashes to its txid: the proof is kept, and nothing else is written.
    NoBytes,
    /// Another payment of the store that spends a coin of it is `completed`:
    /// the proof is kept, and nothing else is written.
    Waits,
    /// The stored row is not the proof that was checked; nothing written.
    NotTheOneChecked,
}

/// THE ONE COMPLETION OF A PROOF A CALLER HAS CHECKED AND STORED, on its
/// write: every row of `txid` and its request, whatever they read.
pub(crate) async fn complete_stored_on(
    storage: &StorageSqlx,
    conn: &mut SqliteConnection,
    txid: &str,
    proven_tx_id: i64,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Completion> {
    let Some(proof) = CheckedProof::read_on(conn, txid, proven_tx_id).await? else {
        return Ok(Completion::NotTheOneChecked);
    };
    let completion = complete_on_proof(storage, conn, &proof, now).await?;
    if let Completion::Completed(_) = completion {
        sqlx::query(
            "UPDATE proven_tx_reqs SET status = 'completed', proven_tx_id = ?1, updated_at = ?2 \
             WHERE txid = ?3 AND NOT (status = 'completed' AND proven_tx_id IS ?1)",
        )
        .bind(proven_tx_id)
        .bind(now)
        .bind(txid)
        .execute(&mut *conn)
        .await?;
    }
    Ok(completion)
}

/// THE COMPLETION OF A CHECKED PROOF, on the caller's write (see the
/// module): every row of the proof's txid `completed` with the proof
/// linked, a `failed` one where the store holds the transaction's own bytes.
pub(crate) async fn complete_on_proof(
    storage: &StorageSqlx,
    conn: &mut SqliteConnection,
    proof: &CheckedProof,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Completion> {
    let txid = proof.txid.as_str();
    let proven_tx_id = proof.proven_tx_id;
    // In the read of the rows, whether anything else touches the coins it
    // spends: an ordinary payment's completion has nothing to tell.
    let coins = match super::abort_recovery::transaction_of(txid, &proof.raw_tx) {
        Some(tx) => super::spends::coins_of(&tx)?,
        None => None,
    };
    let touched = match coins {
        Some(_) => super::spends::TOUCHED,
        None => "1",
    };
    let rows: Vec<(i64, String, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT transaction_id, status, {touched} AS touched FROM transactions \
         WHERE txid = +?3 ORDER BY transaction_id"
    )))
    .bind(coins.as_deref())
    .bind(txid.to_ascii_lowercase())
    .bind(txid)
    .fetch_all(&mut *conn)
    .await?;
    let touched = rows.iter().any(|(_, _, touched)| *touched);
    // One with no row here yet (a payment coming in) is asked about too.
    let completes = rows.is_empty() || rows.iter().any(|(_, word, _)| word != "completed");
    if completes && (touched || rows.is_empty()) {
        let rivals = proof.completed_rivals_on(conn).await?.unwrap_or_default();
        if !rivals.is_empty() {
            tracing::warn!(
                txid = %txid,
                rivals = ?rivals,
                marker = "proof_kept_beside_a_completed_payment",
                "a checked proof is kept and completes nothing: a completed payment spends a coin of it; the proof pass asks the headers which of the two they hold"
            );
            // That its proof was checked may withhold or offer what stands.
            super::contested_change::record_standing_on(conn, txid, now).await?;
            return Ok(Completion::Waits);
        }
    }
    let ended = |word: &str| matches!(word, "failed" | "unfail");
    let live = rows.iter().any(|(_, word, _)| !ended(word));
    let mut failed: Vec<i64> = rows
        .into_iter()
        .filter_map(|(id, word, _)| ended(&word).then_some(id))
        .collect();
    // What a `failed` row spends and pays is read from the transaction's own
    // bytes, and from no others.
    let mut but_failed = "";
    if !failed.is_empty()
        && super::abort_recovery::held_transaction_on(conn, txid)
            .await?
            .is_none()
    {
        tracing::warn!(
            txid = %txid,
            rows = ?failed,
            marker = "proof_kept_without_bytes",
            "a checked proof is kept and completes no failed row: the store holds no copy of the transaction that hashes to its txid"
        );
        if !live {
            return Ok(Completion::NoBytes);
        }
        failed.clear();
        but_failed = "AND status NOT IN ('failed', 'unfail')";
    }
    // A row that is completed on this proof is not written again.
    let written = sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE transactions SET status = 'completed', proven_tx_id = ?1, updated_at = ?2 \
         WHERE txid = ?3 AND NOT (status = 'completed' AND proven_tx_id IS ?1) {but_failed}"
    )))
    .bind(proven_tx_id)
    .bind(now)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    let completed =
        Completion::Completed(usize::try_from(written.rows_affected()).unwrap_or(usize::MAX));
    if failed.is_empty() {
        if touched {
            end_what_it_beats_on(storage, conn, proof, coins, now).await?;
            super::contested_change::record_standing_on(conn, txid, now).await?;
        }
        return Ok(completed);
    }
    super::end_record::brought_back_on(conn, &failed, now).await?;
    let marked = super::abort_recovery::remark_inputs_spent_on(conn, txid, &[], now).await?;
    let mut losers = end_what_it_beats_on(storage, conn, proof, coins, now).await?;
    if marked {
        for loser in losers_of(conn, txid).await? {
            queue_competitor_on(conn, &loser, txid).await?;
            losers.push(loser);
        }
    }
    for transaction_id in &failed {
        super::abort_recovery::open_own_outputs(conn, *transaction_id, None, now).await?;
    }
    super::contested_change::record_standing_on(conn, txid, now).await?;
    super::abort_recovery::note_request_on(
        conn,
        txid,
        serde_json::json!({
            "what": "provenOverFailed",
            "when": now.to_rfc3339(),
            "transactionIds": failed,
            "inputsMarked": marked,
            "losers": losers,
        }),
    )
    .await?;
    tracing::warn!(
        txid = %txid,
        rows = ?failed,
        losers = ?losers,
        marker = "proven_over_failed",
        "a checked proof completes a failed row: its inputs marked spent by it, its outputs counted"
    );
    Ok(completed)
}

/// WHAT THE COMPLETION BEATS, ended in the same write: every action of the
/// wallet that spends a coin the proven transaction spends, `unsigned`,
/// `unprocessed`, `sending` or `unproven`, by the road of a checked proof of a
/// competing spend (`StorageSqlx::end_beaten_on`): its request `doubleSpend`,
/// what is built on it ended with it, the coins the proof spends marked lost,
/// no provider asked and none told it is posted. The coins it held beside them
/// stay locked and the locked-input re-check takes them up at its next pass.
///
/// Left as it is: one its caller keeps (`nosend`, `nonfinal`), whose abort is
/// theirs; a received one, which `beaten.rs` ends; one a block holds too
/// ([`held_by_a_block_on`]), the proof queued on its request for the proof pass
/// to ask about; and all of them on a block the proof gate has not let
/// through. Answers the txids of those ended.
async fn end_what_it_beats_on(
    storage: &StorageSqlx,
    conn: &mut SqliteConnection,
    proof: &CheckedProof,
    coins: Option<String>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Vec<String>> {
    let txid = proof.txid.as_str();
    let coins = match coins {
        Some(coins) => Some(coins),
        None => match super::abort_recovery::held_transaction_on(conn, txid).await? {
            Some(tx) => super::spends::coins_of(&tx)?,
            None => None,
        },
    };
    let Some(coins) = coins else {
        return Ok(Vec::new());
    };
    let beaten = super::spends::on_their_way_at(conn, &coins, txid).await?;
    if beaten.is_empty() || proof.height > super::monitor_state::read_proof_gate_on(conn).await? {
        return Ok(Vec::new());
    }
    let ids: Vec<i64> = beaten.iter().map(|(id, _)| *id).collect();
    let mined = held_by_a_block_on(conn, &ids).await?;
    let (left, beaten): (Vec<_>, Vec<_>) =
        beaten.into_iter().partition(|(id, _)| mined.contains(id));
    // The next proof pass asks which of the two the headers hold.
    for left in left.iter().filter_map(|(_, txid)| txid.as_ref()) {
        queue_competitor_on(conn, left, txid).await?;
    }
    let ids: Vec<i64> = beaten.iter().map(|(id, _)| *id).collect();
    let mut txids: Vec<String> = beaten.into_iter().filter_map(|(_, txid)| txid).collect();
    txids.sort();
    txids.dedup();
    if ids.is_empty() {
        return Ok(txids);
    }
    sqlx::query(
        "UPDATE proven_tx_reqs SET status = 'doubleSpend', updated_at = ? \
         WHERE txid IN (SELECT value FROM json_each(?)) AND status <> 'completed'",
    )
    .bind(now)
    .bind(serde_json::to_string(&txids)?)
    .execute(&mut *conn)
    .await?;
    storage
        .end_beaten_on(conn, &ids, (txid, proof.height), now)
        .await?;
    let ended: Vec<&str> = txids.iter().map(String::as_str).collect();
    super::broadcast_seen::network_rejects_on(conn, &ended).await?;
    tracing::warn!(
        txid = %txid,
        ended = ?txids,
        rows = ?ids,
        marker = "ended_by_a_completed_payment",
        "a checked proof completes a payment: each later one that spends a coin of it ends in the same write"
    );
    Ok(txids)
}

/// Which of `ids` a block holds, on a proof this store checked of it or of
/// something built on it: completed, or kept and not completed yet, or waiting
/// for its block to age (`beaten::proof_checked`). Two proofs of one coin cannot
/// both stand: the headers take one of them back, and no write that has asked
/// them nothing ends a payment for it.
async fn held_by_a_block_on(conn: &mut SqliteConnection, ids: &[i64]) -> Result<HashSet<i64>> {
    let line = super::spends::built_on(conn, ids).await?;
    let members: Vec<i64> = line.members.keys().copied().collect();
    let sql = format!(
        "SELECT t.transaction_id FROM json_each(?) m \
           CROSS JOIN transactions t ON t.transaction_id = m.value \
         WHERE t.txid IS NOT NULL AND {}",
        super::beaten::proof_checked("t.txid")
    );
    let checked: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(serde_json::to_string(&members)?)
        .fetch_all(&mut *conn)
        .await?;
    Ok(line.with_what_it_is_built_on(line.shown().into_iter().chain(checked)))
}

/// Every other transaction the store records as spending one of `txid`'s
/// input outpoints (read from the store's copy that hashes to `txid`), not
/// itself ended: the losers of the proven conflict.
pub(crate) async fn losers_of(conn: &mut SqliteConnection, txid: &str) -> Result<Vec<String>> {
    let Some(tx) = super::abort_recovery::held_transaction_on(conn, txid).await? else {
        return Ok(Vec::new());
    };
    let mut losers: Vec<String> = Vec::new();
    for (source_txid, vout) in super::internalize_action::extract_input_outpoints(&tx) {
        let found: Vec<String> = sqlx::query_scalar(
            "SELECT t.txid FROM outputs o JOIN transactions t ON t.transaction_id = o.spent_by \
             WHERE lower(o.txid) = lower(?) AND o.vout = ? AND t.txid <> ? \
               AND t.status NOT IN ('failed', 'completed')",
        )
        .bind(&source_txid)
        .bind(i64::from(vout))
        .bind(txid)
        .fetch_all(&mut *conn)
        .await?;
        for loser in found {
            if !losers.contains(&loser) {
                losers.push(loser);
            }
        }
    }
    Ok(losers)
}

/// Queue `proven` as a competitor on `loser`'s request (`competitorsQueued`,
/// which the competitor proof ask reads; a competitor not yet proven stays
/// queued and is asked again at each pass).
pub(crate) async fn queue_competitor_on(
    conn: &mut SqliteConnection,
    loser: &str,
    proven: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE proven_tx_reqs SET history = json_set( \
           CASE WHEN json_valid(history) AND json_type(history) = 'object' THEN history ELSE '{}' END, \
           '$.competitorsQueued', \
           json((SELECT json_group_array(value) FROM ( \
             SELECT value FROM json_each(COALESCE(json_extract( \
               CASE WHEN json_valid(history) THEN history ELSE '{}' END, '$.competitorsQueued'), '[]')) \
             UNION SELECT lower(?2))))) \
         WHERE txid = ?1",
    )
    .bind(loser)
    .bind(proven)
    .execute(&mut *conn)
    .await?;
    Ok(())
}
