//! A CHECKED PROOF COMPLETES EVERY ROW OF ITS TXID IN THE STORE, A
//! `failed` ONE INCLUDED (the keeper's readings 19 and 20 of section 30).
//!
//! The proof is evidence; no word stands against it. A proof its caller has
//! checked and stored completes through one function,
//! [`complete_stored_on`]: the proof path (`ingest_merkle_proof`, which the
//! daily task of `nosend` requests, the stream and a host's push reach),
//! `internalizeAction` naming a transaction the store holds, and the create
//! door's broadcast with a proof in hand. It writes the request and calls
//! [`complete_on_proof`], which the status review's check 3 calls itself.
//! That is written only with a [`CheckedProof`]: the one value that names a
//! stored proof whose root this store checked, made by reading the root-check
//! record in that write ([`CheckedProof::read_on`]), so a completion on a
//! proof this store has not checked cannot be written. It writes every row
//! of the txid `completed` with the proof linked, and for each row that read
//! `failed` before the proof:
//!
//! - its inputs marked spent by it (they are, on chain), through the one
//!   recovery of a failed transaction's inputs
//!   (`abort_recovery::remark_inputs_spent_on`): each row at an input
//!   outpoint still free, or consumed with no spender recorded, becomes
//!   spent by its owner's own row of the txid;
//! - an input another action of the wallet spent meanwhile stays with that
//!   action, which is the loser of a proven conflict: the proven txid is
//!   queued on that action's request as a competitor (`competitorsQueued`),
//!   so the competitor proof ask (`ask_queued_competitor_proofs`) retires it
//!   on this proof through the release rule, the existing conflicted path;
//! - its own outputs that nothing spent spendable again (counted);
//! - the cause on the request's history (`provenOverFailed`, the rows).
//!
//! Every completion, a `failed` row or none, then tells `contested_change`
//! (`record_standing_on`): the change of whatever shares a coin with it is
//! withheld, and what it is built on is shown to be in the chain.
//!
//! A `failed` row's coins are read from the store's own copy of the
//! transaction that hashes to the txid (`abort_recovery::
//! held_transaction_on`). With no such copy the row stays `failed` and the
//! proof is kept ([`Completion::NoBytes`]: no row, no coin and no request
//! moves). A row that did not fail holds its coins already: the proof alone
//! completes it, whatever bytes are held.

use sqlx::SqliteConnection;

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
            raw_tx,
        }))
    }
}

/// What a checked proof made of its transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Completion {
    /// Its rows are completed.
    Completed,
    /// Every row of it failed and the store holds no copy of it that
    /// hashes to its txid: the proof is kept, and nothing else is written.
    NoBytes,
    /// The stored row is not the proof that was checked; nothing written.
    NotTheOneChecked,
}

/// THE ONE COMPLETION OF A PROOF A CALLER HAS CHECKED AND STORED, on its
/// write: every row of `txid` and its request, whatever they read.
pub(crate) async fn complete_stored_on(
    conn: &mut SqliteConnection,
    txid: &str,
    proven_tx_id: i64,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Completion> {
    let Some(proof) = CheckedProof::read_on(conn, txid, proven_tx_id).await? else {
        return Ok(Completion::NotTheOneChecked);
    };
    let completion = complete_on_proof(conn, &proof, now).await?;
    if completion == Completion::Completed {
        sqlx::query(
            "UPDATE proven_tx_reqs SET status = 'completed', proven_tx_id = ?, updated_at = ? WHERE txid = ?",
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
    let rows: Vec<(i64, bool, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT transaction_id, status IN ('failed', 'unfail'), {touched} AS touched FROM transactions \
         WHERE txid = +?3 ORDER BY transaction_id"
    )))
    .bind(coins)
    .bind(txid.to_ascii_lowercase())
    .bind(txid)
    .fetch_all(&mut *conn)
    .await?;
    let touched = rows.iter().any(|(_, _, touched)| *touched);
    let live = rows.iter().any(|(_, ended, _)| !ended);
    let mut failed: Vec<i64> = rows
        .into_iter()
        .filter_map(|(id, ended, _)| ended.then_some(id))
        .collect();
    // What a `failed` row spends and pays is read from the transaction's own
    // bytes, and from no others.
    let mut rows = "WHERE txid = ?";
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
        rows = "WHERE txid = ? AND status NOT IN ('failed', 'unfail')";
    }
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE transactions SET status = 'completed', proven_tx_id = ?, updated_at = ? {rows}"
    )))
    .bind(proven_tx_id)
    .bind(now)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    if failed.is_empty() {
        if touched {
            super::contested_change::record_standing_on(conn, txid, now).await?;
        }
        return Ok(Completion::Completed);
    }
    super::end_record::brought_back_on(conn, &failed, now).await?;
    let marked = super::abort_recovery::remark_inputs_spent_on(conn, txid, &[], now).await?;
    let losers = if marked {
        losers_of(conn, txid).await?
    } else {
        Vec::new()
    };
    for loser in &losers {
        queue_competitor_on(conn, loser, txid).await?;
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
    Ok(Completion::Completed)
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
