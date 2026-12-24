//! An abort in a store of several users: which stored words refuse it.

use sqlx::SqliteConnection;

use super::{cause_noted, has_checked_proof_on};
use crate::storage::sqlx::abort_action::{
    history_has_acceptance, memory_accepting_word, tracker_accepting_word,
};
use crate::storage::sqlx::held_receipts::checked_proof_condition;
use crate::Result;

/// Reads only stored words, including acceptance kept after a later refusal
/// replaced a provider's memory row. `sending` / `unsent` precede the post.
/// Each reader below asks one table, in the order written; the earliest
/// reader holding a word names the refusal. `own` is the one row an abort
/// ends: of the transaction rows it reads that one alone, so what another
/// user's row reads is no word against it. A retire, which ends every
/// user's rows, names none and reads them all.
pub(in crate::storage::sqlx) async fn accepting_word_for(
    conn: &mut SqliteConnection,
    txid: &str,
    own: Option<i64>,
) -> Result<Option<String>> {
    if let Some(word) = transaction_accepting_word(conn, txid, own).await? {
        return Ok(Some(word));
    }
    if let Some(word) = request_accepting_word(conn, txid, own).await? {
        return Ok(Some(word));
    }
    if let Some(word) = memory_accepting_word(conn, txid).await? {
        return Ok(Some(word));
    }
    if let Some(word) = proof_accepting_word(conn, txid, own).await? {
        return Ok(Some(word));
    }
    tracker_accepting_word(conn, txid).await
}

/// The transaction's own status past the post, or a stored proof link: of
/// the row `own`, whose link counts once this store checked the proof, or of
/// any row of the txid.
async fn transaction_accepting_word(
    conn: &mut SqliteConnection,
    txid: &str,
    own: Option<i64>,
) -> Result<Option<String>> {
    let checked = checked_proof_condition("?1");
    let status: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT status FROM transactions WHERE txid = ?1 \
         AND (?2 IS NULL OR transaction_id = ?2) \
         AND (status IN ('unproven', 'completed') \
              OR (proven_tx_id IS NOT NULL AND (?2 IS NULL OR {checked}))) LIMIT 1"
    )))
    .bind(txid)
    .bind(own)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(status.map(|status| format!("transaction status '{status}' or a stored proof link")))
}

/// The proof request past the post, or an acceptance in its post history.
/// `unfail` is the unfail task finding a merkle path for a failed request:
/// the strongest word (the keeper, #165). A path stored as a proof is read
/// by `proof_accepting_word` whatever the request's label says.
///
/// For the abort of the row `own` a proof link counts once this store checked
/// the proof.
async fn request_accepting_word(
    conn: &mut SqliteConnection,
    txid: &str,
    own: Option<i64>,
) -> Result<Option<String>> {
    let req: Option<(String, String, Option<i64>)> =
        sqlx::query_as("SELECT status, history, proven_tx_id FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    let Some((status, history, proof)) = req else {
        return Ok(None);
    };
    let linked =
        proof.is_some() && (own.is_none() || has_checked_proof_on(&mut *conn, txid).await?);
    if matches!(
        status.as_str(),
        "unmined" | "callback" | "unconfirmed" | "completed" | "unfail"
    ) || linked
    {
        let cause = cause_noted(&history).filter(|_| status == "unmined");
        let cause = cause.map(|cause| format!(", {cause}")).unwrap_or_default();
        return Ok(Some(format!(
            "proof request past the post ('{status}'{cause})"
        )));
    }
    if serde_json::from_str::<serde_json::Value>(&history)
        .is_ok_and(|history| history_has_acceptance(&history, txid))
    {
        return Ok(Some("acceptance in the request's post history".to_string()));
    }
    Ok(None)
}

/// A stored merkle proof for the transaction: for the abort of the row `own`
/// one this store checked, for a retire any.
async fn proof_accepting_word(
    conn: &mut SqliteConnection,
    txid: &str,
    own: Option<i64>,
) -> Result<Option<String>> {
    if own.is_some() {
        let checked = has_checked_proof_on(&mut *conn, txid).await?;
        return Ok(checked.then(|| "a stored merkle proof".to_string()));
    }
    let proof: Option<i64> =
        sqlx::query_scalar("SELECT proven_tx_id FROM proven_txs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    Ok(proof.map(|_| "a stored merkle proof".to_string()))
}
