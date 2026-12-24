//! No coin is offered that a pending transaction of its user's spends,
//! whichever came first.

use sqlx::SqliteConnection;

use crate::error::{Error, Result};
use crate::storage::sqlx::competitor_proof::outpoint_bytes;
use crate::storage::sqlx::stored_spenders::bytes_spend;

/// The 36 bytes an input carries for `outpoint`.
fn needle_of(outpoint: &(String, u32)) -> Result<Vec<u8>> {
    outpoint_bytes(outpoint).ok_or_else(|| {
        Error::ValidationError(format!("txid {} is not 32 bytes of hex", outpoint.0))
    })
}

/// The user's transactions that stand and are not yet completed, other than
/// one, whose bytes carry an outpoint's 36 or a txid's 32. The words are
/// listed, and the order's `+` keeps the row ids from being walked instead,
/// so that the index on `status` answers: the read grows with what is
/// pending, not with what is finished.
pub(in crate::storage::sqlx) const PENDING_CARRYING: &str =
    "SELECT t.transaction_id, COALESCE(NULLIF(t.raw_tx, X''), p.raw_tx) FROM transactions t \
     LEFT JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id \
     WHERE t.status IN ('unprocessed', 'sending', 'unproven', 'unsigned', 'nosend', \
                        'nonfinal', 'unfail') \
       AND t.user_id = ? AND t.transaction_id <> ? \
       AND instr(COALESCE(NULLIF(t.raw_tx, X''), p.raw_tx), ?) > 0 \
     ORDER BY +t.transaction_id";

/// Whether a pending transaction of the user's (neither `failed` nor
/// `completed`), other than `action`, spends `outpoint` by its bytes. Bytes
/// that carry the outpoint and do not parse cannot be ruled out and count as
/// a spend. A coin a `completed` transaction spent is not looked for, as in
/// [`close_spent_coins`].
pub(in crate::storage::sqlx) async fn another_spends(
    conn: &mut SqliteConnection,
    (user_id, action): (i64, i64),
    outpoint: &(String, u32),
) -> Result<bool> {
    let candidates: Vec<(i64, Vec<u8>)> = sqlx::query_as(PENDING_CARRYING)
        .bind(user_id)
        .bind(action)
        .bind(needle_of(outpoint)?)
        .fetch_all(&mut *conn)
        .await?;
    Ok(candidates
        .iter()
        .any(|(_, raw)| bytes_spend(raw, outpoint) != Some(false)))
}

/// Closes each free coin of `transaction_id`, the user's own row of `txid`,
/// that another transaction of the user's which is pending (neither `failed`
/// nor `completed`) spends by its bytes, that one its spender: the coins the
/// receive door writes and those a signature gives their outpoint, in the same
/// write. One read, whatever the number of coins. A coin a `completed`
/// transaction spent is not looked for.
pub(in crate::storage::sqlx) async fn close_spent_coins(
    conn: &mut SqliteConnection,
    (user_id, transaction_id): (i64, i64),
    txid: &str,
) -> Result<()> {
    let needle = needle_of(&(txid.to_ascii_lowercase(), 0))?;
    let spenders: Vec<(i64, Vec<u8>)> = sqlx::query_as(PENDING_CARRYING)
        .bind(user_id)
        .bind(transaction_id)
        .bind(&needle[..32])
        .fetch_all(&mut *conn)
        .await?;
    if spenders.is_empty() {
        return Ok(());
    }
    let coins: Vec<(i64, u32)> = sqlx::query_as(
        "SELECT output_id, vout FROM outputs \
         WHERE transaction_id = ? AND user_id = ? AND spendable = 1 AND spent_by IS NULL",
    )
    .bind(transaction_id)
    .bind(user_id)
    .fetch_all(&mut *conn)
    .await?;
    for (output_id, vout) in coins {
        let outpoint = (txid.to_ascii_lowercase(), vout);
        let needle = needle_of(&outpoint)?;
        let spender = spenders.iter().find(|(_, raw)| {
            raw.windows(36).any(|w| w == needle.as_slice())
                && bytes_spend(raw, &outpoint) != Some(false)
        });
        let Some((spender, _)) = spender else {
            continue;
        };
        sqlx::query(
            "UPDATE outputs SET spendable = 0, spent_by = ?, updated_at = ? WHERE output_id = ?",
        )
        .bind(spender)
        .bind(chrono::Utc::now())
        .bind(output_id)
        .execute(&mut *conn)
        .await?;
        tracing::info!(
            "output {txid}:{vout} is spent by transaction {spender} of its user, stored closed"
        );
    }
    Ok(())
}
