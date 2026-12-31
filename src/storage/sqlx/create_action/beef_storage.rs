use crate::error::{Error, Result};
use crate::storage::sqlx::stored_rows::get;
use crate::storage::sqlx::unread_bytes::bytes_of_on;
use crate::txid_text::BeefText;
use bsv_rs::primitives::encoding::Reader;
use bsv_rs::transaction::{Beef, Transaction};
use bsv_rs::Txid;
use sqlx::sqlite::SqliteConnection;

// =============================================================================
// BEEF Construction
// =============================================================================

/// Data for a transaction to include in BEEF.
pub(in crate::storage::sqlx) struct BeefTxData {
    pub(in crate::storage::sqlx) raw_tx: Vec<u8>,
    pub(in crate::storage::sqlx) merkle_path: Option<Vec<u8>>,
}

/// The txids `raw_tx` spends from, in input order, a coinbase input's (all
/// zeros) left out. The bytes are read by `bsv-rs`'s own reader, which takes
/// exactly one transaction: any other bytes are an error, not an empty list.
pub(in crate::storage::sqlx) fn parse_input_txids(raw_tx: &[u8]) -> Result<Vec<String>> {
    const COINBASE: [u8; 32] = [0; 32];
    let scripts = Transaction::parse_script_offsets(raw_tx)?;

    // Past the version and the count: the first input. Each next one follows
    // the script and the sequence of the one before it.
    let mut reader = Reader::new(raw_tx);
    reader.read_u32_le()?;
    reader.read_var_int()?;

    let mut txids = Vec::new();
    for script in &scripts.inputs {
        let mut txid = [0u8; 32];
        txid.copy_from_slice(reader.read_bytes(32)?);
        reader.read_u32_le()?;
        reader.read_var_int()?;
        reader.read_bytes(script.length)?;
        reader.read_u32_le()?;
        if txid != COINBASE {
            txids.push(Txid::from_wire_bytes(txid).to_string());
        }
    }
    Ok(txids)
}

/// The bytes the store holds for `txid`, and its merkle path where it has one.
///
/// Read in this order: the proof's row (`proven_txs`), the action's row
/// (`transactions`: the bundle kept with it, then its bytes), the request's row
/// (`proven_tx_reqs`, the same). An entry of a bundle is named by the hash of
/// its own bytes; a row's bytes are taken only where they hash to `txid`, else
/// a right copy from any other row (`unread_bytes::bytes_of_on`). With no right
/// copy the transaction is not stored, whatever its rows hold.
///
/// A transaction this wallet holds as `failed` with no proof is refused
/// (`Error::FailedAncestor`): its bytes never enter a BEEF, so nothing
/// built on a dead lineage is assembled or broadcast (bsv-wallet-toolbox-rs
/// #42 point 4). A proof in `proven_txs` outranks the word, except the row
/// of a 64-byte transaction, which no path proves.
///
/// # Returns
/// * `Ok(Some(BeefTxData))` - the transaction is stored
/// * `Ok(None)` - it is not
/// * `Err(Error::FailedAncestor)` - it is `failed` here
pub(in crate::storage::sqlx) async fn get_tx_with_proof(
    conn: &mut SqliteConnection,
    txid: &str,
) -> Result<Option<BeefTxData>> {
    let failed_ancestor = || Error::FailedAncestor {
        txid: txid.to_string(),
    };
    let proven_row = sqlx::query("SELECT raw_tx, merkle_path FROM proven_txs WHERE txid = ?")
        .bind(txid)
        .fetch_optional(&mut *conn)
        .await?;
    // The path of a proof whose transaction no row holds the bytes of: a bundle
    // kept with one of them still may.
    let mut proof = None;
    let mut failed = false;
    if let Some(row) = proven_row {
        let merkle_path: Vec<u8> = get(&row, "merkle_path")?;
        if let Some(raw_tx) = bytes_of_on(&mut *conn, txid, Some(get(&row, "raw_tx")?)).await? {
            // A held row of a 64-byte transaction is no proof (BRC-237,
            // `crate::proof_leaf`): it does not outrank the word `failed`.
            if !crate::proof_leaf::path_can_prove(&raw_tx) && reads_failed(&mut *conn, txid).await?
            {
                return Err(failed_ancestor());
            }
            return Ok(Some(BeefTxData {
                raw_tx,
                merkle_path: Some(merkle_path),
            }));
        }
        proof = Some(merkle_path);
    }

    // A row that is not failed is read before a failed one (the same txid
    // under two users).
    let tx_row = sqlx::query(
        "SELECT raw_tx, input_beef, status FROM transactions WHERE txid = ? \
         ORDER BY status = 'failed' LIMIT 1",
    )
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some(row) = &tx_row {
        failed = get::<String>(row, "status")? == "failed";
        if failed && proof.is_none() {
            return Err(failed_ancestor());
        }
        if let Some(held) = carried(get(row, "input_beef")?, txid, &proof)? {
            if failed && !crate::proof_leaf::path_can_prove(&held.raw_tx) {
                return Err(failed_ancestor());
            }
            return Ok(Some(held));
        }
        let raw_tx: Option<Vec<u8>> = get(row, "raw_tx")?;
        if let Some(raw_tx) = raw_tx.filter(|raw| crate::proof_leaf::hashes_to(raw, txid)) {
            return Ok(Some(BeefTxData {
                raw_tx,
                merkle_path: proof,
            }));
        }
    }

    let req_row = sqlx::query("SELECT raw_tx, input_beef FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_optional(&mut *conn)
        .await?;
    let mut read = None;
    if let Some(row) = &req_row {
        if let Some(held) = carried(get(row, "input_beef")?, txid, &proof)? {
            if failed && !crate::proof_leaf::path_can_prove(&held.raw_tx) {
                return Err(failed_ancestor());
            }
            return Ok(Some(held));
        }
        read = get(row, "raw_tx")?;
    }
    if tx_row.is_none() && req_row.is_none() {
        return Ok(None);
    }
    let held = bytes_of_on(&mut *conn, txid, read).await?;
    Ok(held.map(|raw_tx| BeefTxData {
        raw_tx,
        merkle_path: proof,
    }))
}

/// `txid` as the bundle kept with a row of it carries it: its bytes, and
/// `proof` or the bundle's own path of it. Its bytes are answered as they came:
/// writing the parsed transaction again can change a script's.
fn carried(
    bundle: Option<Vec<u8>>,
    txid: &str,
    proof: &Option<Vec<u8>>,
) -> Result<Option<BeefTxData>> {
    let Some(beef) = bundle.and_then(|bytes| Beef::from_binary(&bytes).ok()) else {
        return Ok(None);
    };
    let Some(raw) = beef.find_txid_text(txid).and_then(|tx| tx.raw_tx()) else {
        return Ok(None);
    };
    let merkle_path = match (proof, beef.find_bump_text(txid)) {
        (Some(path), _) => Some(path.clone()),
        (None, Some(bump)) => Some(bump.to_binary()?),
        (None, None) => None,
    };
    Ok(Some(BeefTxData {
        raw_tx: raw.to_vec(),
        merkle_path,
    }))
}

/// Does this store hold `txid` as `failed`, with no row of it that is not?
async fn reads_failed(conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
    let status: Option<String> = sqlx::query_scalar(
        "SELECT status FROM transactions WHERE txid = ? ORDER BY status = 'failed' LIMIT 1",
    )
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(status.as_deref() == Some("failed"))
}

/// Retrieves a stored BEEF for a transaction if available.
///
/// This is an optimization - instead of recursively fetching each ancestor,
/// we can merge an entire stored BEEF that already contains the full ancestor chain.
/// This matches the TypeScript approach where `input_beef` is stored and later
/// merged directly during BEEF construction.
///
/// # Arguments
/// * `storage` - The storage backend to query
/// * `txid` - The transaction ID (hex string)
///
/// # Returns
/// * `Ok(Some(Beef))` - Stored BEEF if available
/// * `Ok(None)` - If no stored BEEF found
pub(in crate::storage::sqlx) async fn get_stored_beef(
    conn: &mut SqliteConnection,
    txid: &str,
) -> Result<Option<Beef>> {
    // Try transactions table first
    let tx_row = sqlx::query(
        r#"
        SELECT input_beef
        FROM transactions
        WHERE txid = ?
        "#,
    )
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?;

    if let Some(row) = tx_row {
        let input_beef: Option<Vec<u8>> = get(&row, "input_beef")?;
        if let Some(beef_bytes) = input_beef {
            if let Ok(beef) = Beef::from_binary(&beef_bytes) {
                return Ok(Some(beef));
            }
        }
    }

    // Also try proven_tx_reqs table
    let req_row = sqlx::query(
        r#"
        SELECT input_beef
        FROM proven_tx_reqs
        WHERE txid = ?
        "#,
    )
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?;

    if let Some(row) = req_row {
        let input_beef: Option<Vec<u8>> = get(&row, "input_beef")?;
        if let Some(beef_bytes) = input_beef {
            if let Ok(beef) = Beef::from_binary(&beef_bytes) {
                return Ok(Some(beef));
            }
        }
    }

    Ok(None)
}
#[cfg(test)]
#[path = "tests/beef_storage.rs"]
mod tests;
