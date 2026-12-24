use crate::error::{Error, Result};
use crate::txid_text::BeefText;
use bsv_rs::primitives::encoding::Reader;
use bsv_rs::transaction::{Beef, Transaction};
use bsv_rs::Txid;
use sqlx::sqlite::SqliteConnection;
use sqlx::Row;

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

/// Whose words and whose bytes a BEEF is built from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::storage::sqlx) enum Whose {
    /// An answer to this user: the user's rows, and the request of a txid
    /// the user has a row of. What only another user holds is not known.
    Answer(i64),
    /// The post of a payment this user makes: the word is the user's row's
    /// alone, the bytes the user's, the request's or another user's.
    Payment(i64),
    /// The store's own work where no user pays: every row, a transaction
    /// `failed` where each row of it is.
    Store,
}

impl Whose {
    /// The answer to `user`, or with none the store's own work.
    pub(in crate::storage::sqlx) fn answer(user: Option<i64>) -> Self {
        user.map_or(Self::Store, Self::Answer)
    }

    /// The user whose rows are read first and give the word.
    const fn user(self) -> Option<i64> {
        match self {
            Self::Answer(user) | Self::Payment(user) => Some(user),
            Self::Store => None,
        }
    }
}

/// A stored copy: the raw bytes and the BEEF beside them.
type StoredCopy = (Option<Vec<u8>>, Option<Vec<u8>>);

/// The copies in the other users' rows of `txid`, for a payment's post.
async fn other_copies(
    conn: &mut SqliteConnection,
    user: i64,
    txid: &str,
) -> Result<Vec<StoredCopy>> {
    let sql = "SELECT raw_tx, input_beef FROM transactions WHERE txid = ? AND user_id <> ?";
    let query = sqlx::query_as(sql).bind(txid).bind(user);
    Ok(query.fetch_all(&mut *conn).await?)
}

/// The copy in the request of `txid`, where `whose` may read it. A user
/// holds a txid in whichever case the user's row has it.
async fn request_copy(
    conn: &mut SqliteConnection,
    whose: Whose,
    txid: &str,
) -> Result<Option<StoredCopy>> {
    let answered = match whose {
        Whose::Answer(user) => Some(user),
        Whose::Payment(_) | Whose::Store => None,
    };
    Ok(sqlx::query_as(
        r#"
        SELECT raw_tx, input_beef
        FROM proven_tx_reqs
        WHERE txid = ?1
          AND (?2 IS NULL OR EXISTS
               (SELECT 1 FROM transactions WHERE txid IN (?1, upper(?1)) AND user_id = ?2))
        "#,
    )
    .bind(txid)
    .bind(answered)
    .fetch_optional(&mut *conn)
    .await?)
}

/// `txid`'s entry in a stored BEEF, with the path it carries of it. The
/// entry's own bytes, never re-serialized: that can change a non-standard
/// script (PushDrop etc.).
fn beef_entry(txid: &str, input_beef: &[u8]) -> Result<Option<BeefTxData>> {
    let Ok(beef) = Beef::from_binary(input_beef) else {
        return Ok(None);
    };
    let Some(raw) = beef.find_txid_text(txid).and_then(|tx| tx.raw_tx()) else {
        return Ok(None);
    };
    let bump = beef.find_bump_text(txid);
    Ok(Some(BeefTxData {
        raw_tx: raw.to_vec(),
        merkle_path: bump.map(|bump| bump.to_binary()).transpose()?,
    }))
}

/// Fetches transaction raw bytes and merkle proof from storage.
///
/// The sources, in order:
/// 1. `proven_txs`: transactions with confirmed merkle proofs;
/// 2. `transactions`, the rows of the user of `whose` (every row for the
///    store's own work): the entry of the row's `input_beef`, else its
///    `raw_tx`;
/// 3. `proven_tx_reqs`, read the same way;
/// 4. for a payment's post, the other users' rows of `transactions`.
///
/// Even without merkle proofs, a valid BEEF for spending is built by
/// chaining raw transactions: `input_beef` holds the complete BEEF given to
/// `internalize_action`, with all the ancestors SPV needs.
///
/// Beside other users bytes serve under `txid` only where they hash to it. A row or a request
/// may hold others (a sync writes `raw_tx` as its reader sent it), so each
/// copy is hashed; the next source answers for one that is not `txid`'s.
/// With none that is, an answer and the store's own work take the first copy
/// held, which the reader of the BEEF refuses, and a post has none.
///
/// A transaction held as `failed` with no proof is refused
/// (`Error::FailedAncestor`): its bytes never enter a BEEF, so nothing
/// built on a dead lineage is assembled or broadcast (bsv-wallet-toolbox-rs
/// #42 point 4). The word is the user's of `whose`: what another user gave
/// up stops nothing of this one's. A proof in `proven_txs` outranks the
/// word, except the row of a 64-byte transaction, which no path proves.
///
/// # Returns
/// * `Ok(Some(BeefTxData))` - Transaction data if found
/// * `Ok(None)` - If transaction not found in any table
/// * `Err(Error::FailedAncestor)` - If the transaction is `failed` here
pub(in crate::storage::sqlx) async fn get_tx_with_proof(
    conn: &mut SqliteConnection,
    whose: Whose,
    txid: &str,
) -> Result<Option<BeefTxData>> {
    // In a store of one user a row's bytes are taken as they stand.
    let several = super::super::storage_sqlx::holds_several_users_on(&mut *conn).await?;
    let serves = |raw: &[u8]| !several || crate::proof_leaf::hashes_to(raw, txid);
    let failed = || Error::FailedAncestor {
        txid: txid.to_string(),
    };
    let proven: Option<(Vec<u8>, Vec<u8>)> =
        sqlx::query_as("SELECT raw_tx, merkle_path FROM proven_txs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    if let Some((mut raw_tx, merkle_path)) = proven {
        // A held row of a 64-byte transaction is no proof (BRC-237,
        // `crate::proof_leaf`): it does not outrank the word `failed`.
        if !crate::proof_leaf::path_can_prove(&raw_tx)
            && reads_failed(&mut *conn, whose, txid).await?
        {
            return Err(failed());
        }
        if !serves(&raw_tx) {
            let copy = super::super::storage_sqlx::hashing_copy_on(&mut *conn, txid, None).await?;
            raw_tx = copy.map_or(raw_tx, |copy| copy.raw_tx);
        }
        return Ok(Some(BeefTxData {
            raw_tx,
            merkle_path: Some(merkle_path),
        }));
    }

    // The word, and the copies of the rows that carry it: one that is not
    // failed is read before a failed one.
    let rows = sqlx::query(
        r#"
        SELECT status, raw_tx, input_beef
        FROM transactions
        WHERE txid = ?1 AND (?2 IS NULL OR user_id = ?2)
        ORDER BY status = 'failed'
        "#,
    )
    .bind(txid)
    .bind(whose.user())
    .fetch_all(&mut *conn)
    .await?;
    if let Some(row) = rows.first() {
        if row.try_get::<String, _>("status")? == "failed" {
            return Err(failed());
        }
    }

    let mut unhashed = None;
    let mut take = |(raw_tx, input_beef): StoredCopy| -> Result<Option<BeefTxData>> {
        if let Some(entry) = input_beef.and_then(|b| beef_entry(txid, &b).transpose()) {
            return entry.map(Some);
        }
        match raw_tx {
            Some(raw_tx) if serves(&raw_tx) => Ok(Some(BeefTxData {
                raw_tx,
                merkle_path: None, // Unproven transaction
            })),
            other => {
                unhashed = unhashed.take().or(other);
                Ok(None)
            }
        }
    };
    for row in rows {
        let copy = (row.try_get("raw_tx")?, row.try_get("input_beef")?);
        if let Some(found) = take(copy)? {
            return Ok(Some(found));
        }
    }
    if let Some(copy) = request_copy(&mut *conn, whose, txid).await? {
        if let Some(found) = take(copy)? {
            return Ok(Some(found));
        }
    }
    if let Whose::Payment(user) = whose {
        for copy in other_copies(&mut *conn, user, txid).await? {
            if let Some(found) = take(copy)? {
                return Ok(Some(found));
            }
        }
        return Ok(None);
    }
    Ok(unhashed.map(|raw_tx| BeefTxData {
        raw_tx,
        merkle_path: None,
    }))
}

/// Does the user of `whose` (the store, where it names none) hold `txid` as
/// `failed`, with no row of it that is not?
async fn reads_failed(conn: &mut SqliteConnection, whose: Whose, txid: &str) -> Result<bool> {
    let status: Option<String> = sqlx::query_scalar(
        "SELECT status FROM transactions WHERE txid = ?1 AND (?2 IS NULL OR user_id = ?2) \
         ORDER BY status = 'failed' LIMIT 1",
    )
    .bind(txid)
    .bind(whose.user())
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
/// The sources are [`get_tx_with_proof`]'s 2 to 4, in that order; each entry
/// of a BEEF stands under the hash of its own bytes.
pub(in crate::storage::sqlx) async fn get_stored_beef(
    conn: &mut SqliteConnection,
    whose: Whose,
    txid: &str,
) -> Result<Option<Beef>> {
    let first = |copies: Vec<StoredCopy>| {
        let mut stored = copies.into_iter().filter_map(|(_, beef)| beef);
        stored.find_map(|bytes| Beef::from_binary(&bytes).ok())
    };
    let rows = sqlx::query_as(
        "SELECT NULL, input_beef FROM transactions \
         WHERE txid = ?1 AND (?2 IS NULL OR user_id = ?2)",
    )
    .bind(txid)
    .bind(whose.user())
    .fetch_all(&mut *conn)
    .await?;
    if let Some(beef) = first(rows) {
        return Ok(Some(beef));
    }
    let request = request_copy(&mut *conn, whose, txid).await?;
    if let Some(beef) = first(request.into_iter().collect()) {
        return Ok(Some(beef));
    }
    match whose {
        Whose::Payment(user) => Ok(first(other_copies(&mut *conn, user, txid).await?)),
        Whose::Answer(_) | Whose::Store => Ok(None),
    }
}
#[cfg(test)]
#[path = "tests/beef_storage.rs"]
mod tests;
