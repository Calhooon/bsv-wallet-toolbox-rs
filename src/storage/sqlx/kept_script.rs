//! An output's locking script, whole, whatever its length (#997).
//!
//! `processAction` keeps a script longer than the store's `max_output_script`
//! (10,000 bytes by default) out of the output's row, which then holds only
//! its place, `script_offset` and `script_length`, in the transaction's bytes.
//! This is the one place that reads such a script back; every reader of a
//! row's script calls it. A row that holds its script costs no read here.
//!
//! The bytes are the store's own copy that hashes to the txid
//! ([`hashing_copy_on`]), as every other read of a held transaction.

use super::storage_sqlx::hashing_copy_on;
use super::StorageSqlx;
use crate::error::{Error, Result};
use sqlx::sqlite::SqliteConnection;

/// What the store keeps of the script of an output whose row holds none.
pub(super) enum KeptScript {
    Whole(Vec<u8>),
    /// The output's transaction is not signed yet, so it has no bytes and a
    /// change output of it has no script.
    NotSigned,
    /// The output (`txid.vout`) whose script the store does not hold: its row
    /// has no place for it, or no held copy of the transaction reaches there.
    NotHeld(String),
}

/// Reads scripts back for a run of rows. It keeps the bytes of the
/// transaction it read last: the rows of one transaction come together, and
/// its bytes are then read and hashed once.
#[derive(Default)]
pub(super) struct KeptScripts {
    last: Option<(String, Option<Vec<u8>>)>,
}

impl KeptScripts {
    pub(super) async fn read_back(
        &mut self,
        conn: &mut SqliteConnection,
        output_id: i64,
    ) -> Result<KeptScript> {
        let (txid, vout, offset, length): (Option<String>, i64, Option<i64>, Option<i64>) =
            sqlx::query_as(
                "SELECT COALESCE(NULLIF(o.txid, ''), NULLIF(t.txid, '')), o.vout, \
                        o.script_offset, o.script_length \
                 FROM outputs o JOIN transactions t ON t.transaction_id = o.transaction_id \
                 WHERE o.output_id = ?",
            )
            .bind(output_id)
            .fetch_one(&mut *conn)
            .await?;
        let Some(txid) = txid else {
            return Ok(KeptScript::NotSigned);
        };
        let not_held = KeptScript::NotHeld(format!("{txid}.{vout}"));
        let place = |n: Option<i64>| n.and_then(|n| usize::try_from(n).ok()).filter(|n| *n > 0);
        let (Some(offset), Some(length)) = (place(offset), place(length)) else {
            return Ok(not_held);
        };
        if self.last.as_ref().is_none_or(|(last, _)| *last != txid) {
            let copy = hashing_copy_on(conn, &txid, None).await?;
            self.last = Some((txid, copy.map(|copy| copy.raw_tx)));
        }
        let raw_tx = self.last.as_ref().and_then(|(_, raw_tx)| raw_tx.as_ref());
        Ok(raw_tx
            .and_then(|raw_tx| raw_tx.get(offset..offset.checked_add(length)?))
            .map_or(not_held, |script| KeptScript::Whole(script.to_vec())))
    }

    /// The script of an output whose row holds none: an error naming the
    /// output where the store does not hold it, `None` only while its
    /// transaction is not signed.
    pub(super) async fn whole_on(
        &mut self,
        conn: &mut SqliteConnection,
        output_id: i64,
    ) -> Result<Option<Vec<u8>>> {
        match self.read_back(conn, output_id).await? {
            KeptScript::Whole(script) => Ok(Some(script)),
            KeptScript::NotSigned => Ok(None),
            KeptScript::NotHeld(outpoint) => Err(not_held(&outpoint)),
        }
    }
}

pub(super) fn not_held(outpoint: &str) -> Error {
    Error::StorageError(format!(
        "the locking script of output {outpoint} is not held: \
         neither its row nor the transaction's bytes in this store give it"
    ))
}

impl StorageSqlx {
    /// `held`, the script an output's row holds, or the script read back
    /// ([`KeptScripts::whole_on`]) on a reader.
    pub(super) async fn whole_script(
        &self,
        scripts: &mut KeptScripts,
        output_id: i64,
        held: Option<Vec<u8>>,
    ) -> Result<Option<Vec<u8>>> {
        if held.is_some() {
            return Ok(held);
        }
        let mut conn = self.pool().acquire().await?;
        scripts.whole_on(&mut conn, output_id).await
    }

    /// The script the services are asked about a coin with. `None`, and a
    /// warning naming the coin, where the store does not hold it: such a coin
    /// is not asked about, and its verdict is `Unknown`.
    pub(super) async fn script_to_ask_with(
        &self,
        scripts: &mut KeptScripts,
        output_id: i64,
        held: Option<Vec<u8>>,
    ) -> Result<Option<Vec<u8>>> {
        if held.is_some() {
            return Ok(held);
        }
        let mut conn = self.pool().acquire().await?;
        match scripts.read_back(&mut conn, output_id).await? {
            KeptScript::Whole(script) => Ok(Some(script)),
            KeptScript::NotSigned | KeptScript::NotHeld(_) => {
                tracing::warn!(
                    output_id,
                    marker = "coin_script_not_held",
                    "the coin's locking script is not held: no service is asked about it"
                );
                Ok(None)
            }
        }
    }
}
