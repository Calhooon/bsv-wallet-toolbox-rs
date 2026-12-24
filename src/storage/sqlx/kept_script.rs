//! An output's locking script, whole, whatever its length (#997).
//!
//! `processAction` keeps a script longer than the store's `max_output_script`
//! (10,000 bytes by default) out of the output's row. This is the one place
//! that reads such a script back; every reader of a row's script calls it. A
//! row that holds its script costs no read here.
//!
//! The script is found by the bytes and by nothing else: the store's own copy
//! that hashes to the txid ([`hashing_copy_on`], as every other read of a held
//! transaction) is parsed, and the script is that of its output `vout`. The
//! place the row gives (`script_offset`, `script_length`) decides nothing: it
//! may be damaged, or another store's word brought by a sync. A row whose own
//! txid and its transaction's differ names two outputs, and gets neither's.

use super::storage_sqlx::hashing_copy_on;
use super::StorageSqlx;
use crate::error::{Error, Result};
use bsv_rs::transaction::{ScriptOffset, Transaction};
use sqlx::sqlite::SqliteConnection;
use std::collections::HashMap;

#[cfg(test)]
thread_local! {
    /// How many times a transaction's bytes were read and hashed here, on
    /// this test's thread.
    pub(crate) static READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// What the store keeps of the script of an output whose row holds none.
pub(super) enum KeptScript {
    Whole(Vec<u8>),
    /// The output's transaction is not signed yet, so it has no bytes and a
    /// change output of it has no script.
    NotSigned,
    /// The output (`txid.vout`) whose script the store does not hold: no held
    /// copy hashes to the txid, the transaction has no such output, or the
    /// row's own txid is not that of the transaction it links to.
    NotHeld(String),
}

/// A held transaction: its bytes, and where its outputs' scripts stand.
struct HeldTx {
    raw_tx: Vec<u8>,
    outputs: Vec<ScriptOffset>,
}

impl HeldTx {
    /// `None` where the bytes are not one whole transaction.
    fn parse(raw_tx: Vec<u8>) -> Option<Self> {
        let outputs = Transaction::parse_script_offsets(&raw_tx).ok()?.outputs;
        Some(Self { raw_tx, outputs })
    }

    fn script(&self, vout: i64) -> Option<&[u8]> {
        let place = self.outputs.get(usize::try_from(vout).ok()?)?;
        let end = place.offset.checked_add(place.length)?;
        self.raw_tx.get(place.offset..end)
    }
}

/// Reads scripts back for one call. Each transaction's bytes are read, hashed
/// and parsed once, however the call's rows are ordered, and kept until it
/// ends.
#[derive(Default)]
pub(super) struct KeptScripts {
    read: HashMap<String, Option<HeldTx>>,
}

impl KeptScripts {
    pub(super) async fn read_back(
        &mut self,
        conn: &mut SqliteConnection,
        output_id: i64,
    ) -> Result<KeptScript> {
        let (named, linked, vout): (Option<String>, Option<String>, i64) = sqlx::query_as(
            "SELECT NULLIF(o.txid, ''), NULLIF(t.txid, ''), o.vout \
             FROM outputs o JOIN transactions t ON t.transaction_id = o.transaction_id \
             WHERE o.output_id = ?",
        )
        .bind(output_id)
        .fetch_one(&mut *conn)
        .await?;
        let txid = match (named, linked) {
            (Some(named), Some(linked)) if named != linked => {
                return Ok(KeptScript::NotHeld(format!("{linked}.{vout}")));
            }
            (Some(txid), _) | (None, Some(txid)) => txid,
            (None, None) => return Ok(KeptScript::NotSigned),
        };
        if !self.read.contains_key(&txid) {
            #[cfg(test)]
            READS.with(|reads| reads.set(reads.get() + 1));
            let copy = hashing_copy_on(conn, &txid, None).await?;
            let held = copy.and_then(|copy| HeldTx::parse(copy.raw_tx));
            self.read.insert(txid.clone(), held);
        }
        let held = self.read.get(&txid).and_then(Option::as_ref);
        Ok(match held.and_then(|held| held.script(vout)) {
            Some(script) => KeptScript::Whole(script.to_vec()),
            None => KeptScript::NotHeld(format!("{txid}.{vout}")),
        })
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
