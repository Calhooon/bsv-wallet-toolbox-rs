//! WHAT A CHUNK'S ROW BRINGS WHERE ITS TXID'S BYTES BELONG (#977).
//!
//! BYTES ARE STORED UNDER A TXID ONLY IF THEY HASH TO IT. Each row a sync
//! writes is asked once, ahead of anything read from its bytes and of its
//! write ([`Brought::by`], by the function the one read asks, `hashes_to`). A
//! row whose bytes do not hash is stored with every other column as the chunk
//! gives it and its bytes empty, and the chunk is answered as any other; the
//! log says which row. Its transaction is noted as one that cannot be read
//! (`unread_bytes`), so that no coin it may spend is given back beside it. A
//! right copy the row holds stays, whatever the chunk brings in its place.
//!
//! A row merges by its stamp, ITS BYTES BY THEMSELVES: a held row no older than
//! the chunk's, which lacks the bytes the chunk brings of its txid, takes those
//! alone ([`lacks`], [`Brought::store_alone_on`]) and keeps every other column,
//! its stamp too.
//!
//! A proof row is asked with its path (`sync::row_proves_its_bytes`): it is
//! held for what it proves of its own bytes, and with others it is no proof.

use std::borrow::Cow;

use sqlx::SqliteConnection;

use super::recovery_records::record_inputs_on;
use super::unread_bytes::note_on;
use crate::error::Result;
use crate::proof_leaf::hashes_to;

/// Whether the held row `t` lacks the bytes `?1` brought of the txid `?2`; not
/// where `?1` is NULL. An action that leaves its bytes to its proof's row, as a
/// purge does, does not lack them.
macro_rules! lacks {
    () => {
        "(?1 IS NOT NULL AND t.txid = ?2 AND t.raw_tx IS NOT ?1)"
    };
    (action) => {
        concat!(
            "(",
            lacks!(),
            " AND (t.raw_tx IS NOT NULL OR NOT EXISTS (SELECT 1 FROM proven_txs p \
               WHERE p.proven_tx_id = t.proven_tx_id AND p.raw_tx = ?1)))"
        )
    };
}
pub(super) use lacks;

/// What one row brings.
pub(super) enum Brought<'a> {
    /// Its txid's bytes; or those of a row that names no txid, as given.
    Own(&'a [u8]),
    /// Bytes that do not hash to its txid: nothing is read from them.
    Others,
    /// None, or empty ones, as given.
    Nothing(Option<&'a [u8]>),
}

impl<'a> Brought<'a> {
    /// What the row of `txid` in `table` brings in `raw`.
    pub(super) fn by(table: &str, txid: Option<&str>, raw: Option<&'a [u8]>) -> Self {
        let Some(given) = raw.filter(|raw| !raw.is_empty()) else {
            return Self::Nothing(raw);
        };
        let Some(txid) = txid.filter(|txid| !txid.is_empty()) else {
            return Self::Own(given);
        };
        if hashes_to(given, txid) {
            return Self::Own(given);
        }
        tracing::warn!(
            txid = %txid,
            table,
            raw_tx_len = given.len(),
            marker = "sync_row_bytes_not_its_own",
            "sync: a row whose bytes do not hash to its txid is stored without them"
        );
        Self::Others
    }

    pub(super) fn own(&self) -> Option<&'a [u8]> {
        match self {
            Self::Own(raw) => Some(raw),
            Self::Others | Self::Nothing(_) => None,
        }
    }

    /// The bytes the row of `txid` holds once it is written over one that
    /// holds `held`.
    pub(super) fn over(&self, txid: Option<&str>, held: Option<Vec<u8>>) -> Option<Cow<'a, [u8]>> {
        if let Self::Own(raw) = self {
            return Some(Cow::Borrowed(raw));
        }
        let right = held.filter(|held| txid.is_some_and(|txid| hashes_to(held, txid)));
        match (right, self) {
            (Some(right), _) => Some(Cow::Owned(right)),
            (None, Self::Nothing(given)) => given.map(Cow::Borrowed),
            (None, _) => Some(Cow::Borrowed(&[])),
        }
    }

    /// The row numbered `id` of `table`, which [`lacks`] the bytes brought of
    /// `txid`, holds them.
    pub(super) async fn store_alone_on(
        &self,
        conn: &mut SqliteConnection,
        (table, id): (&str, i64),
        txid: &str,
    ) -> Result<()> {
        let Some(raw) = self.own() else {
            return Ok(());
        };
        // Each table's own number is its rowid.
        let store = format!("UPDATE {table} SET raw_tx = ? WHERE rowid = ?");
        sqlx::query(sqlx::AssertSqlSafe(store))
            .bind(raw)
            .bind(id)
            .execute(&mut *conn)
            .await?;
        record_inputs_on(conn, txid, raw).await
    }

    /// Records, in the write that stored the row with `stored`, what its
    /// transaction spends; or, where the row was left with no bytes for the
    /// ones it brought, that they cannot be read.
    pub(super) async fn record_on(
        &self,
        conn: &mut SqliteConnection,
        txid: Option<&str>,
        stored: Option<&[u8]>,
    ) -> Result<()> {
        let Some(txid) = txid.filter(|txid| !txid.is_empty()) else {
            return Ok(());
        };
        match self {
            Self::Own(raw) => record_inputs_on(conn, txid, raw).await,
            Self::Others if stored.is_none_or(<[u8]>::is_empty) => {
                note_on(conn, &txid.to_ascii_lowercase()).await
            }
            Self::Others | Self::Nothing(_) => Ok(()),
        }
    }
}
