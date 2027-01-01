//! A ROW WHOSE `txid` IS STORED AS BYTES, not text (#1116), in one of the three
//! tables that hold a transaction's bytes. It is left as it is.
//!
//! No seek by a txid finds it, and the index of inputs is joined by the text. So
//! A ROW OF `transactions` THAT STANDS SO IS HELD AS A PAYMENT THE STORE CANNOT
//! READ:
//!
//! 1. While it stands, nothing beside it is given back by the store's own
//!    evidence: every question of `unread_bytes` asks for it beside the notes
//!    (`stands!`, one seek of the index on the txids).
//! 2. WHAT ITS BYTES SPEND STAYS SPENT BY IT. Each opening records the coins
//!    they name by the number of its row, where a record has the coins of an
//!    action not signed yet (`spends::named_unsigned`), so each question of who
//!    spends a coin, or what is built on a payment, finds it; and closes those
//!    of them that are open (`whole_index`). Bytes that are no transaction say
//!    nothing, and the first rule stands alone.
//!
//! EVERY OPENING LOOKS AT EVERY SUCH ROW, of each table, and names them in its
//! one warning, wherever the marks stand. A store that holds none runs no
//! statement for it: one is asked for in the opening's first read.

use bsv_rs::transaction::Transaction;
use futures::TryStreamExt;
use sqlx::SqliteConnection;

use super::competitor_proof::{inputs_of, names_every_source};
use super::spends::{not_recorded_on, record_named_on};
use super::stored_rows::{get, Unreadable};
use super::whole_index::HOLDERS;
use crate::error::Result;

/// Whether a row of any of the three tables is one, an expression of SQL: a
/// value that is bytes sorts after every text, so each is one seek of the
/// index on the txids.
pub(super) const ANY: &str = "\
    (EXISTS (SELECT 1 FROM transactions WHERE txid >= X'') \
     OR EXISTS (SELECT 1 FROM proven_txs WHERE txid >= X'') \
     OR EXISTS (SELECT 1 FROM proven_tx_reqs WHERE txid >= X''))";

/// Those of `transactions` that stand: the rest of a query, with the same seek.
macro_rules! stands {
    () => {
        "FROM transactions WHERE txid >= X'' AND status <> 'failed'"
    };
}
pub(super) use stands;

/// Those rows, each with the bytes it holds, its own or its proof's.
const THEIR_BYTES: &str = "\
    SELECT t.transaction_id, CASE WHEN typeof(t.raw_tx) = 'blob' AND length(t.raw_tx) > 0 THEN t.raw_tx \
      WHEN typeof(p.raw_tx) = 'blob' THEN p.raw_tx END AS raw_tx \
    FROM transactions t LEFT JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id \
    WHERE t.txid >= X'' AND t.status <> 'failed'";

/// What an opening found of such rows.
#[derive(Default)]
pub(super) struct Found {
    /// Those of `transactions` that stand.
    pub standing: Vec<i64>,
    /// The coins the bytes of `standing` spend that no record has.
    spends: Vec<(i64, String, u32)>,
}

/// Looks for them on a reader, where there is `any`, and names them in `left`.
pub(super) async fn look_on(
    conn: &mut SqliteConnection,
    any: bool,
    left: &mut Unreadable,
) -> Result<Found> {
    let mut found = Found::default();
    if any {
        for (table, id) in HOLDERS {
            let sql = format!("SELECT {id}, txid FROM {table} WHERE txid >= X'' ORDER BY {id}");
            let held = sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_all(&mut *conn)
                .await?;
            for row in &held {
                left.or_left(get::<&str>(row, "txid"))?;
            }
        }
        found.spends = spends_on(conn, &mut found.standing).await?;
        found.spends = not_recorded_on(conn, &found.spends).await?;
    }
    Ok(found)
}

/// The coins the bytes of each row that stands spend; the rows go to
/// `standing`, those too whose bytes are no transaction.
async fn spends_on(
    conn: &mut SqliteConnection,
    standing: &mut Vec<i64>,
) -> Result<Vec<(i64, String, u32)>> {
    let mut rows = sqlx::query(THEIR_BYTES).fetch(&mut *conn);
    let mut spends = Vec::new();
    while let Some(row) = rows.try_next().await? {
        let id: i64 = get(&row, "transaction_id")?;
        standing.push(id);
        let raw: Option<&[u8]> = get(&row, "raw_tx")?;
        let tx = raw.and_then(|raw| Transaction::from_binary(raw).ok());
        if let Some(tx) = tx.filter(names_every_source) {
            let coins = inputs_of(&tx).into_iter();
            spends.extend(coins.map(|(txid, vout)| (id, txid, vout)));
        }
    }
    Ok(spends)
}

impl Found {
    /// Whether the store says all of it already: an opening writes nothing.
    pub fn is_recorded(&self) -> bool {
        self.spends.is_empty()
    }

    /// Writes the coins, on the write that moves the marks.
    pub async fn record_on(&self, conn: &mut SqliteConnection) -> Result<()> {
        for (id, txid, vout) in &self.spends {
            record_named_on(conn, *id, txid, *vout).await?;
        }
        Ok(())
    }
}
