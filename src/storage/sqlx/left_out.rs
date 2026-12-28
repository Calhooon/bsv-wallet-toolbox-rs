//! What a copy of a store does not carry as it is stored, said once a copy.
//! A row that holds no amount ([`IS_AMOUNT`]) is not sent: an output, with the
//! links to its tags, and a commission; nor is an output of an index below 0,
//! which no transaction has. An action's net amount and a basket's
//! figure that are none are sent as 0, since the coins go with their rows. The
//! rows stay in this store as they are.

use chrono::{DateTime, Utc};

use super::amounts::{IS_AMOUNT, IS_NET};
use super::StorageSqlx;
use crate::error::Result;

/// Whether an output's row `o` is sent.
pub(super) fn sent() -> String {
    format!("{IS_AMOUNT} AND o.vout >= 0")
}

/// Says how many rows of the user's stamped after `since` a copy leaves out,
/// and how many it sends with a figure read as 0, by table; nothing where
/// there is none.
pub(super) async fn warn(
    storage: &StorageSqlx,
    user_id: i64,
    since: Option<DateTime<Utc>>,
) -> Result<()> {
    let since_of = |row: &str| format!("(?2 IS NULL OR {row}.updated_at > ?2)");
    let sql = format!(
        "SELECT
           (SELECT COUNT(*) FROM outputs o
             WHERE o.user_id = ?1 AND NOT ({sent}) AND {row}),
           (SELECT COUNT(*) FROM output_tags_map m JOIN outputs o ON o.output_id = m.output_id
             WHERE o.user_id = ?1 AND NOT ({sent}) AND m.is_deleted = 0 AND {map}),
           (SELECT COUNT(*) FROM commissions o
             WHERE o.user_id = ?1 AND NOT ({IS_AMOUNT}) AND {row}),
           (SELECT COUNT(*) FROM transactions o
             WHERE o.user_id = ?1 AND NOT ({IS_NET}) AND {row}),
           (SELECT COUNT(*) FROM
              (SELECT number_of_desired_utxos AS desired, minimum_desired_utxo_value AS satoshis,
                      updated_at
                 FROM output_baskets WHERE user_id = ?1 AND is_deleted = 0) o
             WHERE (o.desired < 0 OR NOT ({IS_AMOUNT})) AND {row})",
        sent = sent(),
        row = since_of("o"),
        map = since_of("m"),
    );
    let (outputs, tags, commissions, transactions, baskets): (i64, i64, i64, i64, i64) =
        sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(user_id)
            .bind(since)
            .fetch_one(storage.pool())
            .await?;
    let rows = counted(&[
        ("outputs", outputs),
        ("output_tags_map", tags),
        ("commissions", commissions),
    ]);
    let read_as_0 = counted(&[("transactions", transactions), ("output_baskets", baskets)]);
    if !(rows.is_empty() && read_as_0.is_empty()) {
        tracing::warn!(
            %rows,
            %read_as_0,
            "a stored row that holds no amount of satoshis, or an output of no index, is left out of a sync, or its figure is sent as 0"
        );
    }
    Ok(())
}

/// The tables that have such rows, each with how many.
fn counted(tables: &[(&str, i64)]) -> String {
    let some = tables.iter().filter(|(_, count)| *count > 0);
    let named = some.map(|(table, count)| format!("{table} {count}"));
    named.collect::<Vec<_>>().join(", ")
}
