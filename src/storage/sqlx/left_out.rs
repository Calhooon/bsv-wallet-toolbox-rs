//! What a copy of a store does not carry as it is stored, said once a copy.
//! An output that is no coin ([`IS_COIN`]) is not sent, nor the links to its
//! tags, nor a commission of no amount ([`IS_OWED`]), nor a proof of no
//! height ([`IS_PROOF`]), without which its transaction goes. The coins go with
//! their actions and baskets, so a figure of those that is none is sent as
//! another: an action's as one not set (its net amount and its lock time 0, its
//! version 1), a basket's as a new basket's; so are a coin's other figures (a
//! yes or no as no, where its script stands as 0, a basket the copy does not
//! send, its spender and the sequence of its spend as none) and a request's, its proof as none and it
//! as not notified. The rows stay in this store as
//! they are.

use chrono::{DateTime, Utc};

use super::amounts::{IS_AMOUNT, IS_COIN, IS_NET, IS_OWED, IS_PROOF};
use super::StorageSqlx;
use crate::error::Result;

/// Whether an output's row `o` holds the sequence number of its spend, or none
/// yet, as `sequence_number_from_row` reads it.
pub(super) const HAS_SEQUENCE: &str = "(o.sequence_number IS NULL OR \
     (typeof(o.sequence_number) = 'integer' \
      AND o.sequence_number BETWEEN -2147483648 AND 4294967295))";

/// Whether an output's row `o` names no basket, or one of its user's that the
/// copy sends: the other store takes no output of a basket it was not sent.
pub(super) const HAS_BASKET: &str = "(o.basket_id IS NULL OR EXISTS \
     (SELECT 1 FROM output_baskets b WHERE b.basket_id = o.basket_id \
        AND b.user_id = o.user_id AND b.is_deleted <> 1))";

/// Whether the other figures of a coin's row `o` are sent as they are.
const AS_HELD: &str = "(typeof(o.spendable) = 'integer' AND typeof(o.change) = 'integer' \
     AND typeof(o.spent_by) IN ('integer', 'null') \
     AND typeof(o.script_length) IN ('integer', 'null') \
     AND typeof(o.script_offset) IN ('integer', 'null') \
     AND o.script_length BETWEEN -2147483648 AND 2147483647 \
     AND o.script_offset BETWEEN -2147483648 AND 2147483647)";

/// Whether the other figures of an action's row `o` are sent as they are.
const IS_SET: &str = "(typeof(o.is_outgoing) = 'integer' AND (o.version IS NULL OR \
       (typeof(o.version) = 'integer' AND o.version BETWEEN -2147483648 AND 2147483647)) \
     AND (o.lock_time IS NULL OR \
       (typeof(o.lock_time) = 'integer' AND o.lock_time BETWEEN 0 AND 4294967295)))";

/// Whether the count a basket's row `o` asks for is sent as it is.
const ASKS: &str = "(typeof(o.desired) = 'integer' AND o.desired BETWEEN 0 AND 2147483647)";

/// Says how many rows of the user's stamped after `since` a copy leaves out,
/// and how many it sends with another figure than they hold, by table; nothing where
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
             WHERE o.user_id = ?1 AND NOT {IS_COIN} AND {row}),
           (SELECT COUNT(*) FROM output_tags_map m JOIN outputs o ON o.output_id = m.output_id
             WHERE o.user_id = ?1 AND NOT {IS_COIN} AND m.is_deleted = 0 AND {map}),
           (SELECT COUNT(*) FROM commissions o
             WHERE o.user_id = ?1 AND NOT {IS_OWED} AND {row}),
           (SELECT COUNT(*) FROM proven_txs p
             WHERE p.proven_tx_id IN (SELECT proven_tx_id FROM transactions WHERE user_id = ?1)
               AND NOT {IS_PROOF} AND {proof}),
           (SELECT COUNT(*) FROM transactions o
             WHERE o.user_id = ?1 AND NOT ({IS_NET} AND {IS_SET}) AND {row}),
           (SELECT COUNT(*) FROM
              (SELECT number_of_desired_utxos AS desired, minimum_desired_utxo_value AS satoshis,
                      updated_at
                 FROM output_baskets WHERE user_id = ?1 AND is_deleted <> 1) o
             WHERE NOT ({ASKS} AND {IS_AMOUNT}) AND {row}),
           (SELECT COUNT(*) FROM outputs o
             WHERE o.user_id = ?1 AND {IS_COIN} AND NOT ({AS_HELD} AND {HAS_BASKET} AND {HAS_SEQUENCE}) AND {row}),
           (SELECT COUNT(*) FROM proven_tx_reqs o
             WHERE o.txid IN (SELECT txid FROM transactions WHERE user_id = ?1)
               AND NOT (typeof(o.notified) = 'integer'
                        AND typeof(o.proven_tx_id) IN ('integer', 'null')) AND {row})",
        row = since_of("o"),
        map = since_of("m"),
        proof = since_of("p"),
    );
    type Counts = (i64, i64, i64, i64, i64, i64, i64, i64);
    let (outputs, tags, commissions, proofs, transactions, baskets, coins, requests): Counts =
        sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(user_id)
            .bind(since)
            .fetch_one(storage.pool())
            .await?;
    let rows = counted(&[
        ("outputs", outputs),
        ("output_tags_map", tags),
        ("commissions", commissions),
        ("proven_txs", proofs),
    ]);
    let figures = counted(&[
        ("transactions", transactions),
        ("output_baskets", baskets),
        ("outputs", coins),
        ("proven_tx_reqs", requests),
    ]);
    if !(rows.is_empty() && figures.is_empty()) {
        tracing::warn!(
            %rows,
            %figures,
            "a stored row that holds no amount of satoshis, an output of no index or a proof of no height is left out of a sync; another figure that is none is sent as one not set"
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
