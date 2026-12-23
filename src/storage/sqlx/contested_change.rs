//! THE CHANGE OF AN ACTION WHOSE INPUT ANOTHER ACTION HOLDS.
//!
//! A transaction the wallet gave up is taken by the network after its coin
//! went to another action. It stands again and the coin stays with the other
//! one (`abort_recovery`): of the two only one can be mined. Offering the
//! change of both would count one coin twice, and a payment funded by the
//! loser's change is lost with it. So the change of the one that stands
//! again, and of every action that stands on its outputs, is neither offered
//! nor listed while the other one stands; the other's is offered as any.
//!
//! The recovery records the pair, the transaction and the coin it lost, as
//! one `monitor_events` row ([`record_contested_input`]); everything else is
//! read when a coin is looked for ([`UNCONTESTED_CHANGE_CLAUSE`]), so nothing
//! has to be opened again: the change is back as soon as the coin's spender
//! is `failed`, the coin names the recovered transaction, or the change's own
//! transaction is `completed`. No provider is asked.

use sqlx::SqliteConnection;

use crate::error::Result;

/// The `monitor_events` name of the record. Its details:
/// `{"transactionId":<the one that stands again>,"outputId":<the coin>}`.
/// Neither purge deletes it.
pub(crate) const CONTESTED_INPUT_EVENT: &str = "inputHeldByAnother";

/// Which coins a pick and a listing may take, over `outputs o` joined with
/// their `transactions t`: every coin but the change of a transaction that
/// is not `completed` and is contested, or stands on one that is. The set is
/// read once a query, from the records (an index on the event's name): it
/// costs one seek in a store that has none.
pub(crate) const UNCONTESTED_CHANGE_CLAUSE: &str = "AND (o.change = 0 OR t.status = 'completed' \
     OR o.transaction_id NOT IN ( \
       WITH RECURSIVE contested(id) AS ( \
         SELECT mine.transaction_id FROM monitor_events e \
           JOIN transactions mine ON mine.transaction_id = \
             CASE WHEN json_valid(e.details) THEN json_extract(e.details, '$.transactionId') END \
           JOIN outputs coin ON coin.output_id = \
             CASE WHEN json_valid(e.details) THEN json_extract(e.details, '$.outputId') END \
           JOIN transactions other ON other.transaction_id = coin.spent_by \
         WHERE e.event = 'inputHeldByAnother' \
           AND mine.status NOT IN ('failed', 'completed') \
           AND other.status <> 'failed' AND other.transaction_id <> mine.transaction_id \
         UNION \
         SELECT child.transaction_id FROM contested \
           JOIN outputs made ON made.transaction_id = contested.id \
           JOIN transactions child ON child.transaction_id = made.spent_by \
         WHERE child.status NOT IN ('failed', 'completed')) \
       SELECT id FROM contested))";

/// Records, in the recovery's write, that `transaction_id` spends the coin
/// `output_id`, which another transaction holds. Once a pair.
pub(crate) async fn record_contested_input(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    output_id: i64,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let details =
        serde_json::json!({ "transactionId": transaction_id, "outputId": output_id }).to_string();
    sqlx::query(
        "INSERT INTO monitor_events (event, details, created_at, updated_at) \
         SELECT ?1, ?2, ?3, ?3 WHERE NOT EXISTS \
           (SELECT 1 FROM monitor_events WHERE event = ?1 AND details = ?2)",
    )
    .bind(CONTESTED_INPUT_EVENT)
    .bind(details)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    Ok(())
}
