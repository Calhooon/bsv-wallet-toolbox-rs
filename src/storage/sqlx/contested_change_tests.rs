//! What the read of the withheld change costs: it grows with the records,
//! never with the coins.

use sqlx::Row;

use super::super::reorg_tests::storage;
use super::{shown_mined_sql, withheld_sql};

/// Every read of `outputs` and `transactions` seeks the key of a row a record
/// leads to.
#[tokio::test]
async fn the_withheld_change_is_sought_and_not_scanned() {
    let s = storage().await;
    for sql in [withheld_sql(), shown_mined_sql()] {
        let plan: Vec<String> =
            sqlx::query(sqlx::AssertSqlSafe(format!("EXPLAIN QUERY PLAN {}", sql)))
                .bind(1)
                .fetch_all(s.pool())
                .await
                .unwrap()
                .iter()
                .map(|r| r.get("detail"))
                .collect();
        // From the records down by key: never from every spendable coin or every
        // transaction of a status, and nothing ranked again for each row.
        for whole in [
            "SCAN o",
            "SCAN t",
            "SCAN made",
            "SCAN maker",
            "idx_outputs_spendable",
            "idx_transactions_status",
            "AUTOMATIC",
        ] {
            assert!(
                !plan.iter().any(|step| step.contains(whole)),
                "{whole}: {plan:#?}"
            );
        }
    }
}
