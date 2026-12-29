//! What is an amount and what is an index is one answer, in SQL and in the
//! reader, whatever a column holds.

use super::amounts::{held, IS_AMOUNT, IS_COIN, IS_INDEX};
use super::stored_rows::{index, whole};
use crate::storage::StorageSqlx;

/// Values about each edge of an amount and of an index, and of every type a
/// column holds.
fn values() -> Vec<String> {
    let edges = [
        0,
        1,
        i64::from(i32::MAX),
        i64::from(u32::MAX),
        1 << 50,
        2_099_999_999_999_999,
        2_100_000_000_000_000,
        (1 << 51) - 1,
        1 << 51,
        4_200_000_000_000_001,
        1 << 53,
        1 << 62,
        i64::MAX,
    ];
    let mut values: Vec<String> = edges
        .iter()
        .flat_map(|edge| [edge.saturating_sub(1), *edge, edge.saturating_add(1)])
        .flat_map(|near| [near, near.wrapping_neg()])
        .map(|whole| whole.to_string())
        .collect();
    // The literal of the least one is read as a fraction; the sum is whole.
    values.push(format!("({} - 1)", -i64::MAX));
    let others = [
        "0.5",
        "-0.5",
        "1.0",
        "7.25",
        "2147483646.5",
        "2147483647.5",
        "2099999999999999.5",
        "2100000000000000.0",
        "2100000000000000.5",
        "9e18",
        "-9e18",
        "9.3e18",
        "1e300",
        "-1e300",
        "9e999",
        "-9e999",
        "5e-324",
        "''",
        "'7'",
        "' 7'",
        "'7x'",
        "'0x10'",
        "'1e3'",
        "'7.5'",
        "'nan'",
        "x''",
        "x'00'",
        "x'37'",
        "x'ffffffffffffffff'",
    ];
    values.extend(others.map(str::to_string));
    values
}

/// Of each value in a column as the table declares it: the reader's answer and
/// the SQL's, a yes or a no and never neither, are the same; and a row is a
/// coin where both of its columns are.
#[tokio::test]
async fn an_amount_and_an_index_are_the_same_in_sql_and_in_the_reader() {
    let store = StorageSqlx::in_memory().await.unwrap();
    let values = values();
    for value in &values {
        let sql = format!(
            "WITH o AS MATERIALIZED (SELECT * FROM asked) \
             SELECT satoshis, vout, {IS_AMOUNT} AS amount, {IS_INDEX} AS place, {IS_COIN} AS coin FROM o"
        );
        let mut conn = store.writer().acquire().await.unwrap();
        let put = format!(
            "DROP TABLE IF EXISTS asked; \
             CREATE TEMP TABLE asked (satoshis INTEGER NOT NULL, vout INTEGER NOT NULL); \
             INSERT INTO asked VALUES ({value}, {value}), ({value}, 1), (1, {value});"
        );
        sqlx::raw_sql(sqlx::AssertSqlSafe(put))
            .execute(&mut *conn)
            .await
            .unwrap();
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut *conn)
            .await
            .unwrap();
        assert_eq!(rows.len(), 3);
        for row in &rows {
            let amount = whole(row, "satoshis").unwrap().and_then(held).is_some();
            let place = whole(row, "vout").unwrap().and_then(index).is_some();
            let answered = |column| whole(row, column).unwrap();
            assert_eq!(
                answered("amount"),
                Some(i64::from(amount)),
                "{value} as an amount"
            );
            assert_eq!(
                answered("place"),
                Some(i64::from(place)),
                "{value} as an index"
            );
            assert_eq!(
                answered("coin"),
                Some(i64::from(amount && place)),
                "{value} as a coin"
            );
        }
    }
}
