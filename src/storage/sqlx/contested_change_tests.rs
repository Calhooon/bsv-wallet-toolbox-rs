//! What the read of the withheld change costs: it grows with the records,
//! never with the coins.

use super::super::reorg_tests::storage;
use super::super::spends::tests::assert_sought;
use super::{FREE_CHANGE_SQL, INPUTS_SQL, RECORDED_SQL};

/// Every read of `outputs` and `transactions` seeks the key of a row a record
/// leads to.
#[tokio::test]
async fn the_withheld_change_is_sought_and_not_scanned() {
    let s = storage().await;
    for sql in [INPUTS_SQL, RECORDED_SQL, FREE_CHANGE_SQL] {
        assert_sought(&s, sql).await;
    }
}
