//! AN OPENING THAT COULD NOT WRITE WHAT STANDS ON AN ENDED PAYMENT, and what
//! the same handle does after it, with no second opening, no status review and
//! no call of a host: the stores 0.13.10 left with C built on the ended P, G a
//! good coin beside them (`common/ended_parent.rs`).
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/ended_parent.rs"]
mod ended_parent;
#[path = "common/standing.rs"]
mod standing;
#[path = "common/warnings.rs"]
mod warnings;

use ended_parent::*;

/// The marker of the warning that says an opening wrote no record.
const NOT_WRITTEN: &str = "ended_parent_records_not_written";

/// The store as 0.13.10 left it, opened once by this version, with no record.
async fn owing(dump: &'static str) -> File {
    let file = File::left_as(dump).await;
    let store = file.opened().await;
    let delete = "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'";
    sqlx::query(delete).execute(store.writer()).await.unwrap();
    close(store).await;
    file
}

/// Another process holds the write lock while the store opens, and lets it
/// go: the first action at once takes the good coin.
#[tokio::test]
async fn the_first_action_after_an_opening_beside_a_writer_takes_the_good_coin() {
    for dump in [PROVEN, WAITING] {
        let (heard, _guard) = warnings::Warnings::heard();
        let file = owing(dump).await;
        heard.with("");
        let store = file.opened_beside_a_writer().await;
        assert_eq!(heard.with(NOT_WRITTEN).len(), 1);
        assert!(records(&store).await.is_empty());
        let [_, _, _, g] = names(&store).await;
        assert_eq!(pays_from(&store).await, [g]);
        assert_eq!(records(&store).await.len(), 2);
        close(store).await;
    }
}
