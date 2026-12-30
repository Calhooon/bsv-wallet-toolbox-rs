//! Two calls at one moment on a store whose opening left the records of what
//! stands on an ended payment: the second finds them written by the first.

use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Connection};

use super::*;

const PROVEN: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/data/older_version/ended_parent_proven.sql"
));

/// The store 0.13.10 left with C built on the ended P, opened beside another
/// writer, and six good coins of 4,500, by their txids: the one change coin
/// that covers an action of 5,000 is C's.
async fn owing(dir: &tempfile::TempDir) -> (StorageSqlx, Vec<(String, i64)>) {
    let path = dir.path().join("wallet.db").display().to_string();
    let options = SqliteConnectOptions::from_str(&format!("sqlite:{path}")).unwrap();
    let options = options.create_if_missing(true).foreign_keys(false);
    let mut other = options.connect().await.unwrap();
    sqlx::raw_sql(PROVEN).execute(&mut other).await.unwrap();
    let store = StorageSqlx::open(&path).await.unwrap();
    store.make_available().await.unwrap();
    want_one_change_coin(&store).await;
    let mut good = Vec::new();
    for tag in 0x71..0x77 {
        let funding = tx_spending(None, tag, 4_500);
        let coin = seed_change_coin(&store, 1, &funding, true).await;
        // Each proven in a block of its own, as two coins of one action are.
        let path = bump_for(&funding.id(), 900 + u32::from(tag));
        sqlx::query("UPDATE proven_txs SET height = ?, merkle_path = ? WHERE txid = ?")
            .bind(path.block_height)
            .bind(path.to_binary().unwrap())
            .bind(funding.id())
            .execute(store.writer())
            .await
            .unwrap();
        good.push((funding.id(), coin));
    }
    // An opening writes what else it owes, so the next one owes the records.
    store.make_available().await.unwrap();
    let owes = "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'; BEGIN IMMEDIATE";
    sqlx::raw_sql(owes).execute(&mut other).await.unwrap();
    store.make_available().await.unwrap();
    sqlx::query("ROLLBACK").execute(&mut other).await.unwrap();
    other.close().await.unwrap();
    (store, good)
}

/// The headers of one call: it is held at its first question until `go`, where
/// it is told to wait, and the first good coin whose proof it asks about is
/// taken by another action, as another process may take it.
struct Moves<'a> {
    store: &'a StorageSqlx,
    good: &'a [(String, i64)],
    asked: tokio::sync::Notify,
    go: tokio::sync::Notify,
    waits: AtomicBool,
    taken: AtomicBool,
}

impl<'a> Moves<'a> {
    fn new(store: &'a StorageSqlx, good: &'a [(String, i64)], waits: bool) -> Self {
        Self {
            store,
            good,
            asked: Default::default(),
            go: Default::default(),
            waits: AtomicBool::new(waits),
            taken: Default::default(),
        }
    }
}

#[async_trait::async_trait]
impl ChainTracker for Moves<'_> {
    async fn is_valid_root_for_height(
        &self,
        root: &str,
        _height: u32,
    ) -> std::result::Result<bool, bsv_rs::transaction::ChainTrackerError> {
        if self.waits.swap(false, SeqCst) {
            self.asked.notify_one();
            self.go.notified().await;
        }
        let coin = self.good.iter().find(|(txid, _)| txid == root);
        if let Some((_, coin)) = coin {
            if !self.taken.swap(true, SeqCst) {
                sqlx::query("UPDATE outputs SET spendable = 0, spent_by = 1 WHERE output_id = ?")
                    .bind(coin)
                    .execute(self.store.writer())
                    .await
                    .unwrap();
            }
        }
        Ok(true)
    }

    async fn current_height(
        &self,
    ) -> std::result::Result<u32, bsv_rs::transaction::ChainTrackerError> {
        Ok(2_000_000)
    }
}

fn of_5_000() -> bsv_rs::wallet::CreateActionArgs {
    let mut args = funded_args();
    args.outputs.as_mut().unwrap()[0].satoshis = 5_000;
    args
}

/// The txid of C, which stands on the ended P.
const C: &str = "04824b875b929bc681c640a6a772c20383e6d787d65c1df614831e724c9bbdaa";

/// The action is made, and of no coin of C's.
fn paid(made: Result<StorageCreateActionResult>) {
    let made = made.expect("the good coins cover it");
    assert!(!made.inputs.is_empty());
    assert!(made.inputs.iter().all(|input| input.source_txid != C));
}

/// A call alone, whose coin another process takes meanwhile, picks again.
#[tokio::test]
async fn a_call_alone_pays_though_a_coin_is_taken_meanwhile() {
    let dir = tempfile::tempdir().unwrap();
    let (store, good) = owing(&dir).await;
    let headers = Moves::new(&store, &good, false);
    let made = create_action_internal(&store, Some(&headers), 1, of_5_000()).await;
    assert!(headers.taken.load(SeqCst));
    paid(made);
}

/// So does the second of two at one moment, which picked before the first
/// one's records were there: they do not count as the one move it may meet.
#[tokio::test]
async fn the_second_of_two_calls_pays_as_a_call_alone_does() {
    let dir = tempfile::tempdir().unwrap();
    let (store, good) = owing(&dir).await;
    let headers = Moves::new(&store, &good, true);
    let (second, first) = tokio::join!(
        create_action_internal(&store, Some(&headers), 1, of_5_000()),
        async {
            headers.asked.notified().await;
            let valid = AlwaysValidChainTracker::new(2_000_000);
            let first = create_action_internal(&store, Some(&valid), 1, of_5_000()).await;
            headers.go.notify_one();
            first
        }
    );
    paid(first);
    assert!(headers.taken.load(SeqCst));
    paid(second);
}
