//! A STORE AN OLDER VERSION LEFT WITH A PAYMENT BUILT ON AN ENDED ONE, from
//! this version's first call: P reads `failed`, C, which a broadcaster took,
//! spends P's change, and G is a good coin beside them. The stores are those
//! the published 0.13.10 wrote (`fixtures/data/older_version/README.md`,
//! `ended_parent_*.sql`). The opening alone withholds C's change; no monitor
//! pass is run here.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/ended_parent.rs"]
mod ended_parent;
#[path = "common/standing.rs"]
mod standing;
#[path = "common/warnings.rs"]
mod warnings;

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bsv_rs::primitives::PrivateKey;
use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx, Wallet, WalletStorageWriter};
use ended_parent::*;
use sqlx::Connection;
use standing::*;

/// The marker of the warning that says an opening wrote no record.
const NOT_WRITTEN: &str = "ended_parent_records_not_written";

/// More than an opening takes beside a writer, and less than the five seconds
/// a call waits for one.
const AT_ONCE: Duration = Duration::from_secs(2);

/// After the opening alone an action at once takes the good coin that covers
/// it.
#[tokio::test]
async fn an_action_at_once_after_the_opening_takes_the_good_coin() {
    for dump in [PROVEN, WAITING] {
        let file = File::left_as(dump).await;
        let store = file.opened().await;
        let [_, p, c, g] = names(&store).await;
        assert_eq!(word(&store, &p).await, "failed");
        assert_eq!(word(&store, &c).await, "unproven");
        assert_eq!(pays_from(&store).await, [g]);
        close(store).await;
    }
}

/// The opening writes the two records and nothing else; the review that comes
/// after it adds none. The next opening writes nothing at all.
#[tokio::test]
async fn the_opening_writes_the_records_alone_and_once() {
    for dump in [PROVEN, WAITING] {
        // As an opening by a version that wrote no such record left it,
        // beside events of other kinds.
        let file = File::left_as(dump).await;
        let store = file.opened().await;
        let others = "INSERT INTO monitor_events (event, details) VALUES \
                      ('reviewStatus', 'a pass'), ('proofChecked', NULL)";
        sqlx::query(others).execute(store.writer()).await.unwrap();
        let delete = "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'";
        let deleted = sqlx::query(delete).execute(store.writer()).await.unwrap();
        println!("records of the first opening: {}", deleted.rows_affected());
        let before = rows(&store).await;
        close(store).await;

        let store = file.opened().await;
        let mut after = rows(&store).await;
        let written = records(&store).await;
        println!("written: {written:?}");
        assert_eq!(written.len(), 2, "one for each coin of P that C spends");
        for table in ["transactions", "proven_tx_reqs", "outputs"] {
            println!("{table}: {} rows, the same", before[table].len());
        }
        // Every event that was there is there as it was, and what is new is
        // the two records.
        let events = after.get_mut("monitor_events").unwrap();
        let new = events.split_off(before["monitor_events"].len());
        assert_eq!(new.len(), 2, "{new:?}");
        for (event, record) in new.iter().zip(&written) {
            assert!(
                event.contains(&format!("|'inputHeldByAnother'|'{record}'|")),
                "{event}"
            );
        }
        assert_eq!(after, before);

        let opened = rows(&store).await;
        MonitorStorage::review_status(&store).await.unwrap();
        assert_eq!(records(&store).await, written);
        close(store).await;
        let store = file.opened_beside_a_writer().await;
        assert_eq!(rows(&store).await, opened);
        close(store).await;
    }
}

/// Where a broadcaster calls C mined, the chain disagrees with P's end: the
/// opening leaves C's change as the status review does.
#[tokio::test]
async fn a_payment_called_mined_is_given_no_record() {
    let file = File::left_as(PROVEN).await;
    let mut raw = file.raw().await;
    let mined = "UPDATE broadcast_seen SET status = 'mined' \
                 WHERE txid = (SELECT txid FROM transactions WHERE transaction_id = 3)";
    let mined = sqlx::query(mined).execute(&mut raw).await.unwrap();
    assert!(mined.rows_affected() > 0);
    raw.close().await.unwrap();
    let store = file.opened().await;
    assert!(records(&store).await.is_empty());
    MonitorStorage::review_status(&store).await.unwrap();
    assert!(records(&store).await.is_empty());
    close(store).await;
}

/// A store opened read-only is left as it is, opens, and says what it left.
#[tokio::test]
async fn a_store_opened_read_only_is_given_no_record() {
    let (heard, _guard) = warnings::Warnings::heard();
    let file = File::left_as(PROVEN).await;
    let store = file.opened().await;
    let delete = "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'";
    sqlx::query(delete).execute(store.writer()).await.unwrap();
    let before = rows(&store).await;
    close(store).await;
    let url = format!("sqlite:{}?mode=ro", file.path);
    let store = StorageSqlx::new(&url).await.unwrap();
    heard.with("");
    make_available_asking_nobody(&store).await;
    assert_eq!(heard.with(NOT_WRITTEN).len(), 1);
    assert_eq!(rows(&store).await, before);
    close(store).await;
}

/// The same three payments made by this version: the records were written
/// when C came to stand, and an opening writes nothing.
#[tokio::test]
async fn a_store_of_this_version_is_given_nothing() {
    let file = File::new();
    let root = PrivateKey::from_hex(&"11".repeat(32)).unwrap();
    let store = StorageSqlx::open(&file.path).await.unwrap();
    store.migrate("standing", &"1".repeat(64)).await.unwrap();
    store.make_available().await.unwrap();
    let w: W = Wallet::new(Some(root.clone()), store.clone(), unspent())
        .await
        .unwrap();
    store.set_chain_tracker(Arc::new(Headers)).await;
    let gate = MonitorStorage::set_max_acceptable_proof_height(&store, u32::MAX);
    gate.await.unwrap();
    let fund = fund(&root, &w, SUFFIXES[0]).await;
    mined(&store, &fund).await;
    let p = pay(&w, 1_000).await;
    seen(&store, &p).await;
    let c = pay(&w, 1_100).await;
    // Both are given up; then the network turns out to hold C.
    abort(&w, &c).await;
    not_yet_answered(&store, &p).await;
    abort(&w, &p).await;
    seen(&store, &c).await;
    let g = standing::fund(&root, &w, SUFFIXES[1]).await;
    mined_at(&store, &g, HEIGHT + 1).await;
    assert_eq!(word(&store, &p).await, "failed");
    assert_eq!(word(&store, &c).await, "unproven");
    assert!(!records(&store).await.is_empty());
    let before = rows(&store).await;
    drop(w);
    close(store).await;

    let store = file.opened_beside_a_writer().await;
    assert_eq!(rows(&store).await, before);
    // P's own coin is free again and good too.
    for from in pays_from(&store).await {
        assert!([&fund, &g].contains(&&from), "{from}");
    }
    close(store).await;
}

/// A store that owes its records: this version opened it once, and none is
/// there, as an opening by a version that wrote none left it.
async fn owing() -> File {
    let file = File::left_as(PROVEN).await;
    let store = file.opened().await;
    let delete = "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'";
    sqlx::query(delete).execute(store.writer()).await.unwrap();
    close(store).await;
    file
}

/// Where a broadcaster calls C mined nothing is owed: the store opens beside
/// a process that holds the write lock, at once and saying nothing.
#[tokio::test]
async fn an_opening_that_owes_nothing_asks_for_no_lock() {
    let (heard, _guard) = warnings::Warnings::heard();
    let file = owing().await;
    let mut raw = file.raw().await;
    let mined = "UPDATE broadcast_seen SET status = 'mined' \
                 WHERE txid = (SELECT txid FROM transactions WHERE transaction_id = 3)";
    sqlx::query(mined).execute(&mut raw).await.unwrap();
    raw.close().await.unwrap();
    heard.with("");
    let began = Instant::now();
    let store = file.opened_beside_a_writer().await;
    println!("opened in {:?}", began.elapsed());
    assert!(began.elapsed() < AT_ONCE, "{:?}", began.elapsed());
    assert!(heard.with(NOT_WRITTEN).is_empty());
    assert!(records(&store).await.is_empty());
    close(store).await;
}

/// Beside a process that holds the write lock the store that owes its records
/// opens without them and says so; a call after the lock is let go writes, and
/// the next opening records them.
#[tokio::test]
async fn an_opening_beside_a_writer_leaves_its_records_to_the_next() {
    let (heard, _guard) = warnings::Warnings::heard();
    let file = owing().await;
    heard.with("");
    let began = Instant::now();
    let store = file.opened_beside_a_writer().await;
    println!("opened in {:?}", began.elapsed());
    assert!(began.elapsed() < AT_ONCE, "{:?}", began.elapsed());
    let said = heard.with(NOT_WRITTEN);
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(records(&store).await.is_empty());
    // A later write of this store waits for the lock as long as any does.
    let wait: i64 = sqlx::query_scalar("PRAGMA busy_timeout")
        .fetch_one(store.writer())
        .await
        .unwrap();
    assert_eq!(wait, 5_000);
    close(store).await;

    let store = file.opened().await;
    assert_eq!(records(&store).await.len(), 2);
    assert!(heard.with(NOT_WRITTEN).is_empty());
    close(store).await;
}

/// The file and the time (milliseconds of the epoch) a second process opens at.
const FILE: &str = "ENDED_PARENT_FILE";
const AT: &str = "ENDED_PARENT_AT";

/// Two processes open the store that owes its records at one moment: both
/// open, and each record is there once.
#[tokio::test]
async fn two_processes_opening_at_once_record_it_once() {
    for _ in 0..5 {
        let file = owing().await;
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let at = (now + Duration::from_millis(400)).as_millis().to_string();
        let open = || {
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["the_process_that_opens", "--exact", "--nocapture"])
                .env(FILE, &file.path)
                .env(AT, &at)
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        };
        let both = [open(), open()];
        for one in both {
            let done = one.wait_with_output().unwrap();
            let said = String::from_utf8_lossy(&done.stdout);
            let errors = String::from_utf8_lossy(&done.stderr);
            assert!(done.status.success(), "{said}\n{errors}");
            assert!(said.contains("OPENED"), "{said}");
        }
        let store = StorageSqlx::open(&file.path).await.unwrap();
        assert_eq!(records(&store).await.len(), 2);
        close(store).await;
    }
}

/// One process's part; nothing where no test started it.
#[tokio::test]
async fn the_process_that_opens() {
    let (Ok(path), Ok(at)) = (std::env::var(FILE), std::env::var(AT)) else {
        return;
    };
    let at = UNIX_EPOCH + Duration::from_millis(at.parse().unwrap());
    if let Ok(wait) = at.duration_since(SystemTime::now()) {
        std::thread::sleep(wait);
    }
    let store = StorageSqlx::open(&path).await.unwrap();
    store.make_available().await.unwrap();
    println!("OPENED");
    close(store).await;
}

/// `migrate` alone, of a store never made available, writes the records too.
#[tokio::test]
async fn migrate_alone_writes_the_records() {
    for dump in [PROVEN, WAITING] {
        let file = File::left_as(dump).await;
        let store = StorageSqlx::open(&file.path).await.unwrap();
        store.migrate("older", &"1".repeat(64)).await.unwrap();
        assert_eq!(records(&store).await.len(), 2);
        close(store).await;
    }
}

/// C spends P's coins by its bytes alone, as the index of inputs has them: a
/// row of P's names no spender, or one that has ended. Neither the opening nor
/// the status review looks at P then, and C's change is offered as before.
/// Where a row of P's names any payment that stands, P is judged, and C is
/// recorded by its bytes beside that one.
#[tokio::test]
async fn a_payment_the_index_alone_shows_is_found_beside_one_a_row_names() {
    for (named, status, found) in [
        ("NULL", "failed", false),
        ("50", "failed", false),
        ("50", "unproven", true),
    ] {
        let file = owing().await;
        let mut raw = file.raw().await;
        let displace = format!(
            "INSERT INTO transactions \
               (transaction_id, user_id, status, reference, is_outgoing, description, txid) \
             VALUES (50, 1, '{status}', 'another', 1, '', '{}'); \
             UPDATE outputs SET spent_by = {named} WHERE spent_by = 3",
            "ab".repeat(32)
        );
        let displace = sqlx::raw_sql(sqlx::AssertSqlSafe(displace));
        displace.execute(&mut raw).await.unwrap();
        raw.close().await.unwrap();
        let store = file.opened().await;
        let of_c = |records: Vec<String>| {
            let of_c = records
                .iter()
                .filter(|r| r.contains(r#""transactionId":3}"#));
            of_c.count()
        };
        let expected = if found { 2 } else { 0 };
        assert_eq!(
            of_c(records(&store).await),
            expected,
            "{named} {status}, the opening"
        );
        MonitorStorage::review_status(&store).await.unwrap();
        assert_eq!(
            of_c(records(&store).await),
            expected,
            "{named} {status}, the review"
        );
        close(store).await;
    }
}
