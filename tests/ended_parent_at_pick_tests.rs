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

use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::WalletInterface;
use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx, Wallet, WalletStorageWriter};
use ended_parent::*;
use sqlx::Connection;
use standing::*;

/// The coins of the stores: two of C's change and G's one.
const OF_C: i64 = 6;
const OF_G: i64 = 8;

/// The marker of the warning that says an opening wrote no record.
const NOT_WRITTEN: &str = "ended_parent_records_not_written";

/// The marker of the warning that names a payment left unread.
const LEFT: &str = "ended_parent_left_unread";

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

async fn wallet(store: &StorageSqlx) -> W {
    let root = PrivateKey::from_hex(&"11".repeat(32)).unwrap();
    let w = Wallet::new(Some(root), store.clone(), unspent())
        .await
        .unwrap();
    store.set_chain_tracker(Arc::new(Headers)).await;
    let gate = MonitorStorage::set_max_acceptable_proof_height(store, u32::MAX);
    gate.await.unwrap();
    w
}

async fn change(file: &File, statement: &'static str) {
    let mut raw = file.raw().await;
    sqlx::raw_sql(statement).execute(&mut raw).await.unwrap();
    raw.close().await.unwrap();
}

/// A listing and the balance ahead of the first action write nothing and
/// count C's change still; after that action they do not.
#[tokio::test]
async fn a_read_ahead_of_the_first_action_writes_nothing_and_counts_the_change() {
    let file = owing(PROVEN).await;
    let store = file.opened_beside_a_writer().await;
    let [_, _, c, g] = names(&store).await;
    let w = wallet(&store).await;
    let before = rows(&store).await;
    assert_eq!(listed(&w).await, only(&[&c, &g]));
    assert_eq!(w.balance().await.unwrap().total, 7_831 + 10_000 + 4_000);
    assert_eq!(rows(&store).await, before);
    assert_eq!(pays_from(&store).await, [g]);
    assert!(!listed(&w).await.contains(&c));
    assert!(w.balance().await.unwrap().total < 4_000);
    close(store).await;
}

/// A coin of C's that the action must spend is refused by the payment it stands
/// on, and the refusal writes nothing. Once an action that is made wrote the
/// records, the refusal names the coin.
#[tokio::test]
async fn a_coin_of_it_that_must_be_spent_is_refused_by_name() {
    let file = owing(PROVEN).await;
    let store = file.opened_beside_a_writer().await;
    let [_, p, ..] = names(&store).await;
    let w = wallet(&store).await;
    let before = rows(&store).await;
    let refused = || async {
        let made = w.create_action_offering(at_once(1_000), APP, &[OF_C, OF_G], &[OF_C]);
        made.await.unwrap_err().to_string()
    };
    let said = refused().await;
    assert!(said.contains(&format!("{p} is failed")), "{said}");
    assert_eq!(rows(&store).await, before);
    assert_eq!(w.services().call_count("post_beef"), 0);
    pay(&w, 1_000).await;
    assert_eq!(records(&store).await.len(), 2);
    let said = refused().await;
    assert!(said.contains("built on one that ended"), "{said}");
    close(store).await;
}

/// Where the records cannot be written the action pays from the good coin, none
/// of them is left in part, and the next action writes them.
#[tokio::test]
async fn a_fault_of_the_records_stops_no_action() {
    let (heard, _guard) = warnings::Warnings::heard();
    let file = owing(PROVEN).await;
    let fault = "CREATE TRIGGER planted BEFORE INSERT ON monitor_events \
                 WHEN json_extract(NEW.details, '$.outputId') = 4 \
                 BEGIN SELECT RAISE(ABORT, 'planted'); END";
    change(&file, fault).await;
    heard.with("");
    let store = file.opened().await;
    assert_eq!(heard.with(NOT_WRITTEN).len(), 1);
    let [_, _, _, g] = names(&store).await;
    let w = wallet(&store).await;
    let paid = pay(&w, 1_000).await;
    let held = "SELECT DISTINCT txid FROM outputs WHERE spent_by = \
                (SELECT transaction_id FROM transactions WHERE txid = ?)";
    let held = sqlx::query_scalar(held).bind(&paid);
    let held: Vec<String> = held.fetch_all(store.pool()).await.unwrap();
    assert_eq!(held, [g.as_str()]);
    let said = heard.with(NOT_WRITTEN);
    assert!(said.len() == 1 && said[0].contains("planted"), "{said:?}");
    assert!(records(&store).await.is_empty());
    change(&file, "DROP TRIGGER planted").await;
    abort(&w, &paid).await;
    assert_eq!(pays_from(&store).await, [g]);
    assert_eq!(records(&store).await.len(), 2);
    assert!(heard.with(NOT_WRITTEN).is_empty());
    close(store).await;
}

/// A payment that cannot be judged is left and named by the first action, as
/// by an opening, and by no later one; both pay.
#[tokio::test]
async fn a_payment_that_does_not_read_is_named_once_and_the_action_pays() {
    let (heard, _guard) = warnings::Warnings::heard();
    let file = owing(PROVEN).await;
    let store = file.opened_beside_a_writer().await;
    let damage = "UPDATE transactions SET status = X'01' WHERE transaction_id = 3";
    change(&file, damage).await;
    let w = wallet(&store).await;
    heard.with("");
    for named in [1, 0] {
        w.create_action(at_once(500), APP).await.unwrap();
        let said = heard.with(LEFT);
        assert_eq!(said.len(), named, "{said:?}");
    }
    assert!(records(&store).await.is_empty());
    close(store).await;
}

/// Where no pass runs whole, by the opening or by an action, the log holds one
/// warning at each that the records are not written, with the fault, and never
/// one that names a payment left unread. The first whole pass names it, once.
#[tokio::test]
async fn a_payment_left_unread_is_named_by_the_first_pass_that_runs_whole() {
    let (heard, _guard) = warnings::Warnings::heard();
    let file = owing(PROVEN).await;
    let mut raw = file.raw().await;
    let second = format!(
        "INSERT INTO transactions (transaction_id, user_id, status, reference, is_outgoing, \
         description, txid) VALUES (50, 1, 'failed', 'second p', 1, '', '{}'), \
         (51, 1, X'01', 'second c', 1, '', '{}'); \
         INSERT INTO proven_tx_reqs (txid, status, raw_tx) VALUES ('{0}', 'invalid', X''); \
         INSERT INTO outputs (user_id, transaction_id, vout, satoshis, provided_by, purpose, \
         type, spent_by) VALUES (1, 50, 0, 500, 'storage', 'change', 'P2PKH', 51); \
         CREATE TRIGGER planted BEFORE INSERT ON monitor_events \
         WHEN NEW.event = 'inputHeldByAnother' BEGIN SELECT RAISE(ABORT, 'planted'); END",
        "ab".repeat(32),
        "cd".repeat(32),
    );
    let second = sqlx::raw_sql(sqlx::AssertSqlSafe(second));
    second.execute(&mut raw).await.unwrap();
    raw.close().await.unwrap();
    heard.with("");
    let store = file.opened().await;
    let not_whole = || {
        let said = heard.with("ended_parent");
        println!("{said:?}");
        assert!(said.len() == 1 && said[0].contains(NOT_WRITTEN), "{said:?}");
        assert!(said[0].contains("planted"), "{said:?}");
    };
    not_whole();
    let w = wallet(&store).await;
    for _ in 0..2 {
        let paid = pay(&w, 1_000).await;
        not_whole();
        abort(&w, &paid).await;
    }
    change(&file, "DROP TRIGGER planted").await;
    for named in [1, 0] {
        w.create_action(at_once(500), APP).await.unwrap();
        let said = heard.with("ended_parent");
        assert_eq!(said.len(), named, "{said:?}");
        assert!(said.iter().all(|one| one.contains(LEFT)), "{said:?}");
    }
    assert_eq!(records(&store).await.len(), 2);
    close(store).await;
}

/// The file a second process opens, and which of the two it is.
const FILE: &str = "ENDED_PARENT_PICK_FILE";
const WHICH: &str = "ENDED_PARENT_PICK_WHICH";

/// Waits for `path` to be there.
async fn there(path: &str) {
    for _ in 0..6_000 {
        if std::path::Path::new(path).exists() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("{path} never came");
}

/// Two processes open the store beside a writer, so both leave the records;
/// it lets go and both pay at one moment: each does, from a good coin of its
/// own, and each record is there once.
#[tokio::test]
async fn two_processes_that_both_owe_the_records_both_pay() {
    for _ in 0..3 {
        let file = owing(PROVEN).await;
        let store = file.opened().await;
        let [_, _, _, g] = names(&store).await;
        let w = wallet(&store).await;
        let root = PrivateKey::from_hex(&"11".repeat(32)).unwrap();
        let second = fund(&root, &w, SUFFIXES[1]).await;
        mined_at(&store, &second, HEIGHT + 1).await;
        drop(w);
        close(store).await;
        // An action takes one coin and wishes for no more change.
        change(
            &file,
            "UPDATE output_baskets SET number_of_desired_utxos = 1; \
             DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'",
        )
        .await;

        let mut writer = file.raw().await;
        let begin = sqlx::query("BEGIN IMMEDIATE").execute(&mut writer).await;
        begin.unwrap();
        let start = |which: &str| {
            Command::new(std::env::current_exe().unwrap())
                .args(["the_process_that_pays", "--exact", "--nocapture"])
                .env(FILE, &file.path)
                .env(WHICH, which)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        };
        let both = [start("one"), start("two")];
        for which in ["one", "two"] {
            there(&format!("{}.{which}", file.path)).await;
        }
        sqlx::query("ROLLBACK").execute(&mut writer).await.unwrap();
        writer.close().await.unwrap();
        std::fs::write(format!("{}.go", file.path), "").unwrap();
        let mut from = Vec::new();
        for one in both {
            let done = one.wait_with_output().unwrap();
            let said = String::from_utf8_lossy(&done.stdout).into_owned();
            let errors = String::from_utf8_lossy(&done.stderr);
            assert!(done.status.success(), "{said}\n{errors}");
            let paid = said.lines().find_map(|line| line.split("PAID ").nth(1));
            from.push(paid.unwrap_or_else(|| panic!("{said}")).to_string());
        }
        from.sort();
        let mut good = [g, second];
        good.sort();
        assert_eq!(from, good);
        let store = StorageSqlx::open(&file.path).await.unwrap();
        assert_eq!(records(&store).await.len(), 2);
        close(store).await;
    }
}

/// One process's part; nothing where no test started it.
#[tokio::test]
async fn the_process_that_pays() {
    let (Ok(path), Ok(which)) = (std::env::var(FILE), std::env::var(WHICH)) else {
        return;
    };
    let store = StorageSqlx::open(&path).await.unwrap();
    store.make_available().await.unwrap();
    assert!(records(&store).await.is_empty());
    std::fs::write(format!("{path}.{which}"), "").unwrap();
    there(&format!("{path}.go")).await;
    println!("PAID {}", pays_from(&store).await.join(" "));
    close(store).await;
}
