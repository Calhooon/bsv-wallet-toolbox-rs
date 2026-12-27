//! THE ABORT'S DOORS READ WHAT A BROADCASTER MAY HOLD AS EVERY ROAD DOES
//! (#944, `held.rs`). P spends a coin; H spends P's change and a second coin;
//! K, a `completed` transaction another device brought, spends P's payment
//! output.
#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{MerklePath, Transaction, TransactionInput, TransactionOutput};
use bsv_wallet_toolbox_rs::StorageSqlx;
use standing::*;

struct Line {
    store: StorageSqlx,
    w: W,
    funds: [String; 2],
    p: String,
    h: String,
}

async fn set_words(store: &StorageSqlx, txid: &str, row: &str, asks: &str) {
    for (statement, word) in [
        ("UPDATE transactions SET status = ? WHERE txid = ?", row),
        ("UPDATE proven_tx_reqs SET status = ? WHERE txid = ?", asks),
    ] {
        let set = sqlx::query(statement).bind(word).bind(txid);
        set.execute(store.writer()).await.unwrap();
    }
}

/// The store knows by their bytes alone what is built on P: no coin's row of
/// P's names its spender, as a sync of an older store leaves it.
async fn by_bytes_alone(line: &Line) {
    let unnamed = "UPDATE outputs SET spent_by = NULL WHERE txid = ?";
    sql(&line.store, unnamed, &line.p).await;
}

/// P and H, neither posted.
async fn line() -> Line {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    let first = fund(&root, &w, SUFFIXES[0]).await;
    let p = pay(&w, 1000).await;
    set_words(&store, &p, "unproven", "unmined").await;
    let second = fund(&root, &w, SUFFIXES[1]).await;
    let h = pay(&w, 12_000).await;
    for txid in [&p, &h] {
        set_words(&store, txid, "nosend", "nosend").await;
    }
    let funds = [first, second];
    Line {
        store,
        w,
        funds,
        p,
        h,
    }
}

/// A transaction of nobody's here that spends `source`'s output 0.
fn spending(source: &str) -> Transaction {
    let mut tx = Transaction::new();
    let mut input = TransactionInput::new(source.parse().unwrap(), 0);
    input.unlocking_script = Some(common::anyone_unlock());
    tx.inputs_mut().push(input);
    tx.outputs_mut()
        .push(TransactionOutput::new(777, common::other_lock()));
    tx
}

/// The proof of `tx` at [`HEIGHT`], its root checked by this store or not.
async fn proof_row(store: &StorageSqlx, tx: &Transaction, checked: bool) {
    let (txid, path) = (tx.id(), path_of(&tx.id()));
    let root = MerklePath::from_binary(&path)
        .unwrap()
        .compute_root(Some(bsv_rs::Txid::from_hex(&txid).unwrap()))
        .unwrap()
        .to_string();
    sqlx::query(
        "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
         VALUES (?, ?, 0, '', ?, ?, ?)",
    )
    .bind(&txid)
    .bind(HEIGHT)
    .bind(&root)
    .bind(&path)
    .bind(tx.to_binary())
    .execute(store.writer())
    .await
    .unwrap();
    if checked {
        let check = "INSERT INTO proof_root_checks (txid, height, merkle_root) VALUES (?, ?, ?)";
        let check = sqlx::query(check).bind(&txid).bind(HEIGHT).bind(&root);
        check.execute(store.writer()).await.unwrap();
    }
    store.index_inputs_again().await.unwrap();
}

/// K, `completed`, spends P's payment output by its bytes.
async fn completed_on(line: &Line, checked: bool) -> String {
    let k = spending(&line.p);
    sqlx::query(
        "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, version, \
         lock_time, description, txid, raw_tx) \
         SELECT user_id, 'completed', 'k', 0, 777, 1, 0, 'brought by a sync', ?1, ?2 \
         FROM transactions WHERE txid = ?3",
    )
    .bind(k.id())
    .bind(k.to_binary())
    .bind(&line.p)
    .execute(line.store.writer())
    .await
    .unwrap();
    proof_row(&line.store, &k, checked).await;
    let linked = "UPDATE transactions SET proven_tx_id = \
        (SELECT proven_tx_id FROM proven_txs p WHERE p.txid = transactions.txid) WHERE txid = ?";
    sql(&line.store, linked, &k.id()).await;
    k.id()
}

/// Every word and coin of the line.
async fn read(line: &Line) -> String {
    let of = |txid: String| async move {
        let row = word(&line.store, &txid).await;
        let asks = request(&line.store, &txid).await.unwrap_or_default();
        format!("{row}/{asks}")
    };
    let mut coins = Vec::new();
    for fund in &line.funds {
        let (free, by) = coin(&line.store, fund).await;
        let by = match by.as_deref() {
            None => "nobody",
            Some(by) if by == line.p => "P",
            Some(by) if by == line.h => "H",
            Some(_) => "another",
        };
        coins.push(format!("{}{by}", if free { "free," } else { "" }));
    }
    let (p, h) = (of(line.p.clone()).await, of(line.h.clone()).await);
    format!("P {p} H {h} coins {coins:?}")
}

fn told(wrong: &[String]) {
    assert!(wrong.is_empty(), "{}\n{}", wrong.len(), wrong.join("\n"));
}

/// What stands on P in a history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum On {
    HeldAndUnchecked,
    Unchecked,
    Checked,
}

/// A payment a `completed` one is built on is not ended by an abort, whether
/// this store checked that one's proof or not, and nothing is written.
#[tokio::test]
async fn a_payment_a_completed_one_is_built_on_is_not_aborted() {
    let mut wrong = Vec::new();
    for row in ["nosend", "unprocessed", "nonfinal", "unfail", "sending"] {
        for on in [On::HeldAndUnchecked, On::Unchecked, On::Checked] {
            let line = line().await;
            let asks = if row == "nosend" { "nosend" } else { "unsent" };
            set_words(&line.store, &line.p, row, asks).await;
            if on == On::HeldAndUnchecked {
                set_words(&line.store, &line.h, "unproven", "unmined").await;
            } else {
                // H is another's concern here: it never was.
                set_words(&line.store, &line.h, "failed", "invalid").await;
            }
            completed_on(&line, on == On::Checked).await;
            by_bytes_alone(&line).await;
            let before = read(&line).await;
            let said = try_abort(&line.w, &line.p).await;
            let after = read(&line).await;
            println!("{row} {on:?}: {said:?}\n  before {before}\n  after  {after}");
            if said.is_ok() || after != before {
                wrong.push(format!("{row} {on:?}: {said:?} {before} -> {after}"));
            }
        }
    }
    told(&wrong);
}
