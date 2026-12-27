//! THE ABORT'S DOORS READ WHAT A BROADCASTER MAY HOLD AS EVERY ROAD DOES
//! (#944, `held.rs`). P spends a coin; H spends P's change and a second coin;
//! K, a `completed` transaction another device brought, spends P's payment
//! output. X, another's transaction, spends the coin P spends.
#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use async_trait::async_trait;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::ChainTracker;
use bsv_rs::transaction::{MerklePath, Transaction, TransactionInput, TransactionOutput};
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::*;
use bsv_wallet_toolbox_rs::{MonitorStorage, Result as ToolboxResult, StorageSqlx};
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

/// Every status source answers that it does not know `txid`.
fn absent(txid: &str) -> MockWalletServices {
    MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(false))
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            name: "status".into(),
            status: "success".into(),
            error: None,
            results: vec![TxStatusDetail::new(txid, "unknown", None)],
        }))
        .build()
}

async fn aborted_or_retired(line: &Line, road: &str, txid: &str) -> Result<(), String> {
    if road == "abort" {
        return try_abort(&line.w, txid).await;
    }
    let services = absent(txid);
    let done = line
        .store
        .retire_undeliverable_txid(&services, txid, "invalid");
    done.await.map(|_| ()).map_err(|e| e.to_string())
}

async fn at_the_gate(store: &StorageSqlx, gate: u32) {
    let set = MonitorStorage::set_max_acceptable_proof_height(store, gate);
    set.await.unwrap();
}

/// P, taken by a broadcaster, and H on it, taken too; X's checked proof.
async fn beaten(row: &str) -> Line {
    let line = line().await;
    let asks = if row == "unproven" {
        "unmined"
    } else {
        "unsent"
    };
    set_words(&line.store, &line.h, "unproven", "unmined").await;
    seen(&line.store, &line.p).await;
    set_words(&line.store, &line.p, row, asks).await;
    proof_row(&line.store, &spending(&line.funds[0]), true).await;
    line
}

/// A payment a broadcaster took is refused while the proof is short of the
/// depth, and at the depth ends with all that is built on it; the coin the
/// proof shows spent is no coin, and is never offered again.
#[tokio::test]
async fn a_taken_payment_another_proof_has_beaten_ends_by_the_abort_and_the_retire() {
    let mut wrong = Vec::new();
    for road in ["abort", "retire"] {
        for row in ["sending", "unproven"] {
            for gate in [HEIGHT - 1, HEIGHT] {
                let line = beaten(row).await;
                at_the_gate(&line.store, gate).await;
                let before = read(&line).await;
                let said = aborted_or_retired(&line, road, &line.p).await;
                let after = read(&line).await;
                println!("{road} {row} {gate}: {said:?}\n  before {before}\n  after  {after}");
                let ends = gate == HEIGHT;
                let right = match ends {
                    true => {
                        said.is_ok()
                            && word(&line.store, &line.p).await == "failed"
                            && word(&line.store, &line.h).await == "failed"
                            && !coin(&line.store, &line.funds[0]).await.0
                    }
                    false => said.is_err() && after == before,
                };
                if !right {
                    wrong.push(format!("{road} {row} {gate}: {said:?} {before} -> {after}"));
                }
            }
        }
    }
    told(&wrong);
}

/// The coins of a payment that ends come back but for the lost ones: of H,
/// built on the beaten P, its own second coin comes back and P's change does
/// not; of a payment never sent, the coin another's proof spends does not.
#[tokio::test]
async fn a_coin_a_proof_shows_lost_is_not_given_back_by_an_abort() {
    let line = beaten("unproven").await;
    aborted_or_retired(&line, "abort", &line.h).await.unwrap();
    let after = read(&line).await;
    let want = "P unproven/unmined H failed/invalid coins [\"P\", \"free,nobody\"]";
    assert_eq!(after, want);
    let change: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM outputs WHERE txid = ? AND change = 1 AND spendable = 1",
    )
    .bind(&line.p)
    .fetch_one(line.store.pool())
    .await
    .unwrap();
    assert_eq!(change, 0, "a coin P never makes");

    let line = self::line().await;
    set_words(&line.store, &line.h, "failed", "invalid").await;
    proof_row(&line.store, &spending(&line.funds[0]), true).await;
    by_bytes_alone(&line).await;
    try_abort(&line.w, &line.p).await.unwrap();
    let after = read(&line).await;
    assert_eq!(
        after,
        "P failed/invalid H failed/invalid coins [\"P\", \"H\"]"
    );
    let checks = "SELECT last_verdict FROM locked_input_checks c \
        JOIN outputs o ON o.output_id = c.output_id WHERE o.txid = ?";
    let checks: Vec<String> = sqlx::query_scalar(checks)
        .bind(&line.funds[0])
        .fetch_all(line.store.pool())
        .await
        .unwrap();
    assert_eq!(checks, ["spent-proven"]);
}

/// A fault in what ends H leaves P as it was: one write, by either door.
#[tokio::test]
async fn a_beaten_payment_ends_with_what_is_built_on_it_in_one_write() {
    for road in ["abort", "retire"] {
        let line = beaten("unproven").await;
        let before = read(&line).await;
        let cut = format!(
            "CREATE TRIGGER cut BEFORE UPDATE ON proven_tx_reqs \
             WHEN OLD.txid = '{}' BEGIN SELECT RAISE(ABORT, 'cut'); END",
            line.h
        );
        let cut = sqlx::query(sqlx::AssertSqlSafe(cut));
        cut.execute(line.store.writer()).await.unwrap();
        let said = aborted_or_retired(&line, road, &line.p).await;
        assert!(said.is_err(), "{road}");
        assert_eq!(read(&line).await, before, "{road}");
    }
}

/// A request with a take on record is not ended by a host's word also where
/// no row of its transaction stands.
#[tokio::test]
async fn a_taken_request_beside_an_ended_row_is_not_retired() {
    let line = line().await;
    seen(&line.store, &line.p).await;
    set_words(&line.store, &line.p, "failed", "unmined").await;
    let before = read(&line).await;
    let said = aborted_or_retired(&line, "retire", &line.p).await;
    assert!(said.is_err(), "{said:?}");
    assert_eq!(read(&line).await, before);
}

/// Services by which every coin reads unspent, and which bring the proof of
/// `mined` when the first is asked of.
struct ProofComesMeanwhile {
    inner: MockWalletServices,
    store: StorageSqlx,
    mined: String,
}

#[async_trait]
impl WalletServices for ProofComesMeanwhile {
    async fn is_utxo(&self, _: &str, _: u32, _: &[u8]) -> UtxoVerdict {
        if word(&self.store, &self.mined).await != "completed" {
            mined(&self.store, &self.mined).await;
        }
        UtxoVerdict::UnspentHint
    }
    async fn get_chain_tracker(&self) -> ToolboxResult<&dyn ChainTracker> {
        self.inner.get_chain_tracker().await
    }
    async fn get_height(&self) -> ToolboxResult<u32> {
        self.inner.get_height().await
    }
    async fn get_header_for_height(&self, height: u32) -> ToolboxResult<Vec<u8>> {
        self.inner.get_header_for_height(height).await
    }
    async fn hash_to_header(&self, hash: &str) -> ToolboxResult<BlockHeader> {
        self.inner.hash_to_header(hash).await
    }
    async fn get_raw_tx(&self, txid: &str, next: bool) -> ToolboxResult<GetRawTxResult> {
        self.inner.get_raw_tx(txid, next).await
    }
    async fn get_merkle_path(&self, txid: &str, next: bool) -> ToolboxResult<GetMerklePathResult> {
        self.inner.get_merkle_path(txid, next).await
    }
    async fn post_beef(&self, beef: &[u8], txids: &[String]) -> ToolboxResult<Vec<PostBeefResult>> {
        self.inner.post_beef(beef, txids).await
    }
    async fn get_utxo_status(
        &self,
        output: &str,
        format: Option<GetUtxoStatusOutputFormat>,
        outpoint: Option<&str>,
        next: bool,
    ) -> ToolboxResult<GetUtxoStatusResult> {
        self.inner
            .get_utxo_status(output, format, outpoint, next)
            .await
    }
    async fn get_status_for_txids(
        &self,
        txids: &[String],
        next: bool,
    ) -> ToolboxResult<GetStatusForTxidsResult> {
        self.inner.get_status_for_txids(txids, next).await
    }
    async fn get_bsv_exchange_rate(&self) -> ToolboxResult<f64> {
        self.inner.get_bsv_exchange_rate().await
    }
    async fn get_fiat_exchange_rate(
        &self,
        currency: FiatCurrency,
        base: Option<FiatCurrency>,
    ) -> ToolboxResult<f64> {
        self.inner.get_fiat_exchange_rate(currency, base).await
    }
    fn hash_output_script(&self, script: &[u8]) -> String {
        self.inner.hash_output_script(script)
    }
    async fn n_lock_time_is_final(&self, lock_time: u32) -> ToolboxResult<bool> {
        self.inner.n_lock_time_is_final(lock_time).await
    }
    async fn n_lock_time_is_final_for_tx(&self, input: NLockTimeInput) -> ToolboxResult<bool> {
        self.inner.n_lock_time_is_final_for_tx(input).await
    }
    async fn get_beef(&self, txid: &str, known: &[String]) -> ToolboxResult<GetBeefResult> {
        self.inner.get_beef(txid, known).await
    }
}

/// The coins of an ended line are asked after once its end is written. The
/// proof of a transaction built on it that comes meanwhile shows the line in
/// the chain: no coin it spends is given back.
#[tokio::test]
async fn a_coin_is_not_given_back_once_a_mined_grandchild_shows_it_spent() {
    let line = line().await;
    let store = &line.store;
    set_words(store, &line.h, "unproven", "unmined").await;
    let grandchild = pay(&line.w, 3000).await;
    for txid in [&line.p, &line.h, &grandchild] {
        set_words(store, txid, "sending", "unsent").await;
    }
    let services = ProofComesMeanwhile {
        inner: absent(&line.p),
        store: store.clone(),
        mined: grandchild.clone(),
    };
    let done = store.retire_poisoned_chain(&services, &line.p, "invalid", true);
    let report = done.await.unwrap();
    assert_eq!(report.failed, 3);
    assert_eq!(word(store, &grandchild).await, "completed");
    let coins = (
        coin(store, &line.funds[0]).await,
        coin(store, &line.funds[1]).await,
    );
    let own = |txid: &String| (false, Some(txid.clone()));
    assert_eq!(coins, (own(&line.p), own(&line.h)));
    assert_eq!((report.restored, report.kept), (0, 2));
}

/// A line that evidence has ended does not stand on a status source's old
/// word of it: the review ends it at the depth, and not short of it.
#[tokio::test]
async fn an_old_word_of_a_status_source_keeps_no_beaten_line() {
    let mut wrong = Vec::new();
    for of_the_root in [true, false] {
        for gate in [HEIGHT - 1, HEIGHT] {
            let line = beaten("unproven").await;
            let of = if of_the_root { &line.p } else { &line.h };
            line.store
                .mark_transaction_seen_on_network_by(of, "chain")
                .await
                .unwrap();
            set_words(&line.store, &line.p, "failed", "doubleSpend").await;
            at_the_gate(&line.store, gate).await;
            MonitorStorage::review_status(&line.store).await.unwrap();
            let ended = word(&line.store, &line.h).await == "failed";
            if ended != (gate == HEIGHT) {
                let after = read(&line).await;
                wrong.push(format!("the root's {of_the_root}, gate {gate}: {after}"));
            }
        }
    }
    told(&wrong);
}

/// `raise_if_held` applies a status source's word as every take is: a payment
/// given up is taken back with its coin, and a beaten one is not raised.
#[tokio::test]
async fn a_root_a_source_holds_is_raised_as_every_take_is() {
    let known = |txid: &str| {
        MockWalletServices::builder()
            .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
                name: "status".into(),
                status: "success".into(),
                error: None,
                results: vec![TxStatusDetail::new(txid, "known", Some(0))],
            }))
            .build()
    };
    let line = line().await;
    set_words(&line.store, &line.h, "failed", "invalid").await;
    set_words(&line.store, &line.p, "sending", "unsent").await;
    abort(&line.w, &line.p).await;
    assert!(coin(&line.store, &line.funds[0]).await.0);
    let raised = line.store.raise_if_held(&known(&line.p), &line.p).await;
    assert!(raised.unwrap());
    let after = read(&line).await;
    assert_eq!(
        after,
        "P unproven/unmined H failed/invalid coins [\"P\", \"H\"]"
    );

    let line = beaten("sending").await;
    let before = read(&line).await;
    let raised = line.store.raise_if_held(&known(&line.p), &line.p).await;
    assert!(!raised.unwrap());
    assert_eq!(read(&line).await, before);
}

/// An explorer that has not seen the competitor's block lists the coin
/// unspent: the proof on record is the word, and the retire of the chain gives
/// back the other coins alone.
#[tokio::test]
async fn an_explorers_unspent_word_gives_back_no_coin_a_proof_shows_lost() {
    let line = beaten("unproven").await;
    let services = MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(true))
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            name: "status".into(),
            status: "success".into(),
            error: None,
            results: vec![TxStatusDetail::new(&line.p, "unknown", None)],
        }))
        .build();
    let done = line
        .store
        .retire_poisoned_chain(&services, &line.p, "invalid", true);
    let report = done.await.unwrap();
    let after = read(&line).await;
    let want = "P failed/invalid H failed/invalid coins [\"P\", \"free,nobody\"]";
    assert_eq!(after, want);
    assert_eq!((report.restored, report.kept), (1, 1));
}
