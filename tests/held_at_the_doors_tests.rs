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
use bsv_rs::transaction::{
    ChainTracker, ChainTrackerError, MerklePath, Transaction, TransactionInput, TransactionOutput,
};
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::*;
use bsv_wallet_toolbox_rs::storage::sqlx::PoisonOutcome;
use bsv_wallet_toolbox_rs::{
    MonitorStorage, Result as ToolboxResult, StorageSqlx, WalletStorageProvider,
    WalletStorageWriter,
};
use standing::with_and_without::{scenes, the_same_each_time};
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
            heard: Vec::new(),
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

/// A service's `seen` kept beside its later word ends as any take does: at the
/// depth of another's checked proof, by either door, with what is built on it,
/// and with the same coins given back; short of it, by neither.
#[tokio::test]
async fn a_word_kept_beside_a_later_one_keeps_no_beaten_payment() {
    let stands = r#"P unproven/unmined H unproven/unmined coins ["P", "H"]"#;
    let both = r#"P failed/invalid H failed/invalid coins ["P", "H"]"#;
    let h_alone = r#"P unproven/unmined H failed/invalid coins ["P", "free,nobody"]"#;
    for later in [None, Some("rejected"), Some("doubleSpend"), Some("unknown")] {
        for (road, of_h, ended) in [
            ("abort", false, both),
            ("retire", false, both),
            ("abort", true, h_alone),
        ] {
            for gate in [HEIGHT - 1, HEIGHT] {
                let line = beaten("unproven").await;
                let words = later.map(|later| ["seen", later]).into_iter().flatten();
                for word in words {
                    for txid in [&line.p, &line.h] {
                        let told = line.store.record_broadcast_status(txid, "a node", word);
                        told.await.unwrap();
                    }
                }
                at_the_gate(&line.store, gate).await;
                let txid = if of_h { &line.h } else { &line.p };
                let said = aborted_or_retired(&line, road, txid).await;
                let case = format!("{later:?} {road} {of_h} {gate}: {said:?}");
                assert_eq!(said.is_ok(), gate == HEIGHT, "{case}");
                let want = if gate == HEIGHT { ended } else { stands };
                assert_eq!(read(&line).await, want, "{case}");
            }
        }
    }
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
            // Heard before the proof was at the depth.
            at_the_gate(&line.store, HEIGHT - 1).await;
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
                heard: Vec::new(),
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
            heard: Vec::new(),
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

/// Every status source answers `status` of `txid`, and every coin reads
/// `unspent`.
fn says(txid: &str, status: &str, unspent: bool) -> MockWalletServices {
    MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(unspent))
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "status".into(),
            status: "success".into(),
            error: None,
            results: vec![TxStatusDetail::new(txid, status, Some(0))],
        }))
        .build()
}

/// Headers whose service answers nobody.
struct NoHeaders;

#[async_trait]
impl ChainTracker for NoHeaders {
    async fn is_valid_root_for_height(&self, _: &str, _: u32) -> Result<bool, ChainTrackerError> {
        Err(ChainTrackerError::NetworkError("down".into()))
    }
    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Err(ChainTrackerError::NetworkError("down".into()))
    }
}

/// What keeps a source's word of P from being applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Against {
    /// X, which another device of the wallet's recorded, is proven short of
    /// the depth.
    ShortOfTheGate,
    /// The same, its root on no record and confirmed when asked.
    ConfirmedWhenAsked,
    /// The same, and no header service answers.
    NobodyAnswers,
    /// P ended on X's proof, and the depth asked was raised since.
    EndedOnEvidence,
    /// P was given up, and X is proven short of the depth.
    GivenUpAndShort,
    /// P was given up and no copy of its bytes hashes to its txid.
    NoBytes,
}

const EVERY_AGAINST: [Against; 6] = [
    Against::ShortOfTheGate,
    Against::ConfirmedWhenAsked,
    Against::NobodyAnswers,
    Against::EndedOnEvidence,
    Against::GivenUpAndShort,
    Against::NoBytes,
];

async fn against(what: Against) -> Line {
    let line = line().await;
    let store = &line.store;
    set_words(store, &line.h, "failed", "invalid").await;
    by_bytes_alone(&line).await;
    set_words(store, &line.p, "sending", "unsent").await;
    let x = spending(&line.funds[0]);
    match what {
        Against::EndedOnEvidence => {
            proof_row(store, &x, true).await;
            aborted_or_retired(&line, "retire", &line.p).await.unwrap();
        }
        Against::NoBytes => {
            abort(&line.w, &line.p).await;
            let row = "UPDATE transactions SET raw_tx = NULL WHERE txid = ?";
            sql(store, row, &line.p).await;
            let request = "UPDATE proven_tx_reqs SET raw_tx = x'00' WHERE txid = ?";
            sql(store, request, &line.p).await;
        }
        _ => {
            if what == Against::GivenUpAndShort {
                abort(&line.w, &line.p).await;
            }
            let asked = [Against::ConfirmedWhenAsked, Against::NobodyAnswers];
            proof_row(store, &x, !asked.contains(&what)).await;
            sqlx::query(
                "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
                 version, lock_time, description, txid, raw_tx) \
                 SELECT user_id, 'unproven', 'x', 1, 777, 1, 0, 'another device', ?1, ?2 \
                 FROM transactions WHERE txid = ?3",
            )
            .bind(x.id())
            .bind(x.to_binary())
            .bind(&line.p)
            .execute(store.writer())
            .await
            .unwrap();
            sqlx::query(
                "UPDATE outputs SET spendable = 0, spent_by = \
                 (SELECT transaction_id FROM transactions WHERE txid = ?1) WHERE txid = ?2",
            )
            .bind(x.id())
            .bind(&line.funds[0])
            .execute(store.writer())
            .await
            .unwrap();
            store.index_inputs_again().await.unwrap();
        }
    }
    at_the_gate(store, HEIGHT - 1).await;
    if what == Against::NobodyAnswers {
        store
            .set_chain_tracker(std::sync::Arc::new(NoHeaders))
            .await;
    }
    line
}

/// The words the memory of broadcasts holds of `txid`.
async fn memory(store: &StorageSqlx, txid: &str) -> Vec<String> {
    let rows = "SELECT provider || ' ' || status FROM broadcast_seen WHERE txid = ? ORDER BY 1";
    let rows = sqlx::query_scalar(rows).bind(txid);
    rows.fetch_all(store.pool()).await.unwrap()
}

/// A status source holds P and its word cannot be applied: the raise answers
/// no, the retire of the chain, a dry run too, retires nothing and says why,
/// nothing is recorded, and each later call answers as if the source had not been asked.
#[tokio::test]
async fn a_sources_word_that_is_not_applied_is_not_recorded_and_changes_no_later_answer() {
    let mut wrong = Vec::new();
    for what in EVERY_AGAINST {
        for then in ["abort", "retire", "chain"] {
            let mut answers = Vec::new();
            for call in ["none", "raise", "chain", "dry run"] {
                let line = against(what).await;
                let (store, p) = (&line.store, &line.p);
                let before = (read(&line).await, memory(store, p).await);
                let known = says(p, "known", false);
                let right = match call {
                    "none" => true,
                    "raise" => !store.raise_if_held(&known, p).await.unwrap(),
                    _ => {
                        let real = call == "chain";
                        let done = store.retire_poisoned_chain(&known, p, "invalid", real);
                        let report = done.await.unwrap();
                        report.outcome == PoisonOutcome::Held
                            && !report.executed
                            && report.left.len() == 1
                            && report.left[0].txid == *p
                    }
                };
                let after = (read(&line).await, memory(store, p).await);
                if !right || after != before {
                    wrong.push(format!("{what:?} {call}: {right} {before:?} -> {after:?}"));
                }
                let later = match then {
                    "chain" => {
                        let gone = absent(p);
                        let done = store.retire_poisoned_chain(&gone, p, "invalid", true);
                        format!("{:?}", done.await.map(|r| (r.outcome, r.failed)))
                    }
                    road => format!("{:?}", aborted_or_retired(&line, road, p).await),
                };
                let later = later.replace(p.as_str(), "P");
                answers.push((call, format!("{later} -> {}", read(&line).await)));
            }
            for (call, answer) in &answers[1..] {
                if *answer != answers[0].1 {
                    let without = &answers[0].1;
                    wrong.push(format!(
                        "{what:?} {call}, {then}: {answer}\n  not {without}"
                    ));
                }
            }
        }
    }
    told(&wrong);
}

/// The bytes of a store's file and of the log beside it.
fn bytes_of(file: &std::path::Path) -> (Vec<u8>, Vec<u8>) {
    let log = file.with_extension("db-wal");
    (
        std::fs::read(file).unwrap(),
        std::fs::read(log).unwrap_or_default(),
    )
}

/// Where a status source holds the root, the dry run of a chain's retire
/// answers the report the real run answers, whether the source's word can be
/// applied or not, and leaves the store's file and its log byte for byte.
#[tokio::test]
async fn a_dry_run_answers_what_the_real_run_answers_and_writes_nothing() {
    let mut wrong = Vec::new();
    let folder = tempfile::tempdir().unwrap();
    for what in EVERY_AGAINST.into_iter().map(Some).chain([None]) {
        for word in ["known", "mined"] {
            let line = match what {
                Some(what) => against(what).await,
                None => line().await,
            };
            let p = &line.p;
            let file = folder.path().join(format!("{what:?}-{word}.db"));
            // `mode`: else the copy of a store in memory is in memory too.
            let into = format!("file:{}?mode=rwc", file.display());
            let copy = sqlx::query("VACUUM INTO ?").bind(into);
            copy.execute(line.store.writer()).await.unwrap();
            let store = StorageSqlx::open(file.to_str().unwrap()).await.unwrap();
            store.make_available().await.unwrap();
            match what {
                Some(Against::NobodyAnswers) => {
                    store
                        .set_chain_tracker(std::sync::Arc::new(NoHeaders))
                        .await
                }
                _ => store.set_chain_tracker(std::sync::Arc::new(Headers)).await,
            }
            let holds = says(p, word, false);
            // Held throughout: a dry run that took the writer would be refused.
            let writer = store.write_tx().await.unwrap();
            let before = bytes_of(&file);
            let dry = store.retire_poisoned_chain(&holds, p, "invalid", false);
            let dry = dry.await.unwrap();
            if bytes_of(&file) != before {
                wrong.push(format!("{what:?} {word}: the dry run wrote"));
            }
            writer.rollback().await.unwrap();
            let real = store.retire_poisoned_chain(&holds, p, "invalid", true);
            let real = real.await.unwrap();
            if bytes_of(&file) == before {
                wrong.push(format!("{what:?} {word}: the real run's write is not seen"));
            }
            let expected = match what {
                Some(_) => PoisonOutcome::Held,
                None => PoisonOutcome::Alive,
            };
            if dry != real || real.outcome != expected {
                wrong.push(format!(
                    "{what:?} {word}: dry {:?} left {:?}\n  real {:?} left {:?}",
                    dry.outcome, dry.left, real.outcome, real.left
                ));
            }
        }
    }
    told(&wrong);
}

/// The climb of a chain passes a parent a source holds: its word is on record
/// only where it could be applied.
#[tokio::test]
async fn the_climb_records_no_word_that_could_not_be_applied() {
    for (stands_against, recorded) in [(true, false), (false, true)] {
        let line = match stands_against {
            true => against(Against::ShortOfTheGate).await,
            false => line().await,
        };
        let (store, p) = (&line.store, &line.p);
        let row = "UPDATE outputs SET spent_by = \
            (SELECT transaction_id FROM transactions WHERE reference <> 'x' ORDER BY transaction_id DESC LIMIT 1) \
            WHERE txid = ? AND change = 1";
        sql(store, row, p).await;
        set_words(store, p, "sending", "unsent").await;
        set_words(store, &line.h, "sending", "unsent").await;
        let known = says(p, "known", false);
        let (root, climbed) = store.poisoned_root_of(&known, &line.h, 60).await.unwrap();
        assert_eq!((&root, climbed.len()), (&line.h, 0));
        let heard = memory(store, p).await == ["chain seen"];
        assert_eq!(heard, recorded, "{:?}", memory(store, p).await);
    }
}

/// A status source's word raises no payment a checked proof has beaten,
/// itself or through what it is built on, whichever door hears it.
#[tokio::test]
async fn a_status_sources_word_raises_no_beaten_payment() {
    let mut wrong = Vec::new();
    for of_p in [true, false] {
        for row in ["sending", "failed"] {
            for door in ["retire", "raise", "chain", "unfail"] {
                let line = beaten("sending").await;
                let store = &line.store;
                sql(store, "DELETE FROM broadcast_seen WHERE txid <> ?", "").await;
                let (txid, other) = match of_p {
                    true => (&line.p, &line.h),
                    false => (&line.h, &line.p),
                };
                set_words(store, other, "sending", "unsent").await;
                let asks = if row == "failed" { "invalid" } else { "unsent" };
                set_words(store, txid, row, asks).await;
                let known = says(txid, "known", false);
                let said = match door {
                    "retire" => {
                        let done = store.retire_undeliverable_txid(&known, txid, "invalid");
                        format!("{:?}", done.await.unwrap())
                    }
                    "raise" => format!("{}", store.raise_if_held(&known, txid).await.unwrap()),
                    "chain" => {
                        let done = store.retire_poisoned_chain(&known, txid, "invalid", true);
                        format!("{:?}", done.await.unwrap().outcome)
                    }
                    _ => {
                        store.set_services(std::sync::Arc::new(known));
                        MonitorStorage::un_fail(store).await.unwrap();
                        String::new()
                    }
                };
                let heard = memory(store, txid).await;
                let heard = heard.iter().any(|word| word.starts_with("chain"));
                let raised = ["unproven", "completed"].contains(&&*word(store, txid).await);
                if heard || raised || said.contains("Alive") || said == "true" {
                    let after = read(&line).await;
                    wrong.push(format!(
                        "of P {of_p}, {row}, {door}: {said} {heard} {after}"
                    ));
                }
            }
        }
    }
    told(&wrong);
}

/// Every road that ends the beaten P and H, by a store that fails from its
/// k-th write on: together or not at all, and the coin X's proof spends is
/// free after no cut, nor once an explorer lists it unspent at the re-check.
#[tokio::test]
async fn no_cut_and_no_later_ask_offers_a_coin_a_proof_shows_lost() {
    let mut wrong = Vec::new();
    for road in ["abort", "retire", "chain", "review"] {
        let (mut cut_at, mut writes) = (0i64, 1i64);
        while cut_at <= writes {
            let line = beaten("unproven").await;
            let store = &line.store;
            let lying = says(&line.p, "unknown", true);
            if road == "review" {
                set_words(store, &line.p, "failed", "doubleSpend").await;
            }
            let faults = "CREATE TABLE faults (n INTEGER, k INTEGER)";
            sqlx::query(faults).execute(store.writer()).await.unwrap();
            let first = "INSERT INTO faults VALUES (0, 0)";
            sqlx::query(first).execute(store.writer()).await.unwrap();
            let tables = "SELECT name FROM sqlite_master WHERE type = 'table' \
                AND name NOT LIKE 'sqlite_%' AND name <> 'faults'";
            let tables = sqlx::query_scalar(tables).fetch_all(store.pool());
            let tables: Vec<String> = tables.await.unwrap();
            for table in tables {
                for act in ["INSERT", "UPDATE", "DELETE"] {
                    let trigger = format!(
                        "CREATE TRIGGER cut_{table}_{act} BEFORE {act} ON \"{table}\" \
                         WHEN (SELECT k FROM faults) > 0 BEGIN UPDATE faults SET n = n + 1; \
                         SELECT RAISE(ABORT, 'cut') WHERE (SELECT n >= k FROM faults); END"
                    );
                    let trigger = sqlx::query(sqlx::AssertSqlSafe(trigger));
                    trigger.execute(store.writer()).await.unwrap();
                }
            }
            let at = if cut_at == 0 { i64::MAX } else { cut_at };
            let set = sqlx::query("UPDATE faults SET k = ?").bind(at);
            set.execute(store.writer()).await.unwrap();
            let before = read(&line).await;
            match road {
                "chain" => {
                    let done = store.retire_poisoned_chain(&lying, &line.p, "invalid", true);
                    let _ = done.await;
                }
                "review" => {
                    let services = says(&line.p, "unknown", true);
                    store.set_services(std::sync::Arc::new(services));
                    let _ = MonitorStorage::review_status(store).await;
                }
                _ => {
                    let _ = aborted_or_retired(&line, road, &line.p).await;
                }
            }
            // The counting run of a statement the cut undid is undone too.
            let n = sqlx::query_scalar("SELECT n FROM faults").fetch_one(store.pool());
            let n: i64 = n.await.unwrap();
            let end = sqlx::query("UPDATE faults SET k = 0");
            end.execute(store.writer()).await.unwrap();
            if cut_at == 0 {
                writes = n;
            }
            let after = read(&line).await;
            let ended = word(store, &line.h).await == "failed";
            if ended != (word(store, &line.p).await == "failed") && road != "review" {
                wrong.push(format!("{road}, cut {cut_at}: {before} -> {after}"));
            }
            if ended {
                store.adopt_locked_inputs().await.unwrap();
                let due =
                    "UPDATE locked_input_checks SET next_check_at = datetime('now', '-1 day')";
                sqlx::query(due).execute(store.writer()).await.unwrap();
                let asked = store.recheck_locked_inputs(&lying, 20, true);
                asked.await.unwrap();
                if coin(store, &line.funds[0]).await.0 {
                    let now = read(&line).await;
                    wrong.push(format!("{road}, cut {cut_at} of {writes}: offered, {now}"));
                }
            } else if cut_at == 0 {
                wrong.push(format!("{road}: not ended, {after}"));
            }
            cut_at += 1;
        }
        println!("{road}: {writes} writes");
    }
    told(&wrong);
}

/// A retire ends a payment that was sent. One that reads as never sent, with a
/// take of it on record, is refused and left as it is though a proof has beaten
/// it: the retire of its chain ends it.
#[tokio::test]
async fn a_beaten_payment_the_retire_does_not_end_is_refused() {
    let mut wrong = Vec::new();
    for (row, asks) in [
        ("nosend", "nosend"),
        ("unprocessed", "unsent"),
        ("nonfinal", "unsent"),
        ("unfail", "unsent"),
    ] {
        for on_it in ["unproven", "nosend"] {
            let line = beaten("unproven").await;
            set_words(&line.store, &line.p, row, asks).await;
            set_words(&line.store, &line.h, on_it, "unmined").await;
            let before = read(&line).await;
            let said = aborted_or_retired(&line, "retire", &line.p).await;
            let after = read(&line).await;
            println!("{row}, {on_it} on it: {said:?}\n  {after}");
            let refused = said.as_ref().is_err_and(|e| {
                e.contains("cannot retire transaction") && e.contains("has a recorded acceptance")
            });
            if !refused || after != before {
                wrong.push(format!(
                    "{row}, {on_it} on it: {said:?} {before} -> {after}"
                ));
            }
        }
    }
    told(&wrong);
}

/// THE RECORD OF WHAT EACH SERVICE SAID IS NO GROUND OF THE ABORT (#1094):
/// every scene here, with it, without it and with one that says all.
#[test]
fn the_abort_answers_the_same_with_and_without_the_record() {
    the_same_each_time(
        include_str!("held_at_the_doors_tests.rs"),
        scenes![
            a_payment_a_completed_one_is_built_on_is_not_aborted,
            a_taken_payment_another_proof_has_beaten_ends_by_the_abort_and_the_retire,
            a_coin_a_proof_shows_lost_is_not_given_back_by_an_abort,
            a_word_kept_beside_a_later_one_keeps_no_beaten_payment,
            a_beaten_payment_ends_with_what_is_built_on_it_in_one_write,
            a_taken_request_beside_an_ended_row_is_not_retired,
            a_coin_is_not_given_back_once_a_mined_grandchild_shows_it_spent,
            an_old_word_of_a_status_source_keeps_no_beaten_line,
            a_root_a_source_holds_is_raised_as_every_take_is,
            an_explorers_unspent_word_gives_back_no_coin_a_proof_shows_lost,
            a_sources_word_that_is_not_applied_is_not_recorded_and_changes_no_later_answer,
            a_dry_run_answers_what_the_real_run_answers_and_writes_nothing,
            the_climb_records_no_word_that_could_not_be_applied,
            a_status_sources_word_raises_no_beaten_payment,
            no_cut_and_no_later_ask_offers_a_coin_a_proof_shows_lost,
            a_beaten_payment_the_retire_does_not_end_is_refused
        ],
    );
}
