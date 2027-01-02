//! The matrix of a take heard beside a `failed` outgoing row, shared by
//! `held_answer_abort_take_tests.rs` (the take after the host's abort) and
//! `held_answer_release_take_tests.rs` (the rule by the row's state): the
//! fixture, the services that land the abort during a post, the writers of
//! a take, one cell's run and its reading. Real SQLite, a mock broadcaster
//! that takes the transaction, a status source that knows it; nothing is
//! sent.
//!
//! Each test file uses part of this module, hence `dead_code` allowed.

#![allow(dead_code)]

use crate::common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, ProtocolEra};
use bsv_rs::transaction::{ChainTracker, ChainTrackerError, MerklePath};
use bsv_rs::wallet::{AbortActionArgs, ListActionsArgs};
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{
    BlockHeader, FiatCurrency, GetBeefResult, GetMerklePathResult, GetRawTxResult,
    GetUtxoStatusOutputFormat, GetUtxoStatusResult, NLockTimeInput, PostBeefResult, TakenBy,
    TxStatusDetail, UtxoVerdict, WalletServices,
};
use bsv_wallet_toolbox_rs::{
    AuthId, BroadcastOutcome, GetStatusForTxidsResult, MonitorStorage, Result, StorageSqlx, Wallet,
    WalletStorageReader, WalletStorageWriter,
};

pub const PREFIX: &str = "dGFrZW4=";
pub const SUFFIX: &str = "YWJvcnQ=";
pub const ORIGIN: &str = "test.local";
pub const PROVEN_HEIGHT: u32 = ProtocolEra::MAINNET_GENESIS_HEIGHT + 150;

/// Every root checks.
pub struct Headers;

#[async_trait]
impl ChainTracker for Headers {
    async fn is_valid_root_for_height(
        &self,
        _root: &str,
        _height: u32,
    ) -> std::result::Result<bool, ChainTrackerError> {
        Ok(true)
    }

    async fn current_height(&self) -> std::result::Result<u32, ChainTrackerError> {
        Ok(PROVEN_HEIGHT + 100)
    }
}

/// The take's writer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Act {
    SendWaiting,
    Retire,
    Unfail,
    /// The wallet's own post, answered by a node's word.
    OwnPost,
    /// The same, answered by a broadcaster's receipt of the bytes: a matrix that
    /// reads it names it, beside [`ACTS`].
    OwnReceipt,
}

pub const ACTS: [Act; 4] = [Act::SendWaiting, Act::Retire, Act::Unfail, Act::OwnPost];

/// The row's cause, and for the abort what its input 0 reads by the take.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cause {
    /// The host's abort; every input still free.
    AbortFree,
    /// The host's abort; input 0 spent meanwhile by another (unproven) action.
    AbortSpentByOther,
    /// The host's abort; input 0 spent by another action that is proven.
    AbortSpentByProven,
    /// `failed` on a competitor's checked proof (request `doubleSpend`).
    Competitor,
    /// The retire path's `failed` (request `invalid`, its inputs locked, no mark).
    Refusal,
    /// A received transaction, `failed`.
    Received,
    /// The host's abort with no mark on the request (an abort of a
    /// released version, an end by count, a fail on a broadcaster's word):
    /// `failed`, its inputs released, no evidence on record.
    Unmarked,
    /// Released as `Unmarked`, with a competitor's checked proof on record
    /// against it: a `locked_input_checks` row `spent-proven` on input 0.
    Evidence,
    /// The retire path's `failed` as `Refusal`, after the locked-input
    /// re-check gave input 0 back (free, no spender) and kept input 1
    /// locked by it.
    Mixed,
}

pub const CAUSES: [Cause; 6] = [
    Cause::AbortFree,
    Cause::AbortSpentByOther,
    Cause::AbortSpentByProven,
    Cause::Competitor,
    Cause::Refusal,
    Cause::Received,
];

impl Cause {
    pub fn aborts(self) -> bool {
        matches!(
            self,
            Cause::AbortFree
                | Cause::AbortSpentByOther
                | Cause::AbortSpentByProven
                | Cause::Unmarked
                | Cause::Evidence
        )
    }
}

/// The fixture: the sender's (X's) action spending its outputs 0 and 1 of
/// the parent, paying the wallet's user.
pub struct Fixture {
    pub store: StorageSqlx,
    pub txid: String,
    pub x: AuthId,
    pub reference: String,
    pub parent_txid: String,
    /// X's output rows at parent:0 and parent:1 (the action's inputs).
    pub inputs: [i64; 2],
    /// X's action's own output (its change).
    pub own_output: i64,
    /// The proven spender's bytes.
    pub competitor: Vec<u8>,
}

pub async fn insert_tx(
    store: &StorageSqlx,
    user: i64,
    txid: &str,
    status: &str,
    raw: &[u8],
    outgoing: bool,
) -> i64 {
    // A second row of one txid and word takes a reference of its own.
    let reference = format!("{}-{user}-{status}", &txid[..16]);
    let held: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE reference = ?")
        .bind(&reference)
        .fetch_one(store.pool())
        .await
        .unwrap();
    let reference = match held {
        0 => reference,
        _ => format!("{reference}-again"),
    };
    let now = chrono::Utc::now();
    sqlx::query(
        "INSERT INTO transactions (user_id, txid, status, reference, description, satoshis, \
         version, lock_time, raw_tx, is_outgoing, created_at, updated_at) \
         VALUES (?, ?, ?, ?, 'a cell of the matrix', 0, 1, 0, ?, ?, ?, ?)",
    )
    .bind(user)
    .bind(txid)
    .bind(status)
    .bind(reference)
    .bind(raw)
    .bind(outgoing)
    .bind(now)
    .bind(now)
    .execute(store.writer())
    .await
    .unwrap()
    .last_insert_rowid()
}

pub async fn insert_output(
    store: &StorageSqlx,
    user: i64,
    transaction_id: i64,
    txid: &str,
    vout: i64,
    satoshis: i64,
    (spendable, spent_by): (bool, Option<i64>),
) -> i64 {
    sqlx::query(
        "INSERT INTO outputs (user_id, transaction_id, spendable, change, vout, satoshis, \
         provided_by, purpose, type, txid, locking_script, spent_by) \
         VALUES (?, ?, ?, 1, ?, ?, 'storage', 'change', 'P2PKH', ?, X'51', ?)",
    )
    .bind(user)
    .bind(transaction_id)
    .bind(spendable)
    .bind(vout)
    .bind(satoshis)
    .bind(txid)
    .bind(spent_by)
    .execute(store.writer())
    .await
    .unwrap()
    .last_insert_rowid()
}

/// The txid of the transaction `raw`.
pub fn id_of(raw: &[u8]) -> String {
    bsv_rs::transaction::Transaction::from_binary(raw)
        .unwrap()
        .id()
}

/// A proven transaction `competitor` (row of `user`, `completed`) with its
/// stored checked proof.
pub async fn prove(store: &StorageSqlx, user: i64, competitor: &[u8]) -> i64 {
    let id = bsv_rs::transaction::Transaction::from_binary(competitor)
        .unwrap()
        .id();
    let row = insert_tx(store, user, &id, "completed", competitor, true).await;
    store_checked_proof(store, competitor).await;
    row
}

/// `competitor`'s stored proof and this store's root-check record for it:
/// a proof this store checked.
pub async fn store_checked_proof(store: &StorageSqlx, competitor: &[u8]) {
    let id = bsv_rs::transaction::Transaction::from_binary(competitor)
        .unwrap()
        .id();
    let (root, path) = {
        let path =
            MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&id).unwrap(), PROVEN_HEIGHT);
        (
            path.compute_root(Some(bsv_rs::Txid::from_hex(&id).unwrap()))
                .unwrap()
                .to_string(),
            path.to_binary().unwrap(),
        )
    };
    sqlx::query(
        "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
         VALUES (?, ?, 0, ?, ?, ?, ?)",
    )
    .bind(&id)
    .bind(PROVEN_HEIGHT)
    .bind("bb".repeat(32))
    .bind(&root)
    .bind(path)
    .bind(competitor)
    .execute(store.writer())
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO proof_root_checks (txid, height, merkle_root, checked_at) \
         VALUES (?, ?, lower(?), CURRENT_TIMESTAMP)",
    )
    .bind(&id)
    .bind(PROVEN_HEIGHT)
    .bind(&root)
    .execute(store.writer())
    .await
    .unwrap();
}

/// The store with no record that `txid` was posted, as a version from before
/// that record (#945) leaves it: no `posted` row, no `submissionStarted`
/// note, no `posts` key.
pub async fn without_post_record(store: &StorageSqlx, txid: &str) {
    sqlx::query("DELETE FROM action_records WHERE txid = ?")
        .bind(txid)
        .execute(store.writer())
        .await
        .unwrap();
    let history: Option<String> =
        sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(store.pool())
            .await
            .unwrap();
    let Some(Ok(serde_json::Value::Object(mut history))) =
        history.map(|h| serde_json::from_str::<serde_json::Value>(&h))
    else {
        return;
    };
    history.remove("posts");
    if let Some(serde_json::Value::Array(notes)) = history.get_mut("notes") {
        notes.retain(|note| note["what"] != "submissionStarted");
    }
    sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE txid = ?")
        .bind(serde_json::Value::Object(history).to_string())
        .bind(txid)
        .execute(store.writer())
        .await
        .unwrap();
}

/// What lands while the post is in flight: the host's abort, then the
/// meanwhile spend of input 0.
///
/// A post this store made is on its record by then, and the abort is refused
/// (#945); the release these tests start from is then the one a version that
/// kept no such record made on the same file. While the post is in flight
/// in this process the store refuses the abort whatever the file says: that
/// version is then another program on the file, a second opening of it,
/// which knows nothing of this one's posts.
pub async fn abort_now(f: &Fixture, cause: Cause) {
    let args = || AbortActionArgs {
        reference: f.reference.clone(),
    };
    let record = f.store.post_record(&f.x, &f.txid).await.unwrap();
    if record.written_as_leaving {
        let refused = f.store.abort_action(&f.x, args()).await;
        assert!(refused.is_err(), "a payment being posted is refused");
        without_post_record(&f.store, &f.txid).await;
    }
    let in_flight = f.store.post_record(&f.x, &f.txid).await.unwrap().unanswered;
    if in_flight {
        let refused = f.store.abort_action(&f.x, args()).await;
        assert!(refused.is_err(), "a post in flight here holds the payment");
        let (_, _, file): (i64, String, String) = sqlx::query_as("PRAGMA database_list")
            .fetch_one(f.store.pool())
            .await
            .unwrap();
        assert!(
            !file.is_empty(),
            "the store is a file another program can open"
        );
        // Opened and not made available: an opening's own passes (the index
        // of inputs read again) are no part of that program's abort.
        let other = StorageSqlx::open(&file).await.unwrap();
        other
            .abort_action(&f.x, args())
            .await
            .expect("another program's abort lands while the post is in flight");
    } else {
        f.store
            .abort_action(&f.x, args())
            .await
            .expect("the abort lands, the store holding no record of a post");
    }
    let x = f.x.user_id.unwrap();
    let spender = match cause {
        Cause::AbortSpentByOther => {
            let id = id_of(&f.competitor);
            Some(insert_tx(&f.store, x, &id, "sending", &f.competitor, true).await)
        }
        Cause::AbortSpentByProven => Some(prove(&f.store, x, &f.competitor).await),
        _ => None,
    };
    if matches!(cause, Cause::Unmarked | Cause::Evidence) {
        // No mark: the release reads as one a released version made.
        sqlx::query("UPDATE proven_tx_reqs SET history = '{}' WHERE txid = ?")
            .bind(&f.txid)
            .execute(f.store.writer())
            .await
            .unwrap();
    }
    if cause == Cause::Evidence {
        sqlx::query(
            "INSERT INTO locked_input_checks (output_id, attempts, last_verdict) \
             VALUES (?, 1, 'spent-proven')",
        )
        .bind(f.inputs[0])
        .execute(f.store.writer())
        .await
        .unwrap();
        // Its spender on record: the competitor queued on the request, its
        // proof stored and checked.
        store_checked_proof(&f.store, &f.competitor).await;
        let id = bsv_rs::transaction::Transaction::from_binary(&f.competitor)
            .unwrap()
            .id();
        sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE txid = ?")
            .bind(serde_json::json!({ "competitorsQueued": [id] }).to_string())
            .bind(&f.txid)
            .execute(f.store.writer())
            .await
            .unwrap();
    }
    if let Some(spender) = spender {
        sqlx::query("UPDATE outputs SET spendable = 0, spent_by = ? WHERE output_id = ?")
            .bind(spender)
            .bind(f.inputs[0])
            .execute(f.store.writer())
            .await
            .unwrap();
    }
}

/// Services whose post (or status read) lands the abort ahead of its answer, once.
pub struct AbortsInFlight {
    pub inner: MockWalletServices,
    pub fixture: tokio::sync::OnceCell<(Arc<Fixture>, Cause)>,
    pub armed: AtomicBool,
    /// What lands during the next post, once, for a caller with an act of
    /// its own.
    pub during: tokio::sync::Mutex<Option<Landing>>,
    /// The same, while a status or a path is read.
    pub while_read: tokio::sync::Mutex<Option<Landing>>,
    /// The txids posted, in order.
    pub posted: std::sync::Mutex<Vec<String>>,
}

/// An act that lands while a service answers.
pub type Landing = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

impl AbortsInFlight {
    pub fn new(inner: MockWalletServices) -> Self {
        Self {
            inner,
            fixture: tokio::sync::OnceCell::new(),
            armed: AtomicBool::new(false),
            during: tokio::sync::Mutex::new(None),
            while_read: tokio::sync::Mutex::new(None),
            posted: std::sync::Mutex::new(Vec::new()),
        }
    }

    async fn land(&self) {
        if self.armed.swap(false, Ordering::SeqCst) {
            if let Some((f, cause)) = self.fixture.get() {
                abort_now(f, *cause).await;
            }
        }
    }

    async fn land_while_read(&self) {
        if let Some(act) = self.while_read.lock().await.take() {
            act.await;
        }
    }
}

#[async_trait]
impl WalletServices for AbortsInFlight {
    async fn get_chain_tracker(&self) -> Result<&dyn ChainTracker> {
        self.inner.get_chain_tracker().await
    }
    async fn get_height(&self) -> Result<u32> {
        self.inner.get_height().await
    }
    async fn get_header_for_height(&self, height: u32) -> Result<Vec<u8>> {
        self.inner.get_header_for_height(height).await
    }
    async fn hash_to_header(&self, hash: &str) -> Result<BlockHeader> {
        self.inner.hash_to_header(hash).await
    }
    async fn get_raw_tx(&self, txid: &str, use_next: bool) -> Result<GetRawTxResult> {
        self.inner.get_raw_tx(txid, use_next).await
    }
    async fn get_merkle_path(&self, txid: &str, use_next: bool) -> Result<GetMerklePathResult> {
        self.land_while_read().await;
        self.inner.get_merkle_path(txid, use_next).await
    }
    async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<Vec<PostBeefResult>> {
        self.land().await;
        if let Some(act) = self.during.lock().await.take() {
            act.await;
        }
        self.posted.lock().unwrap().extend(txids.iter().cloned());
        self.inner.post_beef(beef, txids).await
    }
    async fn get_utxo_status(
        &self,
        output: &str,
        output_format: Option<GetUtxoStatusOutputFormat>,
        outpoint: Option<&str>,
        use_next: bool,
    ) -> Result<GetUtxoStatusResult> {
        self.inner
            .get_utxo_status(output, output_format, outpoint, use_next)
            .await
    }
    async fn get_status_for_txids(
        &self,
        txids: &[String],
        use_next: bool,
    ) -> Result<GetStatusForTxidsResult> {
        self.land().await;
        self.land_while_read().await;
        self.inner.get_status_for_txids(txids, use_next).await
    }
    async fn get_bsv_exchange_rate(&self) -> Result<f64> {
        self.inner.get_bsv_exchange_rate().await
    }
    async fn get_fiat_exchange_rate(
        &self,
        currency: FiatCurrency,
        base: Option<FiatCurrency>,
    ) -> Result<f64> {
        self.inner.get_fiat_exchange_rate(currency, base).await
    }
    fn hash_output_script(&self, script: &[u8]) -> String {
        self.inner.hash_output_script(script)
    }
    async fn is_utxo(&self, txid: &str, vout: u32, locking_script: &[u8]) -> UtxoVerdict {
        self.inner.is_utxo(txid, vout, locking_script).await
    }
    async fn n_lock_time_is_final(&self, n_lock_time: u32) -> Result<bool> {
        self.inner.n_lock_time_is_final(n_lock_time).await
    }
    async fn n_lock_time_is_final_for_tx(&self, input: NLockTimeInput) -> Result<bool> {
        self.inner.n_lock_time_is_final_for_tx(input).await
    }
    async fn get_beef(&self, txid: &str, known_txids: &[String]) -> Result<GetBeefResult> {
        self.inner.get_beef(txid, known_txids).await
    }
}

pub type AbortWallet = Wallet<StorageSqlx, AbortsInFlight>;

/// One cell's reading.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reading {
    /// X's row (or the received row's) word.
    pub row: Option<String>,
    pub request: Option<String>,
    /// Each input: (spendable, who spends it: `own`, `other`, `none`).
    pub inputs: Vec<(bool, String)>,
    pub own_output_spendable: Option<bool>,
    pub taken_after_abort: bool,
    pub take_not_counted: bool,
    /// A recovery's cause on the request: `takenAfterAbort` or
    /// `takenAfterRelease`.
    pub recovered_note: bool,
    /// The take held as a hint beside a row it does not recover.
    pub held_as_hint: bool,
    /// A second, live row of the txid, when the cell seeds one.
    pub other_row: Option<String>,
    /// That row after a status review pass, when the cell runs one.
    pub other_after_review: Option<String>,
    /// X's spendable change.
    pub balance: i64,
    /// X's action as `listActions` lists it.
    pub listed: Option<String>,
}

impl Reading {
    /// The state the rule makes impossible: the request `unmined` beside a
    /// `failed` row with an input released.
    pub fn half(&self) -> bool {
        self.request.as_deref() == Some("unmined")
            && self.row.as_deref() == Some("failed")
            && self.inputs.iter().any(|(spendable, _)| *spendable)
    }
}

/// The cell's rows: X's action (or the received row) by `cause`.
pub async fn seed(store: &StorageSqlx, parts: &common::SpendParts, cause: Cause) -> Fixture {
    let store = store.clone();
    let txid = parts.txid.clone();
    // X: the parent, its outputs 0 and 1 locked by the action, the action
    // `sending` with its change, its request `sending` two hours old.
    let held: Option<String> = sqlx::query_scalar("SELECT identity_key FROM users")
        .fetch_optional(store.pool())
        .await
        .unwrap();
    let x_key = held.unwrap_or_else(|| PrivateKey::random().public_key().to_hex());
    let (x_user, _) = store.find_or_insert_user(&x_key).await.unwrap();
    let x = AuthId::with_user_id(&x_key, x_user.user_id);
    let xid = x_user.user_id;
    let then = chrono::Utc::now() - chrono::Duration::hours(2);
    let (row_word, req_word) = match cause {
        c if c.aborts() => ("sending", "sending"),
        Cause::Competitor => ("failed", "doubleSpend"),
        _ => ("failed", "invalid"),
    };
    let received = cause == Cause::Received;
    let parent = insert_tx(&store, xid, &parts.parent_txid, "completed", &[1], false).await;
    let action = if received {
        None
    } else {
        Some(insert_tx(&store, xid, &txid, row_word, &parts.raw, true).await)
    };
    let mut inputs = [0i64; 2];
    for (vout, slot) in inputs.iter_mut().enumerate() {
        // A received transaction's inputs are its payer's coins, consumed
        // by the payer's spend with no spender recorded here.
        *slot = insert_output(
            &store,
            xid,
            parent,
            &parts.parent_txid,
            i64::try_from(vout).unwrap(),
            1000,
            (false, action),
        )
        .await;
    }
    let own_output = match action {
        Some(action) => {
            let spendable = cause.aborts();
            insert_output(&store, xid, action, &txid, 1, 500, (spendable, None)).await
        }
        None => 0,
    };
    if cause == Cause::Mixed {
        sqlx::query("UPDATE outputs SET spendable = 1, spent_by = NULL WHERE output_id = ?")
            .bind(inputs[0])
            .execute(store.writer())
            .await
            .unwrap();
    }
    if received {
        insert_tx(&store, xid, &txid, "failed", &parts.raw, false).await;
    }
    sqlx::query(
        "INSERT INTO proven_tx_reqs (txid, status, attempts, history, notified, notify, \
         raw_tx, input_beef, created_at, updated_at) VALUES (?, ?, 0, '{}', 0, '{}', ?, ?, ?, ?)",
    )
    .bind(&txid)
    .bind(req_word)
    .bind(&parts.raw)
    .bind(&parts.beef)
    .bind(then)
    .bind(then)
    .execute(store.writer())
    .await
    .unwrap();
    let competitor = common::competitor_of(&parts.parent_txid, 0).to_binary();
    if cause == Cause::Competitor {
        // The payer's own row of the coin, spent by the proven competitor.
        let p_parent = insert_tx(&store, xid, &parts.parent_txid, "completed", &[1], false).await;
        let c_row = prove(&store, xid, &competitor).await;
        insert_output(
            &store,
            xid,
            p_parent,
            &parts.parent_txid,
            0,
            1000,
            (false, Some(c_row)),
        )
        .await;
    }
    Fixture {
        store: store.clone(),
        txid: txid.clone(),
        x: x.clone(),
        reference: format!("{}-{xid}-sending", &txid[..16]),
        parent_txid: parts.parent_txid.clone(),
        inputs,
        own_output,
        competitor,
    }
}

/// The take's writer, run.
pub async fn act_on(
    wallet: &AbortWallet,
    act: Act,
    parts: &common::SpendParts,
    taken: PostBeefResult,
) {
    let store = wallet.storage();
    let txid = parts.txid.clone();
    match act {
        Act::SendWaiting => {
            store
                .send_waiting_transactions(std::time::Duration::ZERO)
                .await
                .unwrap();
        }
        Act::Retire => {
            let _ = store
                .retire_undeliverable_txid(wallet.services(), &txid, "invalid")
                .await;
        }
        Act::Unfail => store.un_fail().await.unwrap(),
        Act::OwnPost | Act::OwnReceipt => {
            let _ = store
                .update_transaction_status_after_post(
                    &txid,
                    &BroadcastOutcome::Success,
                    &[taken],
                    None,
                )
                .await;
        }
    }
}

pub async fn cell(act: Act, cause: Cause) -> Reading {
    cell_with(act, cause, false).await
}

/// One cell, with a second, live row of the txid (a held receipt,
/// `sending`) beside X's when `other_live`.
pub async fn cell_with(act: Act, cause: Cause, other_live: bool) -> Reading {
    cell_full(act, cause, other_live, false).await
}

/// [`cell_with`], and with `review` the monitor's status review run after
/// the take, the second row read again after it.
pub async fn cell_full(act: Act, cause: Cause, other_live: bool, review: bool) -> Reading {
    cell_over(act, cause, other_live, review, false).await
}

/// [`cell_full`], and with `returned` the record that the payment's signed
/// bytes were given to its caller, written ahead of everything.
pub async fn cell_over(
    act: Act,
    cause: Cause,
    other_live: bool,
    review: bool,
    returned: bool,
) -> Reading {
    let root = PrivateKey::random();
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&root, &sender, PREFIX, SUFFIX);
    let parts =
        common::beef_paying_parts(LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap());
    let txid = parts.txid.clone();
    let mut taken = common::accepted(&txid);
    taken.name = "arcade".to_string();
    if act == Act::OwnReceipt {
        taken.txid_results[0].taken_by = TakenBy::Broadcaster;
    }
    let inner = MockWalletServices::builder()
        .post_beef_response(MockResponse::Success(vec![taken.clone()]))
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "status".to_string(),
            status: "success".to_string(),
            error: None,
            results: vec![TxStatusDetail {
                txid: txid.clone(),
                status: "known".to_string(),
                ..Default::default()
            }],
        }))
        .build();
    let services = AbortsInFlight::new(inner);
    // Send-waiting's cells are over a file: the release that lands during
    // its post is another program's (`abort_now`), which opens the file.
    let dir = tempfile::tempdir().unwrap();
    let storage = match act {
        Act::SendWaiting => {
            let file = dir.path().join("store.sqlite");
            StorageSqlx::open(file.to_str().unwrap()).await.unwrap()
        }
        _ => StorageSqlx::in_memory().await.unwrap(),
    };
    storage
        .migrate("abort-take", &root.public_key().to_hex())
        .await
        .unwrap();
    storage.make_available().await.unwrap();
    storage.set_chain_tracker(Arc::new(Headers)).await;
    let store = storage.clone();
    let wallet = Wallet::new(Some(root.clone()), storage, services)
        .await
        .unwrap();

    let fixture = Arc::new(seed(&store, &parts, cause).await);
    if returned {
        let record = "INSERT INTO action_records (transaction_id, txid, bytes_returned) \
                      SELECT transaction_id, txid, 1 FROM transactions WHERE txid = ?";
        let record = sqlx::query(record).bind(&fixture.txid);
        record.execute(store.writer()).await.unwrap();
    }
    let other = if other_live {
        Some(
            insert_tx(
                &store,
                fixture.x.user_id.unwrap(),
                &fixture.txid,
                "sending",
                &parts.raw,
                false,
            )
            .await,
        )
    } else {
        None
    };
    let txid = fixture.txid.clone();
    let then = chrono::Utc::now() - chrono::Duration::hours(2);

    // The abort: during send-waiting's post (its request was picked
    // before), else before the take arrives.
    if cause.aborts() {
        if act == Act::SendWaiting {
            wallet
                .services()
                .fixture
                .set((fixture.clone(), cause))
                .ok()
                .unwrap();
            wallet.services().armed.store(true, Ordering::SeqCst);
        } else {
            abort_now(&fixture, cause).await;
        }
    }
    if act == Act::Unfail {
        sqlx::query("UPDATE proven_tx_reqs SET updated_at = ? WHERE txid = ?")
            .bind(then)
            .bind(&txid)
            .execute(store.writer())
            .await
            .unwrap();
    }

    act_on(&wallet, act, &parts, taken).await;
    let mut got = read(&fixture, cause == Cause::Received).await;
    if let Some(other) = other {
        got.other_row =
            sqlx::query_scalar("SELECT status FROM transactions WHERE transaction_id = ?")
                .bind(other)
                .fetch_optional(store.pool())
                .await
                .unwrap();
        if review {
            // The depth asked of a proof, as the monitor gives it.
            store
                .set_max_acceptable_proof_height(u32::MAX)
                .await
                .unwrap();
            store.index_inputs_again().await.unwrap();
            MonitorStorage::review_status(&store).await.unwrap();
            got.other_after_review =
                sqlx::query_scalar("SELECT status FROM transactions WHERE transaction_id = ?")
                    .bind(other)
                    .fetch_optional(store.pool())
                    .await
                    .unwrap();
        }
    }
    got
}

pub async fn read(f: &Fixture, received: bool) -> Reading {
    let store = &f.store;
    let xid = f.x.user_id.unwrap();
    let row: Option<String> = sqlx::query_scalar(if received {
        "SELECT status FROM transactions WHERE txid = ? AND is_outgoing = 0 LIMIT 1"
    } else {
        "SELECT status FROM transactions WHERE txid = ? AND is_outgoing = 1 LIMIT 1"
    })
    .bind(&f.txid)
    .fetch_optional(store.pool())
    .await
    .unwrap();
    let action: Option<i64> = sqlx::query_scalar(
        "SELECT transaction_id FROM transactions WHERE txid = ? AND user_id = ?",
    )
    .bind(&f.txid)
    .bind(xid)
    .fetch_optional(store.pool())
    .await
    .unwrap();
    let (request, history): (Option<String>, Option<String>) =
        sqlx::query_as("SELECT status, history FROM proven_tx_reqs WHERE txid = ?")
            .bind(&f.txid)
            .fetch_optional(store.pool())
            .await
            .unwrap()
            .map_or((None, None), |(s, h): (String, String)| (Some(s), Some(h)));
    let history = history.unwrap_or_default();
    let mut inputs = Vec::new();
    for id in f.inputs {
        let (spendable, spent_by): (bool, Option<i64>) =
            sqlx::query_as("SELECT spendable, spent_by FROM outputs WHERE output_id = ?")
                .bind(id)
                .fetch_one(store.pool())
                .await
                .unwrap();
        let who = match spent_by {
            None => "none",
            Some(s) if Some(s) == action => "own",
            Some(_) => "other",
        };
        inputs.push((spendable, who.to_string()));
    }
    let own_output_spendable: Option<bool> =
        sqlx::query_scalar("SELECT spendable FROM outputs WHERE output_id = ?")
            .bind(f.own_output)
            .fetch_optional(store.pool())
            .await
            .unwrap();
    let balance: i64 = sqlx::query_scalar(
        "SELECT COALESCE(SUM(satoshis), 0) FROM outputs WHERE user_id = ? AND spendable = 1 AND change = 1",
    )
    .bind(xid)
    .fetch_one(store.pool())
    .await
    .unwrap();
    let listed = store
        .list_actions(
            &f.x,
            ListActionsArgs {
                labels: vec![],
                label_query_mode: None,
                include_labels: None,
                include_inputs: None,
                include_input_source_locking_scripts: None,
                include_input_unlocking_scripts: None,
                include_outputs: None,
                include_output_locking_scripts: None,
                limit: None,
                offset: None,
                seek_permission: None,
            },
        )
        .await
        .unwrap()
        .actions
        .iter()
        .find(|a| a.txid == f.txid)
        .map(|a| format!("{:?}", a.status));
    let _ = &f.parent_txid;
    Reading {
        row,
        request,
        inputs,
        own_output_spendable,
        taken_after_abort: history.contains("takenAfterAbort"),
        take_not_counted: history.contains("takeNotCounted"),
        recovered_note: history.contains("takenAfterAbort")
            || history.contains("takenAfterRelease"),
        held_as_hint: history.contains("takeHeldAsHint"),
        other_row: None,
        other_after_review: None,
        balance,
        listed,
    }
}
