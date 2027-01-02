//! THE OUTPOINT OF A SYNCED OUTPUT (#1001): a backup that took an action before
//! it was signed answers each of its outputs, once it is, as the first store
//! does: the row's `txid`, `listOutputs` alone, with locking scripts and with
//! entire transactions; and made the active store it spends them. A row with no
//! `txid` beside a transaction that has one takes the transaction's at the next
//! sync that brings either, and, once a store, at its opening.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{Beef, Transaction};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::storage::{
    FindOutputsArgs, MonitorStorage, RequestSyncChunkArgs, SyncChunk, SyncOffset,
};
use bsv_wallet_toolbox_rs::{
    StorageSqlx, Wallet, WalletStorageManager, WalletStorageProvider, WalletStorageReader,
    WalletStorageSync, WalletStorageWriter,
};
use standing::{each_mined, fund, open, seen, unspent, APP, SUFFIXES, W};

const KEPT: &str = "kept";

/// A wallet's first store and its backup, one manager over both, and an action
/// of two outputs in the basket `kept` and one of change.
struct Pair {
    root: PrivateKey,
    first: StorageSqlx,
    w: W,
    backup: StorageSqlx,
    manager: WalletStorageManager,
}

fn managed(store: &StorageSqlx) -> Arc<dyn MonitorStorage> {
    Arc::new(store.clone())
}

fn output(script: Vec<u8>, satoshis: u64) -> CreateActionOutput {
    CreateActionOutput {
        locking_script: script,
        satoshis,
        output_description: "a kept coin".into(),
        basket: Some(KEPT.into()),
        custom_instructions: None,
        tags: None,
    }
}

impl Pair {
    async fn new() -> Self {
        let root = PrivateKey::random();
        let identity = root.public_key().to_hex();
        let (first, w) = open(&root, "1").await;
        let (backup, _) = open(&root, "2").await;
        for store in [&first, &backup] {
            let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
            store
                .update_user_active_storage(user.user_id, &"1".repeat(64))
                .await
                .unwrap();
        }
        let coin = fund(&root, &w, SUFFIXES[0]).await;
        each_mined(&first, &[coin]).await;
        let manager = WalletStorageManager::new(
            identity,
            Some(managed(&first)),
            Some(vec![managed(&backup)]),
        );
        manager.make_available().await.unwrap();
        Self {
            root,
            first,
            w,
            backup,
            manager,
        }
    }

    fn identity(&self) -> String {
        self.root.public_key().to_hex()
    }

    /// The action, made and not signed; its reference.
    async fn made(&self) -> Vec<u8> {
        let anyone = common::anyone_lock().to_binary();
        // Longer than a row keeps: read back from the transaction's bytes.
        let long = [vec![0x61; 12_000], anyone.clone()].concat();
        let args = CreateActionArgs {
            outputs: Some(vec![output(anyone, 1000), output(long, 500)]),
            ..standing::payment_of(1, false, false)
        };
        let made = self.w.create_action(args, APP).await.unwrap();
        made.signable_transaction.unwrap().reference
    }

    /// The action signed, and taken by the network; its txid.
    async fn signed(&self, reference: Vec<u8>) -> String {
        let args = SignActionArgs {
            spends: Default::default(),
            reference: bsv_rs::primitives::to_base64(&reference),
            options: None,
        };
        let signed = self.w.sign_action(args, APP).await.unwrap();
        let txid = signed.txid.unwrap().to_string();
        seen(&self.first, &txid).await;
        txid
    }

    async fn sync(&self) {
        self.manager.update_backups().await.unwrap();
    }

    /// A pair whose backup holds the signed action, its outputs' rows named
    /// `held`, as a store of an earlier build holds them.
    async fn holding(held: Option<&str>) -> (Self, String) {
        let pair = Self::new().await;
        let reference = pair.made().await;
        let txid = pair.signed(reference).await;
        pair.sync().await;
        unname(&pair.backup, &txid, held).await;
        (pair, txid)
    }

    /// Where the backup answers the action's outputs otherwise than the first
    /// store: the rows' txids, then each listing.
    async fn differ(&self, txid: &str) -> Vec<String> {
        let mut differ = self.rows(txid).await;
        differ.extend(self.listings(txid).await);
        differ
    }

    async fn rows(&self, txid: &str) -> Vec<String> {
        let want = vec![txid.to_string(); 3];
        assert_eq!(txids_of_rows(&self.first, txid).await, want);
        match txids_of_rows(&self.backup, txid).await {
            held if held == want => Vec::new(),
            held => vec![format!("the rows' txids: {held:?}")],
        }
    }

    async fn listings(&self, txid: &str) -> Vec<String> {
        let mut differ = Vec::new();
        for basket in [KEPT, "default"] {
            for include in ["none", "locking scripts", "entire transactions"] {
                let want = listed(&self.first, &self.identity(), basket, include).await;
                let want = want.unwrap();
                assert!(want.contains(txid), "{want}");
                let got = listed(&self.backup, &self.identity(), basket, include).await;
                if got.as_ref() != Ok(&want) {
                    let mut got = got.unwrap_or_else(|e| e);
                    got.truncate(300);
                    differ.push(format!("{basket}, {include}: {got}"));
                }
            }
        }
        differ
    }
}

async fn unname(store: &StorageSqlx, txid: &str, held: Option<&str>) {
    let rows = sqlx::query("UPDATE outputs SET txid = ? WHERE txid = ?")
        .bind(held)
        .bind(txid)
        .execute(store.writer())
        .await
        .unwrap();
    assert_eq!(rows.rows_affected(), 3);
}

/// The `monitor_state` key of the mark an opening leaves once it looked at every
/// output.
const MARK: &str = "outputs_named";

async fn marked(store: &StorageSqlx) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM monitor_state WHERE key = ?)")
        .bind(MARK)
        .fetch_one(store.pool())
        .await
        .unwrap()
}

/// The store opened as one that no opening has marked; marked after it.
async fn first_opening(store: &StorageSqlx) {
    sqlx::query("DELETE FROM monitor_state WHERE key = ?")
        .bind(MARK)
        .execute(store.writer())
        .await
        .unwrap();
    store.make_available().await.unwrap();
    assert!(marked(store).await);
}

/// Every output's row whole, but for its `txid`.
async fn beside_the_txid(store: &StorageSqlx) -> Vec<String> {
    let columns = "SELECT group_concat('quote(' || name || ')', ' || '' '' || ') \
                   FROM pragma_table_info('outputs') WHERE name <> 'txid'";
    let columns: String = sqlx::query_scalar(columns)
        .fetch_one(store.pool())
        .await
        .unwrap();
    let rows = format!("SELECT {columns} FROM outputs ORDER BY output_id");
    sqlx::query_scalar(sqlx::AssertSqlSafe(rows))
        .fetch_all(store.pool())
        .await
        .unwrap()
}

/// The `txid` of each output's row of the action `txid`, an absent one empty.
async fn txids_of_rows(store: &StorageSqlx, txid: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT COALESCE(o.txid, '') FROM outputs o \
         JOIN transactions t ON t.transaction_id = o.transaction_id \
         WHERE t.txid = ? ORDER BY o.vout",
    )
    .bind(txid)
    .fetch_all(store.pool())
    .await
    .unwrap()
}

/// What `listOutputs` answers, in words: each outpoint with its amount and its
/// script, and the transactions of the bundle.
async fn listed(
    store: &StorageSqlx,
    identity: &str,
    basket: &str,
    include: &str,
) -> Result<String, String> {
    let mut args: ListOutputsArgs =
        serde_json::from_value(serde_json::json!({ "basket": basket, "limit": 100 })).unwrap();
    args.include = match include {
        "locking scripts" => Some(OutputInclude::LockingScripts),
        "entire transactions" => Some(OutputInclude::EntireTransactions),
        _ => None,
    };
    let (user, _) = store.find_or_insert_user(identity).await.unwrap();
    let auth = bsv_wallet_toolbox_rs::AuthId::with_user_id(identity, user.user_id);
    let answer = store.list_outputs(&auth, args).await;
    let answer = answer.map_err(|e| e.to_string())?;
    let mut words = vec![format!("{} in all", answer.total_outputs)];
    for o in &answer.outputs {
        let script = o.locking_script.as_ref().map(hex::encode);
        words.push(format!("{} {} {script:?}", o.outpoint, o.satoshis));
    }
    if let Some(beef) = &answer.beef {
        let beef = Beef::from_binary(beef).unwrap();
        let mut txids: Vec<String> = beef.txs().iter().map(|tx| tx.txid().to_string()).collect();
        txids.sort();
        words.push(format!("with {txids:?}"));
    }
    Ok(words.join("; "))
}

const NAMES: [&str; 12] = [
    "provenTx",
    "outputBasket",
    "outputTag",
    "txLabel",
    "transaction",
    "output",
    "txLabelMap",
    "outputTagMap",
    "certificate",
    "certificateField",
    "commission",
    "provenTxReq",
];

/// How many rows of each name a chunk carries, in the order of [`NAMES`].
fn carried(chunk: &SyncChunk) -> [u32; 12] {
    fn of<T>(rows: &Option<Vec<T>>) -> u32 {
        rows.as_ref().map_or(0, |rows| rows.len() as u32)
    }
    [
        of(&chunk.proven_txs),
        of(&chunk.output_baskets),
        of(&chunk.output_tags),
        of(&chunk.tx_labels),
        of(&chunk.transactions),
        of(&chunk.outputs),
        of(&chunk.tx_label_maps),
        of(&chunk.output_tag_maps),
        of(&chunk.certificates),
        of(&chunk.certificate_fields),
        of(&chunk.commissions),
        of(&chunk.proven_tx_reqs),
    ]
}

/// One sync by the two doors, a row a chunk. Where `unsigned` is given, the
/// action is signed right after the chunk that carries its transaction, so its
/// outputs' rows come signed and its transaction's came unsigned; its txid.
async fn row_by_row(pair: &Pair, unsigned: Option<Vec<u8>>) -> Option<String> {
    let mut offsets = [0; 12];
    let (mut waits, mut txid) = (unsigned, None);
    loop {
        let args = RequestSyncChunkArgs {
            from_storage_identity_key: pair.first.storage_identity_key().to_string(),
            to_storage_identity_key: pair.backup.storage_identity_key().to_string(),
            identity_key: pair.identity(),
            since: None,
            max_rough_size: 10_000_000,
            max_items: 1,
            offsets: NAMES
                .iter()
                .zip(offsets)
                .map(|(name, offset)| SyncOffset {
                    name: (*name).into(),
                    offset,
                })
                .collect(),
        };
        let chunk = pair.first.get_sync_chunk(args.clone()).await.unwrap();
        let carried = carried(&chunk);
        let sent = chunk.transactions.iter().flatten().any(|tx| {
            waits.as_ref().is_some_and(|waits| {
                tx.reference == bsv_rs::primitives::to_base64(waits) && tx.txid.is_none()
            })
        });
        let done = pair.backup.process_sync_chunk(args, chunk).await.unwrap();
        if sent {
            txid = Some(pair.signed(waits.take().unwrap()).await);
        }
        if done.done {
            assert!(waits.is_none(), "the action's transaction was not sent");
            return txid;
        }
        for (offset, carried) in offsets.iter_mut().zip(carried) {
            *offset += carried;
        }
    }
}

/// (a) The action is synced, signed, and synced again.
#[tokio::test]
async fn an_action_signed_between_two_syncs_is_answered_alike() {
    let pair = Pair::new().await;
    let reference = pair.made().await;
    pair.sync().await;
    let txid = pair.signed(reference).await;
    pair.sync().await;
    assert_eq!(pair.differ(&txid).await, Vec::<String>::new());
}

/// (b) The outputs' rows come signed in one chunk, and their transaction's new
/// state in a chunk of the next sync; then the same where that first sync is
/// the second the backup takes, so its rows are there already.
#[tokio::test]
async fn an_action_signed_between_two_chunks_is_answered_alike() {
    for held_before in [false, true] {
        let pair = Pair::new().await;
        let reference = pair.made().await;
        if held_before {
            row_by_row(&pair, None).await;
        }
        let txid = row_by_row(&pair, Some(reference)).await.unwrap();
        row_by_row(&pair, None).await;
        let differ = pair.differ(&txid).await;
        assert_eq!(differ, Vec::<String>::new(), "held before: {held_before}");
    }
}

/// (c) before a sync: a store that holds the rows with no txid names them at its
/// first opening, and nothing else of any row changes.
#[tokio::test]
async fn a_held_row_with_no_txid_takes_it_at_the_first_opening() {
    for held in [Some(""), None] {
        let (pair, txid) = Pair::holding(held).await;
        let before = beside_the_txid(&pair.backup).await;
        first_opening(&pair.backup).await;
        let differ = pair.differ(&txid).await;
        assert_eq!(differ, Vec::<String>::new(), "{held:?}");
        assert_eq!(beside_the_txid(&pair.backup).await, before);
    }
}

/// An opening writes no row that names a txid, whichever it names, nor one
/// whose transaction has none.
#[tokio::test]
async fn an_opening_names_no_other_row() {
    let pair = Pair::new().await;
    let signed = pair.made().await;
    let txid = pair.signed(signed).await;
    pair.made().await;
    let store = &pair.first;
    let another = "ab".repeat(32);
    let set = "UPDATE outputs SET txid = CASE vout WHEN 0 THEN ? WHEN 1 THEN '' ELSE txid END \
               WHERE txid = ?";
    let set = sqlx::query(set).bind(&another).bind(&txid);
    assert_eq!(
        set.execute(store.writer()).await.unwrap().rows_affected(),
        3
    );
    first_opening(store).await;
    let rows = txids_of_rows(store, &txid).await;
    assert_eq!(rows, [another, txid.clone(), txid]);
    let unsigned = "SELECT COUNT(*) FROM outputs o JOIN transactions t USING (transaction_id) \
                    WHERE t.txid IS NULL AND o.txid IS NULL";
    let unsigned = sqlx::query_scalar::<_, i64>(unsigned).fetch_one(store.pool());
    assert_eq!(unsigned.await.unwrap(), 3);
}

/// The outputs are looked at once a store: an opening after the mark leaves
/// such a row, and `index_inputs_again` looks at all of them again.
#[tokio::test]
async fn a_marked_store_is_not_looked_at_again_until_it_is_asked_to_be() {
    let (pair, txid) = Pair::holding(Some("")).await;
    first_opening(&pair.backup).await;
    unname(&pair.backup, &txid, Some("")).await;
    pair.backup.make_available().await.unwrap();
    assert_eq!(txids_of_rows(&pair.backup, &txid).await, [""; 3]);
    pair.backup.index_inputs_again().await.unwrap();
    assert_eq!(pair.differ(&txid).await, Vec::<String>::new());
}

/// Beside another process that holds the write lock: where every output is
/// named the store opens at once and writes nothing, and the next opening
/// marks it; where one is not, the opening waits for the writer and names it.
#[tokio::test]
async fn an_opening_beside_a_held_write_lock_waits_only_where_a_row_is_to_be_named() {
    let folder = tempfile::tempdir().unwrap();
    let (pair, txid) = Pair::holding(None).await;
    for (from, unnamed) in [(&pair.first, false), (&pair.backup, true)] {
        let path = folder.path().join(format!("{unnamed}.sqlite"));
        let path = path.to_str().unwrap();
        sqlx::query("DELETE FROM monitor_state WHERE key = ?")
            .bind(MARK)
            .execute(from.writer())
            .await
            .unwrap();
        // `mode`: else the copy of a store in memory is in memory too.
        sqlx::query("VACUUM INTO ?")
            .bind(format!("file:{path}?mode=rwc"))
            .execute(from.writer())
            .await
            .unwrap();
        let store = StorageSqlx::open(path).await.unwrap();
        let url = format!("sqlite:{path}");
        let other = sqlx::SqlitePool::connect(&url);
        let mut other = other.await.unwrap().acquire().await.unwrap();
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *other)
            .await
            .unwrap();
        let held = std::time::Duration::from_millis(1500);
        let began = std::time::Instant::now();
        let let_go = async {
            tokio::time::sleep(held).await;
            sqlx::query("ROLLBACK").execute(&mut *other).await.unwrap();
        };
        let opening = async {
            store.make_available().await.unwrap();
            began.elapsed()
        };
        let ((), took) = tokio::join!(let_go, opening);
        assert_eq!(took >= held, unnamed, "{took:?}");
        assert_eq!(marked(&store).await, unnamed);
        store.make_available().await.unwrap();
        assert!(marked(&store).await);
        assert_eq!(txids_of_rows(&store, &txid).await, vec![txid.clone(); 3]);
    }
}

/// (c) after one: the rows, as old as those the sync brings, hold it, and keep
/// their stamp.
#[tokio::test]
async fn a_held_row_with_no_txid_takes_it_at_the_next_sync() {
    for held in [Some(""), None] {
        let (pair, txid) = Pair::holding(held).await;
        let stamps = "SELECT CAST(updated_at AS TEXT) FROM outputs ORDER BY output_id";
        let read = || async {
            let read = sqlx::query_scalar::<_, String>(stamps);
            read.fetch_all(pair.backup.pool()).await.unwrap()
        };
        let before = read().await;
        pair.sync().await;
        let differ = pair.differ(&txid).await;
        assert_eq!(differ, Vec::<String>::new(), "{held:?}");
        assert_eq!(read().await, before);
    }
}

/// A payment out of the coin `outpoint`, and of change beside it.
fn spending(outpoint: &str) -> CreateActionArgs {
    let (txid, vout) = outpoint.split_once('.').unwrap();
    CreateActionArgs {
        inputs: Some(vec![CreateActionInput {
            outpoint: Outpoint {
                txid: bsv_rs::Txid::from_hex(txid).unwrap(),
                vout: vout.parse().unwrap(),
            },
            input_description: "the kept coin".into(),
            unlocking_script: Some(common::anyone_unlock().to_binary()),
            unlocking_script_length: None,
            sequence_number: None,
        }]),
        ..standing::payment_of(2000, true, true)
    }
}

/// The kept coin is listed, and an action that names it and takes the change is
/// built and signed by the wallet over the manager.
async fn spends(pair: Pair, txid: &str) {
    let first = pair.first.clone();
    let listings = pair.listings(txid).await;
    assert_eq!(listings, Vec::<String>::new());
    let backup = pair.backup.clone();
    let w = Wallet::new(Some(pair.root), pair.manager, unspent());
    let w = w.await.unwrap();
    let paid = w.create_action(spending(&format!("{txid}.0")), APP).await;
    let paid = Transaction::from_binary(&paid.unwrap().tx.unwrap()).unwrap();
    let mut spent: Vec<String> = paid
        .inputs()
        .iter()
        .map(|i| format!("{}.{}", i.get_source_txid().unwrap(), i.source_output_index))
        .collect();
    spent.sort();
    assert_eq!(spent, [format!("{txid}.0"), format!("{txid}.2")]);
    for (store, held) in [(&backup, 1), (&first, 0)] {
        let rows = "SELECT COUNT(*) FROM transactions WHERE txid = ?";
        let rows = sqlx::query_scalar::<_, i64>(rows).bind(paid.id());
        assert_eq!(rows.fetch_one(store.pool()).await.unwrap(), held);
    }
}

/// (d) The backup is made the active store.
#[tokio::test]
async fn a_backup_made_active_spends_the_coins_of_an_action_signed_after_it_was_synced() {
    let pair = Pair::new().await;
    let reference = pair.made().await;
    pair.sync().await;
    let txid = pair.signed(reference).await;
    pair.manager.set_active(&"2".repeat(64)).await.unwrap();
    spends(pair, &txid).await;
}

/// (d) The same of one that was made the active store holding such rows, which
/// no sync has brought anything since, once it is opened.
#[tokio::test]
async fn an_active_store_that_held_rows_with_no_txid_spends_their_coins_once_opened() {
    for held in [Some(""), None] {
        let (pair, txid) = Pair::holding(None).await;
        pair.manager.set_active(&"2".repeat(64)).await.unwrap();
        sqlx::query(
            "UPDATE outputs SET txid = ? WHERE transaction_id = \
                     (SELECT transaction_id FROM transactions WHERE txid = ?)",
        )
        .bind(held)
        .bind(&txid)
        .execute(pair.backup.writer())
        .await
        .unwrap();
        first_opening(&pair.backup).await;
        spends(pair, &txid).await;
    }
}

/// The other calls that name such a coin by its outpoint find it after the first
/// opening.
#[tokio::test]
async fn a_held_row_with_no_txid_is_found_by_its_outpoint_once_opened() {
    let (pair, txid) = Pair::holding(Some("")).await;
    let store = &pair.backup;
    first_opening(store).await;
    let (user, _) = store.find_or_insert_user(&pair.identity()).await.unwrap();
    let auth = bsv_wallet_toolbox_rs::AuthId::with_user_id(pair.identity(), user.user_id);

    let named = FindOutputsArgs {
        user_id: Some(user.user_id),
        txid: Some(txid.clone()),
        ..Default::default()
    };
    let found = store.find_outputs(&auth, named).await.unwrap();
    let found: Vec<_> = found.into_iter().map(|o| (o.txid, o.vout)).collect();
    assert_eq!(found.len(), 3);
    assert!(found.iter().all(|(of, _)| *of == txid), "{found:?}");
    let one = store.find_output_by_outpoint(user.user_id, &txid, 1).await;
    assert_eq!(
        one.unwrap().map(|o| (o.txid, o.vout)),
        Some((txid.clone(), 1))
    );

    let args = RelinquishOutputArgs {
        basket: KEPT.into(),
        output: Outpoint {
            txid: bsv_rs::Txid::from_hex(&txid).unwrap(),
            vout: 0,
        },
    };
    assert_eq!(store.relinquish_output(&auth, args).await.unwrap(), 1);
}

/// What asks for everything in one chunk.
fn whole_chunk(pair: &Pair) -> RequestSyncChunkArgs {
    RequestSyncChunkArgs {
        from_storage_identity_key: pair.first.storage_identity_key().to_string(),
        to_storage_identity_key: pair.backup.storage_identity_key().to_string(),
        identity_key: pair.identity(),
        since: None,
        max_rough_size: 10_000_000,
        max_items: 1000,
        offsets: NAMES
            .iter()
            .map(|name| SyncOffset {
                name: (*name).into(),
                offset: 0,
            })
            .collect(),
    }
}

/// A chunk that brings the signed transaction without its outputs names the
/// rows that are here, and one that brings the outputs without it names them
/// too.
#[tokio::test]
async fn either_of_an_action_and_its_outputs_names_the_rows_that_are_here() {
    for outputs_come in [false, true] {
        let pair = Pair::new().await;
        let reference = pair.made().await;
        pair.sync().await;
        let txid = pair.signed(reference).await;
        if outputs_come {
            pair.sync().await;
            unname(&pair.backup, &txid, None).await;
        }
        let args = whole_chunk(&pair);
        let mut chunk = pair.first.get_sync_chunk(args.clone()).await.unwrap();
        if outputs_come {
            chunk.transactions = None;
        } else {
            chunk.outputs = None;
        }
        let done = pair.backup.process_sync_chunk(args, chunk).await;
        done.unwrap();
        let rows = txids_of_rows(&pair.backup, &txid).await;
        assert_eq!(rows, vec![txid; 3], "the outputs come: {outputs_come}");
    }
}

/// An output whose row names no txid in the store that sends it, and whose
/// transaction came a chunk before, is stored with its transaction's.
#[tokio::test]
async fn a_new_row_sent_with_no_txid_is_stored_with_its_transactions() {
    let pair = Pair::new().await;
    let reference = pair.made().await;
    let txid = pair.signed(reference).await;
    unname(&pair.first, &txid, None).await;
    row_by_row(&pair, None).await;
    assert_eq!(txids_of_rows(&pair.backup, &txid).await, vec![txid; 3]);
}

/// Whichever row is the newer, a row that names a txid keeps it; and one a
/// chunk brings with none is stored with its transaction's.
#[tokio::test]
async fn a_rows_txid_goes_by_neither_stamp() {
    let pair = Pair::new().await;
    let reference = pair.made().await;
    let txid = pair.signed(reference).await;
    let args = whole_chunk(&pair);
    let want = vec![txid.clone(); 3];
    let another = "ab".repeat(32);
    // Each chunk is stamped later than the row it meets, but the last, which
    // is older: the first writes the rows, the next two are the newer ones.
    for (brought, hours) in [("", 1), ("", 2), (&another, 3), (&another, -1)] {
        let mut chunk = pair.first.get_sync_chunk(args.clone()).await.unwrap();
        let own = chunk.outputs.iter_mut().flatten();
        for output in own.filter(|output| output.txid == txid) {
            output.txid = brought.into();
            output.updated_at += chrono::Duration::hours(hours);
        }
        let done = pair.backup.process_sync_chunk(args.clone(), chunk).await;
        done.unwrap();
        assert_eq!(txids_of_rows(&pair.backup, &txid).await, want);
    }
}
