//! THE INVARIANT OF #1090 OVER TIME, over made sequences of what happens to a
//! wallet's payments: one arrives, a node is heard to have it, its word is
//! written over, an action of the wallet spends what is offered or a coin it
//! names, an own action starts on a stranger's coin, one ends, one comes back,
//! one is mined and its proof taken back, the store is synced into a new one.
//! After each of them, of the transactions that stand:
//!
//! - no two that are offered spend one coin;
//! - one that has not ended waits only where one that is offered or mined
//!   spends a coin it spends, or where what it is built on waits or has ended;
//! - one that was offered while a standing action of the wallet was built on it
//!   is offered still, unless it ended, that action did, or a mined one has its
//!   coin (or that of what it is built on); in another store the wallet was
//!   synced into too;
//! - those that wait are the ones the order says (`which_wait`), whatever they
//!   are linked by, the time a node was first heard to have one being the first.
//!
//! An action names a coin of the wallet's, a stranger's, or an output of a
//! payment that was never the wallet's, which the store has no row of.
//! And no action the wallet picked every coin of is built over two spenders of
//! one coin.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
use bsv_rs::primitives::to_base64;
use bsv_rs::script::{LockingScript, ProtocolEra, UnlockingScript};
use bsv_rs::transaction::{
    Beef, ChainTracker, ChainTrackerError, MerklePath, Transaction, TransactionInput,
    TransactionOutput,
};
use bsv_rs::wallet::{CreateActionArgs, InternalizeActionArgs};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde_json::json;

use super::contested_change::withheld_makers_on;
use super::held_receipts::{first_node_word, kept_place};
use super::which_wait::{which_wait, One};
use super::{StorageSqlx, StorageSqlxOptions};
use crate::storage::{
    AuthId, MonitorStorage, RequestSyncChunkArgs, StorageCreateActionResult,
    StorageProcessActionArgs, SyncOffset, WalletStorageProvider, WalletStorageSync,
    WalletStorageWriter,
};

const HEIGHT: u32 = ProtocolEra::MAINNET_GENESIS_HEIGHT + 100;
/// The coins of a stranger the payments and the own actions are made of.
const COINS: u32 = 5;
const WHO: &str = "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798";

struct Headers;

#[async_trait]
impl ChainTracker for Headers {
    async fn is_valid_root_for_height(&self, _: &str, _: u32) -> Result<bool, ChainTrackerError> {
        Ok(true)
    }
    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Ok(HEIGHT + 1_000)
    }
}

fn output(satoshis: u64) -> TransactionOutput {
    TransactionOutput::new(satoshis, LockingScript::from_hex("51").unwrap())
}

fn spending(txid: &str, vout: u32) -> TransactionInput {
    let mut input = TransactionInput::new(txid.parse().unwrap(), vout);
    input.unlocking_script = Some(UnlockingScript::from_hex("").unwrap());
    input
}

type Coin = (String, i64);

/// A transaction of the store, as its rows read.
#[derive(Debug, Clone)]
struct Is {
    status: String,
    received: bool,
    spends: BTreeSet<Coin>,
    on: BTreeSet<i64>,
}

/// What the store holds and what it offers.
#[derive(Debug, Clone, Default)]
struct Now {
    is: BTreeMap<i64, Is>,
    mined: BTreeSet<i64>,
    withheld: BTreeSet<i64>,
    /// The txid of each, or its reference while it has none.
    named: BTreeMap<i64, String>,
    /// The place kept, and when a node's word stood first.
    kept: BTreeMap<i64, i64>,
    word: BTreeMap<i64, i64>,
    /// Who holds a coin by its row.
    holds: BTreeSet<(Coin, i64)>,
}

impl Now {
    fn stands(&self, id: i64) -> bool {
        self.mined.contains(&id) || self.is[&id].status != "failed"
    }

    fn offered(&self, id: i64) -> bool {
        self.stands(id) && !self.withheld.contains(&id)
    }

    fn rivals(&self, id: i64) -> Vec<i64> {
        let ours = &self.is[&id].spends;
        let all = self.is.keys().copied();
        all.filter(|by| *by != id && self.stands(*by) && !self.is[by].spends.is_disjoint(ours))
            .collect()
    }

    /// Those of them that are not mined.
    fn open_rivals(&self, id: i64) -> Vec<i64> {
        let mut rivals = self.rivals(id);
        rivals.retain(|by| !self.mined.contains(by));
        rivals
    }

    /// Whether it stands, not mined, and what it is built on, or itself, spends
    /// a coin another spends or ended.
    fn shares(&self, id: i64) -> bool {
        let ground = self.ground(id);
        let mut ground = ground.iter();
        self.stands(id)
            && !self.mined.contains(&id)
            && ground.any(|id| !self.stands(*id) || !self.rivals(*id).is_empty())
    }

    /// `id` and what it is built on.
    fn ground(&self, id: i64) -> BTreeSet<i64> {
        let mut ground = BTreeSet::new();
        let mut next = vec![id];
        while let Some(id) = next.pop() {
            if ground.insert(id) {
                next.extend(&self.is[&id].on);
            }
        }
        ground
    }

    /// What a standing action of the wallet's own is built on.
    fn built_on(&self) -> BTreeSet<i64> {
        let own = self
            .is
            .iter()
            .filter(|(id, is)| !is.received && self.stands(**id));
        let below = own.flat_map(|(_, is)| &is.on);
        below.flat_map(|id| self.ground(*id)).collect()
    }

    /// The same by the row numbers of `other`, a store this one went into.
    fn numbered_as(&self, other: &Now) -> Now {
        let of = |id: &i64| {
            let found = other
                .named
                .iter()
                .find(|(_, name)| **name == self.named[id]);
            found.map(|(id, _)| *id)
        };
        let is = self.is.iter().filter_map(|(id, is)| {
            let on = is.on.iter().filter_map(of).collect();
            Some((of(id)?, Is { on, ..is.clone() }))
        });
        Now {
            is: is.collect(),
            mined: self.mined.iter().filter_map(of).collect(),
            withheld: self.withheld.iter().filter_map(of).collect(),
            ..Now::default()
        }
    }

    /// Those that wait by the order's own words.
    fn wait_by_the_order(&self) -> BTreeSet<i64> {
        let all = self.is.iter().map(|(id, is)| {
            let one = One {
                ended: is.status == "failed",
                proven: is.status == "completed",
                mined: self.mined.contains(id),
                spends: is.spends.clone(),
                on: is.on.clone(),
            };
            (*id, one)
        });
        let built_on = self.built_on();
        which_wait(&all.collect(), |id, coin: Option<&Coin>| {
            let received = self.is[&id].received;
            let kept = self.kept.get(&id).filter(|_| built_on.contains(&id));
            let named = coin.is_some_and(|coin| self.holds.contains(&(coin.clone(), id)));
            let word = self.word.get(&id).filter(|_| received);
            let not_named = !received && !named;
            (
                kept.is_none(),
                kept.map(|kept| -kept),
                received,
                not_named,
                word.is_none(),
                word,
                id,
            )
        })
    }
}

struct Life {
    store: StorageSqlx,
    auth: AuthId,
    maker: Transaction,
    proof: Beef,
    /// Every transaction made, by txid.
    made: BTreeMap<String, Transaction>,
    /// The actions made and not signed: what the store answered.
    unsigned: Vec<StorageCreateActionResult>,
    minute: u32,
    /// When a node was first heard to have a payment that shared a coin then,
    /// and has since.
    first_heard: BTreeMap<String, i64>,
    stores: u32,
    told: Vec<String>,
}

async fn a_store(at: u32) -> (StorageSqlx, AuthId) {
    // Each run draws the same change, and so makes the same transactions.
    let options = StorageSqlxOptions {
        rng_seed: Some([u8::try_from(at % 251).unwrap(); 32]),
        ..Default::default()
    };
    let store = StorageSqlx::new_with_options("sqlite::memory:", options);
    let store = store.await.unwrap();
    store.migrate("life", &format!("{at:064}")).await.unwrap();
    store.make_available().await.unwrap();
    store.set_chain_tracker(Arc::new(Headers)).await;
    MonitorStorage::set_max_acceptable_proof_height(&store, u32::MAX)
        .await
        .unwrap();
    let (user, _) = store.find_or_insert_user(WHO).await.unwrap();
    (store, AuthId::with_user_id(WHO, user.user_id))
}

impl Life {
    async fn new(at: u32) -> Self {
        let (store, auth) = a_store(1).await;
        let coins = (0..COINS).map(|_| output(50_000)).collect();
        let first = spending(&"11".repeat(32), at);
        let maker = Transaction::with_params(1, vec![first], coins, 0);
        let mut proof = Beef::new();
        let bump = proof.merge_bump(MerklePath::from_coinbase_txid(maker.txid(), HEIGHT));
        proof.merge_raw_tx(maker.to_binary(), Some(bump)).unwrap();
        Self {
            store,
            auth,
            maker,
            proof,
            made: BTreeMap::new(),
            unsigned: Vec::new(),
            minute: 0,
            first_heard: BTreeMap::new(),
            stores: 1,
            told: Vec::new(),
        }
    }

    async fn run(&self, sql: &'static str, bind: &str) {
        let run = sqlx::query(sql).bind(bind).execute(self.store.writer());
        run.await.unwrap();
    }

    async fn now(&self) -> Now {
        let mut conn = self.store.pool().acquire().await.unwrap();
        let rows = format!(
            "SELECT transaction_id, lower(txid), status, is_outgoing = 0, reference, {}, {} \
             FROM transactions t",
            first_node_word("t.txid"),
            kept_place("t.txid"),
        );
        type Row = (
            i64,
            Option<String>,
            String,
            bool,
            String,
            Option<i64>,
            Option<i64>,
        );
        let rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(rows))
            .fetch_all(&mut *conn)
            .await
            .unwrap();
        let holds: Vec<(String, i64, i64)> = sqlx::query_as(
            "SELECT lower(m.txid), o.vout, o.spent_by FROM outputs o \
             JOIN transactions m USING (transaction_id) WHERE o.spent_by IS NOT NULL",
        )
        .fetch_all(&mut *conn)
        .await
        .unwrap();
        let spends: Vec<(i64, String, i64)> = sqlx::query_as(
            "SELECT t.transaction_id, i.source_txid, i.source_vout FROM transactions t \
               JOIN tx_inputs i ON i.txid = lower(t.txid) AND i.vin IS NOT NULL \
             UNION SELECT o.spent_by, lower(m.txid), o.vout FROM outputs o \
               JOIN transactions m USING (transaction_id) JOIN transactions t \
                 ON t.transaction_id = o.spent_by WHERE t.txid IS NULL \
             UNION SELECT r.transaction_id, r.other_txid, CAST(substr(r.kind, 7) AS INTEGER) \
               FROM action_relations r JOIN transactions t USING (transaction_id) \
               WHERE r.kind LIKE 'names:%' AND t.txid IS NULL",
        )
        .fetch_all(&mut *conn)
        .await
        .unwrap();
        let by_txid: BTreeMap<&String, i64> = rows
            .iter()
            .filter_map(|(id, txid, ..)| txid.as_ref().map(|txid| (txid, *id)))
            .collect();
        let holds = holds.into_iter().map(|(txid, vout, by)| ((txid, vout), by));
        let mut now = Now {
            holds: holds.collect(),
            ..Now::default()
        };
        for (id, txid, status, received, reference, word, kept) in &rows {
            now.named
                .insert(*id, txid.clone().unwrap_or(reference.clone()));
            now.word.extend(word.map(|word| (*id, word)));
            now.kept.extend(kept.map(|kept| (*id, kept)));
            let coins = spends.iter().filter(|(by, ..)| by == id);
            let coins: BTreeSet<Coin> =
                coins.map(|(_, txid, vout)| (txid.clone(), *vout)).collect();
            let on = coins
                .iter()
                .filter_map(|(txid, _)| by_txid.get(txid).copied());
            let is = Is {
                status: status.clone(),
                received: *received,
                on: on.collect(),
                spends: coins,
            };
            now.is.insert(*id, is);
        }
        let completed = now.is.iter().filter(|(_, is)| is.status == "completed");
        now.mined = completed.flat_map(|(id, _)| now.ground(*id)).collect();
        let user_id = self.auth.user_id.unwrap();
        let withheld = withheld_makers_on(&mut conn, user_id).await.unwrap();
        let withheld = withheld.map(|(makers, _)| makers.keys().copied().collect());
        now.withheld = withheld.unwrap_or_default();
        now
    }

    async fn txid_of(&self, id: i64) -> Option<String> {
        let txid = "SELECT txid FROM transactions WHERE transaction_id = ?";
        let txid = sqlx::query_scalar(txid).bind(id);
        txid.fetch_one(self.store.pool()).await.unwrap()
    }

    /// Puts what `txid` is built on in `beef`, then itself.
    fn put(&self, txid: &str, beef: &mut Beef) {
        let Some(tx) = self.made.get(txid) else {
            return;
        };
        for input in tx.inputs() {
            self.put(&input.get_source_txid().unwrap().to_string(), beef);
        }
        beef.merge_raw_tx(tx.to_binary(), None).unwrap();
    }

    /// A payment arrives: of one or two of the stranger's coins, or of one and
    /// an output of one received before.
    async fn arrives(&mut self, rng: &mut StdRng, now: &Now) -> String {
        let maker = self.maker.id();
        let mut inputs = vec![spending(&maker, rng.gen_range(0..COINS))];
        let received = now
            .is
            .iter()
            .filter(|(id, is)| is.received && now.stands(**id));
        let received: Vec<i64> = received.map(|(id, _)| *id).collect();
        if rng.gen_bool(0.3) && !received.is_empty() {
            let on = received[rng.gen_range(0..received.len())];
            let on = self.txid_of(on).await.unwrap();
            inputs.push(spending(&on, rng.gen_range(1..3)));
        } else if rng.gen_bool(0.3) {
            let other = rng.gen_range(0..COINS);
            if other != inputs[0].source_output_index {
                inputs.push(spending(&maker, other));
            }
        }
        let tells_apart = 1_000 + self.made.len() as u64;
        let worth = rng.gen_range(3_000..9_000);
        let outputs = vec![output(worth), output(tells_apart), output(1_500)];
        let tx = Transaction::with_params(1, inputs, outputs, 0);
        let txid = tx.id();
        let mut beef = self.proof.clone();
        self.made.insert(txid.clone(), tx);
        self.put(&txid, &mut beef);
        let suffix = to_base64(txid.as_bytes());
        // Some are kept in a basket, where a call can name them.
        let output = match rng.gen_bool(0.4) {
            true => json!({ "outputIndex": 0, "protocol": "basket insertion",
                "insertionRemittance": { "basket": "kept" } }),
            false => json!({ "outputIndex": 0, "protocol": "wallet payment",
                "paymentRemittance": { "derivationPrefix": "cHJlZml4",
                    "derivationSuffix": suffix, "senderIdentityKey": WHO } }),
        };
        let args: InternalizeActionArgs = serde_json::from_value(json!({
            "tx": beef.to_binary_atomic(txid.parse().unwrap()).unwrap(),
            "description": "a payment in",
            "outputs": [output],
        }))
        .unwrap();
        let answer = self.store.internalize_action(&self.auth, args).await;
        let answer = answer.map(|answer| answer.answer());
        format!("{} arrives: {answer:?}", &txid[..6])
    }

    /// A node is heard to have `txid`, a minute after what was heard before.
    async fn heard(&mut self, now: &Now, id: i64, txid: &str) -> String {
        self.minute += 1;
        let rivals = now.rivals(id);
        let beaten = rivals.iter().any(|by| now.mined.contains(by));
        if !(rivals.is_empty() || beaten || now.word.contains_key(&id)) {
            let at = 1_767_225_600 + 60 * i64::from(self.minute);
            self.first_heard.insert(txid.into(), at);
        }
        MonitorStorage::mark_transaction_seen_on_network_by(&self.store, txid, "a node")
            .await
            .unwrap();
        sqlx::query("UPDATE broadcast_seen SET seen_at = datetime('2026-01-01', ?) WHERE txid = ? AND status = 'seen' AND seen_at > '2026-06-01'")
            .bind(format!("+{} minutes", self.minute))
            .bind(txid)
            .execute(self.store.writer())
            .await
            .unwrap();
        format!("{} heard", &txid[..6])
    }

    /// An action that pays out of what is offered, of the coin a payment has
    /// that it `names`, by the output's number, or of a stranger's coin. The
    /// output 0 of a payment is the wallet's, and the others are not.
    async fn starts(
        &mut self,
        rng: &mut StdRng,
        names: Option<(String, u32)>,
        outside: Option<u32>,
    ) -> String {
        let input = |txid: &str, vout: u32| {
            json!([{ "outpoint": format!("{txid}.{vout}"), "inputDescription": "a coin named",
                     "unlockingScriptLength": 1 }])
        };
        let satoshis = rng.gen_range(500..9_000);
        let mut args = json!({
            "description": "a payment out", "labels": ["underReceivedRule"],
            "outputs": [{ "lockingScript": "51", "satoshis": satoshis,
                "outputDescription": "the recipient" }],
        });
        if let Some((txid, vout)) = &names {
            args["inputs"] = input(txid, *vout);
        }
        if let Some(coin) = outside {
            args["inputs"] = input(&self.maker.id(), coin);
        }
        let mut args: CreateActionArgs = serde_json::from_value(args).unwrap();
        if outside.is_some() {
            args.input_beef = Some(self.proof.clone().to_binary().unwrap());
        }
        if let Some((txid, _)) = names.as_ref().filter(|(_, vout)| *vout > 0) {
            let mut beef = self.proof.clone();
            self.put(txid, &mut beef);
            args.input_beef = Some(beef.to_binary().unwrap());
        }
        let made = self.store.create_action(&self.auth, args).await;
        let what = format!("starts, names {names:?} outside {outside:?}");
        match made {
            Err(why) => format!("{what}: {why}"),
            Ok(made) => {
                let over = made.inputs.iter().map(|i| i.source_txid[..6].to_string());
                let over: Vec<String> = over.collect();
                if names.is_none() {
                    self.built_over_one_spender(&made.reference).await;
                }
                self.unsigned.push(made);
                format!("{what}: over {over:?}")
            }
        }
    }

    /// The action `reference` and what it is built on spend no coin twice.
    async fn built_over_one_spender(&self, reference: &str) {
        let now = self.now().await;
        let id = "SELECT transaction_id FROM transactions WHERE reference = ?";
        let id: i64 = sqlx::query_scalar(id)
            .bind(reference)
            .fetch_one(self.store.pool())
            .await
            .unwrap();
        let mut spent = BTreeSet::new();
        for below in now.ground(id) {
            for coin in &now.is[&below].spends {
                assert!(
                    spent.insert(coin),
                    "{id} over two: {now:?} {:#?}",
                    self.told
                );
            }
        }
    }

    /// An action made before is signed.
    async fn signs(&mut self, rng: &mut StdRng) -> String {
        if self.unsigned.is_empty() {
            return "nothing to sign".into();
        }
        let made = self.unsigned.remove(rng.gen_range(0..self.unsigned.len()));
        let inputs = made.inputs.iter();
        let inputs = inputs
            .map(|i| spending(&i.source_txid, i.source_vout))
            .collect();
        let outputs = made.outputs.iter().map(|o| output(o.satoshis)).collect();
        let tx = Transaction::with_params(1, inputs, outputs, 0);
        let args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: rng.gen_bool(0.5),
            is_delayed: true,
            reference: Some(made.reference),
            txid: Some(tx.id()),
            raw_tx: Some(tx.to_binary()),
            send_with: Vec::new(),
        };
        let txid = tx.id();
        let done = self.store.process_action(&self.auth, args).await;
        if done.is_ok() {
            self.made.insert(txid.clone(), tx);
        }
        format!("{} signed: {:?}", &txid[..6], done.map(|_| ()))
    }

    /// The first time a node was heard to have a payment is the one the store
    /// reads, for as long as the payment shares a coin.
    fn first_heard_stands(&mut self, now: &Now) {
        let id = |txid: &String| now.named.iter().find(|(_, name)| *name == txid);
        self.first_heard.retain(|txid, _| {
            id(txid).is_some_and(|(id, _)| {
                now.is[id].status != "failed"
                    && !now.mined.contains(id)
                    && !now.open_rivals(*id).is_empty()
            })
        });
        for (txid, at) in &self.first_heard {
            let word = id(txid).and_then(|(id, _)| now.word.get(id));
            assert_eq!(word, Some(at), "{txid} {now:#?} {:#?}", self.told);
        }
    }

    /// `txid` ends, where no broadcaster may hold it or what is built on it.
    async fn ends(&mut self, now: &Now, id: i64, txid: &str) -> String {
        if !now.is[&id].received {
            let args = bsv_rs::wallet::AbortActionArgs {
                reference: txid.into(),
            };
            let done = self.store.abort_action(&self.auth, args).await;
            return format!("{} aborted: {:?}", &txid[..6], done.map(|_| ()));
        }
        for sql in [
            "UPDATE broadcast_seen SET status = 'rejected' WHERE txid = ?",
            "UPDATE proven_tx_reqs SET status = 'unsent', history = '{}' WHERE txid = ?",
            "UPDATE transactions SET status = 'sending' WHERE txid = ? AND status = 'unproven'",
        ] {
            self.run(sql, txid).await;
        }
        // Its word was written over with no word of the store's own.
        self.first_heard.remove(txid);
        let done = WalletStorageWriter::mark_internalized_tx_failed(&self.store, txid).await;
        format!("{} ends: {done:?}", &txid[..6])
    }

    /// A take of `txid` is heard after all.
    async fn comes_back(&mut self, txid: &str) -> String {
        use super::competitor_proof::{apply_take_on, TakeRows};
        let raw = self.made[txid].to_binary();
        let check = self.store.competitor_check(txid, Some(&raw)).await.unwrap();
        let mut write = self.store.write_tx().await.unwrap();
        let takers = [("chain", "seen")];
        let now = chrono::Utc::now();
        let done = apply_take_on(&mut write, &check, &takers, TakeRows::LiftFailed, now).await;
        let done = format!("{:?}", done.map(|_| ()));
        super::storage_sqlx::commit(write).await.unwrap();
        format!("{} comes back: {done}", &txid[..6])
    }

    async fn mined(&mut self, now: &Now, id: i64, txid: &str) -> String {
        // No chain holds two that spend one coin.
        let below = now.ground(id);
        let beside = below.iter().flat_map(|id| now.rivals(*id));
        if beside
            .into_iter()
            .any(|rival| now.mined.contains(&rival) || below.contains(&rival))
        {
            return format!("{} cannot be mined", &txid[..6]);
        }
        let height = HEIGHT + 200 + u32::try_from(id).unwrap();
        let path = MerklePath::from_coinbase_txid(txid.parse().unwrap(), height);
        let path = path.to_binary().unwrap();
        let block = "cc".repeat(32);
        let done = self
            .store
            .ingest_merkle_proof(txid, &path, height, &block, None);
        format!("{} mined: {:?}", &txid[..6], done.await.map(|_| ()))
    }

    /// The whole store goes to a new one, which is the wallet's from here on.
    async fn synced(&mut self) -> String {
        self.stores += 1;
        let (store, auth) = a_store(self.stores).await;
        let names = "provenTx outputBasket outputTag txLabel transaction output txLabelMap \
                     outputTagMap certificate certificateField commission provenTxReq";
        let args = RequestSyncChunkArgs {
            from_storage_identity_key: self.store.storage_identity_key().to_string(),
            to_storage_identity_key: store.storage_identity_key().to_string(),
            identity_key: WHO.into(),
            since: None,
            max_rough_size: 10_000_000,
            max_items: 1_000,
            offsets: names
                .split_whitespace()
                .map(|name| SyncOffset {
                    name: name.into(),
                    offset: 0,
                })
                .collect(),
        };
        let chunk = self.store.get_sync_chunk(args.clone()).await.unwrap();
        store.process_sync_chunk(args, chunk).await.unwrap();
        (self.store, self.auth) = (store, auth);
        "synced into a new store".into()
    }
}

/// The three of the head, of what the store reads after `event`; `before` is
/// what it read ahead of it, by txid where the store is another since.
fn holds(before: &Now, now: &Now, told: &[String]) -> (usize, usize) {
    let (mut pairs, mut kept) = (0, 0);
    let standing: Vec<i64> = now
        .is
        .keys()
        .copied()
        .filter(|id| now.stands(*id))
        .collect();
    for id in &standing {
        let rivals = now.rivals(*id);
        pairs += rivals.len();
        if now.offered(*id) {
            let both = rivals.iter().find(|by| now.offered(**by));
            assert_eq!(both, None, "{id} is offered beside it: {now:#?} {told:#?}");
        } else if now.is[id].status != "failed" {
            // (One that ended, and that a mined child shows, offers nothing.)
            let has_it = |by: &i64| now.offered(*by) || now.mined.contains(by);
            let below = now.is[id].on.iter();
            let below = below.copied().any(|on| !now.offered(on));
            assert!(
                rivals.iter().any(has_it) || below,
                "{id} waits for none: {now:#?} {told:#?}"
            );
        }
    }
    let ended = now.is.iter().filter(|(_, is)| is.status == "failed");
    let ended = ended.map(|(id, _)| *id);
    let waits: BTreeSet<i64> = now.withheld.iter().copied().chain(ended).collect();
    let said = now.wait_by_the_order();
    let said: BTreeSet<i64> = said.into_iter().filter(|id| now.shares(*id)).collect();
    let waits: BTreeSet<i64> = waits.into_iter().filter(|id| now.shares(*id)).collect();
    assert_eq!(waits, said, "not by the order: {now:#?} {told:#?}");
    let spent = before.built_on();
    let held = now.is.keys().filter(|id| before.is.contains_key(id));
    for id in held
        .copied()
        .filter(|id| spent.contains(id) && before.offered(*id))
    {
        let ended = now.is[&id].status == "failed";
        if ended || !now.built_on().contains(&id) {
            continue;
        }
        let ground = now.ground(id);
        let beaten = ground.iter().flat_map(|id| now.rivals(*id));
        if beaten.into_iter().any(|by| now.mined.contains(&by)) {
            continue;
        }
        if ground.iter().any(|id| !now.stands(*id)) {
            continue;
        }
        kept += 1;
        assert!(
            now.offered(id),
            "{id} is spent and waits: {now:#?} {told:#?}"
        );
    }
    (pairs / 2, kept)
}

/// `lives` sequences of 24 events, of the fixed `seed`.
async fn lives(seed: u64, lives: u32) {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut count: BTreeMap<&str, usize> = BTreeMap::new();
    let (mut pairs, mut kept) = (0, 0);
    for at in 0..lives {
        let mut life = Life::new(at).await;
        let mut before = life.now().await;
        for _ in 0..24 {
            let ids: Vec<i64> = before.is.keys().copied().collect();
            let any = (!ids.is_empty()).then(|| ids[rng.gen_range(0..ids.len().max(1))]);
            let txid = match any {
                Some(id) => life.txid_of(id).await,
                None => None,
            };
            let (what, told) = match (rng.gen_range(0..100), any.zip(txid)) {
                (0..=21, _) | (_, None) => ("arrives", life.arrives(&mut rng, &before).await),
                (22..=39, Some((id, txid))) if before.is[&id].status != "failed" => {
                    ("heard", life.heard(&before, id, &txid).await)
                }
                (40..=45, Some((_, txid))) => {
                    let word = ["unknown", "rejected"][rng.gen_range(0..2)];
                    let over = life.store.record_broadcast_seen(&txid, "a node", word);
                    over.await.unwrap();
                    ("word written over", format!("{} reads {word}", &txid[..6]))
                }
                (46..=59, _) => ("spends", life.starts(&mut rng, None, None).await),
                (60..=62, Some((_, txid))) => (
                    "names a coin",
                    life.starts(&mut rng, Some((txid, 0)), None).await,
                ),
                (63..=66, Some((id, txid))) if before.is[&id].received => (
                    "names an output with no row",
                    life.starts(&mut rng, Some((txid, 1)), None).await,
                ),
                (67..=71, _) => {
                    let coin = rng.gen_range(0..COINS);
                    ("own started", life.starts(&mut rng, None, Some(coin)).await)
                }
                (72..=79, _) => ("signed", life.signs(&mut rng).await),
                (80..=86, Some((id, txid))) => ("ends", life.ends(&before, id, &txid).await),
                (87..=91, Some((_, txid))) => ("comes back", life.comes_back(&txid).await),
                (92..=94, Some((id, txid))) => ("mined", life.mined(&before, id, &txid).await),
                (95..=98, _) => {
                    let mined = before.is.iter().find(|(_, is)| is.status == "completed");
                    let Some((id, _)) = mined else { continue };
                    let txid = life.txid_of(*id).await.unwrap();
                    let done = MonitorStorage::demote_stale_proof(&life.store, &txid).await;
                    ("proof taken back", format!("{} {done:?}", &txid[..6]))
                }
                (99, _) => ("synced", life.synced().await),
                _ => continue,
            };
            let failed = [
                "Err(",
                "cannot",
                "nothing",
                "refused",
                "error",
                "nsufficient",
            ];
            let did = !failed.iter().any(|word| told.contains(word));
            *count.entry(what).or_default() += usize::from(did);
            life.told.push(told);
            let now = life.now().await;
            // Another store numbers its rows anew, and no word of a node goes
            // into it.
            let ahead = match what {
                "synced" => before.numbered_as(&now),
                _ => before,
            };
            if what == "synced" {
                life.first_heard.clear();
            }
            life.first_heard_stands(&now);
            let (shared, still) = holds(&ahead, &now, &life.told);
            pairs += shared;
            kept += still;
            before = now;
        }
    }
    println!("{lives} lives, {count:?}; {pairs} pairs read, {kept} spent ones offered still");
}

#[tokio::test]
async fn over_time_no_two_spenders_are_offered_and_a_spent_one_keeps_its_place() {
    lives(1_090, 100).await;
}

#[tokio::test]
async fn over_another_time_no_two_spenders_are_offered_and_a_spent_one_keeps_its_place() {
    lives(1_091, 100).await;
}

#[tokio::test]
async fn over_a_third_time_no_two_spenders_are_offered_and_a_spent_one_keeps_its_place() {
    lives(1_092, 100).await;
}
