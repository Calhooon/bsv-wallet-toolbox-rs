//! A wallet, a stranger's coins and the payments made of them, for the tests of
//! which of the payments that spend one coin is offered (#1090). Every payment
//! comes in by the receive door and every word by a status frame.

#![allow(dead_code)]

use std::collections::BTreeSet;
use std::sync::Arc;

use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::{
    AuthId, Error, MonitorStorage, PostBeefResult, ReceivedAnswer, ReceivedWait, StorageSqlx,
    Wallet, WalletStorageReader, WalletStorageWriter,
};

use super::common::{self, anyone_lock, anyone_unlock, derived_key, p2pkh_bytes, payment};
use super::standing::*;

/// What a payment is worth to the wallet, its number added.
pub const WORTH: u64 = 5_000;

pub fn output(satoshis: u64, lock: bsv_rs::script::LockingScript) -> TransactionOutput {
    TransactionOutput::new(satoshis, lock)
}

pub fn spending(txid: bsv_rs::Txid, vout: u32) -> TransactionInput {
    let mut input = TransactionInput::new(txid, vout);
    input.unlocking_script = Some(anyone_unlock());
    input
}

/// A wallet, a stranger's proven transaction whose outputs are the coins, and
/// the payments made of them, by their numbers.
pub struct Scene {
    pub root: PrivateKey,
    pub store: StorageSqlx,
    pub w: W,
    pub maker: Transaction,
    pub paid: Vec<Transaction>,
    /// The payments each is built on.
    pub on: Vec<Vec<usize>>,
}

/// Payments by their numbers.
pub type Which = BTreeSet<usize>;

pub fn which(of: &[usize]) -> Which {
    of.iter().copied().collect()
}

/// What the wallet answers of the payments: those in its balance, those a
/// listing shows, those an action takes that names no rule and that names it.
#[derive(Debug, PartialEq)]
pub struct Answers {
    pub balance: Which,
    pub listed: Which,
    pub plain: Which,
    pub named: Which,
}

impl Answers {
    pub fn all(of: &[usize]) -> Self {
        Self {
            balance: which(of),
            listed: which(of),
            plain: which(of),
            named: which(of),
        }
    }
}

impl Scene {
    pub async fn new() -> Self {
        let root = PrivateKey::random();
        let store = StorageSqlx::in_memory().await.unwrap();
        store.migrate("spenders", &"1".repeat(64)).await.unwrap();
        store.make_available().await.unwrap();
        // No broadcaster answers and no status source knows of anything: a
        // payment has a node's word from its status frame alone.
        let silent = PostBeefResult {
            status: "error".into(),
            txid_results: Vec::new(),
            error: Some("no answer".into()),
            ..common::base::accepted("")
        };
        let services = MockWalletServices::builder()
            .post_beef_response(MockResponse::Success(vec![silent]))
            .is_utxo_response(MockResponse::Success(true))
            .build();
        let w = Wallet::new(Some(root.clone()), store.clone(), services);
        let w: W = w.await.unwrap();
        store.set_chain_tracker(Arc::new(Headers)).await;
        MonitorStorage::set_max_acceptable_proof_height(&store, u32::MAX)
            .await
            .unwrap();
        let coins = (0..20).map(|_| output(100_000, anyone_lock())).collect();
        let first = bsv_rs::Txid::from_hex(&"11".repeat(32)).unwrap();
        let maker = Transaction::with_params(1, vec![spending(first, 0)], coins, 0);
        Self {
            root,
            store,
            w,
            maker,
            paid: Vec::new(),
            on: Vec::new(),
        }
    }

    pub fn txid(&self, at: usize) -> String {
        self.paid[at].id()
    }

    /// The payment `at` and what it is built on, in a bundle.
    pub fn bundle(&self, at: usize) -> Beef {
        fn put(scene: &Scene, at: usize, into: &mut Beef) {
            for on in &scene.on[at] {
                put(scene, *on, into);
            }
            into.merge_raw_tx(scene.paid[at].to_binary(), None).unwrap();
        }
        let mut beef = self.coins_proven();
        put(self, at, &mut beef);
        beef
    }

    /// A payment to the wallet that spends `coins` and an output of each of
    /// `on`, made and not received; its number.
    pub fn made(&mut self, coins: &[u32], on: &[usize]) -> usize {
        let at = self.paid.len();
        let maker = self.maker.txid();
        let below = on.iter().map(|on| {
            let beside = self.paid.iter().zip(&self.on);
            let taken = beside.filter(|(tx, _)| {
                let from = self.paid[*on].id();
                tx.inputs()
                    .iter()
                    .any(|i| i.get_source_txid().unwrap() == from)
            });
            let vout = 1 + u32::try_from(taken.count()).unwrap();
            spending(self.paid[*on].txid(), vout)
        });
        let coins = coins.iter().map(|coin| spending(maker, *coin));
        let inputs = coins.chain(below).collect();
        let sender = self.root.public_key();
        let key = derived_key(&self.root, &sender, PREFIX, &suffix(at));
        let lock = bsv_rs::script::LockingScript::from_binary(&p2pkh_bytes(&key)).unwrap();
        let ours = output(WORTH + at as u64, lock);
        // Outputs a later payment can be built on.
        let more = if on.is_empty() {
            (3, 9_000)
        } else {
            (1, 3_000)
        };
        let more = (0..more.0).map(|_| output(more.1, anyone_lock()));
        let outputs = std::iter::once(ours).chain(more).collect();
        let tx = Transaction::with_params(1, inputs, outputs, 0);
        self.paid.push(tx);
        self.on.push(on.to_vec());
        at
    }

    /// The payment `at` comes in by the receive door.
    pub async fn arrives(&self, at: usize) {
        self.arrives_as(at, None).await;
    }

    pub async fn arrives_as(&self, at: usize, basket: Option<&str>) {
        let args = self.presentation(at, basket);
        // Held or taken: the word is the status frame's.
        let answer = self.w.internalize_action(args, APP).await;
        assert!(self.holds(at).await, "{answer:?}");
    }

    /// The call that brings the payment `at`.
    pub fn presentation(&self, at: usize, basket: Option<&str>) -> InternalizeActionArgs {
        let sender = self.root.public_key().to_hex();
        let output = match basket {
            None => payment(0, PREFIX, &suffix(at), &sender),
            Some(basket) => InternalizeOutput {
                output_index: 0,
                protocol: "basket insertion".into(),
                payment_remittance: None,
                insertion_remittance: Some(BasketInsertion {
                    basket: basket.into(),
                    custom_instructions: None,
                    tags: None,
                }),
            },
        };
        let mut tx = self.bundle(at);
        InternalizeActionArgs {
            tx: tx.to_binary_atomic(self.paid[at].txid()).unwrap(),
            outputs: vec![output],
            description: "a payment in".into(),
            labels: None,
            seek_permission: None,
        }
    }

    pub async fn holds(&self, at: usize) -> bool {
        let sql = "SELECT EXISTS (SELECT 1 FROM transactions WHERE txid = ?)";
        let held = sqlx::query_scalar(sql).bind(self.txid(at));
        held.fetch_one(self.store.pool()).await.unwrap()
    }

    /// A payment received, by the coins it spends and what it is built on.
    pub async fn received(&mut self, coins: &[u32], on: &[usize]) -> usize {
        let at = self.made(coins, on);
        self.arrives(at).await;
        at
    }

    /// A node's word of the payment `at`, heard in the minute `minute`.
    pub async fn node_word(&self, at: usize, minute: usize) {
        self.word_by(at, "a node", minute).await;
    }

    pub async fn word_by(&self, at: usize, node: &str, minute: usize) {
        let frame = MonitorFrame(&self.store);
        frame.seen(&self.txid(at), node).await;
        let sql = "UPDATE broadcast_seen SET seen_at = ? WHERE txid = ? AND provider = ?";
        sqlx::query(sql)
            .bind(format!("2026-01-01 00:{minute:02}:00"))
            .bind(self.txid(at))
            .bind(node)
            .execute(self.store.writer())
            .await
            .unwrap();
    }

    pub async fn auth(&self) -> AuthId {
        let identity = self.root.public_key().to_hex();
        let (user, _) = self.store.find_or_insert_user(&identity).await.unwrap();
        AuthId::with_user_id(&identity, user.user_id)
    }

    /// The bundle that proves the stranger's coins.
    pub fn coins_proven(&self) -> Beef {
        let mut beef = Beef::new();
        let bump = MerklePath::from_coinbase_txid(self.maker.txid(), HEIGHT + 60);
        let bump = beef.merge_bump(bump);
        beef.merge_raw_tx(self.maker.to_binary(), Some(bump))
            .unwrap();
        beef
    }

    /// An action of the wallet that spends the stranger's coin `coin` and pays
    /// `satoshis`, made and not signed: its reference.
    pub async fn starts_own(&self, coin: u32, satoshis: u64) -> Result<String, String> {
        let mut args = payment_of(satoshis, false, true);
        args.input_beef = Some(self.coins_proven().to_binary().unwrap());
        args.inputs = Some(vec![CreateActionInput {
            outpoint: Outpoint::new(self.maker.txid(), coin),
            input_description: "a stranger's coin".into(),
            unlocking_script: None,
            unlocking_script_length: Some(1),
            sequence_number: None,
        }]);
        let made = self.w.create_action(args, APP).await;
        let made = made.map_err(|e| e.to_string())?;
        Ok(to_base64(&made.signable_transaction.unwrap().reference))
    }

    /// An action of the wallet that names the output `vout` of the payment `at`,
    /// one the wallet holds no row of, brings the payment in its bundle and pays
    /// `satoshis`, made and not signed: its reference.
    pub async fn starts_over(&self, at: usize, vout: u32, satoshis: u64) -> Result<String, String> {
        let mut args = payment_of(satoshis, false, true);
        args.labels = Some(vec!["underReceivedRule".into()]);
        args.input_beef = Some(self.bundle(at).to_binary().unwrap());
        args.inputs = Some(vec![CreateActionInput {
            outpoint: Outpoint::new(self.paid[at].txid(), vout),
            input_description: "an output never the wallet's".into(),
            unlocking_script: None,
            unlocking_script_length: Some(1),
            sequence_number: None,
        }]);
        let made = self.w.create_action(args, APP).await;
        let made = made.map_err(|e| e.to_string())?;
        Ok(to_base64(&made.signable_transaction.unwrap().reference))
    }

    /// The action `reference` of [`Self::starts_own`] or [`Self::starts_over`]
    /// signed: its txid.
    pub async fn signs_own(&self, reference: &str, no_send: bool) -> String {
        self.tries_to_sign(reference, no_send).await.unwrap()
    }

    pub async fn tries_to_sign(&self, reference: &str, no_send: bool) -> Result<String, String> {
        let spend = SignActionSpend {
            unlocking_script: anyone_unlock().to_binary(),
            sequence_number: None,
        };
        let options = SignActionOptions {
            no_send: Some(no_send),
            ..Default::default()
        };
        let args = SignActionArgs {
            spends: [(0, spend)].into(),
            reference: reference.into(),
            options: Some(options),
        };
        let made = self.w.sign_action(args, APP).await;
        made.map(|made| made.txid.unwrap().to_string())
            .map_err(|e| e.to_string())
    }

    /// An action of the wallet that spends the coins the wallet offers and
    /// pays `satoshis`, signed and with a node's word: its txid.
    pub async fn spends_what_is_offered(&self, satoshis: u64) -> String {
        let txid = pay(&self.w, satoshis).await;
        seen(&self.store, &txid).await;
        txid
    }

    /// The transactions a coin of which is in the balance.
    pub async fn counted(&self) -> BTreeSet<String> {
        let balance = self.w.balance_and_utxos().await.unwrap();
        let coins = balance.utxos.iter();
        coins
            .map(|coin| coin.outpoint.split('.').next().unwrap().to_string())
            .collect()
    }

    /// What the storage's own door answers of the payment `at`, presented.
    pub async fn answer(&self, at: usize) -> ReceivedAnswer {
        let args = self.presentation(at, None);
        let auth = self.auth().await;
        self.store
            .internalize_action(&auth, args)
            .await
            .unwrap()
            .answer()
    }

    /// No broadcaster ever had `txid`.
    pub async fn nobody_has(&self, txid: &str) {
        for statement in [
            "UPDATE broadcast_seen SET status = 'rejected' WHERE txid = ?",
            "UPDATE proven_tx_reqs SET status = 'unsent', history = '{}' WHERE txid = ?",
            "UPDATE transactions SET status = 'sending' WHERE txid = ?",
            "DELETE FROM action_records WHERE txid = ?",
        ] {
            self.sql(statement, txid).await;
        }
    }

    /// The received payment `at` ends: no broadcaster holds it.
    pub async fn ends(&self, at: usize) {
        let txid = self.txid(at);
        self.nobody_has(&txid).await;
        let ended = WalletStorageWriter::mark_internalized_tx_failed(&self.store, &txid);
        ended.await.unwrap();
        assert_eq!(word(&self.store, &txid).await, "failed");
    }

    /// The times kept of the first word of a payment.
    pub async fn times_kept(&self) -> Vec<String> {
        let sql = "SELECT key FROM monitor_state WHERE key LIKE 'first_node_word:%' ORDER BY key";
        let kept: Vec<String> = sqlx::query_scalar(sql)
            .fetch_all(self.store.pool())
            .await
            .unwrap();
        let of = |key: &String| key.split(':').nth(1).unwrap().to_string();
        kept.iter().map(of).collect()
    }

    /// How many records of a coin two want the store holds.
    pub async fn records(&self) -> i64 {
        let sql = "SELECT COUNT(*) FROM monitor_events WHERE event = 'inputHeldByAnother'";
        let records = sqlx::query_scalar(sql).fetch_one(self.store.pool());
        records.await.unwrap()
    }

    pub async fn sql(&self, statement: &'static str, bind: &str) {
        sql(&self.store, statement, bind).await;
    }

    pub fn numbers<'a>(&self, txids: impl Iterator<Item = &'a String>) -> Which {
        let at = |txid: &String| self.paid.iter().position(|tx| tx.id() == *txid);
        txids.filter_map(at).collect()
    }

    /// What an action takes that asks for all there is.
    pub async fn taken(&self, named: bool) -> Which {
        let auth = self.auth().await;
        let asked = |satoshis| {
            let mut args = payment_of(satoshis, false, false);
            args.labels = named.then(|| vec!["underReceivedRule".into()]);
            args
        };
        let most = self.store.create_action(&auth, asked(90_000_000)).await;
        let Err(Error::InsufficientFunds { available, .. }) = most else {
            panic!("{most:?}");
        };
        if available == 0 {
            return Which::new();
        }
        let action = self.store.create_action(&auth, asked(available - 1_500));
        let action = action.await.unwrap();
        let over: Vec<String> = action
            .inputs
            .iter()
            .map(|i| i.source_txid.clone())
            .collect();
        abort(&self.w, &action.reference).await;
        self.numbers(over.iter())
    }

    /// An action that pays `satoshis` and names the coin of each of `named`,
    /// under the rule: the payments it is built over.
    pub async fn naming(&self, named: &[usize], satoshis: u64) -> Result<Which, String> {
        let mut args = payment_of(satoshis, false, false);
        args.labels = Some(vec!["underReceivedRule".into()]);
        let input = |at: &usize| CreateActionInput {
            outpoint: Outpoint::new(self.paid[*at].txid(), 0),
            input_description: "a coin named".into(),
            unlocking_script: None,
            unlocking_script_length: Some(108),
            sequence_number: None,
        };
        args.inputs = Some(named.iter().map(input).collect());
        let action = self.store.create_action(&self.auth().await, args).await;
        let action = action.map_err(|e| e.to_string())?;
        let over = action.inputs.iter().map(|i| &i.source_txid);
        let over = self.numbers(over);
        abort(&self.w, &action.reference).await;
        Ok(over)
    }

    pub async fn answers(&self) -> Answers {
        let balance = self.w.balance_and_utxos().await.unwrap();
        let mut total = 0;
        let in_balance: Vec<String> = (balance.utxos.iter())
            .map(|coin| {
                total += coin.satoshis;
                coin.outpoint.split('.').next().unwrap().to_string()
            })
            .collect();
        assert_eq!(total, balance.total);
        Answers {
            balance: self.numbers(in_balance.iter()),
            listed: self.numbers(listed(&self.w).await.iter()),
            plain: self.taken(false).await,
            named: self.taken(true).await,
        }
    }

    /// Why the coin of the payment `at` waits, for an action that names no
    /// rule and for one that names it.
    pub async fn waits(&self, at: usize) -> (Option<ReceivedWait>, Option<ReceivedWait>) {
        let auth = self.auth().await;
        let read = self.store.received_standing(&auth, &self.txid(at)).await;
        let read = read.unwrap().expect("a received payment");
        let payments = self.store.received_payments(&auth).await.unwrap();
        if let Some(listed) = payments.iter().find(|p| p.txid == self.txid(at)) {
            assert_eq!(listed.standing, read);
            let lost = [Some(ReceivedWait::Withheld), Some(ReceivedWait::Beaten)];
            let held_back = lost.contains(&read.plain.waits);
            assert_eq!(held_back, listed.satoshis == 0, "{listed:?}");
        }
        assert_eq!(read.pick_waits(true), read.named.waits);
        (read.plain.waits, read.named.waits)
    }

    /// Exactly `offered` of the payments are counted and offered, and each of
    /// the others that stands says that it is withheld.
    pub async fn offers(&self, offered: &[usize], scene: &str) {
        let answers = self.answers().await;
        println!("{scene}: {answers:?}");
        assert_eq!(answers, Answers::all(offered), "{scene}");
        for at in 0..self.paid.len() {
            let withheld = Some(ReceivedWait::Withheld);
            let waits = match offered.contains(&at) {
                true => (None, None),
                false => (withheld, withheld),
            };
            assert_eq!(self.waits(at).await, waits, "{scene}: the payment {at}");
        }
    }
}

/// The status frame of a node.
pub struct MonitorFrame<'a>(pub &'a StorageSqlx);

impl MonitorFrame<'_> {
    pub async fn seen(&self, txid: &str, node: &str) {
        let frame = MonitorStorage::mark_transaction_seen_on_network_by(self.0, txid, node);
        frame.await.unwrap();
    }
}

pub fn suffix(at: usize) -> String {
    to_base64(format!("payment {at}").as_bytes())
}
