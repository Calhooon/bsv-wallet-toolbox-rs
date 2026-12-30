//! OF THE PAYMENTS OF A STORE THAT SPEND ONE COIN, ONE IS COUNTED AND OFFERED
//! (#1090): the one that is mined; else the wallet's own action; else the
//! received one whose node's word stood first, and between those with none the
//! lower row. The others are kept and held: in no balance, offered to no
//! action, and what is built on them with them, until a checked proof decides.
//!
//! Every payment comes in by the receive door and every word by a status
//! frame. The coins the payments share are a stranger's: the wallet holds no
//! row of them.
#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod base;
#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use std::collections::BTreeSet;
use std::sync::Arc;

use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::{
    AuthId, Error, MonitorStorage, PostBeefResult, ReceivedWait, StorageSqlx, Wallet,
    WalletStorageReader, WalletStorageWriter,
};
use common::{anyone_lock, anyone_unlock, derived_key, p2pkh_bytes, payment};
use standing::*;

/// What a payment is worth to the wallet, its number added.
const WORTH: u64 = 5_000;

fn output(satoshis: u64, lock: bsv_rs::script::LockingScript) -> TransactionOutput {
    TransactionOutput::new(satoshis, lock)
}

fn spending(txid: bsv_rs::Txid, vout: u32) -> TransactionInput {
    let mut input = TransactionInput::new(txid, vout);
    input.unlocking_script = Some(anyone_unlock());
    input
}

/// A wallet, a stranger's proven transaction whose outputs are the coins, and
/// the payments made of them, by their numbers.
struct Scene {
    root: PrivateKey,
    store: StorageSqlx,
    w: W,
    maker: Transaction,
    paid: Vec<Transaction>,
    /// The payments each is built on.
    on: Vec<Vec<usize>>,
}

/// Payments by their numbers.
type Which = BTreeSet<usize>;

fn which(of: &[usize]) -> Which {
    of.iter().copied().collect()
}

/// What the wallet answers of the payments: those in its balance, those a
/// listing shows, those an action takes that names no rule and that names it.
#[derive(Debug, PartialEq)]
struct Answers {
    balance: Which,
    listed: Which,
    plain: Which,
    named: Which,
}

impl Answers {
    fn all(of: &[usize]) -> Self {
        Self {
            balance: which(of),
            listed: which(of),
            plain: which(of),
            named: which(of),
        }
    }
}

impl Scene {
    async fn new() -> Self {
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
            ..base::accepted("")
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

    fn txid(&self, at: usize) -> String {
        self.paid[at].id()
    }

    /// The payment `at` and what it is built on, in a bundle.
    fn bundle(&self, at: usize) -> Beef {
        fn put(scene: &Scene, at: usize, into: &mut Beef) {
            for on in &scene.on[at] {
                put(scene, *on, into);
            }
            into.merge_raw_tx(scene.paid[at].to_binary(), None).unwrap();
        }
        let mut beef = Beef::new();
        let bump = MerklePath::from_coinbase_txid(self.maker.txid(), HEIGHT + 60);
        let bump = beef.merge_bump(bump);
        beef.merge_raw_tx(self.maker.to_binary(), Some(bump))
            .unwrap();
        put(self, at, &mut beef);
        beef
    }

    /// A payment to the wallet that spends `coins` and an output of each of
    /// `on`, made and not received; its number.
    fn made(&mut self, coins: &[u32], on: &[usize]) -> usize {
        let at = self.paid.len();
        let maker = self.maker.txid();
        let below = on.iter().map(|on| {
            let beside = self.paid.iter().zip(&self.on);
            let taken = beside.filter(|(tx, _)| {
                let from = self.paid[*on].id();
                tx.inputs()
                    .iter()
                    .any(|i| i.get_source_txid().unwrap().to_string() == from)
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
        let more = (0..3).map(|_| output(9_000, anyone_lock()));
        let outputs = std::iter::once(ours).chain(more);
        let outputs = outputs.take(if on.is_empty() { 4 } else { 1 }).collect();
        let tx = Transaction::with_params(1, inputs, outputs, 0);
        self.paid.push(tx);
        self.on.push(on.to_vec());
        at
    }

    /// The payment `at` comes in by the receive door.
    async fn arrives(&self, at: usize) {
        self.arrives_as(at, None).await;
    }

    async fn arrives_as(&self, at: usize, basket: Option<&str>) {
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
        let args = InternalizeActionArgs {
            tx: self
                .bundle(at)
                .to_binary_atomic(self.paid[at].txid())
                .unwrap(),
            outputs: vec![output],
            description: "a payment in".into(),
            labels: None,
            seek_permission: None,
        };
        // Held or taken: the word is the status frame's.
        let answer = self.w.internalize_action(args, APP).await;
        assert!(self.holds(at).await, "{answer:?}");
    }

    async fn holds(&self, at: usize) -> bool {
        let sql = "SELECT EXISTS (SELECT 1 FROM transactions WHERE txid = ?)";
        let held = sqlx::query_scalar(sql).bind(self.txid(at));
        held.fetch_one(self.store.pool()).await.unwrap()
    }

    /// A payment received, by the coins it spends and what it is built on.
    async fn received(&mut self, coins: &[u32], on: &[usize]) -> usize {
        let at = self.made(coins, on);
        self.arrives(at).await;
        at
    }

    /// A node's word of the payment `at`, heard in the minute `minute`.
    async fn node_word(&self, at: usize, minute: usize) {
        self.word_by(at, "a node", minute).await;
    }

    async fn word_by(&self, at: usize, node: &str, minute: usize) {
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

    async fn auth(&self) -> AuthId {
        let identity = self.root.public_key().to_hex();
        let (user, _) = self.store.find_or_insert_user(&identity).await.unwrap();
        AuthId::with_user_id(&identity, user.user_id)
    }

    fn numbers<'a>(&self, txids: impl Iterator<Item = &'a String>) -> Which {
        let at = |txid: &String| self.paid.iter().position(|tx| tx.id() == *txid);
        txids.filter_map(at).collect()
    }

    /// What an action takes that asks for all there is.
    async fn taken(&self, named: bool) -> Which {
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
    async fn naming(&self, named: &[usize], satoshis: u64) -> Result<Which, String> {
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

    async fn answers(&self) -> Answers {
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
    async fn waits(&self, at: usize) -> (Option<ReceivedWait>, Option<ReceivedWait>) {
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
    async fn offers(&self, offered: &[usize], scene: &str) {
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
struct MonitorFrame<'a>(&'a StorageSqlx);

impl MonitorFrame<'_> {
    async fn seen(&self, txid: &str, node: &str) {
        let frame = MonitorStorage::mark_transaction_seen_on_network_by(self.0, txid, node);
        frame.await.unwrap();
    }
}

fn suffix(at: usize) -> String {
    to_base64(format!("payment {at}").as_bytes())
}

/// Every order of `n`.
fn orders(n: usize) -> Vec<Vec<usize>> {
    if n == 0 {
        return vec![Vec::new()];
    }
    let shorter = orders(n - 1);
    let put = |at: usize| {
        shorter.iter().map(move |order| {
            let mut order = order.clone();
            order.insert(at, n - 1);
            order
        })
    };
    (0..n).flat_map(put).collect()
}

/// (i) Two received payments of one coin, each on a node's word, in either
/// order of the words and of the rows.
#[tokio::test]
async fn of_two_received_payments_of_one_coin_the_one_whose_word_stood_first_is_offered() {
    for order in orders(2) {
        let mut scene = Scene::new().await;
        for _ in 0..2 {
            scene.received(&[1], &[]).await;
        }
        for (minute, at) in order.iter().enumerate() {
            scene.node_word(*at, minute).await;
        }
        scene
            .offers(&order[..1], &format!("two, words {order:?}"))
            .await;
    }
}

/// (ii), (iii) Payments linked by the coins they share, in every order of
/// their words: they are walked in that order and each is offered that shares
/// no coin with one offered before it.
#[tokio::test]
async fn of_linked_payments_each_is_offered_that_shares_no_coin_with_an_earlier_one_offered() {
    let groups: [(&str, &[&[u32]]); 4] = [
        ("three linked", &[&[1], &[1, 2], &[2]]),
        ("a ring of three", &[&[1, 2], &[2, 3], &[3, 1]]),
        ("a chain of four", &[&[1], &[1, 2], &[2, 3], &[3]]),
        ("a ring of four", &[&[1, 2], &[2, 3], &[3, 4], &[4, 1]]),
    ];
    for (name, group) in groups {
        let mut scene = Scene::new().await;
        for coins in group {
            scene.received(coins, &[]).await;
        }
        for at in 0..group.len() {
            scene.node_word(at, 0).await;
        }
        for order in orders(group.len()) {
            let mut offered: Vec<usize> = Vec::new();
            for (minute, at) in order.iter().enumerate() {
                let at_minute = format!("2026-01-01 00:{minute:02}:00");
                let sql = "UPDATE broadcast_seen SET seen_at = ? WHERE txid = ?";
                sqlx::query(sql)
                    .bind(at_minute)
                    .bind(scene.txid(*at))
                    .execute(scene.store.writer())
                    .await
                    .unwrap();
                let apart = |other: &usize| group[*other].iter().all(|c| !group[*at].contains(c));
                if offered.iter().all(apart) {
                    offered.push(*at);
                }
            }
            scene
                .offers(&offered, &format!("{name}, words {order:?}"))
                .await;
        }
    }
}

/// (iv) The proof of one decides, whatever the words: it is offered and the
/// other is not, from the write in which it is checked, though the store keeps
/// one that is not as deep as it asks for later.
#[tokio::test]
async fn the_mined_one_of_two_is_offered_whichever_word_stood_first() {
    for (mined, deep) in [(0, true), (1, true), (0, false), (1, false)] {
        let mut scene = Scene::new().await;
        for minute in 0..2 {
            let at = scene.received(&[1], &[]).await;
            scene.node_word(at, minute).await;
        }
        let txid = scene.txid(mined);
        if deep {
            mined_at(&scene.store, &txid, HEIGHT + 70).await;
        } else {
            let gate = MonitorStorage::set_max_acceptable_proof_height(&scene.store, HEIGHT);
            gate.await.unwrap();
            let (height, block) = (HEIGHT + 70, "cc".repeat(32));
            let path = MerklePath::from_coinbase_txid(scene.paid[mined].txid(), height);
            let path = path.to_binary().unwrap();
            let kept = scene
                .store
                .ingest_merkle_proof(&txid, &path, height, &block, None);
            let kept = kept.await.unwrap();
            let kept = format!("{kept:?}");
            assert!(kept.starts_with("DeferredAbove"), "{kept}");
        }
        let answers = scene.answers().await;
        println!("mined {mined}, deep {deep}: {answers:?}");
        assert_eq!(answers, Answers::all(&[mined]));
        assert_eq!(scene.waits(mined).await, (None, None));
        assert_eq!(
            scene.waits(1 - mined).await.0,
            Some(ReceivedWait::Beaten),
            "its reason is the proof"
        );
    }
}

/// (v) A parent that one payment's bundle proves and another's carries
/// unproven, over a transaction that lost its coin; two beside them share
/// nothing. The store holds every one.
#[tokio::test]
async fn what_is_built_on_a_withheld_payment_is_withheld_with_it() {
    let mut scene = Scene::new().await;
    let lost_to = scene.received(&[1], &[]).await;
    scene.node_word(lost_to, 0).await;
    let below = scene.received(&[1], &[]).await;
    let between = scene.received(&[5], &[below]).await;
    let first = scene.received(&[2], &[]).await;
    let apart = scene.received(&[3], &[]).await;
    for (minute, at) in [(1, below), (2, between), (3, first), (4, apart)] {
        scene.node_word(at, minute).await;
    }
    scene.offers(&[lost_to, first, apart], "built below").await;
    // With the other gone, both are offered: the parent to every action.
    sqlx::query("DELETE FROM broadcast_seen WHERE txid = ?")
        .bind(scene.txid(lost_to))
        .execute(scene.store.writer())
        .await
        .unwrap();
    let answers = scene.answers().await;
    assert_eq!(answers.named, which(&[below, between, first, apart]));
    assert_eq!(answers.plain, which(&[below, first, apart]));
}

/// (vi) The wallet's own action beside a received payment that spends a
/// stranger's coin it spends: the action keeps its change, whichever came
/// first.
#[tokio::test]
async fn the_wallets_own_action_is_offered_ahead_of_a_received_payment() {
    for own_first in [true, false] {
        let mut scene = Scene::new().await;
        let paid = scene.made(&[1], &[]);
        let beside = scene.received(&[2], &[]).await;
        scene.node_word(beside, 5).await;
        if !own_first {
            scene.arrives(paid).await;
            scene.node_word(paid, 1).await;
        }
        let mut args = payment_of(9_000, false, true);
        let bundle = {
            let mut beef = Beef::new();
            let bump = MerklePath::from_coinbase_txid(scene.maker.txid(), HEIGHT + 60);
            let bump = beef.merge_bump(bump);
            beef.merge_raw_tx(scene.maker.to_binary(), Some(bump))
                .unwrap();
            beef.to_binary().unwrap()
        };
        args.input_beef = Some(bundle);
        args.inputs = Some(vec![CreateActionInput {
            outpoint: Outpoint::new(scene.maker.txid(), 1),
            input_description: "a stranger's coin".into(),
            unlocking_script: None,
            unlocking_script_length: Some(1),
            sequence_number: None,
        }]);
        let made = scene.w.create_action(args, APP).await.unwrap();
        let spend = SignActionSpend {
            unlocking_script: anyone_unlock().to_binary(),
            sequence_number: None,
        };
        let args = SignActionArgs {
            spends: [(0, spend)].into(),
            reference: to_base64(&made.signable_transaction.unwrap().reference),
            options: None,
        };
        let made = scene.w.sign_action(args, APP).await.unwrap();
        let own = made.txid.unwrap().to_string();
        seen(&scene.store, &own).await;
        if own_first {
            scene.arrives(paid).await;
            scene.node_word(paid, 1).await;
        }
        let now = listed(&scene.w).await;
        println!(
            "own first {own_first}: own {} received {}",
            now.contains(&own),
            now.contains(&scene.txid(paid))
        );
        assert!(now.contains(&own), "the action's change is offered");
        assert!(!now.contains(&scene.txid(paid)), "own first {own_first}");
        let withheld = Some(ReceivedWait::Withheld);
        assert_eq!(scene.waits(paid).await, (withheld, withheld));
    }
}

/// (vii) The first has no node's word and the second has one.
#[tokio::test]
async fn a_nodes_word_stands_ahead_of_none() {
    let mut scene = Scene::new().await;
    let first = scene.received(&[1], &[]).await;
    let second = scene.received(&[1], &[]).await;
    scene.node_word(second, 9).await;
    let _ = first;
    scene.offers(&[second], "a word beside none").await;
}

/// The word that stood first is the first one heard: the same node saying it
/// again, or saying that it is mined, moves nothing.
#[tokio::test]
async fn a_word_heard_again_changes_nothing() {
    let mut scene = Scene::new().await;
    for minute in 0..2 {
        let at = scene.received(&[1], &[]).await;
        scene.node_word(at, minute).await;
    }
    scene.offers(&[0], "heard once").await;
    let frame = MonitorFrame(&scene.store);
    frame.seen(&scene.txid(0), "a node").await;
    scene.offers(&[0], "heard again").await;
    let sql = "UPDATE broadcast_seen SET seen_at = '2026-01-01 05:00:00' WHERE txid = ?";
    sqlx::query(sql)
        .bind(scene.txid(0))
        .execute(scene.store.writer())
        .await
        .unwrap();
    scene.offers(&[0], "heard again, hours later").await;
}

/// A payment kept in a basket of its own is held as one in the balance is,
/// and an action that names its coin is refused by name.
#[tokio::test]
async fn a_withheld_payment_in_a_basket_is_not_listed_and_not_spent_by_name() {
    let mut scene = Scene::new().await;
    for minute in 0..2 {
        let at = scene.made(&[1], &[]);
        scene.arrives_as(at, Some("kept")).await;
        scene.node_word(at, minute).await;
    }
    let args: ListOutputsArgs = serde_json::from_str(r#"{"basket":"kept"}"#).unwrap();
    let kept = scene.w.list_outputs(args, APP).await.unwrap();
    let kept: Vec<String> = (kept.outputs.iter())
        .map(|o| o.outpoint.txid.to_string())
        .collect();
    assert_eq!(kept, [scene.txid(0)]);
    for (at, taken) in [(1, false), (0, true)] {
        let answer = scene.naming(&[at], 1_000).await;
        println!("named {at}: {answer:?}");
        assert_eq!(answer.is_ok(), taken, "{answer:?}");
    }
}

/// A coinbase spends no coin: each names the same output of no transaction,
/// and two of them stand beside each other.
#[tokio::test]
async fn two_coinbases_spend_no_coin_in_common() {
    // Before the depth the store asks of a proof, and past it.
    for deep in [false, true] {
        let mut scene = Scene::new().await;
        if !deep {
            MonitorStorage::set_max_acceptable_proof_height(&scene.store, HEIGHT)
                .await
                .unwrap();
        }
        for at in 0..2usize {
            scene.made(&[], &[]);
            let mut first =
                TransactionInput::new(bsv_rs::Txid::from_hex(&"00".repeat(32)).unwrap(), u32::MAX);
            let script = bsv_rs::script::UnlockingScript::from_hex(&format!("0{}aabb", 2));
            first.unlocking_script = Some(script.unwrap());
            let outputs = scene.paid[at].outputs().to_vec();
            let tx = Transaction::with_params(1, vec![first], outputs, 0);
            let txid = tx.txid();
            scene.paid[at] = tx;
            let mut beef = Beef::new();
            let height = HEIGHT + 1 + u32::try_from(at).unwrap();
            let bump = beef.merge_bump(MerklePath::from_coinbase_txid(txid, height));
            beef.merge_raw_tx(scene.paid[at].to_binary(), Some(bump))
                .unwrap();
            let sender = scene.root.public_key().to_hex();
            let args = InternalizeActionArgs {
                tx: beef.to_binary_atomic(txid).unwrap(),
                outputs: vec![payment(0, PREFIX, &suffix(at), &sender)],
                description: "a coinbase".into(),
                labels: None,
                seek_permission: None,
            };
            let answer = scene.w.internalize_action(args, APP).await;
            assert!(answer.is_ok(), "{answer:?}");
        }
        let counted = scene.answers().await.balance;
        println!(
            "coinbases deep {deep}: {counted:?} {:?} {:?}",
            scene.waits(0).await,
            scene.waits(1).await
        );
        assert_eq!(counted, which(&[0, 1]), "deep {deep}");
    }
}

/// A call that names the coin of the offered one of two: the other is held
/// back, so the wallet adds coins of others alone, and where those do not
/// cover the call is short, not refused for the pair.
#[tokio::test]
async fn beside_a_named_coin_its_rival_is_never_added() {
    for order in orders(2) {
        let mut scene = Scene::new().await;
        for at in 0..2 {
            scene.made(&[1], &[]);
            let basket = (at == order[0]).then_some("kept");
            scene.arrives_as(at, basket).await;
        }
        for (minute, at) in order.iter().enumerate() {
            scene.node_word(*at, minute).await;
        }
        let short = scene.naming(&order[..1], 8_000).await;
        println!("alone: {short:?}");
        let said = short.unwrap_err();
        assert!(said.to_lowercase().contains("insufficient"), "{said}");
        let apart = scene.received(&[2], &[]).await;
        scene.node_word(apart, 9).await;
        let over = scene.naming(&order[..1], 8_000).await;
        println!("beside one that shares nothing: {over:?}");
        assert_eq!(over, Ok(which(&[order[0], apart])));
    }
}

/// `inputs` that name the coins of two payments, each built on one of two
/// unproven payments of one coin: what is built on the later one is held back,
/// and the call is refused by that coin's name, in either order. The coin of
/// the other is spent by a call that names it alone.
#[tokio::test]
async fn of_two_named_children_of_two_spenders_the_later_ones_is_refused_by_name() {
    let mut scene = Scene::new().await;
    for minute in 0..2 {
        let parent = scene.received(&[1], &[]).await;
        scene.node_word(parent, minute).await;
    }
    for (parent, child) in [(0, 2), (1, 3)] {
        assert_eq!(scene.made(&[5 + child], &[parent]), child as usize);
        scene.arrives_as(child as usize, Some("kept")).await;
        scene.node_word(child as usize, 5).await;
    }
    let why = "is not spendable: its transaction, or one it is built on, spends an input";
    for named in [[2, 3], [3, 2]] {
        let said = scene.naming(&named, 1_000).await.unwrap_err();
        println!("{named:?}: {said}");
        let coin = format!("output {}.0 {why}", scene.txid(3));
        assert!(said.contains(&coin), "{said}");
    }
    assert_eq!(scene.naming(&[2], 1_000).await, Ok(which(&[2])));
}

/// A call that names one coin while two others the wallet holds spend one: it
/// is answered over the named one and the offered one of the two.
#[tokio::test]
async fn a_named_coin_beside_two_that_share_another_is_spent_with_the_offered_one() {
    let mut scene = Scene::new().await;
    for minute in [1, 0] {
        let at = scene.received(&[1], &[]).await;
        scene.node_word(at, minute).await;
    }
    let named = scene.made(&[2], &[]);
    scene.arrives_as(named, Some("kept")).await;
    scene.node_word(named, 2).await;
    assert_eq!(scene.naming(&[named], 1_000).await, Ok(which(&[named])));
    assert_eq!(scene.naming(&[named], 8_000).await, Ok(which(&[1, named])));
    let said = scene.naming(&[named], 12_000).await.unwrap_err();
    assert!(said.to_lowercase().contains("insufficient"), "{said}");
}
