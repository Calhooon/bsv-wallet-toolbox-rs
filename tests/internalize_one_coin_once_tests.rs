//! One coin is spent once in a bundle `internalizeAction` is given: an
//! unproven transaction that spends a coin another transaction of the bundle
//! spends is refused at its input, in every order of the bundle, whether the
//! other is proven or not, and nothing is written. A transaction is proven by
//! a path of the bundle that holds its txid.
//!
//! Each scene runs at three doors: a local store's
//! (`StorageSqlx::internalize_action`), the wallet's over it, and the wallet's
//! ahead of a store that is not in its process (`Forwarding`, which counts the
//! calls that reach it). Nothing touches the network.

#![cfg(feature = "sqlite")]

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use bsv_rs::primitives::{PrivateKey, PublicKey, Writer};
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::{MerklePath, Transaction, TransactionInput, TransactionOutput, BEEF_V2};
use bsv_rs::wallet::{InternalizeActionArgs, ListOutputsArgs, WalletInterface};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet};

use common::forwarding::Forwarding;
use common::{
    after_genesis, anyone_lock, anyone_unlock, derived_key, internalize_at, p2pkh_bytes, payment,
};

const PREFIX: &str = "b25lLWNvaW4=";
const SUFFIX: &str = "b25jZQ==";
const DOORS: [&str; 3] = ["storage", "wallet", "forwarding"];

/// How the bundle carries a transaction.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Carried {
    /// Whole, under a path that holds it.
    Proven,
    /// Whole, with no path.
    Unproven,
    /// Whole, naming the bundle's first path, which is another's.
    UnderAnothersPath,
    /// By its txid, beside a path that holds it.
    TxidAlone,
}
use Carried::*;

type Row = (Transaction, Carried);

/// The coins `from`, each spent by one input, into two outputs of `satoshis`:
/// the first under `lock`, the second under `anyone_lock`.
fn spend(from: &[(&Transaction, u32)], satoshis: u64, lock: LockingScript) -> Transaction {
    let mut tx = Transaction::new();
    tx.version = 1;
    for (parent, vout) in from {
        let mut input = TransactionInput::new(parent.id(), *vout);
        input.unlocking_script = Some(anyone_unlock());
        tx.inputs.push(input);
    }
    for locking_script in [lock, anyone_lock()] {
        tx.outputs.push(TransactionOutput {
            satoshis: Some(satoshis),
            locking_script,
            change: false,
        });
    }
    tx
}

/// The transaction whose output 0 every scene's spenders name.
fn maker() -> Transaction {
    common::proven_parent(2)
}

/// `rows` as the AtomicBEEF of `subject`, its transactions in the order given.
fn bundle(rows: &[Row], subject: &Transaction) -> Vec<u8> {
    let mut w = Writer::new();
    w.write_u32_le(0x0101_0101);
    w.write_bytes(&wire_txid(subject));
    w.write_u32_le(BEEF_V2);
    let on_a_path: Vec<&Row> = rows
        .iter()
        .filter(|(_, carried)| matches!(carried, Proven | TxidAlone))
        .collect();
    w.write_var_int(on_a_path.len() as u64);
    for (at, (tx, _)) in on_a_path.iter().enumerate() {
        let path = MerklePath::from_coinbase_txid(&tx.id(), after_genesis(200 + at as u32));
        w.write_bytes(&path.to_binary());
    }
    w.write_var_int(rows.len() as u64);
    let mut path = 0;
    for (tx, carried) in rows {
        match carried {
            Proven => {
                w.write_u8(1);
                w.write_var_int(path);
            }
            UnderAnothersPath => {
                w.write_u8(1);
                w.write_var_int(0);
            }
            Unproven => {
                w.write_u8(0);
            }
            TxidAlone => {
                w.write_u8(2);
            }
        }
        path += u64::from(matches!(carried, Proven | TxidAlone));
        match carried {
            TxidAlone => w.write_bytes(&wire_txid(tx)),
            _ => w.write_bytes(&tx.to_binary()),
        };
    }
    w.into_bytes()
}

fn wire_txid(tx: &Transaction) -> Vec<u8> {
    let mut wire = hex::decode(tx.id()).unwrap();
    wire.reverse();
    wire
}

/// Every order of `rows`.
fn orders(rows: &[Row]) -> Vec<Vec<Row>> {
    let Some((last, shorter)) = rows.split_last() else {
        return vec![vec![]];
    };
    let mut all = Vec::new();
    for shorter in orders(shorter) {
        for at in 0..rows.len() {
            let mut order = shorter.clone();
            order.insert(at, last.clone());
            all.push(order);
        }
    }
    all
}

/// The wallet a payment is made to, and who makes it.
struct Parties {
    root: PrivateKey,
    sender: PublicKey,
}

/// What a door answered and what its store held after.
#[derive(Debug, PartialEq)]
struct Answer {
    said: Result<bool, String>,
    /// The status of each transaction row.
    statuses: Vec<String>,
    /// The coins and satoshis `listOutputs` counts in the default basket.
    counted: (usize, u64),
    /// Every row of the tables a payment writes.
    rows: i64,
    /// What was posted, and the calls a store out of process received.
    left_the_door: usize,
}

impl Answer {
    fn refused(said: String) -> Self {
        Self {
            said: Err(said),
            statuses: vec![],
            counted: (0, 0),
            rows: 0,
            left_the_door: 0,
        }
    }
}

impl Parties {
    fn new() -> Self {
        Self {
            root: PrivateKey::random(),
            sender: PrivateKey::random().public_key(),
        }
    }

    /// A payment to the wallet that spends the coins `from`.
    fn paid(&self, from: &[(&Transaction, u32)]) -> Transaction {
        let key = derived_key(&self.root, &self.sender, PREFIX, SUFFIX);
        let lock = LockingScript::from_binary(&p2pkh_bytes(&key)).unwrap();
        spend(from, 300, lock)
    }

    /// `door`'s answer to the payment `subject` in the bundle `tx`, the store
    /// new.
    async fn receive(&self, door: &str, tx: Vec<u8>, subject: &Transaction) -> Answer {
        let args = InternalizeActionArgs {
            tx,
            outputs: vec![payment(0, PREFIX, SUFFIX, &self.sender.to_hex())],
            description: "a payment to the wallet".to_string(),
            labels: None,
            seek_permission: None,
        };
        let local = common::wallet("one-coin-once", &self.root, &subject.id()).await;
        let store = local.storage().clone();
        let before = rows(&store).await;
        let (said, left_the_door) = if door == "forwarding" {
            let internalized = Arc::new(AtomicUsize::new(0));
            let inner = Forwarding {
                inner: store.clone(),
                internalized: internalized.clone(),
            };
            let services = MockWalletServices::builder().build();
            let far = Wallet::new(Some(self.root.clone()), inner, services)
                .await
                .unwrap();
            let said = far.internalize_action(args, "test.local").await;
            let said = said.map(|r| r.accepted).map_err(|e| e.to_string());
            (said, internalized.load(Ordering::SeqCst))
        } else {
            let said = internalize_at(door, &local, &self.root, args).await;
            (said, local.services().call_count("post_beef"))
        };
        let listed = local
            .list_outputs(
                ListOutputsArgs {
                    basket: "default".to_string(),
                    tags: None,
                    tag_query_mode: None,
                    include: None,
                    include_custom_instructions: None,
                    include_tags: None,
                    include_labels: None,
                    limit: None,
                    offset: None,
                    seek_permission: None,
                },
                "test.local",
            )
            .await
            .unwrap();
        let statuses = sqlx::query_scalar("SELECT status FROM transactions ORDER BY 1")
            .fetch_all(store.pool())
            .await
            .unwrap();
        Answer {
            said,
            statuses,
            counted: (
                listed.outputs.len(),
                listed.outputs.iter().map(|o| o.satoshis).sum(),
            ),
            rows: rows(&store).await - before,
            left_the_door,
        }
    }
}

/// The rows a payment writes.
async fn rows(store: &StorageSqlx) -> i64 {
    sqlx::query_scalar(
        "SELECT (SELECT COUNT(*) FROM transactions) + (SELECT COUNT(*) FROM outputs) \
         + (SELECT COUNT(*) FROM proven_tx_reqs) + (SELECT COUNT(*) FROM proven_txs)",
    )
    .fetch_one(store.pool())
    .await
    .unwrap()
}

/// The refusal of input `vin` of `by`, in a bundle of `tx` bytes, for output
/// `vout` of `of`.
fn refusal(door: &str, tx: &[u8], by: &Transaction, vin: usize, vout: u32) -> String {
    let raw = by.to_binary();
    let entry = tx.windows(raw.len()).position(|at| at == raw).unwrap();
    // The version and the count of inputs, then the inputs ahead of `vin`.
    let ahead = by.inputs[..vin].iter().map(|input| {
        let script = input.unlocking_script.as_ref().unwrap().to_binary();
        32 + 4 + 1 + script.len() + 4
    });
    let at = entry + 4 + 1 + ahead.sum::<usize>();
    let wallets = if door == "storage" {
        ""
    } else {
        "wallet error: "
    };
    format!(
        "{wallets}Validation error: spend refused at offset {at}, input {vin} of {}: \
         the parent has no unspent output at vout {vout}",
        by.id()
    )
}

/// A scene: the same bundle in every order at every door. `named` reads, from
/// an order, the input refused (its transaction and its place); `None` is a
/// refusal by an earlier step, whose text holds `earlier`. Every cell is run
/// and its answer printed before any is judged.
async fn refused_in_every_order(
    scene: &str,
    parties: &Parties,
    rows: &[Row],
    subject: &Transaction,
    named: impl Fn(&[Row]) -> (Transaction, usize),
    earlier: Option<&str>,
) {
    let mut wrong = Vec::new();
    let mut tally = std::collections::BTreeMap::new();
    for door in DOORS {
        for order in orders(rows) {
            let tx = bundle(&order, subject);
            let answer = parties.receive(door, tx.clone(), subject).await;
            let kind = match &answer.said {
                Ok(_) => format!(
                    "accepted; rows {}, statuses {:?}, listOutputs (coins, satoshis) {:?}, \
                     posts or calls {}",
                    answer.rows, answer.statuses, answer.counted, answer.left_the_door
                ),
                Err(text) if text.contains("spend refused") => {
                    let why = text.rsplit(": ").next().unwrap_or(text);
                    format!("refused: {why}; rows {}", answer.rows)
                }
                Err(text) => format!("refused: {}; rows {}", words(text), answer.rows),
            };
            *tally.entry((door, kind)).or_insert(0) += 1;
            let right = match earlier {
                Some(earlier) => {
                    let said = answer.said.clone().err().unwrap_or_default();
                    said.contains(earlier) && answer == Answer::refused(said)
                }
                None => {
                    let (by, vin) = named(&order);
                    let vout = by.inputs[vin].source_output_index;
                    answer == Answer::refused(refusal(door, &tx, &by, vin, vout))
                }
            };
            if !right {
                let of: Vec<Carried> = order.iter().map(|(_, carried)| *carried).collect();
                wrong.push(format!("{door} {of:?}: {answer:?}"));
            }
        }
    }
    println!("{scene}: {tally:#?}");
    assert!(
        wrong.is_empty(),
        "{scene}: {} wrong: {wrong:#?}",
        wrong.len()
    );
}

/// A refusal's text without the numbers and txids that differ by order.
fn words(text: &str) -> String {
    let varies = |word: &&str| !word.chars().any(|c| c.is_ascii_digit());
    text.split(' ').filter(varies).collect::<Vec<_>>().join(" ")
}

/// The later in `order` of two transactions.
fn later(order: &[Row], two: [&Transaction; 2]) -> Transaction {
    let at = |tx: &Transaction| order.iter().position(|(row, _)| row.id() == tx.id());
    let second = if at(two[0]) > at(two[1]) { 0 } else { 1 };
    two[second].clone()
}

#[tokio::test]
async fn two_unproven_spenders_of_one_coin_are_refused_at_the_later() {
    let parties = Parties::new();
    let made = maker();
    let two = [900, 800].map(|satoshis| spend(&[(&made, 0)], satoshis, anyone_lock()));
    let subject = parties.paid(&[(&two[0], 0), (&two[1], 0)]);
    let rows = [
        (made, Proven),
        (two[0].clone(), Unproven),
        (two[1].clone(), Unproven),
        (subject.clone(), Unproven),
    ];
    let named = |order: &[Row]| (later(order, [&two[0], &two[1]]), 0);
    refused_in_every_order("two unproven", &parties, &rows, &subject, named, None).await;
}

/// The payment itself spends the coin its own unproven parent spends.
#[tokio::test]
async fn a_payment_that_spends_its_unproven_parents_coin_is_refused_at_the_later() {
    let parties = Parties::new();
    let made = maker();
    let parent = spend(&[(&made, 0)], 900, anyone_lock());
    let subject = parties.paid(&[(&parent, 0), (&made, 0)]);
    let rows = [
        (made, Proven),
        (parent.clone(), Unproven),
        (subject.clone(), Unproven),
    ];
    let named = |order: &[Row]| {
        let by = later(order, [&parent, &subject]);
        let vin = usize::from(by.id() == subject.id());
        (by, vin)
    };
    refused_in_every_order("the payment itself", &parties, &rows, &subject, named, None).await;
}

/// The coin's maker proven, and unproven under a proven parent of its own.
#[tokio::test]
async fn an_unproven_spender_beside_a_proven_one_is_refused_in_every_order() {
    let parties = Parties::new();
    let root = maker();
    let made = spend(&[(&root, 0)], 950, anyone_lock());
    for (coin, makers) in [
        (&root, vec![(root.clone(), Proven)]),
        (
            &made,
            vec![(root.clone(), Proven), (made.clone(), Unproven)],
        ),
    ] {
        let proven = spend(&[(coin, 0)], 900, anyone_lock());
        let unproven = spend(&[(coin, 0)], 800, anyone_lock());
        let subject = parties.paid(&[(&proven, 0), (&unproven, 0)]);
        let scene = format!("one proven, makers {}", makers.len());
        let mut rows = makers;
        rows.extend([
            (proven, Proven),
            (unproven.clone(), Unproven),
            (subject.clone(), Unproven),
        ]);
        let named = |_: &[Row]| (unproven.clone(), 0);
        refused_in_every_order(&scene, &parties, &rows, &subject, named, None).await;
    }
}

/// The payment spends the coin its own proven parent spent.
#[tokio::test]
async fn a_payment_that_spends_its_proven_parents_coin_is_refused_in_every_order() {
    let parties = Parties::new();
    let made = maker();
    let parent = spend(&[(&made, 0)], 900, anyone_lock());
    let subject = parties.paid(&[(&parent, 0), (&made, 0)]);
    let rows = [
        (made, Proven),
        (parent, Proven),
        (subject.clone(), Unproven),
    ];
    let named = |_: &[Row]| (subject.clone(), 1);
    let scene = "the payment beside its proven parent";
    refused_in_every_order(scene, &parties, &rows, &subject, named, None).await;
}

/// The door takes no transaction by its txid alone, so it answers that first.
#[tokio::test]
async fn two_spenders_of_a_coin_whose_maker_is_a_txid_alone_are_refused() {
    let parties = Parties::new();
    let made = maker();
    let two = [900, 800].map(|satoshis| spend(&[(&made, 0)], satoshis, anyone_lock()));
    let subject = parties.paid(&[(&two[0], 0), (&two[1], 0)]);
    for first in [Proven, Unproven] {
        let rows = [
            (made.clone(), TxidAlone),
            (two[0].clone(), first),
            (two[1].clone(), Unproven),
            (subject.clone(), Unproven),
        ];
        refused_in_every_order(
            &format!("the maker a txid alone, the first {first:?}"),
            &parties,
            &rows,
            &subject,
            |_| unreachable!(),
            Some("is carried by txid alone"),
        )
        .await;
    }
}

/// The reader of the bundle's bytes answers it, proven or not.
#[tokio::test]
async fn one_coin_in_two_inputs_of_one_transaction_is_refused() {
    let parties = Parties::new();
    let made = maker();
    let twice = spend(&[(&made, 0), (&made, 0)], 900, anyone_lock());
    let built = parties.paid(&[(&twice, 0)]);
    let own = parties.paid(&[(&made, 0), (&made, 0)]);
    let made = (made, Proven);
    let scenes = [
        vec![made.clone(), (own.clone(), Unproven)],
        vec![
            made.clone(),
            (twice.clone(), Unproven),
            (built.clone(), Unproven),
        ],
        vec![made, (twice, Proven), (built.clone(), Unproven)],
    ];
    for (rows, subject) in scenes.iter().zip([&own, &built, &built]) {
        let of: Vec<Carried> = rows.iter().map(|(_, carried)| *carried).collect();
        refused_in_every_order(
            &format!("one coin in two inputs, {of:?}"),
            &parties,
            rows,
            subject,
            |_| unreachable!(),
            Some("Invalid BEEF at byte "),
        )
        .await;
    }
}

/// The structure answers an entry that names a path of another transaction.
#[tokio::test]
async fn a_spender_that_names_a_path_not_holding_it_is_refused() {
    let parties = Parties::new();
    let made = maker();
    let two = [900, 800].map(|satoshis| spend(&[(&made, 0)], satoshis, anyone_lock()));
    let subject = parties.paid(&[(&two[0], 0), (&two[1], 0)]);
    for first in [Proven, Unproven, UnderAnothersPath] {
        let rows = [
            (made.clone(), Proven),
            (two[0].clone(), first),
            (two[1].clone(), UnderAnothersPath),
            (subject.clone(), Unproven),
        ];
        refused_in_every_order(
            &format!("under another's path, the first {first:?}"),
            &parties,
            &rows,
            &subject,
            |_| unreachable!(),
            Some("BEEF structure is invalid"),
        )
        .await;
    }
}

/// The payment is taken in every order and counted once.
async fn taken_in_every_order(scene: &str, parties: &Parties, rows: &[Row], subject: &Transaction) {
    for door in DOORS {
        for order in orders(rows) {
            let answer = parties
                .receive(door, bundle(&order, subject), subject)
                .await;
            let of: Vec<Carried> = order.iter().map(|(_, carried)| *carried).collect();
            let case = format!("{scene} at {door}, {of:?}");
            assert_eq!(answer.said, Ok(true), "{case}");
            assert_eq!(answer.left_the_door, 1, "{case}");
            if door == "forwarding" {
                assert_eq!(
                    answer.rows, 0,
                    "{case}: the store out of process is a stand-in"
                );
                continue;
            }
            assert_eq!(answer.statuses, ["unproven"], "{case}");
            assert_eq!(answer.counted, (1, 300), "{case}");
        }
    }
}

#[tokio::test]
async fn a_bundle_that_spends_each_coin_once_is_taken_in_every_order() {
    let parties = Parties::new();
    let made = maker();
    let first = spend(&[(&made, 0)], 900, anyone_lock());
    let second = spend(&[(&made, 1)], 800, anyone_lock());

    let honest = parties.paid(&[(&made, 0)]);
    let rows = [(made.clone(), Proven), (honest.clone(), Unproven)];
    taken_in_every_order("a payment", &parties, &rows, &honest).await;

    let both = parties.paid(&[(&first, 0), (&second, 0)]);
    for carried in [[Unproven, Unproven], [Proven, Unproven], [Proven, Proven]] {
        let rows = [
            (made.clone(), Proven),
            (first.clone(), carried[0]),
            (second.clone(), carried[1]),
            (both.clone(), Unproven),
        ];
        taken_in_every_order("two coins of one maker", &parties, &rows, &both).await;
    }

    let grandchild = spend(&[(&first, 0)], 700, anyone_lock());
    let chained = parties.paid(&[(&grandchild, 0), (&first, 1), (&made, 1)]);
    let rows = [
        (made, Proven),
        (first, Proven),
        (grandchild, Proven),
        (chained.clone(), Unproven),
    ];
    taken_in_every_order("a chain of proven ancestors", &parties, &rows, &chained).await;
}

/// Two proven spenders of one coin: one proof is not true, and which is the
/// headers' to say. Under headers that carry both the bundle is taken.
#[tokio::test]
async fn two_proven_spenders_of_one_coin_are_left_to_their_proofs() {
    let parties = Parties::new();
    let made = maker();
    let two = [900, 800].map(|satoshis| spend(&[(&made, 0)], satoshis, anyone_lock()));
    let subject = parties.paid(&[(&two[0], 0), (&two[1], 0)]);
    let rows = [
        (made, Proven),
        (two[0].clone(), Proven),
        (two[1].clone(), Proven),
        (subject.clone(), Unproven),
    ];
    taken_in_every_order("two proven", &parties, &rows, &subject).await;
}
