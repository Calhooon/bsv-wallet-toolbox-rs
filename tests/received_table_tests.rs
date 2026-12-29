//! THE TABLE of a received coin: what each value of
//! `WalletOptions::received_take` counts and what it lets an action spend, by
//! the payment's word, by each road to the coin, and by whether the action
//! names `underReceivedRule`. Beside it, one test for each thing the default
//! does. Real SQLite, a mock broadcaster; nothing is sent.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;
#[path = "common/received_roads.rs"]
mod roads;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, ProtocolEra};
use bsv_rs::transaction::{ChainTracker, ChainTrackerError, MerklePath};
use bsv_rs::wallet::{CreateActionOutput, InternalizeActionArgs, ListOutputsArgs, WalletInterface};
use bsv_wallet_toolbox_rs::monitor::{reprove_anchor, ReproveOutcome};
use bsv_wallet_toolbox_rs::services::TakenBy;
use bsv_wallet_toolbox_rs::{
    BroadcastOutcome, MonitorStorage, ReceivedTake, StorageSqlx, Wallet, WalletStorageProvider,
    WalletStorageWriter,
};
use common::{
    args, derived_key, other_lock, p2pkh_bytes, paying_out, payment, services, spend_beef_apart,
    Payment, Post, World, ORIGIN, RULE, WORTH,
};
use roads::{insertion, over_an_unproven_parent, Did, Road, KEPT, OUT, ROADS};

const NODE: Post = Post::Takes(TakenBy::Node);
const BYTES: Post = Post::Takes(TakenBy::Broadcaster);
/// The block of the payment's proof.
const HEIGHT: u32 = ProtocolEra::MAINNET_GENESIS_HEIGHT + 102;

/// The payment's word.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd)]
enum Word {
    Nobody,
    Broadcaster,
    Node,
    /// A block held it by a checked proof, and left the chain.
    BlockGone,
    Proof,
}

/// Another payment of [`WORTH`] to `root`, of coins no other spends.
fn another(root: &PrivateKey) -> (InternalizeActionArgs, String) {
    let sender = PrivateKey::random().public_key();
    let key = derived_key(root, &sender, "cHJlZml4", "c3VmZml4");
    let lock = LockingScript::from_binary(&p2pkh_bytes(&key)).unwrap();
    let (beef, txid) = spend_beef_apart(5, lock);
    (args(beef, payment(&sender, "cHJlZml4", "c3VmZml4")), txid)
}

impl World {
    /// A wallet at `least` whose payment stands on `word`; `kept`, its coin
    /// is in the basket [`KEPT`].
    async fn standing_on(least: ReceivedTake, word: Word, kept: bool) -> Self {
        let post = match word {
            Word::Nobody => Post::Silent,
            Word::Broadcaster => BYTES,
            _ => NODE,
        };
        let mut w = Self::asking(&[post], &["unknown"], least).await;
        if kept {
            w.paid.unmined.outputs = vec![insertion()];
            w.paid.mined.outputs = vec![insertion()];
        }
        match word {
            Word::Nobody | Word::Broadcaster | Word::Node => {
                w.presented().await;
            }
            Word::BlockGone | Word::Proof => {
                assert_eq!(w.presented_mined().await, "accepted");
            }
        }
        if word == Word::BlockGone {
            let read = w.store().find_proven_txs_in_heights(HEIGHT, HEIGHT);
            let anchors = read.await.unwrap();
            let done = reprove_anchor(w.store(), w.wallet.services(), &anchors[0]).await;
            assert!(matches!(done, ReproveOutcome::Demoted { .. }), "{done:?}");
        }
        w
    }

    /// The satoshis of the payment that are counted: in the balance, or in
    /// the list of the basket its coin is kept in.
    async fn counted(&self, kept: bool) -> u64 {
        if !kept {
            return self.wallet.balance().await.unwrap().total;
        }
        let list = ListOutputsArgs {
            basket: KEPT.to_string(),
            tags: None,
            tag_query_mode: None,
            include: None,
            include_custom_instructions: None,
            include_tags: None,
            include_labels: None,
            limit: None,
            offset: None,
            seek_permission: None,
        };
        let listed = self.wallet.list_outputs(list, Some(ORIGIN)).await.unwrap();
        listed.outputs.iter().map(|o| o.satoshis).sum()
    }

    /// `args` presented, and taken on a node's word.
    async fn receives(&self, args: InternalizeActionArgs, txid: &str) {
        let _ = self.wallet.internalize_action(args, Some(ORIGIN)).await;
        let seen = self
            .store()
            .mark_transaction_seen_on_network_by(txid, "arc");
        seen.await.unwrap();
    }

    /// An action under `labels`, sent and taken; its txid.
    async fn sends(&self, labels: &[&str]) -> String {
        let mut args = paying_out(OUT, labels);
        args.options.as_mut().unwrap().no_send = Some(false);
        let made = self.wallet.create_action(args, Some(ORIGIN)).await.unwrap();
        let txid = made.txid.unwrap().to_string();
        let taken = BroadcastOutcome::Success;
        self.store()
            .update_transaction_status_after_broadcast(&txid, &taken)
            .await
            .unwrap();
        txid
    }

    /// An action of `satoshis` that names no rule, sent and taken: what
    /// [`Self::last_action`] says of it, or its refusal.
    async fn pays(&self, satoshis: u64) -> Result<(Vec<String>, bool), String> {
        let mut args = paying_out(satoshis, &[]);
        args.options.as_mut().unwrap().no_send = Some(false);
        let made = self.wallet.create_action(args, Some(ORIGIN)).await;
        let txid = made.map_err(|e| e.to_string())?.txid.unwrap().to_string();
        let taken = BroadcastOutcome::Success;
        self.store()
            .update_transaction_status_after_broadcast(&txid, &taken)
            .await
            .unwrap();
        Ok(self.last_action().await)
    }
}

/// The table's cell: what is counted, and what an action does.
fn cell(least: ReceivedTake, word: Word, road: Road, named: bool) -> (u64, Did) {
    let counted = match least {
        ReceivedTake::Node | ReceivedTake::NodeCounted => word >= Word::Node,
        ReceivedTake::CheckedProof => word == Word::Proof,
    };
    let any_action_spends_it_from = match least {
        ReceivedTake::Node => Word::Node,
        ReceivedTake::NodeCounted | ReceivedTake::CheckedProof => Word::Proof,
    };
    let refused = |why| {
        if road.picks() {
            Did::NotOffered
        } else {
            why
        }
    };
    let did = if word < Word::Node {
        refused(Did::PaymentHeld)
    } else if road == Road::Pick && !counted {
        // The pick takes only what is counted: a payment a host holds for its
        // proof is spent by an action that names its coin.
        Did::NotOffered
    } else if named && (road != Road::Allocator || word == Word::Proof) {
        Did::Spent { labelled: true }
    } else if word >= any_action_spends_it_from {
        Did::Spent {
            labelled: word < Word::Proof,
        }
    } else {
        refused(Did::NotNamed)
    };
    (if counted { WORTH } else { 0 }, did)
}

async fn table_of(least: ReceivedTake) {
    let mut wrong = Vec::new();
    let words = [
        Word::Nobody,
        Word::Broadcaster,
        Word::Node,
        Word::BlockGone,
        Word::Proof,
    ];
    let mut cells = 0;
    for word in words {
        for road in ROADS {
            for labels in [&[][..], &[RULE]] {
                let w = World::standing_on(least, word, road == Road::Inputs).await;
                let counted = w.counted(road == Road::Inputs).await;
                let is = (counted, w.does(road, labels).await);
                let name = format!("{least:?} {word:?} {road:?} named={}", !labels.is_empty());
                println!("CELL {name}: {is:?}");
                let should = cell(least, word, road, !labels.is_empty());
                if is != should {
                    wrong.push(format!("{name}: {is:?}, not {should:?}"));
                }
                cells += 1;
            }
        }
    }
    assert_eq!(cells, 50);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[tokio::test]
async fn the_table_where_a_payment_is_spent_once_a_node_has_it() {
    assert_eq!(ReceivedTake::default(), ReceivedTake::Node);
    table_of(ReceivedTake::Node).await;
}

#[tokio::test]
async fn the_table_where_a_payment_is_counted_on_a_nodes_word_and_spent_on_its_proof() {
    table_of(ReceivedTake::NodeCounted).await;
}

#[tokio::test]
async fn the_table_where_a_payment_waits_for_its_proof() {
    table_of(ReceivedTake::CheckedProof).await;
}

/// A person is paid, a node has the payment, the balance counts it, and the
/// next payment they make spends it: nothing set, nothing named. The change
/// of that payment is theirs, spent again by a plain one, at any depth.
#[tokio::test]
async fn a_person_who_is_paid_pays_on_and_on_again() {
    let w = World::new(&[NODE], &["unknown"]).await;
    assert_eq!(w.presented().await, "accepted");
    assert_eq!(w.wallet.balance().await.unwrap().total, WORTH);
    let mut from = w.paid.txid.clone();
    for (step, labelled) in [(0, true), (1, false), (2, false)] {
        let paid = w.pays(OUT).await;
        assert_eq!(paid, Ok((vec![from], labelled)), "{step}");
        from = sqlx::query_scalar("SELECT txid FROM outputs WHERE spendable = 1 AND change = 1")
            .fetch_one(w.store().pool())
            .await
            .unwrap();
    }
}

/// Beside a proven coin and the wallet's own change, a received coin below
/// its proof is taken only once those two do not cover the action.
#[tokio::test]
async fn a_received_coin_is_taken_after_the_proven_ones_and_the_wallets_own() {
    let w = World::new(&[NODE], &["unknown"]).await;
    // The wallet's own change, of a proven payment.
    assert_eq!(w.presented_mined().await, "accepted");
    assert_eq!(w.pays(OUT).await, Ok((vec![w.paid.txid.clone()], false)));
    let (change, left): (String, i64) =
        sqlx::query_as("SELECT txid, satoshis FROM outputs WHERE spendable = 1 AND change = 1")
            .fetch_one(w.store().pool())
            .await
            .unwrap();
    // A proven payment.
    let (paid, proven) = another(&w.root);
    w.receives(paid, &proven).await;
    sqlx::query("UPDATE transactions SET status = 'completed' WHERE txid = ?")
        .bind(&proven)
        .execute(w.store().writer())
        .await
        .unwrap();
    // One a node holds.
    let (paid, received) = another(&w.root);
    w.receives(paid, &received).await;
    let left = u64::try_from(left).unwrap();
    assert_eq!(
        w.wallet.balance().await.unwrap().total,
        2 * WORTH + left,
        "all three are counted"
    );

    let kept = |satoshis| {
        w.wallet
            .create_action(paying_out(satoshis, &[]), Some(ORIGIN))
    };
    // One of the two covers it.
    let undo = "UPDATE outputs SET spendable = 1, spent_by = NULL WHERE txid IN (?, ?, ?)";
    let both = |mut two: Vec<String>| {
        two.sort();
        two
    };
    for (satoshis, spends, labelled) in [
        (OUT, None, false),
        (6_000, Some(vec![change.clone(), proven.clone()]), false),
        (
            WORTH + left,
            Some(vec![change.clone(), proven.clone(), received.clone()]),
            true,
        ),
    ] {
        kept(satoshis).await.unwrap();
        let (spent, label) = w.last_action().await;
        match spends {
            Some(spends) => assert_eq!(spent, both(spends), "{satoshis}"),
            None => assert!(!spent.contains(&received), "{satoshis}: {spent:?}"),
        }
        assert_eq!(label, labelled, "{satoshis}");
        sqlx::query(undo)
            .bind(&change)
            .bind(&proven)
            .bind(&received)
            .execute(w.store().writer())
            .await
            .unwrap();
    }
}

/// Every root stands.
struct AnyRoot;

#[async_trait::async_trait]
impl ChainTracker for AnyRoot {
    async fn is_valid_root_for_height(&self, _: &str, _: u32) -> Result<bool, ChainTrackerError> {
        Ok(true)
    }

    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Ok(HEIGHT + 100)
    }
}

/// How a payment arrived, or what the store can tell of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Arrival {
    OverUnproven,
    /// The record is there and says nothing.
    NotKnown,
    /// There is no record.
    NoRecord,
}

const ARRIVALS: [Arrival; 3] = [Arrival::OverUnproven, Arrival::NotKnown, Arrival::NoRecord];
const SETTINGS: [ReceivedTake; 3] = [
    ReceivedTake::Node,
    ReceivedTake::NodeCounted,
    ReceivedTake::CheckedProof,
];

impl World {
    /// A wallet at `least` holding a payment over a parent with no proof, a
    /// node's word on record where `node`, else a broadcaster's.
    async fn over_unproven(least: ReceivedTake, road: Road, arrival: Arrival, node: bool) -> Self {
        let mut w = Self::asking(&[BYTES], &["unknown"], least).await;
        let (mut paid, txid) = over_an_unproven_parent(&w.root);
        if road == Road::Inputs {
            paid.outputs = vec![insertion()];
        }
        if node {
            w.receives(paid, &txid).await;
        } else {
            let _ = w.wallet.internalize_action(paid, Some(ORIGIN)).await;
            // The mock's answers name the payment of `World` alone.
            let word = w.store().record_broadcast_seen(&txid, "arc", "accepted");
            word.await.unwrap();
        }
        w.paid.txid = txid;
        match arrival {
            Arrival::OverUnproven => {}
            Arrival::NotKnown => {
                w.run("UPDATE action_records SET over_unproven = NULL")
                    .await
            }
            Arrival::NoRecord => w.run("DELETE FROM action_records").await,
        }
        w
    }
}

/// A payment whose bundle carried a parent with no proof, or whose arrival the
/// store cannot tell, on a node's word: an action that names the rule spends
/// its coin exactly where it would that of a payment over proven parents, at
/// every setting; one that names none is refused on every road. On a
/// broadcaster's word alone neither reaches it.
#[tokio::test]
async fn the_table_of_a_payment_over_an_unproven_parent() {
    let mut wrong = Vec::new();
    let mut cells = 0;
    for least in SETTINGS {
        for arrival in ARRIVALS {
            for node in [false, true] {
                for road in ROADS {
                    for named in [false, true] {
                        let w = World::over_unproven(least, road, arrival, node).await;
                        let labels = if named { &[RULE][..] } else { &[] };
                        let did = w.does(road, labels).await;
                        let name =
                            format!("{least:?} {arrival:?} node={node} {road:?} named={named}");
                        println!("CELL {name}: {did:?}");
                        let word = if node { Word::Node } else { Word::Broadcaster };
                        let should = if named && node && road != Road::Allocator {
                            cell(least, word, road, true).1
                        } else if road.picks() {
                            Did::NotOffered
                        } else {
                            Did::PaymentHeld
                        };
                        if did != should {
                            wrong.push(format!("{name}: {did:?}, not {should:?}"));
                        }
                        cells += 1;
                    }
                }
            }
        }
    }
    assert_eq!(cells, 180);
    assert!(wrong.is_empty(), "{} wrong: {wrong:#?}", wrong.len());
}

/// An action that names no rule waits for the payment's own proof on every
/// road, the opening's read of the bundle changing nothing; one that names the
/// coin is told so. Its proof checked, it is any coin.
#[tokio::test]
async fn a_payment_over_an_unproven_parent_waits_for_its_proof_where_no_rule_is_named() {
    for least in SETTINGS {
        for road in ROADS {
            let w = World::over_unproven(least, road, Arrival::OverUnproven, true).await;
            let txid = w.paid.txid.clone();
            let counted = if least == ReceivedTake::CheckedProof {
                0
            } else {
                4_000
            };
            let kept = road == Road::Inputs;
            assert_eq!(w.counted(kept).await, counted, "{least:?} {road:?}");
            let refused = if road.picks() {
                Did::NotOffered
            } else {
                Did::PaymentHeld
            };
            assert_eq!(w.does(road, &[]).await, refused, "{least:?} {road:?}");
            // The record gone, as a store an earlier version wrote holds none:
            // the opening reads it from the bundle.
            for sql in [
                "UPDATE action_records SET over_unproven = NULL",
                "DELETE FROM action_records",
            ] {
                w.run(sql).await;
                assert_eq!(w.does(road, &[]).await, refused, "{least:?} {road:?} {sql}");
                w.store().make_available().await.unwrap();
                assert_eq!(w.does(road, &[]).await, refused, "{least:?} {road:?} {sql}");
            }
            if road == Road::MustSpend {
                let coin = [w.coin_of(&txid, road).await.0];
                let named = paying_out(OUT, &[]);
                let named = w
                    .wallet
                    .create_action_offering(named, Some(ORIGIN), &coin, &coin);
                assert_eq!(
                    named.await.unwrap_err().to_string(),
                    format!(
                        "Payment held: {txid} is valid and held: a node holds it. \
                         Its coin can be spent once its proof is checked"
                    )
                );
            }

            w.store().set_chain_tracker(Arc::new(AnyRoot)).await;
            let id = bsv_rs::Txid::from_hex(&txid).unwrap();
            let path = MerklePath::from_coinbase_txid(id, HEIGHT).to_binary();
            let hash = "cd".repeat(32);
            w.store()
                .ingest_merkle_proof(&txid, &path.unwrap(), HEIGHT, &hash, None)
                .await
                .unwrap();
            let mined = w.does(road, &[]).await;
            assert_eq!(mined, Did::Spent { labelled: false }, "{least:?} {road:?}");
        }
    }
}

/// The change of an action that spent such a coin under the label is the
/// wallet's own, as that of any action under the label: spent with no label at
/// the default, and held to the label at the other two settings.
#[tokio::test]
async fn the_change_over_such_a_payment_is_as_that_of_any_action_under_the_label() {
    for least in SETTINGS {
        for road in [Road::Pick, Road::MustSpend, Road::Allocator] {
            for unproven in [false, true] {
                let mut w = if unproven {
                    World::over_unproven(least, Road::MustSpend, Arrival::OverUnproven, true).await
                } else {
                    World::standing_on(least, Word::Node, false).await
                };
                let coin = [w.coin_of(&w.paid.txid, Road::MustSpend).await.0];
                let mut args = paying_out(OUT, &[RULE]);
                args.options.as_mut().unwrap().no_send = Some(false);
                let made = w
                    .wallet
                    .create_action_offering(args, Some(ORIGIN), &coin, &coin);
                let txid = made.await.unwrap().txid.unwrap().to_string();
                let taken = BroadcastOutcome::Success;
                w.store()
                    .update_transaction_status_after_broadcast(&txid, &taken)
                    .await
                    .unwrap();
                w.paid.txid = txid;

                let name = format!("{least:?} {road:?} unproven={unproven}");
                let plain = match (least, road.picks()) {
                    (ReceivedTake::Node, _) => Did::Spent { labelled: false },
                    (_, true) => Did::NotOffered,
                    (_, false) => Did::NotNamed,
                };
                assert_eq!(w.does(road, &[]).await, plain, "{name}");
                if least != ReceivedTake::Node && road != Road::Allocator {
                    let spent = Did::Spent { labelled: true };
                    assert_eq!(w.does(road, &[RULE]).await, spent, "{name}");
                }
            }
        }
    }
}

/// A store an earlier version wrote, and one a sync brought the payment to,
/// hold no record of how it arrived: it is read from the bundle, and the
/// payment is spent once a node's word is known there.
#[tokio::test]
async fn a_payment_an_earlier_version_or_a_sync_wrote_is_spent_on_a_nodes_word() {
    let w = World::new(&[NODE], &["unknown"]).await;
    assert_eq!(w.presented().await, "accepted");
    let synced = World::synced(&w, &[NODE], &["unknown"]).await;
    sqlx::query("DELETE FROM action_records")
        .execute(w.store().writer())
        .await
        .unwrap();
    assert_eq!(w.does(Road::Pick, &[]).await, Did::NotOffered);
    w.store().make_available().await.unwrap();
    let spent = Did::Spent { labelled: true };
    assert_eq!(w.does(Road::Pick, &[]).await, spent);

    assert_eq!(synced.does(Road::Pick, &[]).await, Did::NotOffered);
    let word = synced
        .store()
        .mark_transaction_seen_on_network_by(&synced.paid.txid, "arc");
    word.await.unwrap();
    assert_eq!(synced.does(Road::Pick, &[]).await, spent);
}

/// Two payments a node holds, one over proven parents and one over a parent
/// with no proof, in a store that has no record of how either arrived. Opened
/// read-only it cannot read and record it: neither coin is offered to an action
/// that names no rule, and one named is refused as a coin that waits for its
/// proof. Opened writable once, the first is spent and the second waits still,
/// until an action names the rule.
#[tokio::test]
async fn a_store_opened_read_only_holds_a_payment_whose_arrival_is_not_recorded() {
    let dir = tempfile::tempdir().unwrap();
    for unproven in [false, true] {
        let path = dir.path().join(format!("{unproven}.db"));
        let url = format!("sqlite:{}", path.display());
        // The world of `w` over the file, opened by `url`.
        let opened = |w: World, url: String| async move {
            let store = StorageSqlx::new(&url).await.unwrap();
            if !url.ends_with("ro") {
                store.migrate("received", &"3".repeat(64)).await.unwrap();
            }
            store.make_available().await.unwrap();
            let services = services(&w.paid, &[NODE], &["unknown"]);
            let wallet = Wallet::new(Some(w.root.clone()), store, services);
            World {
                wallet: wallet.await.unwrap(),
                ..w
            }
        };
        let mut w = World::new(&[NODE], &["unknown"]).await;
        w = opened(w, format!("{url}?mode=rwc")).await;
        if unproven {
            let (paid, txid) = over_an_unproven_parent(&w.root);
            w.receives(paid, &txid).await;
            w.paid.txid = txid;
        } else {
            assert_eq!(w.presented().await, "accepted");
        }
        w.run("DELETE FROM action_records").await;

        for (mode, on_record) in [("ro", vec![]), ("ro", vec![]), ("rw", vec![unproven])] {
            let name = format!("unproven={unproven} {mode}");
            w = opened(w, format!("{url}?mode={mode}")).await;
            let records: Vec<bool> = sqlx::query_scalar("SELECT over_unproven FROM action_records")
                .fetch_all(w.store().pool())
                .await
                .unwrap();
            assert_eq!(records, on_record, "{name}");

            if on_record == [false] {
                let spent = Did::Spent { labelled: true };
                assert_eq!(w.does(Road::Pick, &[]).await, spent, "{name}");
                continue;
            }
            assert_eq!(w.does(Road::Pick, &[]).await, Did::NotOffered, "{name}");
            let did = w.does(Road::MustSpend, &[]).await;
            assert_eq!(did, Did::PaymentHeld, "{name}");
            if mode == "rw" {
                let spent = Did::Spent { labelled: true };
                assert_eq!(w.does(Road::Pick, &[RULE]).await, spent, "{name}");
            }
        }
    }
}

/// A coin of a held payment that has no purpose on its row (an earlier sync
/// stored one so), inserted into a basket: it is a received coin still, which
/// no action reaches below a node's word.
#[tokio::test]
async fn a_basket_insertion_over_a_held_row_is_a_received_coin_still() {
    let w = World::standing_on(ReceivedTake::Node, Word::Broadcaster, true).await;
    sqlx::query("UPDATE outputs SET purpose = '', provided_by = 'you'")
        .execute(w.store().writer())
        .await
        .unwrap();
    assert_eq!(w.presented().await, "held");
    for labels in [&[][..], &[RULE]] {
        assert_eq!(w.does(Road::Inputs, labels).await, Did::PaymentHeld);
    }
    let word = w
        .store()
        .mark_transaction_seen_on_network_by(&w.paid.txid, "arc");
    word.await.unwrap();
    let spent = Did::Spent { labelled: true };
    assert_eq!(w.does(Road::Inputs, &[]).await, spent);
}

/// A coin of the wallet's own action, kept in a basket and not yet proven, is
/// no received coin: at every value it is spent with no label, and none is
/// written.
#[tokio::test]
async fn a_coin_of_the_wallets_own_action_is_asked_for_no_label() {
    for least in [
        ReceivedTake::Node,
        ReceivedTake::NodeCounted,
        ReceivedTake::CheckedProof,
    ] {
        let mut w = World::standing_on(least, Word::Proof, false).await;
        let mut args = paying_out(OUT, &[]);
        args.outputs = Some(vec![CreateActionOutput {
            locking_script: other_lock().to_binary(),
            satoshis: 2_500,
            output_description: "kept by the wallet".to_string(),
            basket: Some(KEPT.to_string()),
            custom_instructions: None,
            tags: None,
        }]);
        let options = args.options.as_mut().unwrap();
        (options.no_send, options.randomize_outputs) = (Some(false), Some(false));
        let made = w.wallet.create_action(args, Some(ORIGIN)).await.unwrap();
        let txid = made.txid.unwrap().to_string();
        let taken = BroadcastOutcome::Success;
        w.store()
            .update_transaction_status_after_broadcast(&txid, &taken)
            .await
            .unwrap();
        w.paid = Payment { txid, ..w.paid };
        let did = w.does(Road::Inputs, &[]).await;
        assert_eq!(did, Did::Spent { labelled: false }, "{least:?}");
    }
}

/// So is one whose action spent a received payment before its proof: named
/// among an action's inputs it asks for no label, at every value, while the
/// change of the same action waits for the proof or the label at the two
/// stricter ones. What an action that names it is asked is whether the
/// payment under it is lost or held (`received_ground_tests.rs`).
#[tokio::test]
async fn a_kept_coin_built_on_a_received_payment_is_asked_for_no_label_and_its_change_is() {
    for least in [
        ReceivedTake::Node,
        ReceivedTake::NodeCounted,
        ReceivedTake::CheckedProof,
    ] {
        for road in [Road::Inputs, Road::MustSpend, Road::Pick, Road::Allocator] {
            let mut w = World::standing_on(least, Word::Node, false).await;
            let coin = [w.coin_of(&w.paid.txid, Road::MustSpend).await.0];
            let mut args = paying_out(OUT, &[RULE]);
            args.outputs = Some(vec![CreateActionOutput {
                locking_script: other_lock().to_binary(),
                satoshis: 1_500,
                output_description: "kept by the wallet".to_string(),
                basket: Some(KEPT.to_string()),
                custom_instructions: None,
                tags: None,
            }]);
            args.options.as_mut().unwrap().no_send = Some(false);
            let made = w
                .wallet
                .create_action_offering(args, Some(ORIGIN), &coin, &coin);
            let txid = made.await.unwrap().txid.unwrap().to_string();
            let taken = BroadcastOutcome::Success;
            w.store()
                .update_transaction_status_after_broadcast(&txid, &taken)
                .await
                .unwrap();
            w.paid = Payment { txid, ..w.paid };
            let should = match (least, road) {
                (ReceivedTake::Node, _) | (_, Road::Inputs) => Did::Spent { labelled: false },
                (_, Road::MustSpend) => Did::NotNamed,
                _ => Did::NotOffered,
            };
            assert_eq!(w.does(road, &[]).await, should, "{least:?} {road:?}");
        }
    }
}

/// A sync stores a coin with the purpose its source sent. A coin of a payment
/// to the wallet is a received coin by its transaction, whatever that is: held
/// below a node's word on every road, spent under the record from one on at
/// the default, and for an action that names no rule at its proof alone where
/// the host asks that.
#[tokio::test]
async fn a_synced_coin_is_a_received_one_whatever_its_purpose() {
    for purpose in ["receive", "change"] {
        for road in ROADS {
            let kept = road == Road::Inputs;
            let from = World::standing_on(ReceivedTake::Node, Word::Node, kept).await;
            sqlx::query("UPDATE outputs SET purpose = ?")
                .bind(purpose)
                .execute(from.store().writer())
                .await
                .unwrap();
            let refused = |why| if road.picks() { Did::NotOffered } else { why };
            for least in [ReceivedTake::Node, ReceivedTake::NodeCounted] {
                let w = World::synced(&from, &[Post::Silent], &["unknown"]).await;
                w.store().set_received_take(least).await.unwrap();
                let name = format!("{purpose} {road:?} {least:?}");
                for labels in [&[][..], &[RULE]] {
                    let did = w.does(road, labels).await;
                    assert_eq!(did, refused(Did::PaymentHeld), "{name} {labels:?}");
                }
                w.push().await;
                let did = w.does(road, &[]).await;
                let should = match least {
                    ReceivedTake::Node => Did::Spent { labelled: true },
                    _ => refused(Did::NotNamed),
                };
                assert_eq!(did, should, "{name}");
            }
        }
    }
}

/// What is built on such a coin is held to the label too, where the host
/// spends a received coin on its proof.
#[tokio::test]
async fn what_is_built_on_a_synced_coin_waits_whatever_its_purpose() {
    let from = World::standing_on(ReceivedTake::Node, Word::Node, false).await;
    from.run("UPDATE outputs SET purpose = 'change'").await;
    let mut w = World::synced(&from, &[Post::Silent], &["unknown"]).await;
    let least = ReceivedTake::NodeCounted;
    w.store().set_received_take(least).await.unwrap();
    w.push().await;
    w.paid.txid = w.sends(&[RULE]).await;
    for road in [Road::Pick, Road::MustSpend, Road::Allocator] {
        let refused = if road.picks() {
            Did::NotOffered
        } else {
            Did::NotNamed
        };
        assert_eq!(w.does(road, &[]).await, refused, "{road:?}");
    }
    let spent = Did::Spent { labelled: true };
    assert_eq!(w.does(Road::Pick, &[RULE]).await, spent);
}
