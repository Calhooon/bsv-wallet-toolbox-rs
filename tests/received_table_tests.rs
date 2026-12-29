//! THE TABLE of a received coin: what each value of
//! `WalletOptions::received_take` counts and what it lets an action spend, by
//! the payment's word, by each road to the coin, and by whether the action
//! names `underReceivedRule`. Beside it, one test for each thing the default
//! does. Real SQLite, a mock broadcaster; nothing is sent.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, ProtocolEra, UnlockingScript};
use bsv_rs::transaction::{Beef, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{
    BasketInsertion, CreateActionArgs, CreateActionInput, CreateActionOutput,
    InternalizeActionArgs, InternalizeOutput, ListOutputsArgs, Outpoint, WalletInterface,
};
use bsv_wallet_toolbox_rs::monitor::{reprove_anchor, ReproveOutcome};
use bsv_wallet_toolbox_rs::services::TakenBy;
use bsv_wallet_toolbox_rs::{BroadcastOutcome, MonitorStorage, ReceivedTake, WalletStorageWriter};
use common::{
    args, beef_paying_parts, derived_key, other_lock, p2pkh_bytes, paying_out, payment,
    spend_beef_apart, Payment, Post, World, ORIGIN, RULE, WORTH,
};

const NODE: Post = Post::Takes(TakenBy::Node);
const BYTES: Post = Post::Takes(TakenBy::Broadcaster);
/// What an action pays beside the fee.
const OUT: u64 = 1_000;
/// The basket a coin is kept in to be named among an action's inputs.
const KEPT: &str = "kept";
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

/// How the action reaches for the coin.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Road {
    Pick,
    MustSpend,
    /// The coin is kept in a basket of its own and named in `inputs`.
    Inputs,
}

/// What an action did.
#[derive(Debug, PartialEq, Eq, Clone)]
enum Did {
    /// Spent the coin; whether it carries the rule's label then.
    Spent { labelled: bool },
    /// The coins offered do not cover it.
    NotOffered,
    /// No node holds the payment.
    PaymentHeld,
    /// The action does not name the rule.
    NotNamed,
}

fn insertion() -> InternalizeOutput {
    InternalizeOutput {
        output_index: 0,
        protocol: "basket insertion".to_string(),
        payment_remittance: None,
        insertion_remittance: Some(BasketInsertion {
            basket: KEPT.to_string(),
            custom_instructions: None,
            tags: None,
        }),
    }
}

/// An action of `satoshis` that names `txid`.0 among its inputs.
fn naming(txid: &str, satoshis: u64, labels: &[&str]) -> CreateActionArgs {
    let mut args = paying_out(satoshis, labels);
    args.inputs = Some(vec![CreateActionInput {
        outpoint: Outpoint::from_string(&format!("{txid}.0")).unwrap(),
        input_description: "the kept coin".to_string(),
        unlocking_script: None,
        unlocking_script_length: Some(107),
        sequence_number: None,
    }]);
    args
}

/// Another payment of [`WORTH`] to `root`, of coins no other spends.
fn another(root: &PrivateKey) -> (InternalizeActionArgs, String) {
    let sender = PrivateKey::random().public_key();
    let key = derived_key(root, &sender, "cHJlZml4", "c3VmZml4");
    let lock = LockingScript::from_binary(&p2pkh_bytes(&key)).unwrap();
    let (beef, txid) = spend_beef_apart(5, lock);
    (args(beef, payment(&sender, "cHJlZml4", "c3VmZml4")), txid)
}

/// A payment to `root` whose bundle carries its parent with no proof.
fn over_an_unproven_parent(root: &PrivateKey) -> (InternalizeActionArgs, String) {
    let anyone = LockingScript::from_hex(&format!("14{}757551", "00".repeat(20))).unwrap();
    let parent = beef_paying_parts(anyone);
    let sender = PrivateKey::random().public_key();
    let key = derived_key(root, &sender, "cHJlZml4", "c3VmZml4");
    let mut tx = Transaction::new();
    let mut input = TransactionInput::new(bsv_rs::Txid::from_hex(&parent.txid).unwrap(), 0);
    input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    tx.inputs_mut().push(input);
    tx.outputs_mut().push(TransactionOutput {
        satoshis: Some(4_000),
        locking_script: LockingScript::from_binary(&p2pkh_bytes(&key)).unwrap(),
        change: false,
    });
    let txid = tx.id();
    let mut beef = Beef::from_binary(&parent.beef).unwrap();
    beef.merge_raw_tx(tx.to_binary(), None).unwrap();
    let beef = beef
        .to_binary_atomic(bsv_rs::Txid::from_hex(&txid).unwrap())
        .unwrap();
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

    async fn coin_id(&self, txid: &str) -> i64 {
        sqlx::query_scalar("SELECT output_id FROM outputs WHERE txid = ? AND vout = 0")
            .bind(txid)
            .fetch_one(self.store().pool())
            .await
            .unwrap()
    }

    /// The last action made: the coins it spends by their transactions, and
    /// whether it carries the rule's label.
    async fn last_action(&self) -> (Vec<String>, bool) {
        let id: i64 = sqlx::query_scalar("SELECT MAX(transaction_id) FROM transactions")
            .fetch_one(self.store().pool())
            .await
            .unwrap();
        let mut spends: Vec<String> =
            sqlx::query_scalar("SELECT txid FROM outputs WHERE spent_by = ?")
                .bind(id)
                .fetch_all(self.store().pool())
                .await
                .unwrap();
        spends.sort();
        let labelled = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM tx_labels_map m \
             JOIN tx_labels l ON l.tx_label_id = m.tx_label_id \
             WHERE m.transaction_id = ? AND l.label = 'underreceivedrule')",
        )
        .bind(id)
        .fetch_one(self.store().pool())
        .await
        .unwrap();
        (spends, labelled)
    }

    async fn does(&self, road: Road, labels: &[&str]) -> Did {
        let txid = &self.paid.txid;
        let made = match road {
            Road::Pick => {
                let args = paying_out(OUT, labels);
                self.wallet.create_action(args, Some(ORIGIN)).await
            }
            Road::MustSpend => {
                let coin = [self.coin_id(txid).await];
                let args = paying_out(OUT, labels);
                self.wallet
                    .create_action_offering(args, Some(ORIGIN), &coin, &coin)
                    .await
            }
            Road::Inputs => {
                let args = naming(txid, OUT, labels);
                self.wallet.create_action(args, Some(ORIGIN)).await
            }
        };
        match made.map_err(|e| e.to_string()) {
            Ok(_) => {
                let (spends, labelled) = self.last_action().await;
                // The named coin and the change of the same action may both be.
                assert!(!spends.is_empty() && spends.iter().all(|s| s == txid));
                Did::Spent { labelled }
            }
            Err(e) if e.starts_with("Insufficient funds") => Did::NotOffered,
            Err(e) if e.starts_with("Payment held") => Did::PaymentHeld,
            Err(e) if e.ends_with("the action does not name underReceivedRule") => Did::NotNamed,
            Err(e) => panic!("{e}"),
        }
    }

    /// `args` presented, and taken on a node's word.
    async fn receives(&self, args: InternalizeActionArgs, txid: &str) {
        let _ = self.wallet.internalize_action(args, Some(ORIGIN)).await;
        let seen = self
            .store()
            .mark_transaction_seen_on_network_by(txid, "arc");
        seen.await.unwrap();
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
    let did = if word < Word::Node {
        match road {
            Road::Pick => Did::NotOffered,
            Road::MustSpend | Road::Inputs => Did::PaymentHeld,
        }
    } else if road == Road::Pick && !counted {
        // The pick takes only what is counted: a payment a host holds for its
        // proof is spent by an action that names its coin.
        Did::NotOffered
    } else if named {
        Did::Spent { labelled: true }
    } else if word >= any_action_spends_it_from {
        Did::Spent {
            labelled: word < Word::Proof,
        }
    } else if road == Road::Pick {
        Did::NotOffered
    } else {
        Did::NotNamed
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
        for road in [Road::Pick, Road::MustSpend, Road::Inputs] {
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
    assert_eq!(cells, 30);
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

/// A payment whose bundle carried a parent with no proof is counted on a
/// node's word, and no action that names no rule spends it before it is mined.
/// An action that names the rule does.
#[tokio::test]
async fn a_payment_over_an_unproven_parent_waits_for_its_proof() {
    for road in [Road::Pick, Road::MustSpend, Road::Inputs] {
        let mut w = World::new(&[BYTES], &["unknown"]).await;
        let (mut paid, txid) = over_an_unproven_parent(&w.root);
        if road == Road::Inputs {
            paid.outputs = vec![insertion()];
        }
        w.receives(paid, &txid).await;
        w.paid.txid = txid;
        assert_eq!(w.counted(road == Road::Inputs).await, 4_000);
        let refused = match road {
            Road::Pick => Did::NotOffered,
            _ => Did::NotNamed,
        };
        assert_eq!(w.does(road, &[]).await, refused, "{road:?}");

        // The record gone, as a store an earlier version wrote holds none:
        // the opening reads it from the bundle.
        for sql in [
            "UPDATE action_records SET over_unproven = NULL",
            "DELETE FROM action_records",
        ] {
            sqlx::query(sql).execute(w.store().writer()).await.unwrap();
            assert_eq!(w.does(road, &[]).await, refused, "{road:?}: not known");
            w.store().make_available().await.unwrap();
            assert_eq!(w.does(road, &[]).await, refused, "{road:?}: {sql}");
        }

        let named = w.does(road, &[RULE]).await;
        assert_eq!(named, Did::Spent { labelled: true }, "{road:?}");
        sqlx::query("UPDATE outputs SET spendable = 1, spent_by = NULL WHERE txid = ?")
            .bind(&w.paid.txid)
            .execute(w.store().writer())
            .await
            .unwrap();
        sqlx::query("UPDATE transactions SET status = 'completed' WHERE txid = ?")
            .bind(&w.paid.txid)
            .execute(w.store().writer())
            .await
            .unwrap();
        let mined = w.does(road, &[]).await;
        assert_eq!(mined, Did::Spent { labelled: false }, "{road:?}");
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

/// The public allocator names no rule, so it is given a received coin where
/// such an action is, and the transaction it is given to carries the label.
#[tokio::test]
async fn the_public_allocator_reads_the_same_rule() {
    for (least, given) in [
        (ReceivedTake::Node, true),
        (ReceivedTake::NodeCounted, false),
    ] {
        let w = World::standing_on(least, Word::Node, false).await;
        let (user, basket): (i64, i64) =
            sqlx::query_as("SELECT user_id, basket_id FROM outputs WHERE change = 1")
                .fetch_one(w.store().pool())
                .await
                .unwrap();
        let spender: i64 = sqlx::query_scalar(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
             version, lock_time, description, created_at, updated_at) \
             VALUES (?, 'unsigned', 'a-spender', 1, 0, 1, 0, 'a spender', \
             CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) RETURNING transaction_id",
        )
        .bind(user)
        .fetch_one(w.store().writer())
        .await
        .unwrap();
        let count = w.store().count_change_inputs(user, basket, true).await;
        assert_eq!(count.unwrap(), i64::from(given), "{least:?}");
        let store = w.store();
        let coin = store.allocate_change_input(user, basket, 1_000, true, spender);
        assert_eq!(coin.await.unwrap().is_some(), given, "{least:?}");
        assert_eq!(w.last_action().await.1, given, "{least:?}");
    }
}
