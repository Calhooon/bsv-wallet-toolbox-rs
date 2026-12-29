//! What may be done with the coin of a received payment, at each word it
//! stands on, and with the change of an action that spent it.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;

use bsv_rs::transaction::{Beef, Transaction};
use bsv_rs::wallet::{CreateActionInput, Outpoint, WalletInterface};
use bsv_wallet_toolbox_rs::services::TakenBy;
use bsv_wallet_toolbox_rs::{
    BroadcastOutcome, MonitorStorage, ReceivedState, ReceivedTake, ReceivedWord,
    WalletStorageWriter,
};
use common::{held, paying_out, taken, Post, World, ORIGIN, RULE, WORTH};
use ReceivedWord::{Broadcaster, CheckedProof, NoBroadcaster, Node};

const BYTES: Post = Post::Takes(TakenBy::Broadcaster);
const NODE: Post = Post::Takes(TakenBy::Node);

/// What an action spends beside the fee.
const OUT: u64 = 1_000;

/// An action's answer: the coins it spends, or the refusal's text.
type Answer = Result<Vec<String>, String>;

/// How the action reaches for the payment's coin.
#[derive(Clone, Copy, Debug)]
enum By {
    /// The wallet picks.
    Pick,
    /// The coin is named, and is all that is offered.
    Name,
}

impl World {
    async fn coin_id(&self) -> i64 {
        sqlx::query_scalar("SELECT output_id FROM outputs WHERE txid = ? AND change = 1")
            .bind(&self.paid.txid)
            .fetch_one(self.store().pool())
            .await
            .unwrap()
    }

    /// An action under `labels`, signed; `posted` it is sent and taken.
    async fn act(&self, by: By, labels: &[&str], posted: bool) -> Answer {
        let before = self.posts();
        let mut args = paying_out(OUT, labels);
        args.options.as_mut().unwrap().no_send = Some(!posted);
        let made = match by {
            By::Pick => self.wallet.create_action(args, Some(ORIGIN)).await,
            By::Name => {
                let coin = [self.coin_id().await];
                self.wallet
                    .create_action_offering(args, Some(ORIGIN), &coin, &coin)
                    .await
            }
        }
        .map_err(|e| e.to_string())?;
        let txid = made.txid.unwrap().to_string();
        if posted {
            let taken = BroadcastOutcome::Success;
            self.store()
                .update_transaction_status_after_broadcast(&txid, &taken)
                .await
                .unwrap();
        }
        assert_eq!(self.posts(), before + usize::from(posted), "posted");
        let (raw, beef): (Vec<u8>, Vec<u8>) =
            sqlx::query_as("SELECT raw_tx, input_beef FROM proven_tx_reqs WHERE txid = ?")
                .bind(&txid)
                .fetch_one(self.store().pool())
                .await
                .unwrap();
        let spends = Transaction::from_binary(&raw).unwrap();
        let beef = Beef::from_binary(&beef).unwrap();
        // Whole for a broadcaster: what it spends is beside it.
        let beside = |i: &bsv_rs::transaction::TransactionInput| {
            let source = i.source_txid.unwrap();
            assert!(beef.find_txid(source).is_some(), "{source} is not carried");
            source.to_string()
        };
        Ok(spends.inputs().iter().map(beside).collect())
    }

    async fn push(&self) {
        let word = self
            .store()
            .mark_transaction_seen_on_network_by(&self.paid.txid, "arc");
        word.await.unwrap();
    }

    fn its_coin(&self) -> Answer {
        Ok(vec![self.paid.txid.clone()])
    }

    fn payment_held(&self, word: ReceivedWord) -> Answer {
        Err(format!(
            "Payment held: {} is valid and held: {}. Its coin can be spent once a node holds it",
            self.paid.txid,
            word.said()
        ))
    }

    async fn asserts_no_word_reaches_it(&self, word: ReceivedWord) {
        for labels in [&[][..], &[RULE]] {
            let picked = self.act(By::Pick, labels, false).await.unwrap_err();
            assert!(picked.starts_with("Insufficient funds"), "{picked}");
            let named = self.act(By::Name, labels, false).await;
            assert_eq!(named, self.payment_held(word), "{labels:?}");
        }
    }
}

fn not_completed(w: &World, status: &str) -> Answer {
    Err(format!(
        "Validation error: mustSpend[0]: output {}.0 is a received coin whose transaction is \
         {status}, not completed; the action does not name underReceivedRule",
        w.paid.txid
    ))
}

/// Below a node's word no action reaches the coin, whatever it names, and
/// nothing is written.
#[tokio::test]
async fn no_action_reaches_the_coin_of_a_payment_no_node_holds() {
    for (post, word) in [(Post::Silent, NoBroadcaster), (BYTES, Broadcaster)] {
        let w = World::new(&[post], &["unknown"]).await;
        assert_eq!(w.presented().await, "held");
        w.asserts_no_word_reaches_it(word).await;
        assert_eq!(w.seen().await, held(word));
        let actions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions")
            .fetch_one(w.store().pool())
            .await
            .unwrap();
        assert_eq!(actions, 1, "the payment alone");
    }
}

/// Once a node holds the payment, an action that names its coin under the
/// label spends that coin alone, with the payment's bytes; one without the
/// label waits for the proof, as a plain spend does, where the host counts on
/// a node's word and spends on the proof.
#[tokio::test]
async fn an_action_that_names_the_coin_spends_it_from_a_nodes_word_on() {
    // At the door, and by a later word.
    for later in [false, true] {
        for by in [By::Name, By::Pick] {
            let post = if later { BYTES } else { NODE };
            let w = World::asking(&[post], &["unknown"], ReceivedTake::NodeCounted).await;
            w.presented().await;
            if later {
                assert_eq!(
                    w.act(By::Name, &[RULE], false).await,
                    w.payment_held(Broadcaster)
                );
                w.push().await;
            }
            assert_eq!(w.seen().await, taken(Node));
            let plain = w.act(By::Pick, &[], false).await.unwrap_err();
            assert!(plain.starts_with("Insufficient funds"), "{plain}");
            assert_eq!(
                w.act(By::Name, &[], false).await,
                not_completed(&w, "unproven")
            );
            assert_eq!(w.act(by, &[RULE], true).await, w.its_coin(), "{by:?}");
        }
    }

    // Proven: with the label or without.
    for (by, labels) in [(By::Pick, &[][..]), (By::Name, &[]), (By::Name, &[RULE])] {
        let w = World::new(&[NODE], &["unknown"]).await;
        assert_eq!(w.presented_mined().await, "accepted");
        assert_eq!(w.seen().await, taken(CheckedProof));
        assert_eq!(w.act(by, labels, true).await, w.its_coin(), "{by:?}");
    }
}

/// A host that waits for the proof can still give back what a node holds: by
/// name and label, no pick reaching it.
#[tokio::test]
async fn a_payment_that_waits_for_its_proof_can_be_given_back() {
    let w = World::asking(&[BYTES], &["unknown"], ReceivedTake::CheckedProof).await;
    assert_eq!(w.presented().await, "held");
    w.asserts_no_word_reaches_it(Broadcaster).await;
    w.push().await;
    assert_eq!(w.seen().await, held(Node));
    for labels in [&[][..], &[RULE]] {
        let picked = w.act(By::Pick, labels, false).await.unwrap_err();
        assert!(picked.starts_with("Insufficient funds"), "{picked}");
    }
    assert_eq!(
        w.act(By::Name, &[], false).await,
        not_completed(&w, "sending")
    );
    assert_eq!(w.act(By::Name, &[RULE], true).await, w.its_coin());
    // The proof then takes the payment, its coin spent.
    assert_eq!(w.presented_mined().await, "accepted");
    let standing = w.standing().await;
    assert_eq!(standing.state, ReceivedState::Taken);
    assert_eq!(standing.word, CheckedProof);
}

/// Ended, its coin is no coin.
#[tokio::test]
async fn an_ended_payment_is_not_given_back() {
    let w = World::new(&[NODE], &["unknown"]).await;
    assert_eq!(w.presented().await, "accepted");
    let coin = w.coin_id().await;
    for (what, sql) in [
        ("row", "UPDATE transactions SET status = 'failed'"),
        ("coin", "UPDATE outputs SET spendable = 0"),
    ] {
        sqlx::query(sql)
            .execute(w.store().writer())
            .await
            .expect(what);
    }
    assert_eq!(coin, w.coin_id().await);
    assert_eq!(w.standing().await.state, ReceivedState::Ended);
    for labels in [&[][..], &[RULE]] {
        let said = w.act(By::Name, labels, false).await.unwrap_err();
        assert!(said.ends_with(".0 is spent or reserved"), "{said}");
    }
}

/// The change of an action that spent the coin before its proof waits for
/// that proof as the coin did, and what is built on that change with it; an
/// action under the label takes it. So at `NodeCounted`; at the default it is
/// the wallet's own change (`received_table_tests.rs`).
#[tokio::test]
async fn change_that_stands_on_an_unproven_receipt_waits_for_its_proof() {
    for deep in [false, true] {
        let w = World::asking(&[NODE], &["unknown"], ReceivedTake::NodeCounted).await;
        assert_eq!(w.presented().await, "accepted");
        assert_eq!(w.act(By::Pick, &[RULE], true).await, w.its_coin());
        if deep {
            let next = w.act(By::Pick, &[RULE], true).await.unwrap();
            assert_ne!(Ok(next), w.its_coin(), "the change");
        }
        // Counted, and not offered.
        let kept = w.wallet.balance().await.unwrap().total;
        assert!(kept > 1_500 && kept < WORTH, "{kept}");
        let plain = w.act(By::Pick, &[], false).await.unwrap_err();
        assert!(plain.starts_with("Insufficient funds"), "{plain}");
        let ids: Vec<i64> =
            sqlx::query_scalar("SELECT output_id FROM outputs WHERE spendable = 1 AND change = 1")
                .fetch_all(w.store().pool())
                .await
                .unwrap();
        assert!(!ids.is_empty());
        let args = paying_out(OUT, &[]);
        let named = w
            .wallet
            .create_action_offering(args, Some(ORIGIN), &ids, &ids);
        let named = named.await.unwrap_err().to_string();
        assert!(
            named.contains(
                "stands on a received coin not yet proven, its own transaction unproven, \
                 not completed; the action does not name underReceivedRule"
            ),
            "{named}"
        );

        // The payment's proof opens it, the wallet's own actions unproven.
        assert_eq!(w.presented_mined().await, "accepted");
        assert_eq!(w.standing().await.word, CheckedProof);
        let spends = w.act(By::Pick, &[], false).await.unwrap();
        assert!(!spends.contains(&w.paid.txid), "{spends:?}");
    }
}

/// A coin kept in a basket of the host's own, named among an action's
/// inputs with its script.
#[tokio::test]
async fn a_kept_coin_named_among_the_inputs_waits_for_a_nodes_word() {
    for word in [Broadcaster, Node] {
        let w = World::new(&[BYTES], &["unknown"]).await;
        assert_eq!(w.presented().await, "held");
        sqlx::query("UPDATE outputs SET change = 0, type = 'custom'")
            .execute(w.store().writer())
            .await
            .unwrap();
        if word == Node {
            w.push().await;
        }
        let mut args = paying_out(OUT, &[RULE]);
        args.inputs = Some(vec![CreateActionInput {
            outpoint: Outpoint::from_string(&format!("{}.0", w.paid.txid)).unwrap(),
            input_description: "the kept coin".to_string(),
            unlocking_script: None,
            unlocking_script_length: Some(107),
            sequence_number: None,
        }]);
        let made = w.wallet.create_action(args, Some(ORIGIN)).await;
        match word {
            Node => assert!(made.unwrap().signable_transaction.is_some()),
            _ => assert_eq!(
                made.map(|_| Vec::new()).map_err(|e| e.to_string()),
                w.payment_held(word)
            ),
        }
    }
}

/// A store an earlier version wrote: the payment was taken on a
/// broadcaster's receipt of its bytes, or on a word no record tells. It
/// stays counted, the typed read says what it stands on, and its coin waits
/// for a node's word as any other's.
#[tokio::test]
async fn a_payment_an_earlier_version_took_stays_counted_and_its_coin_waits() {
    let records = [(Some("accepted"), Broadcaster), (None, NoBroadcaster)];
    // The word comes by a push, or by the proof pass's own status read.
    for ((record, word), pushed) in records.into_iter().flat_map(|r| [(r, true), (r, false)]) {
        let w = World::new(&[NODE], &["known"]).await;
        assert_eq!(w.presented().await, "accepted");
        sqlx::query("DELETE FROM broadcast_seen")
            .execute(w.store().writer())
            .await
            .unwrap();
        if let Some(status) = record {
            sqlx::query("INSERT INTO broadcast_seen (txid, provider, status) VALUES (?, 'arc', ?)")
                .bind(&w.paid.txid)
                .bind(status)
                .execute(w.store().writer())
                .await
                .unwrap();
        }
        // An opening, a pass and a review move nothing.
        w.store().make_available().await.unwrap();
        w.pass().await;
        let auth = w.auth().await;
        let old = chrono::Utc::now();
        WalletStorageWriter::review_status(w.store(), &auth, old)
            .await
            .unwrap();
        assert_eq!(w.seen().await, taken(word), "{record:?}");
        w.asserts_no_word_reaches_it(word).await;

        if pushed {
            w.push().await;
        } else {
            w.after(60).await;
            w.store().synchronize_transaction_statuses().await.unwrap();
        }
        assert_eq!(w.seen().await, taken(Node), "{record:?} {pushed}");
        assert_eq!(w.act(By::Name, &[RULE], true).await, w.its_coin());
    }
}
