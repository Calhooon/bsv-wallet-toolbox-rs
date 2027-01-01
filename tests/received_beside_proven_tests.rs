//! A received payment P and another transaction Q that spends one of its
//! coins. Once the store holds the checked proof of Q, whoever Q pays, P is
//! in no balance and its coin is reached by no action; once that proof is as
//! deep as the store asks, P ends. A Q with no checked proof changes nothing.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::{Beef, MerklePath, MockChainTracker, Transaction, TransactionOutput};
use bsv_rs::wallet::{InternalizeActionArgs, WalletInterface};
use bsv_wallet_toolbox_rs::services::TakenBy;
use bsv_wallet_toolbox_rs::{
    MonitorStorage, ReceivedState, ReceivedTake, ReceivedWord, WalletStorageProvider,
    WalletStorageReader,
};
use common::{paying_out, Post, World, ORIGIN, RULE, WORTH};

const BYTES: Post = Post::Takes(TakenBy::Broadcaster);
const NODE: Post = Post::Takes(TakenBy::Node);
const Q_HEIGHT: u32 = bsv_rs::script::ProtocolEra::MAINNET_GENESIS_HEIGHT + 150;
/// What Q is worth to the wallet, where it pays it.
const Q_WORTH: u64 = 500;

/// Where Q's proof lies beside the depth the store asks.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Depth {
    At,
    Below,
}

/// When Q is proven: after a node's word of P, or before it, and how that
/// word then comes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum When {
    After,
    BeforeAStatusFrame,
    BeforeASendPass,
    BeforeThePayment,
}

/// Q pays the wallet, or is the wallet's own payment.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Pays {
    Us,
    Others,
}

/// Q: the call that presents it with its proof, and the one without.
struct Other {
    tx: Transaction,
    path: MerklePath,
    mined: InternalizeActionArgs,
    unmined: InternalizeActionArgs,
}

fn other_of(w: &World) -> Other {
    let of = Beef::from_binary(&w.paid.unmined.tx).unwrap();
    let paid = bsv_rs::Txid::from_hex(&w.paid.txid).unwrap();
    let paid = Transaction::from_binary(of.find_txid(paid).unwrap().raw_tx().unwrap()).unwrap();
    let coin = &paid.inputs()[0];
    let parent = coin.get_source_txid().unwrap().to_string();
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&w.root, &sender, "cHJlZml4", "cXFxcQ==");
    let mut tx = common::competitor_of(&parent, coin.source_output_index);
    tx.outputs_mut().clear();
    tx.outputs_mut().push(TransactionOutput {
        satoshis: Some(Q_WORTH),
        locking_script: LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap(),
        change: false,
    });
    let txid = bsv_rs::Txid::from_hex(&tx.id()).unwrap();
    let path = MerklePath::from_coinbase_txid(txid, Q_HEIGHT);
    let parent = bsv_rs::Txid::from_hex(&parent).unwrap();
    let parent = of.find_txid(parent).unwrap().raw_tx().unwrap().to_vec();
    let call = |proven: bool| {
        let mut beef = Beef::new();
        let at = beef.merge_bump(of.bumps()[0].clone());
        beef.merge_raw_tx(parent.clone(), Some(at)).unwrap();
        let at = proven.then(|| beef.merge_bump(path.clone()));
        beef.merge_raw_tx(tx.to_binary(), at).unwrap();
        let output = common::payment(&sender, "cHJlZml4", "cXFxcQ==");
        common::args(beef.to_binary_atomic(txid).unwrap(), output)
    };
    Other {
        mined: call(true),
        unmined: call(false),
        path,
        tx,
    }
}

/// Q as a payment of the wallet's own that waits for its proof: rows as
/// `createAction` leaves them.
async fn sent(w: &World, q: &Other) {
    let user = w.auth().await.user_id.unwrap();
    let store = w.store();
    let now = chrono::Utc::now();
    sqlx::query(
        "INSERT INTO transactions (user_id, txid, status, reference, description, satoshis, \
         version, lock_time, raw_tx, is_outgoing, created_at, updated_at) \
         VALUES (?, ?, 'unproven', 'sent', 'sent', 0, 1, 0, ?, 1, ?, ?)",
    )
    .bind(user)
    .bind(q.tx.id())
    .bind(q.tx.to_binary())
    .bind(now)
    .bind(now)
    .execute(store.writer())
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO proven_tx_reqs (txid, status, raw_tx, history, notify, created_at, \
         updated_at) VALUES (?, 'unmined', ?, '{}', '{}', ?, ?)",
    )
    .bind(q.tx.id())
    .bind(q.tx.to_binary())
    .bind(now)
    .bind(now)
    .execute(store.writer())
    .await
    .unwrap();
    store.index_inputs_again().await.unwrap();
}

/// Q's proof comes to the store, and is taken.
async fn proven(w: &World, q: &Other, pays: Pays) {
    let told = brought(w, q, pays).await;
    let known = ["accepted", "Ingested", "DeferredAboveProcessedHeight"];
    assert!(known.iter().any(|k| told.starts_with(k)), "{told}");
}

/// Q's proof comes to the store, with the payment or by the proof pass's own
/// write; what is answered.
async fn brought(w: &World, q: &Other, pays: Pays) -> String {
    if pays == Pays::Us {
        let answer = w.wallet.internalize_action(q.mined.clone(), Some(ORIGIN));
        return common::answer_word(answer.await, "Q").to_string();
    }
    let root = q.path.compute_root(None).unwrap().to_string();
    let path = q.path.to_binary().unwrap();
    let (txid, block) = (q.tx.id(), "bb".repeat(32));
    let stored = w
        .store()
        .ingest_merkle_proof(&txid, &path, Q_HEIGHT, &block, Some(&root));
    format!("{:?}", stored.await.unwrap())
}

/// P in the balance, and whether an action that names the received rule
/// spends its coin.
async fn counted_and_spent(w: &World) -> (bool, bool) {
    let coins = w.wallet.balance_and_utxos().await.unwrap().utxos;
    let counted = coins.iter().any(|c| c.outpoint.starts_with(&w.paid.txid));
    let _ = w
        .wallet
        .create_action(paying_out(1_000, &[RULE]), Some(ORIGIN))
        .await;
    let spent: Option<Option<i64>> =
        sqlx::query_scalar("SELECT spent_by FROM outputs WHERE txid = ?")
            .bind(&w.paid.txid)
            .fetch_optional(w.store().pool())
            .await
            .unwrap();
    (counted, spent.flatten().is_some())
}

/// The headers the store checks a proof it is handed against.
async fn headers_of(w: &World, q: &Other) {
    let mut headers = MockChainTracker::new(Q_HEIGHT + 10);
    for call in [&w.paid.mined, &q.mined, &q.unmined] {
        for path in Beef::from_binary(&call.tx).unwrap().bumps() {
            let root = path.compute_root(None).unwrap().to_string();
            headers.add_root(path.block_height, root);
        }
    }
    w.store().set_chain_tracker(Arc::new(headers)).await;
}

async fn cell(pays: Pays, depth: Depth, when: When, least: ReceivedTake) {
    let cell = format!("{pays:?} {depth:?} {when:?} {least:?}");
    let posts = match when {
        When::After | When::BeforeThePayment => vec![NODE],
        When::BeforeAStatusFrame => vec![BYTES],
        When::BeforeASendPass => vec![BYTES, NODE],
    };
    let w = World::asking(&posts, &["unknown"], least).await;
    let store = w.store();
    let q = other_of(&w);
    headers_of(&w, &q).await;
    let gate = Q_HEIGHT - u32::from(depth == Depth::Below);
    store.set_max_acceptable_proof_height(gate).await.unwrap();
    if when != When::BeforeThePayment {
        w.presented().await;
    }
    if pays == Pays::Others {
        sent(&w, &q).await;
    }
    proven(&w, &q, pays).await;
    match when {
        When::After => {}
        When::BeforeAStatusFrame => {
            let taken = store.mark_transaction_seen_on_network_by(&w.paid.txid, "arc");
            assert!(!taken.await.unwrap(), "{cell}");
        }
        When::BeforeASendPass => {
            w.after(120).await;
            w.pass().await;
        }
        When::BeforeThePayment => {
            let args = w.paid.unmined.clone();
            let answer = w.wallet.internalize_action(args, Some(ORIGIN)).await;
            let said = match depth {
                Depth::At => "review [DoubleSpend] [Failed]",
                // Q is the one offered, and this one waits beside it, whether
                // or not a node has it and Q's proof was checked.
                Depth::Below => "review [DoubleSpend] [Sending]",
            };
            assert_eq!(common::read_answer(answer), said, "{cell}");
            if (pays, depth) == (Pays::Others, Depth::Below) {
                proven(&w, &q, pays).await;
            }
        }
    }
    store.set_received_take(ReceivedTake::Node).await.unwrap();
    assert_eq!(counted_and_spent(&w).await, (false, false), "{cell}");

    let auth = w.auth().await;
    let standing = store.received_standing(&auth, &w.paid.txid).await.unwrap();
    let Some(standing) = standing else {
        // Presented after a proof as deep as the store asks, it is refused.
        let refused = (Depth::At, When::BeforeThePayment);
        assert_eq!((depth, when), refused, "{cell}");
        return;
    };
    assert_eq!(standing.state, ReceivedState::Held, "{cell}");
    assert_eq!(standing.taken_on, ReceivedTake::CheckedProof, "{cell}");

    if depth == Depth::Below {
        store.synchronize_transaction_statuses().await.unwrap();
        assert_eq!(w.standing().await.state, ReceivedState::Held, "{cell}");
        store
            .set_max_acceptable_proof_height(Q_HEIGHT)
            .await
            .unwrap();
        proven(&w, &q, pays).await;
    }
    store.synchronize_transaction_statuses().await.unwrap();
    assert_eq!(w.standing().await.state, ReceivedState::Ended, "{cell}");
    assert_eq!(w.words().await.0, "failed", "{cell}");
    assert_eq!(counted_and_spent(&w).await, (false, false), "{cell}");
}

async fn cells(pays: Pays) {
    use When::*;
    for depth in [Depth::At, Depth::Below] {
        for when in [After, BeforeAStatusFrame, BeforeASendPass, BeforeThePayment] {
            for least in [ReceivedTake::Node, ReceivedTake::CheckedProof] {
                cell(pays, depth, when, least).await;
            }
        }
    }
}

#[tokio::test]
async fn beside_a_proven_payment_to_us_it_is_not_counted_and_ends_at_the_depth() {
    cells(Pays::Us).await;
}

#[tokio::test]
async fn beside_a_proven_payment_of_ours_it_is_not_counted_and_ends_at_the_depth() {
    cells(Pays::Others).await;
}

/// A host retires it: it is ended, in no balance.
#[tokio::test]
async fn a_retire_beside_a_proven_payment_ends_it() {
    let w = World::new(&[NODE], &["known"]).await;
    let q = other_of(&w);
    assert_eq!(w.presented().await, "accepted");
    proven(&w, &q, Pays::Us).await;
    let retired = w
        .store()
        .retire_undeliverable_txid(w.wallet.services(), &w.paid.txid, "invalid");
    let retired = format!("{:?}", retired.await.unwrap());
    assert!(retired.contains("Retired"), "{retired}");
    assert_eq!(w.standing().await.state, ReceivedState::Ended);
    assert_eq!(counted_and_spent(&w).await, (false, false));
}

/// Q is in the store with no proof, or a broadcaster only names it: P is
/// taken, stays counted, and its coin is spent under the rule.
#[tokio::test]
async fn beside_a_payment_with_no_checked_proof_it_stays_as_it_is() {
    for before in [false, true] {
        for stored in [false, true] {
            let w = World::new(&[NODE], &["known"]).await;
            let q = other_of(&w);
            if !before {
                assert_eq!(w.presented().await, "accepted");
            }
            if stored {
                let answer = w.wallet.internalize_action(q.unmined.clone(), Some(ORIGIN));
                let _ = answer.await;
                let kept: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM transactions WHERE txid = ? AND status <> 'failed'",
                )
                .bind(q.tx.id())
                .fetch_one(w.store().pool())
                .await
                .unwrap();
                assert_eq!(kept, 1);
            }
            if before {
                assert_eq!(w.presented().await, "accepted", "stored {stored}");
            }
            if !stored {
                w.store()
                    .queue_competitor_proof_asks(&w.paid.txid, &[q.tx.id()])
                    .await
                    .unwrap();
            }
            w.store().synchronize_transaction_statuses().await.unwrap();
            let standing = w.standing().await;
            let taken = (ReceivedState::Taken, ReceivedWord::Node);
            assert_eq!((standing.state, standing.word), taken, "stored {stored}");
            assert_eq!(counted_and_spent(&w).await, (true, true), "stored {stored}");
        }
    }
}

/// P's own checked proof takes it, whatever the store holds of Q.
#[tokio::test]
async fn its_own_checked_proof_takes_it_beside_one_that_waits() {
    let w = World::new(&[BYTES], &["unknown"]).await;
    let q = other_of(&w);
    let gate = Q_HEIGHT - 1;
    w.store()
        .set_max_acceptable_proof_height(gate)
        .await
        .unwrap();
    assert_eq!(w.presented().await, "held");
    proven(&w, &q, Pays::Us).await;
    assert_eq!(w.presented_mined().await, "accepted");
    let standing = w.standing().await;
    let proven = (ReceivedState::Taken, ReceivedWord::CheckedProof);
    assert_eq!((standing.state, standing.word), proven);
    let coins = w.wallet.balance_and_utxos().await.unwrap().utxos;
    assert!(coins.iter().any(|c| c.satoshis == WORTH));
}

/// P's own proof is taken back, its block replaced by one that holds Q. The
/// word kept of the block that held P does not stand against Q's checked
/// proof, whichever of the two writes comes first: P is held in the second,
/// and ends at the first proof pass at the depth the store asks. Q's proof that
/// comes while P is completed is kept and completes Q in that pass.
#[tokio::test]
async fn a_payment_whose_proof_is_taken_back_is_held_and_ended_beside_a_proven_one() {
    for (pays, q_first) in [
        (Pays::Us, false),
        (Pays::Us, true),
        (Pays::Others, false),
        (Pays::Others, true),
    ] {
        let cell = format!("{pays:?}, Q first {q_first}");
        let w = World::new(&[NODE], &["unknown"]).await;
        let store = w.store();
        let gate = Q_HEIGHT - u32::from(!q_first);
        store.set_max_acceptable_proof_height(gate).await.unwrap();
        let q = other_of(&w);
        headers_of(&w, &q).await;
        assert_eq!(w.presented_mined().await, "accepted", "{cell}");
        if pays == Pays::Others {
            sent(&w, &q).await;
        }
        if q_first {
            let told = brought(&w, &q, pays).await;
            let waits = match pays {
                Pays::Us => told == "held",
                Pays::Others => told.contains("is kept and nothing is completed"),
            };
            assert!(waits, "{cell}: {told}");
            assert_eq!(word_of(&w, &w.paid.txid).await, "completed", "{cell}");
            assert_ne!(word_of(&w, &q.tx.id()).await, "completed", "{cell}");
        }
        assert!(store.demote_stale_proof(&w.paid.txid).await.unwrap());
        if !q_first {
            // An action of the wallet's own that spends its coin stands ahead.
            let state = match pays {
                Pays::Us => ReceivedState::Taken,
                Pays::Others => ReceivedState::Held,
            };
            assert_eq!(w.standing().await.state, state, "{cell}");
            assert_eq!(w.standing().await.word, ReceivedWord::Node, "{cell}");
            proven(&w, &q, pays).await;
        }
        let standing = w.standing().await;
        assert_eq!(standing.state, ReceivedState::Held, "{cell}");
        assert_eq!(standing.taken_on, ReceivedTake::CheckedProof, "{cell}");
        assert_eq!(counted_and_spent(&w).await, (false, false), "{cell}");

        if !q_first {
            store.synchronize_transaction_statuses().await.unwrap();
            assert_eq!(w.standing().await.state, ReceivedState::Held, "{cell}");
            store
                .set_max_acceptable_proof_height(Q_HEIGHT)
                .await
                .unwrap();
            proven(&w, &q, pays).await;
        }
        store.synchronize_transaction_statuses().await.unwrap();
        assert_eq!(w.standing().await.state, ReceivedState::Ended, "{cell}");
        assert_eq!(w.words().await.0, "failed", "{cell}");
        assert_eq!(word_of(&w, &q.tx.id()).await, "completed", "{cell}");
        assert_eq!(counted_and_spent(&w).await, (false, false), "{cell}");
    }
}

/// The status of a transaction's row.
async fn word_of(w: &World, txid: &str) -> String {
    sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_one(w.store().pool())
        .await
        .unwrap()
}
