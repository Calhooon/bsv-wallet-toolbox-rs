//! What the receive door's storage answer says beside what the store holds of
//! the payment right after: every road of `internalize_action` on the storage
//! trait, at each value of `ReceivedTake`. `accepted` is `true` on each of
//! them; what happened is in the answer's two other fields, and they say a take
//! only of a payment the store holds as taken.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;
#[path = "common/received_roads.rs"]
mod roads;
#[path = "common/received_scenes.rs"]
mod scenes;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{Beef, MockChainTracker};
use bsv_rs::wallet::{InternalizeActionArgs, WalletInterface};
use bsv_wallet_toolbox_rs::monitor::{reprove_anchor, ReproveOutcome};
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::TakenBy;
use bsv_wallet_toolbox_rs::storage::{ReviewActionResultStatus, StorageInternalizeActionResult};
use bsv_wallet_toolbox_rs::{
    AuthId, GetStatusForTxidsResult, MonitorStorage, ReceivedAnswer, ReceivedState, ReceivedTake,
    ReceivedWord, TxStatusDetail, WalletStorageProvider, WalletStorageReader, WalletStorageWriter,
};
use common::{accepted, Payment, Post, World, ORIGIN};
use scenes::{BYTES, NODE, RIVAL_HEIGHT};

use ReceivedState::{Held, Taken};
use ReceivedWord::{Broadcaster, CheckedProof, NoBroadcaster, Node};

const SETTINGS: [ReceivedTake; 3] = [
    ReceivedTake::Node,
    ReceivedTake::NodeCounted,
    ReceivedTake::CheckedProof,
];

/// How the payment comes to the door.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Road {
    // A new payment.
    ANodeTakesIt,
    ABroadcasterHasItsBytes,
    NobodyAnswers,
    EveryoneRefuses,
    OneNamesACompetitor,
    RefusedAndASourceHoldsIt,
    NoServices,
    WithItsProof,
    WithItsProofTheGateDefers,
    ANodesWordCameFirst,
    ARivalIsProven,
    // One that is held, presented again.
    AgainNotKnown,
    AgainKnown,
    AgainWithItsProof,
    AgainBesideAProvenRival,
    AgainOnAWordOnRecord,
    // One that is taken.
    OverATakenOne,
    OverAProvenOne,
    // A received row that reads `nosend`.
    OverAReceivedNoSend,
    // The wallet's own action.
    OverOwnNoSend,
    OverOwnSending,
    OverOwnUnproven,
    OverOwnCompleted,
    // What the road heard is a take, and the store holds the payment.
    ATakeThatWasNotWritten,
    AgainATakeThatWasNotWritten,
    ANodesWordCameFirstBesideARival,
    OverATakenOneBesideARival,
    // With its own checked proof, which the proof gate defers.
    WithADeferredProofBesideARival,
    AgainWithADeferredProofBesideARival,
}

use Road::*;

const ROADS: [Road; 29] = [
    ANodeTakesIt,
    ABroadcasterHasItsBytes,
    NobodyAnswers,
    EveryoneRefuses,
    OneNamesACompetitor,
    RefusedAndASourceHoldsIt,
    NoServices,
    WithItsProof,
    WithItsProofTheGateDefers,
    ANodesWordCameFirst,
    ARivalIsProven,
    AgainNotKnown,
    AgainKnown,
    AgainWithItsProof,
    AgainBesideAProvenRival,
    AgainOnAWordOnRecord,
    OverATakenOne,
    OverAProvenOne,
    OverAReceivedNoSend,
    OverOwnNoSend,
    OverOwnSending,
    OverOwnUnproven,
    OverOwnCompleted,
    ATakeThatWasNotWritten,
    AgainATakeThatWasNotWritten,
    ANodesWordCameFirstBesideARival,
    OverATakenOneBesideARival,
    WithADeferredProofBesideARival,
    AgainWithADeferredProofBesideARival,
];

/// The roads on which the payment is held whatever the call heard.
const HELD_ALL_THE_SAME: [Road; 6] = [
    ATakeThatWasNotWritten,
    AgainATakeThatWasNotWritten,
    ANodesWordCameFirstBesideARival,
    OverATakenOneBesideARival,
    WithADeferredProofBesideARival,
    AgainWithADeferredProofBesideARival,
];

/// The two fields as answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fields {
    /// Neither is there: what a take reads as.
    Nothing,
    /// `sending`, under this review, naming no competitor.
    Sending(ReviewActionResultStatus),
    /// `sending`, `doubleSpend`, naming the competitor.
    SendingBeside,
    /// `failed`, `doubleSpend`, naming the rival.
    Failed,
}

use Fields::{Failed, Nothing, Sending, SendingBeside};
use ReviewActionResultStatus::{DoubleSpend, InvalidTx, ServiceError};

/// What the store says of the payment: no received payment of it, or where it
/// stands and on which word.
type Stands = Option<(ReceivedState, ReceivedWord)>;

/// THE TABLE.
fn cell(road: Road, least: ReceivedTake) -> (Fields, Stands) {
    let by_proof_alone = least == ReceivedTake::CheckedProof;
    let waits = Sending(ServiceError);
    match road {
        // On a node's word: taken, or held where the host asks for the proof.
        ANodeTakesIt
        | RefusedAndASourceHoldsIt
        | ANodesWordCameFirst
        | AgainKnown
        | AgainOnAWordOnRecord
        | OverATakenOne
            if by_proof_alone =>
        {
            (waits, Some((Held, Node)))
        }
        ANodeTakesIt
        | RefusedAndASourceHoldsIt
        | ANodesWordCameFirst
        | AgainKnown
        | AgainOnAWordOnRecord
        | OverATakenOne => (Nothing, Some((Taken, Node))),
        ABroadcasterHasItsBytes | AgainNotKnown => (waits, Some((Held, Broadcaster))),
        NobodyAnswers | NoServices => (waits, Some((Held, NoBroadcaster))),
        EveryoneRefuses => (Sending(InvalidTx), Some((Held, NoBroadcaster))),
        OneNamesACompetitor => (SendingBeside, Some((Held, NoBroadcaster))),
        WithItsProof | AgainWithItsProof | OverAProvenOne => (Nothing, Some((Taken, CheckedProof))),
        WithItsProofTheGateDefers => (Nothing, Some((Taken, Node))),
        ARivalIsProven => (Failed, None),
        AgainBesideAProvenRival => (Failed, Some((Held, Broadcaster))),
        // The caller says it was sent: `unproven`, on no word.
        OverAReceivedNoSend => (Nothing, Some((Taken, NoBroadcaster))),
        OverOwnNoSend | OverOwnSending | OverOwnUnproven | OverOwnCompleted => (Nothing, None),
        ATakeThatWasNotWritten | AgainATakeThatWasNotWritten => {
            (waits, Some((Held, NoBroadcaster)))
        }
        ANodesWordCameFirstBesideARival => (SendingBeside, Some((Held, Node))),
        OverATakenOneBesideARival => (SendingBeside, Some((Held, NoBroadcaster))),
        // A block holds it, so a node does; the rival's proof stands, and the
        // payment's own is not stored yet.
        WithADeferredProofBesideARival | AgainWithADeferredProofBesideARival => {
            (SendingBeside, Some((Held, Node)))
        }
    }
}

/// The fields of `result`; `named` is who a competitor's name has to be.
fn fields_of(result: &StorageInternalizeActionResult, named: &str) -> Fields {
    let (sends, reviews) = (&result.send_with_results, &result.not_delayed_results);
    let (Some(sends), Some(reviews)) = (sends, reviews) else {
        assert!(sends.is_none() && reviews.is_none(), "{result:?}");
        return Nothing;
    };
    let ([send], [review]) = (&sends[..], &reviews[..]) else {
        panic!("one of each: {result:?}");
    };
    assert_eq!((&send.txid, &review.txid), (&result.txid, &result.txid));
    let competitor = review.competing_txs.as_deref();
    match (send.status.as_str(), review.status, competitor) {
        ("sending", DoubleSpend, Some([c])) if c == named => SendingBeside,
        ("sending", status, None) => Sending(status),
        ("failed", DoubleSpend, Some([c])) if c == named => Failed,
        _ => panic!("{result:?}"),
    }
}

/// What the call reads `fields` as.
fn read_as(fields: Fields, named: &str) -> ReceivedAnswer {
    let held = |status, competitors| ReceivedAnswer::Held {
        status,
        competitors,
    };
    match fields {
        Nothing => ReceivedAnswer::Taken,
        Sending(status) => held(status, vec![]),
        SendingBeside => held(DoubleSpend, vec![named.to_string()]),
        Failed => ReceivedAnswer::Failed {
            status: DoubleSpend,
            competitors: vec![named.to_string()],
        },
    }
}

/// The store's own answer to `args`.
async fn answered(w: &World, args: &InternalizeActionArgs) -> StorageInternalizeActionResult {
    let auth = w.auth().await;
    let result = w.store().internalize_action(&auth, args.clone()).await;
    result.unwrap()
}

/// The broadcaster refuses the payment, naming `competitor` where there is
/// one, and the status source says `status`.
fn refusing(w: &World, competitor: Option<&str>, status: &str) {
    let mut word = accepted(&w.paid.txid);
    word.status = "error".to_string();
    let entry = &mut word.txid_results[0];
    entry.status = "rejected".to_string();
    entry.taken_by = TakenBy::Broadcaster;
    entry.holding = bsv_wallet_toolbox_rs::Holding::DoesNotHold;
    entry.double_spend = competitor.is_some();
    entry.competing_txs = competitor.map(|c| vec![c.to_string()]);
    let services = MockWalletServices::builder()
        .post_beef_response(MockResponse::Success(vec![word]))
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "a source".to_string(),
            status: "success".to_string(),
            error: None,
            results: vec![TxStatusDetail {
                txid: w.paid.txid.clone(),
                status: status.to_string(),
                ..Default::default()
            }],
        }))
        .build();
    w.store().set_services(Arc::new(services));
}

/// The payment as an action of the wallet's own that reads `status`.
async fn own_action(w: &World, status: &str) {
    let user = w.auth().await.user_id.unwrap();
    let of = Beef::from_binary(&w.paid.unmined.tx).unwrap();
    let txid = bsv_rs::Txid::from_hex(&w.paid.txid).unwrap();
    let raw = of.find_txid(txid).unwrap().raw_tx().unwrap().to_vec();
    let request = match status {
        "nosend" => "nosend",
        "sending" => "unsent",
        "completed" => "completed",
        _ => "unmined",
    };
    sqlx::query(
        "INSERT INTO transactions (user_id, txid, raw_tx, status, reference, description, \
         is_outgoing) VALUES (?, ?, ?, ?, 'own', 'an own action', 1)",
    )
    .bind(user)
    .bind(&w.paid.txid)
    .bind(&raw)
    .bind(status)
    .execute(w.store().writer())
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO proven_tx_reqs (txid, raw_tx, status, history, notify) \
         VALUES (?, ?, ?, '{}', '{}')",
    )
    .bind(&w.paid.txid)
    .bind(&raw)
    .bind(request)
    .execute(w.store().writer())
    .await
    .unwrap();
}

/// Headers that carry the blocks `paid` is proven by, and no other.
fn headers_of(paid: &Payment) -> Arc<MockChainTracker> {
    Arc::new(blocks_of(paid))
}

fn blocks_of(paid: &Payment) -> MockChainTracker {
    let mut headers = MockChainTracker::new(RIVAL_HEIGHT);
    for presented in [&paid.unmined, &paid.mined] {
        for proof in Beef::from_binary(&presented.tx).unwrap().bumps() {
            let root = proof.compute_root(None).unwrap().to_string();
            headers.add_root(proof.block_height, root);
        }
    }
    headers
}

/// A rival's proof is checked and stored, and the payment's own, checked the
/// same, is one the proof gate defers.
async fn beside_a_rival_and_its_own_deferred(w: &World) -> String {
    let rival = w.beside_a_proven_rival().await;
    let mut headers = blocks_of(&w.paid);
    headers.add_root(RIVAL_HEIGHT, rival.root);
    w.store().set_chain_tracker(Arc::new(headers)).await;
    let gate = w.store().set_max_acceptable_proof_height(1);
    gate.await.unwrap();
    rival.txid
}

/// No take is written from here on.
async fn takes_are_cut(w: &World) {
    sqlx::query(
        "CREATE TRIGGER cut BEFORE INSERT ON broadcast_seen WHEN NEW.status = 'seen' \
         BEGIN SELECT RAISE(ABORT, 'cut'); END",
    )
    .execute(w.store().writer())
    .await
    .unwrap();
}

/// The road up to the call: the store as it stands ahead of it, what is
/// presented, and who a competitor's name has to be.
async fn ahead_of(road: Road, least: ReceivedTake) -> (World, InternalizeActionArgs, String) {
    let (post, status): (Post, &str) = match road {
        ABroadcasterHasItsBytes
        | AgainNotKnown
        | AgainWithItsProof
        | AgainBesideAProvenRival
        | AgainOnAWordOnRecord
        | AgainWithADeferredProofBesideARival => (BYTES, "unknown"),
        AgainATakeThatWasNotWritten => (NODE, "known"),
        AgainKnown => (BYTES, "known"),
        NobodyAnswers => (Post::Silent, "unknown"),
        _ => (NODE, "unknown"),
    };
    let w = World::asking(&[post], &[status], least).await;
    let mut named = "cc".repeat(32);
    let mut args = w.paid.unmined.clone();
    let word_first = || {
        let store = w.store();
        store.mark_transaction_seen_on_network_by(&w.paid.txid, "arc")
    };
    match road {
        ANodeTakesIt | ABroadcasterHasItsBytes | NobodyAnswers => {}
        EveryoneRefuses => refusing(&w, None, "unknown"),
        OneNamesACompetitor => refusing(&w, Some(&named), "unknown"),
        RefusedAndASourceHoldsIt => refusing(&w, None, "known"),
        NoServices => unreachable!("it has no wallet"),
        WithItsProof => args = w.paid.mined.clone(),
        WithItsProofTheGateDefers => {
            args = w.paid.mined.clone();
            let gate = w.store().set_max_acceptable_proof_height(1);
            gate.await.unwrap();
        }
        ANodesWordCameFirst => {
            word_first().await.unwrap();
        }
        ARivalIsProven => named = w.beside_a_proven_rival().await.txid,
        AgainNotKnown | AgainKnown | OverATakenOne => {
            answered(&w, &args).await;
        }
        AgainWithItsProof => {
            answered(&w, &args).await;
            args = w.paid.mined.clone();
        }
        AgainBesideAProvenRival => {
            answered(&w, &args).await;
            named = w.beside_a_proven_rival().await.txid;
        }
        AgainOnAWordOnRecord => {
            // The word was kept, and no write lifted the payment on it.
            answered(&w, &args).await;
            let word = w.store().record_broadcast_seen(&w.paid.txid, "arc", "seen");
            word.await.unwrap();
            assert_eq!(stands(&w).await, Some((Held, Node)));
        }
        OverAProvenOne => {
            answered(&w, &w.paid.mined).await;
        }
        OverOwnNoSend => own_action(&w, "nosend").await,
        OverOwnSending => own_action(&w, "sending").await,
        OverOwnUnproven => own_action(&w, "unproven").await,
        OverOwnCompleted => own_action(&w, "completed").await,
        OverAReceivedNoSend => {
            own_action(&w, "nosend").await;
            sqlx::query("UPDATE transactions SET is_outgoing = 0 WHERE txid = ?")
                .bind(&w.paid.txid)
                .execute(w.store().writer())
                .await
                .unwrap();
        }
        ATakeThatWasNotWritten => {
            takes_are_cut(&w).await;
        }
        AgainATakeThatWasNotWritten => {
            takes_are_cut(&w).await;
            answered(&w, &args).await;
            assert_eq!(stands(&w).await, Some((Held, NoBroadcaster)));
        }
        WithADeferredProofBesideARival => {
            named = beside_a_rival_and_its_own_deferred(&w).await;
            args = w.paid.mined.clone();
        }
        AgainWithADeferredProofBesideARival => {
            answered(&w, &args).await;
            assert_eq!(stands(&w).await, Some((Held, Broadcaster)));
            named = beside_a_rival_and_its_own_deferred(&w).await;
            args = w.paid.mined.clone();
        }
        ANodesWordCameFirstBesideARival => {
            // The rival's proof was checked here, and the headers no longer
            // carry its block.
            named = w.beside_a_proven_rival().await.txid;
            w.store().set_chain_tracker(headers_of(&w.paid)).await;
            word_first().await.unwrap();
        }
        OverATakenOneBesideARival => {
            // Counted in another store, and brought here by a sync.
            named = w.beside_a_proven_rival().await.txid;
            let (root, paid) = (w.root.clone(), w.paid.clone());
            let store = common::in_memory(&"2".repeat(64)).await;
            let (posts, statuses) = (&[NODE], &["unknown"]);
            let from = World::over(store, root, paid, posts, statuses, ReceivedTake::Node).await;
            answered(&from, &args).await;
            w.brought_by_a_sync(&from).await;
            // The mined one has its coin.
            assert_eq!(stands(&w).await, Some((Held, NoBroadcaster)));
        }
    }
    (w, args, named)
}

/// One cell: the road walked, then what the door answered and what the store
/// says of the payment right after.
async fn walked(road: Road, least: ReceivedTake) -> (Fields, Stands, usize) {
    if road == NoServices {
        return without_services(least).await;
    }
    let (w, args, named) = ahead_of(road, least).await;
    let before = w.posts();
    let result = answered(&w, &args).await;
    assert!(result.base.accepted, "{road:?} {least:?}");
    assert_eq!(result.txid, w.paid.txid);
    let fields = fields_of(&result, &named);
    assert_eq!(result.answer(), read_as(fields, &named), "{road:?}");
    (fields, stands(&w).await, w.posts() - before)
}

/// [`NoServices`]: a store no host gave services.
async fn without_services(least: ReceivedTake) -> (Fields, Stands, usize) {
    let root = PrivateKey::random();
    let paid = Payment::to(&root);
    let identity = root.public_key().to_hex();
    let store = common::in_memory(&identity).await;
    store.set_received_take(least).await.unwrap();
    store.set_chain_tracker(headers_of(&paid)).await;
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    let auth = AuthId::with_user_id(&identity, user.user_id);
    let result = store.internalize_action(&auth, paid.unmined).await.unwrap();
    assert!(result.base.accepted);
    let standing = store.received_standing(&auth, &paid.txid).await.unwrap();
    let stands = standing.map(|s| (s.state, s.word));
    let fields = fields_of(&result, "");
    assert_eq!(result.answer(), read_as(fields, ""));
    (fields, stands, 0)
}

async fn stands(w: &World) -> Stands {
    let auth = w.auth().await;
    let read = w.store().received_standing(&auth, &w.paid.txid).await;
    read.unwrap().map(|s| (s.state, s.word))
}

#[tokio::test]
async fn the_answer_beside_what_the_store_holds_on_every_road_at_every_setting() {
    let mut wrong = Vec::new();
    for road in ROADS {
        for least in SETTINGS {
            let (fields, stands, posts) = walked(road, least).await;
            println!("{road:?} | {least:?} | {fields:?} | {stands:?} | posts {posts}");
            // A take is answered of a payment held as taken, of the wallet's own
            // action, and of nothing else.
            let own = matches!(
                road,
                OverOwnNoSend | OverOwnSending | OverOwnUnproven | OverOwnCompleted
            );
            let is_taken = matches!(stands, Some((Taken, _)));
            if (fields == Nothing) != (is_taken || own) {
                wrong.push(format!("{road:?} {least:?}: {fields:?} of {stands:?}"));
            }
            if (fields, stands) != cell(road, least) {
                wrong.push(format!("{road:?} {least:?}: {fields:?} {stands:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Nothing stands in the payment's way any more: a write goes through, and no
/// other transaction's proof is beside it.
async fn cleared(w: &World, road: Road) {
    if matches!(road, ATakeThatWasNotWritten | AgainATakeThatWasNotWritten) {
        let sql = "DROP TRIGGER cut";
        sqlx::query(sql).execute(w.store().writer()).await.unwrap();
        return;
    }
    let read = w
        .store()
        .find_proven_txs_in_heights(RIVAL_HEIGHT, RIVAL_HEIGHT);
    let anchors = read.await.unwrap();
    w.store().set_chain_tracker(headers_of(&w.paid)).await;
    let done = reprove_anchor(w.store(), w.wallet.services(), &anchors[0]).await;
    assert!(matches!(done, ReproveOutcome::Demoted { .. }), "{done:?}");
    // Nor does a node hold it any more: the payment's word is the one there is.
    let sql = "DELETE FROM broadcast_seen WHERE txid <> ?";
    let of_the_rival = sqlx::query(sql).bind(&w.paid.txid);
    of_the_rival.execute(w.store().writer()).await.unwrap();
}

/// The wallet refuses the payment on each of these roads, as it refuses
/// any held payment, and answers `accepted` at the presentation that takes it:
/// once nothing stands in the way, or with the payment's checked proof.
#[tokio::test]
async fn the_wallet_refuses_what_the_store_holds_and_accepts_it_once_it_is_taken() {
    use bsv_rs::wallet::{ReviewActionResultStatus as Review, SendWithResultStatus as Send};
    for road in HELD_ALL_THE_SAME {
        for least in SETTINGS {
            let what = format!("{road:?} {least:?}");
            let (w, args, named) = ahead_of(road, least).await;
            let answer = w.wallet.internalize_action(args, Some(ORIGIN)).await;
            let Err(bsv_rs::Error::WalletReviewActions(refusal)) = answer else {
                panic!("{what}: {answer:?}");
            };
            let ([send], [review]) = (
                &refusal.send_with_results[..],
                &refusal.review_action_results[..],
            ) else {
                panic!("{what}: {refusal:?}");
            };
            assert_eq!(send.txid.to_string(), w.paid.txid);
            assert_eq!(send.status, Send::Sending, "{what}");
            let beside = review.competing_txs.iter().flatten();
            let beside: Vec<_> = beside.map(|txid| txid.to_string()).collect();
            if cell(road, least).0 == Sending(ServiceError) {
                assert_eq!((review.status, beside), (Review::ServiceError, vec![]));
            } else {
                assert_eq!((review.status, beside), (Review::DoubleSpend, vec![named]));
            }
            assert!(refusal.message.contains("The payment is valid and held"));
            assert_eq!(w.seen().await.2, 0, "{what}: in no balance");

            // The sources hold it, and the write is cut still, or the rival
            // stands still: held again.
            let services = common::services(&w.paid, &[NODE], &["known"]);
            w.store().set_services(Arc::new(services));
            let again = answered(&w, &w.paid.unmined).await.answer();
            assert_ne!(again, ReceivedAnswer::Taken, "{what}");
            cleared(&w, road).await;
            if least == ReceivedTake::CheckedProof {
                assert_eq!(w.presented().await, "held", "{what}");
                assert_eq!(w.presented_mined().await, "accepted", "{what}");
            } else {
                assert_eq!(w.presented().await, "accepted", "{what}");
            }
            assert_eq!(stands(&w).await.unwrap().0, Taken, "{what}");
            assert_eq!(w.seen().await.2, common::WORTH, "{what}");
        }
    }
}

/// The payment's own checked proof takes it on each of these roads. Beside a
/// rival that is completed here it is held until the proof pass has asked the
/// headers, which no longer carry the rival's block.
#[tokio::test]
async fn its_checked_proof_takes_a_payment_the_store_held() {
    for road in HELD_ALL_THE_SAME {
        let (w, args, _) = ahead_of(road, ReceivedTake::Node).await;
        assert_ne!(answered(&w, &args).await.answer(), ReceivedAnswer::Taken);
        w.store().set_chain_tracker(headers_of(&w.paid)).await;
        let gate = w.store().set_max_acceptable_proof_height(u32::MAX);
        gate.await.unwrap();
        if !matches!(road, ATakeThatWasNotWritten | AgainATakeThatWasNotWritten) {
            assert_eq!(w.presented_mined().await, "held", "{road:?}");
            assert_eq!(stands(&w).await.unwrap().0, Held, "{road:?}");
            let pass = w.store().synchronize_transaction_statuses();
            pass.await.unwrap();
        }
        assert_eq!(w.presented_mined().await, "accepted", "{road:?}");
        assert_eq!(stands(&w).await, Some((Taken, CheckedProof)), "{road:?}");
    }
}

/// A take whose write failed is taken by the send-waiting pass, and the next
/// presentation is accepted.
#[tokio::test]
async fn the_send_waiting_pass_takes_a_payment_whose_take_was_not_written() {
    let (w, args, _) = ahead_of(ATakeThatWasNotWritten, ReceivedTake::Node).await;
    assert_ne!(answered(&w, &args).await.answer(), ReceivedAnswer::Taken);
    let sql = "DROP TRIGGER cut";
    sqlx::query(sql).execute(w.store().writer()).await.unwrap();
    w.after(60).await;
    w.pass().await;
    assert_eq!(stands(&w).await, Some((Taken, Node)));
    assert_eq!(w.presented().await, "accepted");
}

/// What the store holds once the call's last write is over cannot be read: the
/// answer is held, at each setting. That write is the take of a node's word;
/// where the host asks for the checked proof it is the word's record, and a
/// take there is part of the call's one commit. Read again, the payment is
/// accepted on what takes it.
#[tokio::test]
async fn a_state_that_cannot_be_read_is_answered_as_held() {
    for least in SETTINGS {
        let by_proof_alone = least == ReceivedTake::CheckedProof;
        let w = World::asking(&[NODE], &["unknown"], least).await;
        let last_write = if by_proof_alone {
            "INSERT ON broadcast_seen WHEN NEW.status = 'seen'"
        } else {
            "UPDATE OF status ON transactions WHEN NEW.status = 'unproven'"
        };
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE TRIGGER unread AFTER {last_write} BEGIN UPDATE transactions \
             SET status = CAST(status AS BLOB) WHERE txid = NEW.txid; END"
        )))
        .execute(w.store().writer())
        .await
        .unwrap();
        let result = answered(&w, &w.paid.unmined).await;
        let held = read_as(Sending(ServiceError), "");
        assert_eq!(result.answer(), held, "{least:?}");
        let auth = w.auth().await;
        let read = w.store().received_standing(&auth, &w.paid.txid).await;
        assert!(read.is_err(), "{least:?}: {read:?}");

        for sql in [
            "DROP TRIGGER unread",
            "UPDATE transactions SET status = CAST(status AS TEXT)",
        ] {
            sqlx::query(sql).execute(w.store().writer()).await.unwrap();
        }
        if by_proof_alone {
            assert_eq!(w.presented().await, "held");
            assert_eq!(w.presented_mined().await, "accepted");
        } else {
            assert_eq!(w.presented().await, "accepted", "{least:?}");
        }
        assert_eq!(stands(&w).await.unwrap().0, Taken, "{least:?}");
    }
}
