//! A TAKE HEARD OF A RECEIVED PAYMENT THAT HAS ENDED (#992, one row of
//! #1008): a payment ended three ways, and the words that say it was taken
//! after all, each told of each. A node's word brings it back whole; a
//! broadcaster's receipt, or a success that names nobody, changes nothing; nor
//! does any word where a checked proof has beaten it. What the store then holds
//! of it, how often the Monitor's proof task reads its status over twelve
//! blocks, and what is posted.
#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;
#[path = "common/proof_blocks.rs"]
mod proof_blocks;
#[path = "common/received_rival.rs"]
mod rival;

use std::sync::Arc;

use bsv_rs::wallet::WalletInterface;
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::services::TakenBy;
use bsv_wallet_toolbox_rs::storage::broadcast::BroadcastOutcome;
use bsv_wallet_toolbox_rs::{
    MonitorStorage, ReceivedTake, WalletStorageProvider, WalletStorageReader, WalletStorageWriter,
};
use common::{paying_out, services, Post, World, ORIGIN, WORTH};
use proof_blocks::Blocks;
use rival::{headers_of, other_of, Q_HEIGHT, Q_WORTH};

/// How the payment ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    /// Eight offers of it were refused and every status source says it is
    /// absent.
    ByTheCount,
    /// Its post failed at the door, as a host tells the store.
    PostFailed,
    /// The checked proof of another transaction that spends its coin.
    Beaten,
}

const ENDS: [End; 3] = [End::ByTheCount, End::PostFailed, End::Beaten];

/// The word that it was taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Word {
    /// A host reports a success and names no broadcaster.
    OfNobody,
    /// A host reports the success of a broadcaster, on this word of it.
    Of(TakenBy),
    /// A broadcaster pushes that a node has it.
    Pushed,
    /// A status source has it, asked by the unfail pass.
    Unfail,
    /// A status source has it, asked ahead of a host's retire.
    Retire,
}

/// Short of a node's word.
const SHORT: [Word; 2] = [Word::OfNobody, Word::Of(TakenBy::Broadcaster)];
const OF_A_NODE: [Word; 4] = [
    Word::Of(TakenBy::Node),
    Word::Pushed,
    Word::Unfail,
    Word::Retire,
];

/// A received payment that ended by `end`: its row `failed`, its request
/// `invalid` or `doubleSpend`.
async fn ended(end: End) -> World {
    ended_asking(end, ReceivedTake::Node).await
}

/// [`ended`], in a store that takes a received payment on `least`.
async fn ended_asking(end: End, least: ReceivedTake) -> World {
    let posts = match end {
        End::ByTheCount | End::PostFailed => [Post::Refuses],
        End::Beaten => [Post::Takes(TakenBy::Node)],
    };
    let w = World::asking(&posts, &["unknown"], least).await;
    match end {
        End::ByTheCount => {
            w.presented().await;
            for _ in 0..8 {
                assert_eq!(w.words().await.0, "sending");
                w.after(10_000).await;
                w.pass().await;
            }
        }
        End::PostFailed => {
            w.presented().await;
            let failed = w.store().mark_internalized_tx_failed(&w.paid.txid);
            failed.await.unwrap();
        }
        End::Beaten => {
            let q = other_of(&w);
            headers_of(&w, &q).await;
            let gate = w.store().set_max_acceptable_proof_height(Q_HEIGHT);
            gate.await.unwrap();
            assert_eq!(w.presented().await, "accepted");
            let answer = w.wallet.internalize_action(q.mined, Some(ORIGIN)).await;
            assert_eq!(common::answer_word(answer, "the rival"), "accepted");
            let pass = w.store().synchronize_transaction_statuses();
            pass.await.unwrap();
        }
    }
    let request = match end {
        End::Beaten => "doubleSpend",
        End::ByTheCount | End::PostFailed => "invalid",
    };
    assert_eq!(w.words().await, ("failed".into(), request.into()));
    w
}

/// From here on the status sources say `status` of the payment, and a
/// broadcaster refuses it.
fn sources_say(w: &World, status: &str) -> Arc<MockWalletServices> {
    let said = Arc::new(services(&w.paid, &[Post::Refuses], &[status]));
    w.store().set_services(said.clone());
    said
}

impl Word {
    async fn told(self, w: &World) {
        let (store, txid) = (w.store(), w.paid.txid.as_str());
        let success = BroadcastOutcome::Success;
        match self {
            Self::OfNobody => {
                let told = store.update_transaction_status_after_broadcast(txid, &success);
                told.await.unwrap();
            }
            Self::Of(taken_by) => {
                let said = Post::Takes(taken_by).words(txid);
                let told = store.update_transaction_status_after_post(txid, &success, &said, None);
                told.await.unwrap();
            }
            Self::Pushed => {
                let told = store.mark_transaction_seen_on_network_by(txid, "a service");
                told.await.unwrap();
            }
            Self::Unfail => {
                sources_say(w, "known");
                w.after(10_000).await;
                store.un_fail().await.unwrap();
            }
            Self::Retire => {
                let known = services(&w.paid, &[Post::Refuses], &["known"]);
                let told = store.retire_undeliverable_txid(&known, txid, "invalid");
                told.await.unwrap();
            }
        }
    }
}

/// The payment as it stands: its row and its request, and the host's read of
/// it with the balance and how many of its outputs are listed.
async fn standing(w: &World) -> String {
    let (row, request) = w.words().await;
    let (state, word, balance, listed) = w.seen().await;
    format!("{row} {request}; {state:?} on {word:?}, balance {balance}, listed {listed}")
}

/// What the store holds of a payment ended by `end` once it heard `word`, the
/// status reads of it at each of twelve blocks, where a source knows it, and
/// the posts of it then and at a send pass a week later.
async fn heard(end: End, word: Word) -> String {
    let w = ended(end).await;
    let before = w.posts();
    word.told(&w).await;
    let stands = standing(&w).await;
    let txid = &w.paid.txid;
    let [reads] = Blocks::over(w.store(), Q_HEIGHT, &[txid])
        .reads(12, [txid])
        .await;
    let reads: String = reads.iter().map(usize::to_string).collect();
    let later = sources_say(&w, "unknown");
    w.after(10_000).await;
    w.pass().await;
    let posts = w.posts() - before + later.call_count("post_beef");
    format!("{end:?}, {word:?}: {stands}; read {reads}, posted {posts}")
}

/// Each end by each word.
#[tokio::test]
async fn what_a_take_heard_after_the_end_of_a_received_payment_leaves() {
    let mut told = Vec::new();
    for end in ENDS {
        for word in SHORT.into_iter().chain(OF_A_NODE) {
            told.push(heard(end, word).await);
        }
    }
    assert_eq!(told, TOLD, "{told:#?}");
}

/// Back whole on a node's word, and ended as it was on any other or where a
/// proof has beaten it: read at no block there, and posted in no case. The
/// balance beside a beaten one is the rival's. One whose broadcaster pushes is
/// read at no block.
const TOLD: [&str; 18] = [
    "ByTheCount, OfNobody: failed invalid; Ended on NoBroadcaster, balance 0, listed 0; read 000000000000, posted 0",
    "ByTheCount, Of(Broadcaster): failed invalid; Ended on NoBroadcaster, balance 0, listed 0; read 000000000000, posted 0",
    "ByTheCount, Of(Node): unproven unmined; Taken on Node, balance 4500, listed 1; read 111111000000, posted 0",
    "ByTheCount, Pushed: unproven unmined; Taken on Node, balance 4500, listed 1; read 000000000000, posted 0",
    "ByTheCount, Unfail: unproven unmined; Taken on Node, balance 4500, listed 1; read 111111000000, posted 0",
    "ByTheCount, Retire: unproven unmined; Taken on Node, balance 4500, listed 1; read 111111000000, posted 0",
    "PostFailed, OfNobody: failed invalid; Ended on NoBroadcaster, balance 0, listed 0; read 000000000000, posted 0",
    "PostFailed, Of(Broadcaster): failed invalid; Ended on NoBroadcaster, balance 0, listed 0; read 000000000000, posted 0",
    "PostFailed, Of(Node): unproven unmined; Taken on Node, balance 4500, listed 1; read 111111000000, posted 0",
    "PostFailed, Pushed: unproven unmined; Taken on Node, balance 4500, listed 1; read 000000000000, posted 0",
    "PostFailed, Unfail: unproven unmined; Taken on Node, balance 4500, listed 1; read 111111000000, posted 0",
    "PostFailed, Retire: unproven unmined; Taken on Node, balance 4500, listed 1; read 111111000000, posted 0",
    "Beaten, OfNobody: failed doubleSpend; Ended on NoBroadcaster, balance 500, listed 1; read 000000000000, posted 0",
    "Beaten, Of(Broadcaster): failed doubleSpend; Ended on NoBroadcaster, balance 500, listed 1; read 000000000000, posted 0",
    "Beaten, Of(Node): failed doubleSpend; Ended on NoBroadcaster, balance 500, listed 1; read 000000000000, posted 0",
    "Beaten, Pushed: failed doubleSpend; Ended on NoBroadcaster, balance 500, listed 1; read 000000000000, posted 0",
    "Beaten, Unfail: failed doubleSpend; Ended on NoBroadcaster, balance 500, listed 1; read 000000000000, posted 0",
    "Beaten, Retire: failed doubleSpend; Ended on NoBroadcaster, balance 500, listed 1; read 000000000000, posted 0",
];

async fn sql(w: &World, statement: &'static str) {
    let told = sqlx::query(statement).bind(&w.paid.txid);
    told.execute(w.store().writer()).await.unwrap();
}

/// The wallet's own row of the payment beside the received one, ended too, with
/// a row of its own of the same output; `locked`, a coin is still spent by it.
/// No column of the schema forbids it; no door makes the two.
async fn own_row_beside(w: &World, locked: bool) {
    sql(
        w,
        "INSERT INTO transactions (user_id, txid, raw_tx, status, reference, is_outgoing, \
         satoshis, version, lock_time, description) \
         SELECT user_id, txid, raw_tx, 'failed', 'own', 1, 0, 1, 0, 'own' \
         FROM transactions WHERE txid = ?",
    )
    .await;
    sql(
        w,
        "INSERT INTO outputs (user_id, transaction_id, basket_id, spendable, change, vout, \
         satoshis, provided_by, purpose, type, txid, locking_script, derivation_prefix, \
         derivation_suffix) \
         SELECT o.user_id, t.transaction_id, o.basket_id, 0, 1, o.vout, o.satoshis, 'storage', \
         'change', o.type, o.txid, o.locking_script, o.derivation_prefix, o.derivation_suffix \
         FROM outputs o JOIN transactions t ON t.txid = o.txid AND t.is_outgoing = 1 \
         WHERE o.txid = ? AND o.transaction_id <> t.transaction_id",
    )
    .await;
    if locked {
        sql(
            w,
            "INSERT INTO outputs (user_id, transaction_id, spendable, change, vout, satoshis, \
             provided_by, purpose, type, spent_by) \
             SELECT user_id, transaction_id, 0, 0, 9, 1, 'you', '', 'custom', transaction_id \
             FROM transactions WHERE txid = ? AND is_outgoing = 1",
        )
        .await;
    }
}

/// The payment's rows, the wallet's own first, its request, and the host's read
/// of the balance and of how many of its outputs are listed.
async fn in_both(w: &World) -> String {
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT CASE is_outgoing WHEN 1 THEN 'own ' ELSE 'received ' END || status \
         FROM transactions WHERE txid = ? ORDER BY is_outgoing DESC",
    )
    .bind(&w.paid.txid)
    .fetch_all(w.store().pool())
    .await
    .unwrap();
    let request = w.words().await.1;
    let (.., balance, listed) = w.seen().await;
    let rows = rows.join(", ");
    format!("{rows}, {request}; balance {balance}, listed {listed}")
}

/// A store that holds the payment in both directions, each row ended.
#[tokio::test]
async fn what_a_take_leaves_of_a_payment_held_in_both_directions() {
    let mut told = Vec::new();
    for locked in [false, true] {
        for word in [Word::OfNobody, Word::Pushed] {
            let w = ended(End::ByTheCount).await;
            own_row_beside(&w, locked).await;
            word.told(&w).await;
            let stands = in_both(&w).await;
            told.push(format!("locked {locked}, {word:?}: {stands}"));
        }
    }
    assert_eq!(told, IN_BOTH, "{told:#?}");
}

/// The wallet's own row comes back on any take where no coin is still spent by
/// it, else the received one on a node's word: the output is counted once.
const IN_BOTH: [&str; 4] = [
    "locked false, OfNobody: own unproven, received failed, unmined; balance 4500, listed 1",
    "locked false, Pushed: own unproven, received failed, unmined; balance 4500, listed 1",
    "locked true, OfNobody: own failed, received failed, invalid; balance 0, listed 0",
    "locked true, Pushed: own failed, received unproven, unmined; balance 4500, listed 1",
];

/// Whether the record of the payment's end stands.
async fn has_an_end(w: &World) -> bool {
    let read = "SELECT EXISTS (SELECT 1 FROM action_records WHERE txid = ? AND ended = 1)";
    let read = sqlx::query_scalar(read).bind(&w.paid.txid);
    read.fetch_one(w.store().pool()).await.unwrap()
}

/// All that a host reads of the payment, the reads of its status over twelve
/// blocks, and whether an action that names no rule is then given its coin.
async fn whole(w: &World) -> String {
    let stands = standing(w).await;
    let read = w.standing().await;
    let auth = w.auth().await;
    let listed = w.store().received_payments(&auth).await.unwrap();
    let action = w.wallet.create_action(paying_out(1_000, &[]), Some(ORIGIN));
    let spends = action.await.is_ok();
    let txid = &w.paid.txid;
    let mut blocks = Blocks::over(w.store(), Q_HEIGHT, &[txid]);
    let [reads] = blocks.reads(12, [txid]).await;
    format!("{stands}; {read:?}; {listed:?}; spends {spends}; {reads:?}")
}

/// At each least word a store takes a payment on: one that ended and then
/// heard a node's word stands as the same payment that heard it while it was
/// first held, and its end is off the record.
#[tokio::test]
async fn an_ended_payment_stands_on_a_nodes_word_as_one_first_presented_with_it() {
    use ReceivedTake::{CheckedProof, Node, NodeCounted};
    for least in [Node, NodeCounted, CheckedProof] {
        for word in [Word::Of(TakenBy::Node), Word::Pushed] {
            let first = World::asking(&[Post::Refuses], &["unknown"], least).await;
            first.presented().await;
            word.told(&first).await;
            let txid = first.paid.txid.clone();
            let as_first = whole(&first).await.replace(&txid, "P");
            for end in [End::ByTheCount, End::PostFailed] {
                let w = ended_asking(end, least).await;
                assert!(has_an_end(&w).await);
                word.told(&w).await;
                assert!(!has_an_end(&w).await, "{least:?} {end:?} {word:?}");
                let stands = whole(&w).await.replace(&w.paid.txid, "P");
                assert_eq!(stands, as_first, "{least:?} {end:?} {word:?}");
            }
        }
    }
}

/// Every row that says where the payment and its rival stand, but for a
/// request's notes and the time of the last, which a post's answer moves.
async fn rows(w: &World) -> Vec<String> {
    let read = "SELECT 'transaction ' || txid || ' ' || status || ' ' || updated_at \
           FROM transactions \
         UNION ALL SELECT 'request ' || txid || ' ' || status || ' ' || attempts \
           FROM proven_tx_reqs \
         UNION ALL SELECT 'output ' || txid || '.' || vout || ' ' || spendable FROM outputs \
         UNION ALL SELECT 'word ' || txid || ' ' || provider || ' ' || status \
           FROM broadcast_seen \
         UNION ALL SELECT 'end ' || txid || ' ' || end_cause FROM action_records \
           WHERE ended = 1 \
         ORDER BY 1";
    let read = sqlx::query_scalar(read);
    read.fetch_all(w.store().pool()).await.unwrap()
}

/// The `what` of the last note on the payment's request.
async fn last_note(w: &World) -> String {
    let read = "SELECT json_extract(history, '$.notes[#-1].what') FROM proven_tx_reqs \
                WHERE txid = ?";
    let read = sqlx::query_scalar(read).bind(&w.paid.txid);
    read.fetch_one(w.store().pool()).await.unwrap()
}

/// Short of a node's word nothing changes, whatever word the store takes a
/// payment on: the word is a note on the request.
#[tokio::test]
async fn a_word_short_of_a_nodes_is_a_note_on_an_ended_payment() {
    use ReceivedTake::{CheckedProof, Node, NodeCounted};
    for least in [Node, NodeCounted, CheckedProof] {
        for end in [End::ByTheCount, End::PostFailed] {
            for word in SHORT {
                let w = ended_asking(end, least).await;
                let before = rows(&w).await;
                word.told(&w).await;
                assert_eq!(rows(&w).await, before, "{least:?} {end:?} {word:?}");
                assert_eq!(last_note(&w).await, "takeNotCounted", "{least:?} {end:?}");
            }
        }
    }
}

/// An ended payment, and then the checked proof of another that spends its
/// coin, not as deep yet as the store asks.
async fn ended_then_beaten_above_the_depth() -> World {
    let w = ended(End::ByTheCount).await;
    let q = other_of(&w);
    headers_of(&w, &q).await;
    let gate = w.store().set_max_acceptable_proof_height(Q_HEIGHT - 1);
    gate.await.unwrap();
    let answer = w.wallet.internalize_action(q.mined, Some(ORIGIN)).await;
    assert_eq!(common::answer_word(answer, "the rival"), "accepted");
    w
}

/// A checked proof of another that spends its coin stands, as deep as the
/// store asks or not yet: a word is a note on the payment's request.
#[tokio::test]
async fn a_take_of_an_ended_payment_a_checked_proof_has_beaten_is_a_note() {
    for deep in [true, false] {
        for word in [SHORT[0], SHORT[1], Word::Of(TakenBy::Node), Word::Pushed] {
            let w = match deep {
                true => ended(End::Beaten).await,
                false => ended_then_beaten_above_the_depth().await,
            };
            let before = rows(&w).await;
            word.told(&w).await;
            assert_eq!(rows(&w).await, before, "deep {deep} {word:?}");
            assert_eq!(
                last_note(&w).await,
                "takeNotCounted",
                "deep {deep} {word:?}"
            );
        }
    }
}

/// Beside a row of the wallet's own of it, ended too, the proof sets the
/// received row aside and no more: the word is judged for the wallet's own row.
/// No output of the store names who spends the coin, which is not the wallet's.
#[tokio::test]
async fn a_proof_against_the_received_row_leaves_the_wallets_own_to_the_word() {
    let mut told = Vec::new();
    for deep in [false, true] {
        for locked in [false, true] {
            for word in [SHORT[1], Word::Of(TakenBy::Node), Word::Pushed] {
                let w = match deep {
                    true => ended(End::Beaten).await,
                    false => ended_then_beaten_above_the_depth().await,
                };
                own_row_beside(&w, locked).await;
                word.told(&w).await;
                let stands = in_both(&w).await;
                told.push(format!("deep {deep}, locked {locked}, {word:?}: {stands}"));
            }
        }
    }
    assert_eq!(told, IN_BOTH_BEATEN, "{told:#?}");
}

/// As long as no coin is still spent by it, the wallet's own row comes back on
/// any word; the received one stays ended. The balance is the rival's alone,
/// whose proof stands.
const IN_BOTH_BEATEN: [&str; 12] = [
    "deep false, locked false, Of(Broadcaster): own unproven, received failed, unmined; balance 500, listed 1",
    "deep false, locked false, Of(Node): own unproven, received failed, unmined; balance 500, listed 1",
    "deep false, locked false, Pushed: own unproven, received failed, unmined; balance 500, listed 1",
    "deep false, locked true, Of(Broadcaster): own failed, received failed, invalid; balance 500, listed 1",
    "deep false, locked true, Of(Node): own failed, received failed, invalid; balance 500, listed 1",
    "deep false, locked true, Pushed: own failed, received failed, invalid; balance 500, listed 1",
    "deep true, locked false, Of(Broadcaster): own unproven, received failed, unmined; balance 500, listed 1",
    "deep true, locked false, Of(Node): own unproven, received failed, unmined; balance 500, listed 1",
    "deep true, locked false, Pushed: own unproven, received failed, unmined; balance 500, listed 1",
    "deep true, locked true, Of(Broadcaster): own failed, received failed, doubleSpend; balance 500, listed 1",
    "deep true, locked true, Of(Node): own failed, received failed, doubleSpend; balance 500, listed 1",
    "deep true, locked true, Pushed: own failed, received failed, doubleSpend; balance 500, listed 1",
];

/// So is a status source's, asked by the unfail pass, where the proof is not as
/// deep yet: the payment is in no balance, and the pass asks again in its turn.
#[tokio::test]
async fn unfail_leaves_a_payment_beaten_above_the_depth_ended() {
    let w = ended_then_beaten_above_the_depth().await;
    Word::Unfail.told(&w).await;
    assert_eq!(
        standing(&w).await,
        format!("failed invalid; Ended on NoBroadcaster, balance {Q_WORTH}, listed 1")
    );
    assert_eq!(last_note(&w).await, "takeNotCounted");
}

/// Another payment to the wallet spends the same coin, and a node was heard to
/// have that one first: the one that comes back is held beside it.
#[tokio::test]
async fn an_ended_payment_that_comes_back_beside_another_of_its_coin_is_not_counted() {
    let w = ended(End::ByTheCount).await;
    let q = other_of(&w);
    headers_of(&w, &q).await;
    let answer = w.wallet.internalize_action(q.unmined, Some(ORIGIN)).await;
    let _ = common::read_answer(answer);
    let first = q.tx.id();
    let seen = w
        .store()
        .mark_transaction_seen_on_network_by(&first, "a service");
    seen.await.unwrap();
    // The record keeps whole seconds.
    sqlx::query("UPDATE broadcast_seen SET seen_at = '2026-01-01 00:00:00' WHERE txid = ?")
        .bind(&first)
        .execute(w.store().writer())
        .await
        .unwrap();
    Word::Pushed.told(&w).await;
    assert_eq!(
        standing(&w).await,
        format!("unproven unmined; Held on Node, balance {Q_WORTH}, listed 1")
    );
}

/// A push brings it back also where its request is gone, as a purge may leave
/// it, or already waits beside the ended row, as an earlier version left it.
#[tokio::test]
async fn a_push_brings_an_ended_payment_back_whatever_its_request() {
    for left in [
        "DELETE FROM proven_tx_reqs WHERE txid = ?",
        "UPDATE proven_tx_reqs SET status = 'unmined' WHERE txid = ?",
    ] {
        let w = ended(End::ByTheCount).await;
        sql(&w, left).await;
        Word::Pushed.told(&w).await;
        w.store().synchronize_transaction_statuses().await.unwrap();
        assert_eq!(
            standing(&w).await,
            format!("unproven unmined; Taken on Node, balance {WORTH}, listed 1"),
            "{left}"
        );
    }
}

/// A request that waits for a proof beside the ended row, as an earlier version
/// left it on each kind of word: the first proof pass asks the status sources
/// once, and the payment comes back where one has it, else the request ends and
/// is read no more.
#[tokio::test]
async fn a_request_left_waiting_beside_the_ended_row_is_settled_by_the_first_proof_pass() {
    for left in [None, Some("accepted"), Some("seen")] {
        for status in ["known", "unknown", "no answer"] {
            let w = ended(End::ByTheCount).await;
            sql(
                &w,
                "UPDATE proven_tx_reqs SET status = 'unmined' WHERE txid = ?",
            )
            .await;
            if let Some(word) = left {
                let heard = "INSERT OR REPLACE INTO broadcast_seen (txid, provider, status) \
                             VALUES (?, 'a service', ?)";
                let heard = sqlx::query(heard).bind(&w.paid.txid).bind(word);
                heard.execute(w.store().writer()).await.unwrap();
            }
            let said = sources_say(&w, status);
            w.store().synchronize_transaction_statuses().await.unwrap();
            let cell = format!("{left:?}, {status}");
            assert_eq!(said.call_count("post_beef"), 0, "{cell}");
            if status == "known" {
                let stands = format!("unproven unmined; Taken on Node, balance {WORTH}, listed 1");
                assert_eq!(standing(&w).await, stands, "{cell}");
                continue;
            }
            assert_eq!(said.call_count("get_status_for_txids"), 1, "{cell}");
            assert_eq!(
                w.words().await,
                ("failed".into(), "invalid".into()),
                "{cell}"
            );
            assert_eq!(last_note(&w).await, "endedWithItsTransaction", "{cell}");
            let txid = &w.paid.txid;
            let [reads] = Blocks::over(w.store(), Q_HEIGHT, &[txid])
                .reads(12, [txid])
                .await;
            assert_eq!(reads, [0; 12], "{cell}");
        }
    }
}

/// The store holds no bytes of it that hash to its txid: neither a word nor
/// the unfail pass, where a source knows it, leaves its request waiting.
#[tokio::test]
async fn an_ended_payment_without_its_bytes_stays_ended_with_its_request() {
    for unfail in [false, true] {
        let w = ended(End::ByTheCount).await;
        sql(&w, "UPDATE transactions SET raw_tx = X'01' WHERE txid = ?").await;
        sql(
            &w,
            "UPDATE proven_tx_reqs SET raw_tx = X'01' WHERE txid = ?",
        )
        .await;
        if unfail {
            let known = services(&w.paid, &[Post::Refuses], &["known"]);
            w.store().set_services(std::sync::Arc::new(known));
            w.after(10_000).await;
            w.store().un_fail().await.unwrap();
        } else {
            Word::Pushed.told(&w).await;
        }
        assert_eq!(w.words().await, ("failed".into(), "invalid".into()));
        assert_eq!(last_note(&w).await, "takeNotRecovered", "{unfail}");
    }
}
