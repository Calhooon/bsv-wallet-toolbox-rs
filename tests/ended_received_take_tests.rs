//! A TAKE HEARD OF A RECEIVED PAYMENT THAT HAS ENDED (#992, one row of
//! #1008): a payment ended three ways, and the words that say it was taken
//! after all, each told of each; what the store then holds of it, and how
//! often the Monitor's proof task reads its status over twelve blocks.
#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;
#[path = "common/proof_blocks.rs"]
mod proof_blocks;
#[path = "common/received_rival.rs"]
mod rival;

use bsv_rs::wallet::WalletInterface;
use bsv_wallet_toolbox_rs::services::TakenBy;
use bsv_wallet_toolbox_rs::storage::broadcast::BroadcastOutcome;
use bsv_wallet_toolbox_rs::{MonitorStorage, WalletStorageWriter};
use common::{Post, World, ORIGIN};
use proof_blocks::Blocks;
use rival::{headers_of, other_of, Q_HEIGHT};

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
}

const WORDS: [Word; 4] = [
    Word::OfNobody,
    Word::Of(TakenBy::Broadcaster),
    Word::Of(TakenBy::Node),
    Word::Pushed,
];

/// A received payment that ended by `end`: its row `failed`, its request
/// `invalid` or `doubleSpend`.
async fn ended(end: End) -> World {
    let posts = match end {
        End::ByTheCount | End::PostFailed => [Post::Refuses],
        End::Beaten => [Post::Takes(TakenBy::Node)],
    };
    let w = World::new(&posts, &["unknown"]).await;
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

/// What the store holds of a payment ended by `end` once it heard `word`, and
/// the status reads of it at each of twelve blocks, where a source knows it.
async fn heard(end: End, word: Word) -> String {
    let w = ended(end).await;
    word.told(&w).await;
    let stands = standing(&w).await;
    let txid = &w.paid.txid;
    let [reads] = Blocks::over(w.store(), Q_HEIGHT, &[txid])
        .reads(12, [txid])
        .await;
    let reads: String = reads.iter().map(usize::to_string).collect();
    format!("{end:?}, {word:?}: {stands}; read {reads}")
}

/// Each end by each word.
#[tokio::test]
async fn what_a_take_heard_after_the_end_of_a_received_payment_leaves() {
    let mut told = Vec::new();
    for end in ENDS {
        for word in WORDS {
            told.push(heard(end, word).await);
        }
    }
    assert_eq!(told, TOLD, "{told:#?}");
}

/// A node's word and a success naming nobody leave the request waiting beside
/// the ended row, and every block reads the status of it; where a proof has
/// beaten the payment nothing moves. The balance there is the rival's.
const TOLD: [&str; 12] = [
    "ByTheCount, OfNobody: failed unmined; Ended on NoBroadcaster, balance 0, listed 0; read 111111111111",
    "ByTheCount, Of(Broadcaster): failed unmined; Ended on Broadcaster, balance 0, listed 0; read 111111111111",
    "ByTheCount, Of(Node): failed unmined; Ended on Node, balance 0, listed 0; read 111111111111",
    "ByTheCount, Pushed: failed unmined; Ended on Node, balance 0, listed 0; read 111111111111",
    "PostFailed, OfNobody: failed unmined; Ended on NoBroadcaster, balance 0, listed 0; read 111111111111",
    "PostFailed, Of(Broadcaster): failed unmined; Ended on Broadcaster, balance 0, listed 0; read 111111111111",
    "PostFailed, Of(Node): failed unmined; Ended on Node, balance 0, listed 0; read 111111111111",
    "PostFailed, Pushed: failed unmined; Ended on Node, balance 0, listed 0; read 111111111111",
    "Beaten, OfNobody: failed doubleSpend; Ended on NoBroadcaster, balance 500, listed 1; read 000000000000",
    "Beaten, Of(Broadcaster): failed doubleSpend; Ended on NoBroadcaster, balance 500, listed 1; read 000000000000",
    "Beaten, Of(Node): failed doubleSpend; Ended on NoBroadcaster, balance 500, listed 1; read 000000000000",
    "Beaten, Pushed: failed doubleSpend; Ended on NoBroadcaster, balance 500, listed 1; read 000000000000",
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

/// A store that holds the payment in both directions, each row ended.
#[tokio::test]
async fn what_a_take_leaves_of_a_payment_held_in_both_directions() {
    let mut told = Vec::new();
    for locked in [false, true] {
        for word in [Word::OfNobody, Word::Pushed] {
            let w = ended(End::ByTheCount).await;
            own_row_beside(&w, locked).await;
            word.told(&w).await;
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
            told.push(format!(
                "locked {locked}, {word:?}: {}, {request}; balance {balance}, listed {listed}",
                rows.join(", ")
            ));
        }
    }
    assert_eq!(told, IN_BOTH, "{told:#?}");
}

/// The wallet's own row comes back where no coin is still spent by it, and the
/// output is counted once, by that row; else nothing moves.
const IN_BOTH: [&str; 4] = [
    "locked false, OfNobody: own unproven, received failed, unmined; balance 4500, listed 1",
    "locked false, Pushed: own unproven, received failed, unmined; balance 4500, listed 1",
    "locked true, OfNobody: own failed, received failed, invalid; balance 0, listed 0",
    "locked true, Pushed: own failed, received failed, invalid; balance 0, listed 0",
];
