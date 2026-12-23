//! One txid, two users' transactions, and the monitor alone (#915). Whatever
//! each user's row reads and whichever came first: a transaction that should
//! be sent is sent, one a block holds is proven and completed, none is failed
//! and no coin of it is given back.
#![cfg(all(feature = "sqlite", feature = "remote"))]

#[path = "common/two_users.rs"]
mod two_users;

#[path = "common/roads.rs"]
mod roads;

#[path = "common/chunks.rs"]
mod chunks;

use bsv_rs::wallet::AbortActionArgs;
use bsv_wallet_toolbox_rs::storage::entities::*;
use bsv_wallet_toolbox_rs::storage::WalletStorageWriter;
use chunks::*;
use roads::*;
use two_users::*;

type R = ProvenTxReqStatus;
type T = TransactionStatus;

/// The caller's: one the monitor must send.
const OURS: [(T, R); 4] = [
    (T::Sending, R::Unsent),
    (T::Sending, R::Sending),
    (T::Unproven, R::Unmined),
    (T::Unprocessed, R::Unprocessed),
];

/// The other user's, and whether that user then gives it up.
const THEIRS: [(T, R, bool); 8] = [
    (T::NoSend, R::NoSend, false),
    (T::NoSend, R::NoSend, true),
    (T::NonFinal, R::NonFinal, false),
    (T::Failed, R::Invalid, false),
    (T::Failed, R::DoubleSpend, false),
    (T::Failed, R::Failed, false),
    (T::Sending, R::Unsent, true),
    (T::Unproven, R::Unmined, false),
];

/// Every cell of the caller's words and `theirs` under `how`, in both orders.
async fn cells(how: Network, theirs: &[(T, R, bool)], with_request: bool) {
    let mut wrong = Vec::new();
    let (t, inputs) = payment();
    for (row, word) in OURS {
        for &(their_row, their_word, gives_up) in theirs {
            for caller_first in [true, false] {
                let f = Fixture::with_headers(true).await;
                let ours = Carried {
                    row,
                    request: with_request.then_some(word),
                    proof: false,
                };
                for caller in [caller_first, !caller_first] {
                    if caller {
                        let road = road(&f, "store").await;
                        sync(&road, chunk("aa", &t, Some(&inputs), ours)).await;
                        // It spends the caller's coin.
                        let spent = "UPDATE outputs SET spendable = 0, spent_by = \
                             (SELECT transaction_id FROM transactions WHERE txid = ? AND user_id = ?) \
                             WHERE user_id = ?";
                        let query = ::sqlx::query(spent).bind(&t.0).bind(f.a).bind(f.a);
                        query.execute(f.store.writer()).await.unwrap();
                        continue;
                    }
                    let road = road_of(&f, "store", f.auth_b()).await;
                    let theirs = chunk("bb", &t, Some(&inputs), carried(their_row, their_word));
                    sync(&road, theirs).await;
                    if gives_up {
                        let reference = "synced-bb".into();
                        let gone = AbortActionArgs { reference };
                        let gone = f.store.abort_action(&f.auth_b(), gone).await;
                        if let Err(e) = gone {
                            wrong.push(format!("{row:?} beside {their_row:?}: no abort, {e}"));
                        }
                    }
                }
                let read = f.request(&t.0).await.0;
                let services = network(&t, how);
                f.monitor_cycles(services.clone(), 4).await;
                let (word_a, coin) = (f.word_of(f.a, &t).await, f.coin(f.a, &f.coin_a.0, 0).await);
                let must = match how {
                    Network::Takes => "unproven",
                    _ => "completed",
                };
                let posts = services.call_count("post_beef");
                let sent = how != Network::Takes || posts == 1;
                if word_a != must || coin.0 || coin.1.is_none() || !sent {
                    wrong.push(format!(
                        "{row:?}/{word:?} beside {their_row:?}/{their_word:?} gives up {gives_up} \
                         first {caller_first}: the request read {read}, then {word_a}, \
                         coin {coin:?}, {posts} posts"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}\n{}", wrong.len(), wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn sent_beside_one_kept() {
    cells(Network::Takes, &THEIRS[..3], true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sent_beside_one_ended() {
    cells(Network::Takes, &THEIRS[3..], true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn completed_beside_one_kept() {
    cells(Network::Mined, &THEIRS[..3], true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn completed_beside_one_ended() {
    cells(Network::Mined, &THEIRS[3..], true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn completed_where_no_post_is_taken() {
    cells(Network::MinedAndDown, &THEIRS, true).await;
}

/// The caller's chunk carries no request of its own.
#[tokio::test(flavor = "multi_thread")]
async fn sent_where_the_chunk_carries_no_request() {
    cells(Network::Takes, &THEIRS, false).await;
}

/// A request inserted with no input BEEF, beside a transaction that waits to
/// be sent and holds its own: it is sent with that one.
#[tokio::test(flavor = "multi_thread")]
async fn sent_with_the_input_beef_a_transaction_holds() {
    let (t, inputs) = payment();
    for caller_first in [true, false] {
        for bytes in [None, Some(&[1u8, 2, 3][..])] {
            let f = Fixture::with_headers(true).await;
            let ours = chunk("aa", &t, bytes, carried(T::NoSend, R::NoSend));
            let mut theirs = chunk("bb", &t, Some(&inputs), carried(T::Sending, R::Unsent));
            theirs.proven_tx_reqs = None;
            let mut chunks = [(f.auth_a(), ours), (f.auth_b(), theirs)];
            if !caller_first {
                chunks.reverse();
            }
            for (auth, chunk) in chunks {
                sync(&road_of(&f, "store", auth).await, chunk).await;
            }
            let services = network(&t, Network::Takes);
            f.monitor_cycles(services.clone(), 2).await;
            let ended = (services.call_count("post_beef"), f.word_of(f.b, &t).await);
            assert_eq!(ended, (1, "unproven".into()), "{caller_first} {bytes:?}");
        }
    }
}

/// A proof a chunk brought and no header has borne out keeps no action from
/// being aborted; one this store checked does.
#[tokio::test]
async fn an_abort_reads_a_checked_proof_alone() {
    let (t, inputs) = payment();
    for checked in [false, true] {
        let f = Fixture::with_headers(checked).await;
        let b = f.tx(f.b, &t, "nosend", "b-payment", true).await;
        f.req(&t, "nosend", &[b], 1).await;
        let ours = Carried {
            proof: true,
            ..carried(T::Completed, R::Completed)
        };
        let road = road(&f, "store").await;
        sync(&road, chunk("aa", &t, Some(&inputs), ours)).await;
        assert_eq!(f.word(b).await, "nosend");
        if checked {
            let sql = "INSERT INTO proof_root_checks (txid, height, merkle_root) \
                       SELECT txid, height, merkle_root FROM proven_txs WHERE txid = ?";
            let query = ::sqlx::query(sql).bind(&t.0);
            query.execute(f.store.writer()).await.unwrap();
        }
        let reference = "b-payment".into();
        let gone = AbortActionArgs { reference };
        let gone = f.store.abort_action(&f.auth_b(), gone).await;
        assert_eq!(gone.is_err(), checked, "{gone:?}");
        let word = if checked { "nosend" } else { "failed" };
        assert_eq!(f.word(b).await, word);
    }
}

/// The post history a chunk carries keeps no other user's action from being
/// aborted. One the caller's own transactions alone name is read as before.
#[tokio::test]
async fn an_abort_reads_no_history_a_chunk_brought() {
    let (t, inputs) = payment();
    for shared in [true, false] {
        let f = Fixture::with_headers(true).await;
        let mut ours = chunk("aa", &t, Some(&inputs), carried(T::NoSend, R::NoSend));
        for request in ours.proven_tx_reqs.iter_mut().flatten() {
            request.history = "{\"notes\":[{\"status\":\"success\"}]}".into();
        }
        sync(&road(&f, "store").await, ours).await;
        let (auth, reference) = if shared {
            f.tx(f.b, &t, "nosend", "b-payment", true).await;
            (f.auth_b(), "b-payment")
        } else {
            (f.auth_a(), "synced-aa")
        };
        let reference = reference.into();
        let gone = f.store.abort_action(&auth, AbortActionArgs { reference });
        assert_eq!(gone.await.is_ok(), shared);
    }
}

/// Transactions of two users with no request at all, as an earlier version
/// left them: the monitor makes the one that serves both.
#[tokio::test(flavor = "multi_thread")]
async fn sent_where_the_store_held_no_request() {
    let (t, inputs) = payment();
    for theirs in ["nosend", "failed", "sending"] {
        let f = Fixture::with_headers(true).await;
        f.tx(f.b, &t, theirs, "b-payment", true).await;
        f.tx(f.a, &t, "unproven", "a-payment", true).await;
        let held = ::sqlx::query("UPDATE transactions SET input_beef = ? WHERE txid = ?");
        let held = held.bind(&inputs).bind(&t.0);
        held.execute(f.store.writer()).await.unwrap();
        let services = network(&t, Network::Takes);
        f.monitor_cycles(services.clone(), 3).await;
        let ended = (services.call_count("post_beef"), f.word_of(f.a, &t).await);
        assert_eq!(ended, (1, "unproven".into()), "{theirs}");
        f.monitor_cycles(network(&t, Network::Mined), 2).await;
        assert_eq!(f.word_of(f.a, &t).await, "completed", "{theirs}");
    }
}
