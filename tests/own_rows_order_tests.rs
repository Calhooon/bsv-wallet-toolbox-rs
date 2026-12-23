//! One txid, two users' transactions. The request they share is written from
//! what the store can vouch for, whatever word a chunk carries for it, and it
//! is the same row whichever user's chunk came first (#915). After the
//! monitor's cycles every row of the txid is the same in either order.
#![cfg(all(feature = "sqlite", feature = "remote"))]

#[path = "common/two_users.rs"]
mod two_users;

#[path = "common/roads.rs"]
mod roads;

#[path = "common/chunks.rs"]
mod chunks;

use bsv_wallet_toolbox_rs::storage::entities::*;
use bsv_wallet_toolbox_rs::storage::*;
use chunks::*;
use roads::*;
use std::time::Duration;
use two_users::*;

type R = ProvenTxReqStatus;
type T = TransactionStatus;

/// What the other user's chunk carries, and the word the request must read
/// where the caller's transaction is one to send, and where it is `nosend`.
const THEIRS: [(T, R, &str); 6] = [
    (T::Sending, R::Unsent, "unsent"),
    (T::Unproven, R::Unmined, "unsent"),
    (T::NoSend, R::NoSend, "nosend"),
    (T::NonFinal, R::NonFinal, "nosend"),
    (T::Failed, R::Invalid, "nosend"),
    (T::Failed, R::DoubleSpend, "nosend"),
];

/// The shared request as every reader of it decides by it.
async fn request(f: &Fixture, t: &Tx) -> Vec<String> {
    let sql = "SELECT status, CAST(attempts AS TEXT), hex(raw_tx), hex(input_beef), \
               IFNULL('proof ' || proven_tx_id, 'no proof'), notify, history, CAST(notified AS TEXT), \
               IFNULL(batch, 'no batch') FROM proven_tx_reqs WHERE txid = ?";
    type Read = (
        String,
        String,
        String,
        String,
        String,
        String,
        String,
        String,
        String,
    );
    let r: Read = ::sqlx::query_as(sql)
        .bind(&t.0)
        .fetch_one(f.store.writer())
        .await
        .unwrap();
    let (_, _, ids) = f.request(&t.0).await;
    let mut users: Vec<String> = Vec::new();
    for id in ids {
        let of = "SELECT user_id FROM transactions WHERE transaction_id = ?";
        let of: i64 = ::sqlx::query_scalar(of)
            .bind(id)
            .fetch_one(f.store.writer())
            .await
            .unwrap();
        users.push(if of == f.a { "A" } else { "B" }.into());
    }
    users.sort();
    vec![r.0, r.1, r.2, r.3, r.4, users.join(","), r.6, r.7, r.8]
}

/// Both transactions, the request's word, the proof it links and its height.
async fn end(f: &Fixture, t: &Tx) -> (String, String, String, Option<i64>) {
    let sql = "SELECT p.height FROM proven_tx_reqs r \
               JOIN proven_txs p ON p.proven_tx_id = r.proven_tx_id WHERE r.txid = ?";
    let height = ::sqlx::query_scalar(sql)
        .bind(&t.0)
        .fetch_optional(f.store.writer())
        .await
        .unwrap();
    let (word, _, _) = f.request(&t.0).await;
    let (a, b) = (f.word_of(f.a, t).await, f.word_of(f.b, t).await);
    (a, b, word, height)
}

/// The two chunks on a new store, the caller's first where `caller_first`.
async fn both(name: &str, a: Carried, b: Carried, caller_first: bool, stands: bool) -> Fixture {
    let f = Fixture::with_headers(stands).await;
    let (t, inputs) = payment();
    let mut chunks = vec![
        (f.auth_b(), chunk("bb", &t, Some(&inputs), b)),
        (f.auth_a(), chunk("aa", &t, Some(&inputs), a)),
    ];
    if caller_first {
        chunks.reverse();
    }
    for (auth, chunk) in chunks {
        sync(&road_of(&f, name, auth).await, chunk).await;
    }
    f
}

/// Every word of the request, with and without a proof, in both orders,
/// beside `theirs` over `name`.
async fn orders(name: &str, rows: &[T], theirs: &[(T, R, &str)]) {
    let mut wrong = Vec::new();
    let (t, _) = payment();
    for &(their_row, their_request, beside_kept) in theirs {
        for &row in rows {
            for word in WORDS {
                for (proof, stands) in [(false, true), (true, true), (true, false)] {
                    let a = Carried {
                        proof,
                        ..carried(row, word)
                    };
                    let b = carried(their_row, their_request);
                    let case = format!("{name} {row:?}/{word:?} proof {proof} {stands}, {b:?}");
                    let after = both(name, a, b, false, stands).await;
                    let first = both(name, a, b, true, stands).await;
                    let (one, two) = (request(&after, &t).await, request(&first, &t).await);
                    if one != two {
                        wrong.push(format!("{case}: {one:?} but {two:?}"));
                    }
                    let must = if row == T::NoSend {
                        beside_kept
                    } else {
                        "unsent"
                    };
                    if one[0] != must || one[4] != "no proof" {
                        wrong.push(format!("{case}: reads {}, {}", one[0], one[4]));
                    }
                    // The ends: every word beside the caller's `nosend`, and
                    // the two that end a request beside any.
                    let ends = matches!(word, R::Completed | R::Invalid);
                    if ends || (proof && row == T::NoSend) {
                        let services = network(&t, Network::Mined);
                        after.monitor_cycles(services.clone(), 2).await;
                        first.monitor_cycles(services, 2).await;
                        let (one, two) = (end(&after, &t).await, end(&first, &t).await);
                        if one != two {
                            wrong.push(format!("{case}: ends {one:?} but {two:?}"));
                        }
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}\n{}", wrong.len(), wrong.join("\n"));
}

#[tokio::test]
async fn either_order_beside_one_to_send() {
    orders("store", &[T::NoSend, T::Sending, T::Unproven], &THEIRS[..1]).await;
}

#[tokio::test]
async fn either_order_beside_one_unproven() {
    orders(
        "store",
        &[T::NoSend, T::Sending, T::Unproven],
        &THEIRS[1..2],
    )
    .await;
}

#[tokio::test]
async fn either_order_beside_one_kept() {
    orders(
        "store",
        &[T::NoSend, T::Sending, T::Unproven],
        &THEIRS[2..3],
    )
    .await;
}

#[tokio::test]
async fn either_order_beside_one_not_final() {
    orders(
        "store",
        &[T::NoSend, T::Sending, T::Unproven],
        &THEIRS[3..4],
    )
    .await;
}

#[tokio::test]
async fn either_order_beside_one_failed() {
    orders(
        "store",
        &[T::NoSend, T::Sending, T::Unproven],
        &THEIRS[4..5],
    )
    .await;
}

#[tokio::test]
async fn either_order_beside_one_ended_by_a_double_spend() {
    orders("store", &[T::NoSend, T::Unproven], &THEIRS[5..]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn either_order_by_a_manager() {
    orders("manager", &[T::NoSend], &[THEIRS[0], THEIRS[2]]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn either_order_by_the_remote_client() {
    orders("client", &[T::NoSend], &[THEIRS[0], THEIRS[2]]).await;
}

/// The other user's transaction comes by the receive door, ahead of the
/// chunk or after it: the request it leaves waits to be sent, and both are
/// sent, proven and completed.
#[tokio::test]
async fn either_order_beside_a_receipt() {
    let mut wrong = Vec::new();
    let (t, inputs) = payment();
    for word in WORDS {
        for proof in [false, true] {
            for caller_first in [true, false] {
                let f = Fixture::with_headers(false).await;
                let a = Carried {
                    proof,
                    ..carried(T::NoSend, word)
                };
                f.store.set_services(network(&t, Network::MinedAndDown));
                for step in [caller_first, !caller_first] {
                    if step {
                        let road = road(&f, "store").await;
                        sync(&road, chunk("aa", &t, Some(&inputs), a)).await;
                    } else {
                        let parent = open(&"77".repeat(32), &[50_000]);
                        let whole = beef(&[(&parent, Some(900_001))], Some(&t));
                        // Held: nobody took the door's post.
                        let args = receipt(whole, &t.0, 0);
                        let _ = f.store.internalize_action(&f.auth_b(), args).await;
                    }
                }
                let (read, _, _) = f.request(&t.0).await;
                f.monitor_cycles(network(&t, Network::Mined), 2).await;
                let end = end(&f, &t).await;
                let done = ("completed".into(), "completed".into(), "completed".into());
                if (end.0.clone(), end.1.clone(), end.2.clone()) != done {
                    wrong.push(format!(
                        "{word:?} proof {proof} first {caller_first}: {read}, then {end:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The dates of a shared request are the store's: a chunk that names a later
/// day does not put the other user's transaction off.
#[tokio::test]
async fn a_chunks_dates_put_no_send_off() {
    let (t, inputs) = payment();
    for caller_first in [true, false] {
        let f = Fixture::with_headers(true).await;
        let mut ours = chunk("aa", &t, Some(&inputs), carried(T::NoSend, R::NoSend));
        let later = chrono::Utc::now() + chrono::Duration::days(400);
        for request in ours.proven_tx_reqs.iter_mut().flatten() {
            (request.created_at, request.updated_at) = (later, later);
        }
        let theirs = chunk("bb", &t, Some(&inputs), carried(T::Sending, R::Unsent));
        let mut chunks = [(f.auth_a(), ours), (f.auth_b(), theirs)];
        if !caller_first {
            chunks.reverse();
        }
        for (auth, chunk) in chunks {
            sync(&road_of(&f, "store", auth).await, chunk).await;
        }
        let services = network(&t, Network::Takes);
        f.store.set_services(services.clone());
        let old = "UPDATE proven_tx_reqs SET updated_at = datetime(updated_at, '-1 day')";
        ::sqlx::query(old).execute(f.store.writer()).await.unwrap();
        let sent = f.store.send_waiting_transactions(Duration::ZERO).await;
        sent.unwrap();
        assert_eq!(services.call_count("post_beef"), 1, "{caller_first}");
    }
}
