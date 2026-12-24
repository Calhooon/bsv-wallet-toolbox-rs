//! What a payment's post is built from in a store of two users. The words
//! are the payer's: only the payer's own `failed` ancestor stops the post.
//! The bytes are anyone's that hash to the txid they stand under.
#![cfg(all(feature = "sqlite", feature = "remote"))]

#[path = "common/posted.rs"]
mod posted;
#[path = "common/roads.rs"]
mod roads;
#[path = "common/two_users.rs"]
mod two_users;

use std::time::Duration;

use bsv_rs::transaction::Beef;
use bsv_wallet_toolbox_rs::storage::*;
use posted::Records;
use two_users::*;

/// Who posts the payment.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Post {
    SendWaiting,
    LostProof,
    SendWith,
}
use Post::*;

/// A row of the parent: its word, and whether its bytes are the parent's.
type Held = Option<(&'static str, bool)>;

/// What the store holds of the payment's unproven parent.
#[derive(Clone, Copy, Debug)]
struct Parent {
    a: Held,
    b: Held,
    /// The parent's request, and whether its bytes are the parent's.
    request: Option<bool>,
}

struct Payment {
    f: Fixture,
    parent: Tx,
    other: Tx,
    t: Tx,
}

/// A's payment `t`, one output of an unproven parent held as `held` says;
/// B pays with it too where `shared`.
async fn payment(post: Post, held: Parent, shared: bool) -> Payment {
    let f = Fixture::with_tracker().await;
    let parent = raw(Some(&f.coin_b.0), 0x51, 50_000);
    let other = raw(Some(&f.coin_a.0), 0x5f, 700);
    let t = raw(Some(&parent.0), 0x52, 1_000);
    let bytes = |right: bool| if right { &parent.1 } else { &other.1 };
    for (user, who, row) in [(f.a, "a", held.a), (f.b, "b", held.b)] {
        if let Some((word, right)) = row {
            let p = (parent.0.clone(), bytes(right).clone());
            f.tx(user, &p, word, &format!("{who}-parent"), true).await;
        }
    }
    if let Some(right) = held.request {
        let p = (parent.0.clone(), bytes(right).clone());
        f.req(&p, "unmined", &[], 1).await;
    }
    let (row, request) = match post {
        SendWaiting => ("sending", "unsent"),
        LostProof => ("unproven", "unmined"),
        SendWith => ("nosend", "nosend"),
    };
    f.tx(f.a, &t, row, "a-payment", true).await;
    if shared {
        f.tx(f.b, &t, row, "b-payment", true).await;
    }
    f.req(&t, request, &[], 1).await;
    ::sqlx::query("UPDATE proven_tx_reqs SET input_beef = ? WHERE txid = ?")
        .bind(Beef::new().to_binary().unwrap())
        .bind(&t.0)
        .execute(f.store.writer())
        .await
        .unwrap();
    Payment {
        f,
        parent,
        other,
        t,
    }
}

impl Payment {
    /// The BEEFs posted of the payment.
    async fn posts(&self, post: Post) -> Vec<Beef> {
        let services = Records::new();
        let store = &self.f.store;
        store.set_services(services.clone());
        match post {
            SendWaiting => {
                store
                    .send_waiting_transactions(Duration::ZERO)
                    .await
                    .unwrap();
            }
            LostProof => {
                let answer = store.announce_lost_proof(&self.t.0).await;
                println!("  {:?}", answer.map_err(|e| e.to_string()));
            }
            SendWith => {
                let args = StorageProcessActionArgs {
                    is_new_tx: false,
                    is_send_with: true,
                    is_no_send: false,
                    is_delayed: false,
                    reference: None,
                    txid: None,
                    raw_tx: None,
                    send_with: vec![self.t.0.clone()],
                };
                let answer = store.process_action(&self.f.auth_a(), args).await;
                println!("  {:?}", answer.map(|a| a.send_with_results));
            }
        }
        let posts = services.take().into_iter();
        posts
            .filter(|(txids, _)| txids.contains(&self.t.0))
            .map(|(_, beef)| beef)
            .collect()
    }
}

/// The bytes `beef` carries of `txid`.
fn carried(beef: &Beef, txid: &str) -> Option<Vec<u8>> {
    let entry = beef.find_txid(bsv_rs::Txid::from_hex(txid).unwrap());
    entry.and_then(|e| e.raw_tx()).map(<[u8]>::to_vec)
}

/// A payment is posted by its payer's words: another user's `failed` row of
/// the parent stops nothing, the payer's own stops the post whatever another
/// user's row reads, and each parent is carried by its own bytes.
#[tokio::test]
async fn a_payment_is_posted_by_its_payers_words() {
    const RIGHT: bool = true;
    const WRONG: bool = false;
    let mut wrong = Vec::new();
    for (held, posted) in [
        // The payer holds no row of the parent.
        ((None, Some(("failed", RIGHT)), None), true),
        ((None, Some(("failed", RIGHT)), Some(RIGHT)), true),
        ((None, Some(("failed", WRONG)), Some(RIGHT)), true),
        ((None, Some(("sending", WRONG)), Some(RIGHT)), true),
        ((None, Some(("sending", RIGHT)), Some(WRONG)), true),
        // The payer's row counts, another's does not.
        (
            (Some(("sending", RIGHT)), Some(("failed", RIGHT)), None),
            true,
        ),
        ((Some(("sending", WRONG)), None, Some(RIGHT)), true),
        (
            (Some(("sending", WRONG)), Some(("failed", RIGHT)), None),
            true,
        ),
        ((Some(("failed", RIGHT)), None, Some(RIGHT)), false),
        (
            (
                Some(("failed", RIGHT)),
                Some(("unproven", RIGHT)),
                Some(RIGHT),
            ),
            false,
        ),
    ] {
        let (a, b, request) = held;
        let held = Parent { a, b, request };
        for post in [SendWaiting, LostProof, SendWith] {
            let p = payment(post, held, false).await;
            let posts = p.posts(post).await;
            let whole = posts.iter().all(|beef| {
                carried(beef, &p.parent.0).as_ref() == Some(&p.parent.1)
                    && carried(beef, &p.f.coin_b.0).is_some()
                    && carried(beef, &p.other.0).is_none()
            });
            println!("{post:?} {held:?}: {} posts, whole {whole}", posts.len());
            if posts.len() != usize::from(posted) || !whole {
                wrong.push(format!("{post:?} {held:?}: {}, {whole}", posts.len()));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A payment two users make is posted for the one whose words allow it: the
/// parent one of them gave up stops that one's payment alone.
#[tokio::test]
async fn a_shared_payment_is_posted_for_the_user_it_serves() {
    let mut wrong = Vec::new();
    let (live, dead) = (Some(("sending", true)), Some(("failed", true)));
    for (a, b, posted) in [
        (dead, live, true),
        (live, dead, true),
        (dead, None, true),
        (dead, dead, false),
    ] {
        for post in [SendWaiting, LostProof] {
            let request = Some(true);
            let held = Parent { a, b, request };
            let p = payment(post, held, true).await;
            let posts = p.posts(post).await.len();
            println!("{post:?} {held:?}: {posts} posts");
            if posts != usize::from(posted) {
                wrong.push(format!("{post:?} {held:?}: {posts}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The payment's own bytes are ones that hash to its txid, from its request
/// or from a row of it.
#[tokio::test]
async fn a_payment_is_posted_by_its_own_bytes() {
    for post in [SendWaiting, LostProof] {
        for table in ["proven_tx_reqs", "transactions"] {
            let held = Parent {
                a: Some(("sending", true)),
                b: None,
                request: None,
            };
            let p = payment(post, held, false).await;
            let sql = format!("UPDATE {table} SET raw_tx = ? WHERE txid = ?");
            ::sqlx::query(::sqlx::AssertSqlSafe(sql))
                .bind(&p.other.1)
                .bind(&p.t.0)
                .execute(p.f.store.writer())
                .await
                .unwrap();
            let posts = p.posts(post).await;
            assert_eq!(posts.len(), 1, "{post:?}, {table}");
            assert_eq!(
                carried(&posts[0], &p.t.0).as_ref(),
                Some(&p.t.1),
                "{post:?}, {table}"
            );
        }
    }
}

/// With no bytes of the payment in the store its waiting request is sent as
/// it stands, and an announce sends nothing.
#[tokio::test]
async fn a_payment_with_none_of_its_bytes_held_is_sent_as_its_request_stands() {
    for (post, posted) in [(SendWaiting, 1), (LostProof, 0)] {
        let held = Parent {
            a: Some(("sending", true)),
            b: None,
            request: None,
        };
        let p = payment(post, held, false).await;
        for table in ["proven_tx_reqs", "transactions"] {
            let sql = format!("UPDATE {table} SET raw_tx = ? WHERE txid = ?");
            ::sqlx::query(::sqlx::AssertSqlSafe(sql))
                .bind(&p.other.1)
                .bind(&p.t.0)
                .execute(p.f.store.writer())
                .await
                .unwrap();
        }
        let posts = p.posts(post).await;
        assert_eq!(posts.len(), posted, "{post:?}");
        for beef in posts {
            assert_eq!(carried(&beef, &p.other.0).as_ref(), Some(&p.other.1));
        }
    }
}

/// The compaction of a proven payment's stored BEEF prunes it by inputs read
/// from bytes that hash to the payment's txid; with none held, by none.
#[tokio::test]
async fn a_stored_beef_is_compacted_by_the_payments_own_inputs() {
    for copy_held in [true, false] {
        let held = Parent {
            a: Some(("sending", true)),
            b: None,
            request: None,
        };
        let p = payment(LostProof, held, false).await;
        // A long ancestor: the parent's stored history, dead weight once the
        // parent is proven.
        let long = signed(
            &[(p.f.coin_b.0.clone(), 0)],
            &vec![(1, hex::decode(LOCK).unwrap()); 60],
            0x61,
        );
        let parent = raw(Some(&long.0), 0x62, 900);
        let t = raw(Some(&parent.0), 0x63, 800);
        let mut stored = Beef::new();
        for tx in [&long, &parent] {
            stored.merge_raw_tx(tx.1.clone(), None).unwrap();
        }
        let request = (t.0.clone(), p.other.1.clone());
        let id = p.f.req(&request, "completed", &[], 1).await;
        if copy_held {
            p.f.tx(p.f.a, &t, "completed", "a-proven", true).await;
        }
        p.f.proven(&parent, 902).await;
        ::sqlx::query("UPDATE proven_tx_reqs SET input_beef = ? WHERE proven_tx_req_id = ?")
            .bind(stored.to_binary().unwrap())
            .bind(id)
            .execute(p.f.store.writer())
            .await
            .unwrap();
        let compacted = MonitorStorage::compact_input_beefs(&p.f.store).await;
        let now: Vec<u8> = ::sqlx::query_scalar(
            "SELECT input_beef FROM proven_tx_reqs WHERE proven_tx_req_id = ?",
        )
        .bind(id)
        .fetch_one(p.f.store.writer())
        .await
        .unwrap();
        let now = Beef::from_binary(&now).unwrap();
        println!("copy held {copy_held}: compacted {compacted:?}");
        assert_eq!(
            carried(&now, &parent.0),
            Some(parent.1),
            "copy held {copy_held}"
        );
        assert_eq!(
            carried(&now, &long.0).is_none(),
            copy_held,
            "copy held {copy_held}"
        );
    }
}
