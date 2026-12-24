//! The input BEEF of a request two users share: a later signing leaves one
//! that carries the transaction's ancestry, and takes the place of one that
//! does not, so the post carries it whole.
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
use roads::*;
use two_users::*;

#[tokio::test]
async fn a_signing_leaves_a_shared_request_its_whole_ancestry() {
    for (standing, signed_with) in [
        ("whole", "short"),
        ("empty", "whole"),
        ("another", "whole"),
        ("short", "whole"),
        ("none", "whole"),
    ] {
        let case = format!("{standing}, then {signed_with}");
        let f = Fixture::with_tracker().await;
        let first = open(&"78".repeat(32), &[95_000]);
        let parent = open(&first.0, &[90_000]);
        let t = open(&parent.0, &[80_000]);
        let another = open(&"79".repeat(32), &[95_000]);
        let bytes = |name: &str| match name {
            "none" => None,
            "empty" => Beef::new().to_binary().ok(),
            "another" => beef(&[(&another, Some(900_002))], None).to_binary().ok(),
            "short" => beef(&[(&parent, None)], None).to_binary().ok(),
            _ => beef(&[(&first, Some(900_000)), (&parent, None)], None)
                .to_binary()
                .ok(),
        };
        // B's payment waits to be sent; A's action is made, not yet signed.
        let theirs = f.tx(f.b, &t, "sending", "b-made", true).await;
        f.req(&t, "unsent", &[theirs], 1).await;
        ::sqlx::query("UPDATE proven_tx_reqs SET input_beef = ? WHERE txid = ?")
            .bind(bytes(standing))
            .bind(&t.0)
            .execute(f.store.writer())
            .await
            .unwrap();
        ::sqlx::query(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
             description, input_beef, created_at, updated_at) \
             VALUES (?, 'unsigned', 'a-made', 1, 0, 'a payment', ?, ?, ?)",
        )
        .bind(f.a)
        .bind(bytes(signed_with))
        .bind(chrono::Utc::now())
        .bind(chrono::Utc::now())
        .execute(f.store.writer())
        .await
        .unwrap();
        f.process("a-made", &t, false, true).await.unwrap();

        let services = Records::new();
        f.store.set_services(services.clone());
        f.store
            .send_waiting_transactions(Duration::ZERO)
            .await
            .unwrap();
        let posts = services.take();
        assert_eq!(posts.len(), 1, "{case}");
        for (name, tx) in [("first", &first), ("parent", &parent), ("own", &t)] {
            let txid = bsv_rs::Txid::from_hex(&tx.0).unwrap();
            let carried = posts[0].1.find_txid(txid);
            let whole = carried.is_some_and(|tx| !tx.is_txid_only());
            assert!(whole, "{case}: the post leaves out {name}");
        }
    }
}
