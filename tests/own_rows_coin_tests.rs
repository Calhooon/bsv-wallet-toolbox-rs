//! No coin is offered that a transaction of the caller's which stands
//! spends, whichever came first: a coin received, or given its outpoint by a
//! signature, after the transaction that spends it is stored closed, that
//! transaction its spender.
#![cfg(all(feature = "sqlite", feature = "remote"))]

#[path = "common/two_users.rs"]
mod two_users;

#[path = "common/roads.rs"]
mod roads;

use bsv_rs::wallet::{
    AbortActionArgs, InternalizeActionArgs, InternalizeOutput, ListOutputsArgs, WalletPayment,
};
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::Error;
use roads::*;
use two_users::*;

/// The receipt of outputs 0 and 1 of `subject`, each a payment.
fn payments(beef: bsv_rs::transaction::Beef, subject: &str) -> InternalizeActionArgs {
    let mut args = receipt(beef, subject, 0);
    args.outputs = [0, 1]
        .map(|output_index| InternalizeOutput {
            output_index,
            protocol: "wallet payment".into(),
            payment_remittance: Some(WalletPayment {
                derivation_prefix: "cHJlZml4".into(),
                derivation_suffix: "c3VmZml4".into(),
                sender_identity_key:
                    "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798".into(),
            }),
            insertion_remittance: None,
        })
        .into();
    args
}

fn both(beef: bsv_rs::transaction::Beef, subject: &str) -> InternalizeActionArgs {
    let mut args = receipt(beef.clone(), subject, 0);
    args.outputs.extend(receipt(beef, subject, 1).outputs);
    args
}

impl Fixture {
    async fn listed(&self, basket: &str) -> Vec<String> {
        let args = ListOutputsArgs {
            basket: basket.into(),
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
        let listed = self.store.list_outputs(&self.auth_a(), args).await.unwrap();
        let outpoints = listed.outputs.iter().map(|o| o.outpoint.to_string());
        outpoints.collect()
    }

    async fn sql(&self, sql: &'static str, id: i64) {
        let query = ::sqlx::query(sql).bind(id);
        query.execute(self.store.writer()).await.unwrap();
    }
}

/// The caller's action spends output 0 of a transaction from outside, and
/// outputs 0 and 1 are received after its signature: output 0 is the
/// action's, output 1 is free. A repeat of the receipt says the same, and
/// closes a coin an earlier version stored open. The action given up, the
/// coin is free.
#[tokio::test]
async fn a_coin_received_after_its_spend_is_the_spenders() {
    let mut wrong = Vec::new();
    for name in ROADS {
        let f = Fixture::with_tracker().await;
        let coin = open(&"77".repeat(32), &[50_000, 40_000]);
        let named = beef(&[(&coin, Some(900_001))], None);
        let (made, t, id) = action_naming(&f, &coin, named.clone(), &[0]).await;
        let road = road(&f, name).await;
        let signed = road.storage.process_action(&road.auth, sign(&made, &t));
        signed.await.unwrap();
        for case in ["received", "repeated", "repeated on an open row"] {
            if case == "repeated on an open row" {
                let open = "UPDATE outputs SET spendable = 1, spent_by = NULL WHERE spent_by = ? \
                            AND vout = 0 AND basket_id IN \
                            (SELECT basket_id FROM output_baskets WHERE name = 'a-basket')";
                f.sql(open, id).await;
            }
            let args = both(named.clone(), &coin.0);
            let received = road.storage.internalize_action(&road.auth, args);
            received.await.unwrap();
            let now = [f.coin(f.a, &coin.0, 0).await, f.coin(f.a, &coin.0, 1).await];
            let listed = f.listed("a-basket").await;
            if now != [(false, Some(id)), (true, None)] || listed != [format!("{}.1", coin.0)] {
                wrong.push(format!("{name}, {case}: {now:?}, listed {listed:?}"));
            }
        }
        let args = AbortActionArgs {
            reference: made.reference.clone(),
        };
        let gone = road.storage.abort_action(&road.auth, args);
        gone.await.unwrap();
        let now = f.coin(f.a, &coin.0, 0).await;
        if now != (true, None) {
            wrong.push(format!("{name}, given up: {now:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Which transactions close it: the caller's own that stand, in every word
/// but `failed`, their bytes in their row or in their proof's. A `failed`
/// one's coin is free, and so is one only another user's transaction spends.
/// A payment so closed is picked by no action.
#[tokio::test]
async fn a_received_coin_is_closed_by_what_stands() {
    let mut wrong = Vec::new();
    for word in [
        "nosend",
        "sending",
        "unproven",
        "completed",
        "purged",
        "failed",
        "another user's",
    ] {
        let f = Fixture::with_tracker().await;
        f.store
            .set_max_acceptable_proof_height(900_090)
            .await
            .unwrap();
        let coin = open(&"77".repeat(32), &[50_000, 1_000]);
        let spender = open(&coin.0, &[30_000]);
        let (user, status) = match word {
            "another user's" => (f.b, "unproven"),
            "purged" => (f.a, "completed"),
            word => (f.a, word),
        };
        let id = f.tx(user, &spender, status, "a-spender", true).await;
        if word == "purged" {
            let proof = f.proven(&spender, 900_002).await;
            ::sqlx::query(
                "UPDATE transactions SET raw_tx = NULL, proven_tx_id = ? WHERE transaction_id = ?",
            )
            .bind(proof)
            .bind(id)
            .execute(f.store.writer())
            .await
            .unwrap();
        }
        let args = payments(beef(&[(&coin, Some(900_001))], None), &coin.0);
        f.store.internalize_action(&f.auth_a(), args).await.unwrap();
        let free = matches!(word, "failed" | "another user's");
        let want = if free {
            (true, None)
        } else {
            (false, Some(id))
        };
        let now = f.coin(f.a, &coin.0, 0).await;
        // 100,000 and 1,000 are free beside it.
        let mut args = create(None, None, None);
        args.outputs.as_mut().unwrap()[0].satoshis = 120_000;
        let made = f.store.create_action(&f.auth_a(), args).await;
        let short = matches!(made, Err(Error::InsufficientFunds { .. }));
        if now != want || made.is_ok() != free || short == free {
            let made = made.map(|_| ()).map_err(|e| e.to_string());
            wrong.push(format!("{word}: {now:?}, 120,000 asked: {made:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// An action's own output gets its outpoint at its signature. Where another
/// action of the caller's, signed first, spends it, it is that action's.
#[tokio::test]
async fn an_output_signed_after_its_spend_is_the_spenders() {
    let mut wrong = Vec::new();
    for name in ROADS {
        let f = Fixture::with_tracker().await;
        let coin = open(&"77".repeat(32), &[50_000]);
        let named = beef(&[(&coin, Some(900_001))], None);
        let (first, _, _) = action_naming(&f, &coin, named.clone(), &[0]).await;
        let mut outputs: Vec<_> = first.outputs.iter().collect();
        outputs.sort_by_key(|o| o.vout);
        let change = outputs.iter().find(|o| o.locking_script.is_empty());
        let change = change.expect("a change output").vout;
        let scripts: Vec<_> = outputs
            .iter()
            .map(|o| match o.locking_script.as_str() {
                "" => (o.satoshis, vec![0x61]),
                script => (o.satoshis, hex::decode(script).unwrap()),
            })
            .collect();
        let t1 = signed(&[(coin.0.clone(), 0)], &scripts, 0x51);
        let carried = beef(&[(&coin, Some(900_001))], Some(&t1));
        let (second, t2, id2) = action_naming(&f, &t1, carried, &[change]).await;
        let road = road(&f, name).await;
        for (made, t) in [(&second, &t2), (&first, &t1)] {
            let signed = road.storage.process_action(&road.auth, sign(made, t));
            signed.await.unwrap();
        }
        let now = f.coin(f.a, &t1.0, change).await;
        if now != (false, Some(id2)) {
            wrong.push(format!("{name}: {now:?}, want the action {id2}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
