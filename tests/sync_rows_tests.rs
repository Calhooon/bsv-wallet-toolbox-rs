//! Sync rows: what a store's sync reader sends. Each test is one rule; the
//! rule is named in its doc line.
#![cfg(feature = "sqlite")]

use std::sync::Arc;

use bsv_wallet_toolbox_rs::storage::*;

mod sync_support;
use sync_support::*;

/// The reader answers every fetch for a store holding every entity, nullable
/// columns set and unset, and a completed transaction linked to its proof;
/// a backup of that store through the manager completes, twice, and the
/// backup's transaction is linked to the backup's own row of that proof.
#[tokio::test]
async fn the_reader_answers_for_a_transaction_linked_to_its_proof() {
    for (set, link) in [(true, false), (false, false), (true, true), (false, true)] {
        let s = store(SRC).await;
        let (u, _) = s.find_or_insert_user(ALICE).await.unwrap();
        seed_all(&s, u.user_id, 'a', set, link).await;
        for e in ENTITIES {
            let mut a = args_for(ALICE);
            a.offsets.retain(|o| o.name == e);
            let s2 = s.clone();
            let task = tokio::spawn(async move { s2.get_sync_chunk(a).await });
            let r = bounded("the reader's chunk", task).await;
            let verdict = match r {
                Ok(Ok(_)) => "ok".to_string(),
                Ok(Err(e)) => format!("ERR {e}"),
                Err(_) => "PANIC".to_string(),
            };
            if verdict != "ok" {
                println!("WITNESS A1 set={set} link={link} {e}: {verdict}");
            }
            assert_eq!(verdict, "ok", "{e} set={set} link={link}");
        }
    }

    let act = store(SRC).await;
    let bak = store(DST).await;
    let (u, _) = act.find_or_insert_user(ALICE).await.unwrap();
    let txid = seed_all(&act, u.user_id, 'a', true, true).await;
    let (bu, _) = bak.find_or_insert_user(ALICE).await.unwrap();
    bak.update_user_active_storage(bu.user_id, SRC)
        .await
        .unwrap();
    let mgr = Arc::new(bsv_wallet_toolbox_rs::managers::WalletStorageManager::new(
        ALICE.to_string(),
        Some(act.clone() as Arc<dyn MonitorStorage>),
        Some(vec![bak.clone() as Arc<dyn MonitorStorage>]),
    ));
    mgr.make_available().await.unwrap();
    for round in 1..=2 {
        let m = mgr.clone();
        let task = tokio::spawn(async move { m.update_backups().await });
        let r = bounded("update_backups", task).await;
        let verdict = match &r {
            Ok(Ok(_)) => "ok".to_string(),
            Ok(Err(e)) => format!("ERR {e}"),
            Err(_) => "PANIC".to_string(),
        };
        println!("WITNESS A1 update_backups round {round}: {verdict}");
        assert_eq!(verdict, "ok");
    }
    let linked = count(
        &bak,
        &format!(
            "SELECT COUNT(*) FROM transactions t JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id \
             WHERE t.txid = '{txid}' AND p.txid = '{txid}'"
        ),
    )
    .await;
    println!("WITNESS A1 backup transaction linked to its own proof row: {linked}");
    assert_eq!(linked, 1);
}

/// A linked transaction's proof travels as the proof's txid, which any
/// store can find its own row by; an unlinked one names none.
#[tokio::test]
async fn a_transactions_proof_link_travels_as_the_proofs_txid() {
    for link in [true, false] {
        let s = store(SRC).await;
        // A proof row ahead of the seeded one: an id is no txid's stand-in.
        hold(&s, &proof(0, 'f')).await;
        let (u, _) = s.find_or_insert_user(ALICE).await.unwrap();
        let txid = seed_all(&s, u.user_id, 'a', true, link).await;
        let mut args = args_for(ALICE);
        args.offsets.retain(|o| o.name == "transaction");
        let sent = s.get_sync_chunk(args).await.unwrap().transactions.unwrap();
        let links: Vec<Option<String>> = sent.into_iter().map(|t| t.proof_txid).collect();
        assert_eq!(links, vec![link.then_some(txid)], "link={link}");
    }
}
