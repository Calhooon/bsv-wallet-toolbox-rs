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

/// A user's chunk carries the proofs and the requests of that user's
/// transactions alone (the reference reads them through the user's
/// transactions).
#[tokio::test]
async fn a_chunk_carries_only_its_users_proofs_and_requests() {
    let s = store(SRC).await;
    let (a, _) = s.find_or_insert_user(ALICE).await.unwrap();
    let (b, _) = s.find_or_insert_user(BOB).await.unwrap();
    let alice_txid = seed_all(&s, a.user_id, 'a', true, true).await;
    seed_all(&s, b.user_id, 'b', true, true).await;
    let mut args = args_for(ALICE);
    args.offsets
        .retain(|o| o.name == "provenTx" || o.name == "provenTxReq");
    let chunk = s.get_sync_chunk(args).await.unwrap();
    let proofs: Vec<String> = chunk
        .proven_txs
        .unwrap_or_default()
        .into_iter()
        .map(|p| p.txid)
        .collect();
    let reqs: Vec<String> = chunk
        .proven_tx_reqs
        .unwrap_or_default()
        .into_iter()
        .map(|r| r.txid)
        .collect();
    println!("WITNESS A2/A3 alice's chunk: proofs={proofs:?} requests={reqs:?}");
    assert_eq!((proofs, reqs), (vec![alice_txid.clone()], vec![alice_txid]));
}

/// A transaction two users hold: its one proof and its one request are in
/// each user's chunk.
#[tokio::test]
async fn a_transaction_two_users_hold_sends_its_proof_and_request_to_each() {
    let s = store(SRC).await;
    let (a, _) = s.find_or_insert_user(ALICE).await.unwrap();
    let (b, _) = s.find_or_insert_user(BOB).await.unwrap();
    let txid = seed_all(&s, a.user_id, 'a', true, true).await;
    exec(&s, &format!("INSERT INTO transactions (user_id,proven_tx_id,status,reference,is_outgoing,description,txid) SELECT {},proven_tx_id,status,'bobs',0,'desc',txid FROM transactions WHERE txid = '{txid}'", b.user_id)).await;
    for identity in [ALICE, BOB] {
        let chunk = s.get_sync_chunk(args_for(identity)).await.unwrap();
        let proofs = chunk.proven_txs.unwrap_or_default();
        let reqs = chunk.proven_tx_reqs.unwrap_or_default();
        assert_eq!((proofs.len(), reqs.len()), (1, 1), "{identity}");
        assert_eq!((&proofs[0].txid, &reqs[0].txid), (&txid, &txid));
    }
}

/// How many rows of `entity` the chunk carries.
fn rows_of(chunk: &SyncChunk, entity: &str) -> u32 {
    fn n<T>(rows: &Option<Vec<T>>) -> u32 {
        rows.as_ref().map_or(0, |r| r.len() as u32)
    }
    match entity {
        "provenTx" => n(&chunk.proven_txs),
        "outputBasket" => n(&chunk.output_baskets),
        "outputTag" => n(&chunk.output_tags),
        "txLabel" => n(&chunk.tx_labels),
        "transaction" => n(&chunk.transactions),
        "output" => n(&chunk.outputs),
        "txLabelMap" => n(&chunk.tx_label_maps),
        "outputTagMap" => n(&chunk.output_tag_maps),
        "certificate" => n(&chunk.certificates),
        "certificateField" => n(&chunk.certificate_fields),
        "commission" => n(&chunk.commissions),
        "provenTxReq" => n(&chunk.proven_tx_reqs),
        other => panic!("no entity {other}"),
    }
}

/// Every chunk of a whole sync of Alice's rows, one row a chunk, the
/// offsets asked in the order `names` gives.
async fn drained(s: &StorageSqlx, names: &[&str]) -> Vec<SyncChunk> {
    let mut args = args_for(ALICE);
    args.max_items = 1;
    args.offsets = names
        .iter()
        .map(|n| SyncOffset {
            name: n.to_string(),
            offset: 0,
        })
        .collect();
    let mut chunks = Vec::new();
    loop {
        let chunk = s.get_sync_chunk(args.clone()).await.unwrap();
        let mut rows = 0;
        for o in &mut args.offsets {
            let sent = rows_of(&chunk, &o.name);
            o.offset += sent;
            rows += sent;
        }
        if rows == 0 {
            return chunks;
        }
        chunks.push(chunk);
    }
}

/// The rows travel in the reference's order, proofs first and requests
/// last, whatever order the caller lists the offsets in.
#[tokio::test]
async fn the_rows_travel_in_the_references_order() {
    let s = store(SRC).await;
    let (u, _) = s.find_or_insert_user(ALICE).await.unwrap();
    seed_all(&s, u.user_id, 'a', true, true).await;
    let mut reversed = ENTITIES;
    reversed.reverse();
    for names in [ENTITIES, reversed] {
        let sent: Vec<&str> = drained(&s, &names)
            .await
            .iter()
            .flat_map(|c| ENTITIES.into_iter().filter(|e| rows_of(c, e) > 0))
            .collect();
        // The store holds one more basket than the seeded one: the default.
        let mut expected = ENTITIES.to_vec();
        expected.insert(1, "outputBasket");
        assert_eq!(sent, expected);
    }
}

/// A request names its transactions by id (`notify`): in a sync of several
/// chunks each of them has been sent by the time the request is.
#[tokio::test]
async fn a_requests_notify_ids_name_transactions_already_sent() {
    let s = store(SRC).await;
    let (u, _) = s.find_or_insert_user(ALICE).await.unwrap();
    for tag in ['a', 'b', 'c'] {
        let txid = seed_all(&s, u.user_id, tag, true, true).await;
        exec(&s, &format!("UPDATE proven_tx_reqs SET notify = (SELECT '{{\"transactionIds\":[' || transaction_id || ']}}' FROM transactions WHERE txid = '{txid}') WHERE txid = '{txid}'")).await;
    }
    let mut sent = std::collections::HashSet::new();
    let mut named = 0;
    for chunk in drained(&s, &ENTITIES).await {
        for t in chunk.transactions.unwrap_or_default() {
            sent.insert(t.transaction_id);
        }
        for r in chunk.proven_tx_reqs.unwrap_or_default() {
            let notify: serde_json::Value = serde_json::from_str(&r.notify).unwrap();
            for id in notify["transactionIds"].as_array().unwrap() {
                named += 1;
                assert!(
                    sent.contains(&id.as_i64().unwrap()),
                    "request of {} names transaction {id}, not sent yet",
                    r.txid
                );
            }
        }
    }
    assert_eq!(named, 3);
}

/// A held proof row whose block hash is not 64 hexadecimal characters (a
/// provider's, stored by an earlier release) travels with an empty block
/// hash, so a backup of its store completes.
#[tokio::test]
async fn a_held_block_hash_that_is_not_hex_travels_empty() {
    let act = store(SRC).await;
    let (u, _) = act.find_or_insert_user(ALICE).await.unwrap();
    let txid = seed_all(&act, u.user_id, 'a', true, true).await;
    exec(
        &act,
        "UPDATE proven_txs SET block_hash = 'not-a-block-hash'",
    )
    .await;
    let backup = store(DST).await;
    let mgr = bsv_wallet_toolbox_rs::managers::WalletStorageManager::new(
        ALICE.to_string(),
        Some(act.clone() as Arc<dyn MonitorStorage>),
        None,
    );
    mgr.make_available().await.unwrap();
    let r = mgr.sync_to_writer(ALICE, backup.clone()).await;
    let stored: Vec<String> =
        ::sqlx::query_scalar("SELECT block_hash FROM proven_txs WHERE txid = ?")
            .bind(&txid)
            .fetch_all(backup.pool())
            .await
            .unwrap();
    println!(
        "WITNESS 9 held block hash not hex: backup {}; stored {stored:?}",
        refusal(&r)
    );
    assert_eq!(refusal(&r), "ok");
    assert_eq!(stored, vec![String::new()]);
}
