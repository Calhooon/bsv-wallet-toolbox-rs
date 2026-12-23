//! Sync rows: what a store's sync reader sends, what its sync writer takes
//! from a chunk, and what the manager's sync checks and writes of the wallet's
//! user. Each test is one rule; the rule is named in its doc line.
#![cfg(feature = "sqlite")]

use std::sync::Arc;

use bsv_wallet_toolbox_rs::storage::entities::*;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::StorageSqlx;
use chrono::{Duration, Utc};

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
    backup.find_or_insert_user(ALICE).await.unwrap();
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

/// The manager's sync surface serves the manager's identity alone: a chunk
/// request or a chunk for another identity is refused.
#[tokio::test]
async fn the_manager_sync_surface_refuses_another_identity() {
    let act = store(SRC).await;
    act.find_or_insert_user(ALICE).await.unwrap();
    act.find_or_insert_user(BOB).await.unwrap();
    let mgr = bsv_wallet_toolbox_rs::managers::WalletStorageManager::new(
        ALICE.to_string(),
        Some(act.clone() as Arc<dyn MonitorStorage>),
        None,
    );
    mgr.make_available().await.unwrap();
    let read = mgr.get_sync_chunk(args_for(BOB)).await;
    let mut chunk = chunk_for(BOB);
    chunk.output_baskets = Some(vec![basket(1, "planted")]);
    let write = mgr.process_sync_chunk(args_for(BOB), chunk).await;
    let planted = count(
        &act,
        "SELECT COUNT(*) FROM output_baskets WHERE name = 'planted'",
    )
    .await;
    println!(
        "WITNESS C1 manager for alice, bob's chunk: read {:?} write {:?} rows {planted}",
        read.as_ref().map(|_| "ok").map_err(|e| e.to_string()),
        write.as_ref().map(|_| "ok").map_err(|e| e.to_string())
    );
    assert_eq!(refusal(&read), "Access denied: Identity key mismatch");
    assert_eq!(refusal(&write), "Access denied: Identity key mismatch");
    assert_eq!(planted, 0);
}

/// `set_active` writes each store's row of the wallet's user by that store's
/// own user id: a store that numbers its users differently switches the
/// wallet's user and leaves its other users' rows as they were.
#[tokio::test]
async fn set_active_writes_each_stores_own_user_row() {
    let a = store(SRC).await;
    let b = store(DST).await;
    a.find_or_insert_user(ALICE).await.unwrap();
    let (filler, _) = b.find_or_insert_user(BOB).await.unwrap();
    let nine = "9".repeat(64);
    b.update_user_active_storage(filler.user_id, &nine)
        .await
        .unwrap();
    let (bu, _) = b.find_or_insert_user(ALICE).await.unwrap();
    b.update_user_active_storage(bu.user_id, SRC).await.unwrap();
    let mgr = bsv_wallet_toolbox_rs::managers::WalletStorageManager::new(
        ALICE.to_string(),
        Some(a.clone() as Arc<dyn MonitorStorage>),
        Some(vec![b.clone() as Arc<dyn MonitorStorage>]),
    );
    mgr.make_available().await.unwrap();
    let r = mgr.set_active(DST).await;
    let rows = (
        active_storage_of(&b, ALICE).await,
        active_storage_of(&b, BOB).await,
        mgr.get_active_store().await.ok(),
    );
    println!(
        "WITNESS C3 set_active(B) with B's ids (bob {}, alice {}): {:?}; B rows (alice, bob), active = {rows:?}",
        filler.user_id,
        bu.user_id,
        r.as_ref().map(|_| "ok").map_err(|e| e.to_string())
    );
    assert!(r.is_ok());
    assert_eq!(
        rows,
        (Some(DST.to_string()), Some(nine), Some(DST.to_string()))
    );
}

/// Syncing from a reader keeps the wallet's active storage as the wallet
/// holds it: the reader's user row does not choose it.
#[tokio::test]
async fn sync_from_a_reader_keeps_the_active_storage() {
    let act = store(SRC).await;
    act.find_or_insert_user(ALICE).await.unwrap();
    let mgr = bsv_wallet_toolbox_rs::managers::WalletStorageManager::new(
        ALICE.to_string(),
        Some(act.clone() as Arc<dyn MonitorStorage>),
        None,
    );
    mgr.make_available().await.unwrap();
    let reader_key = "3".repeat(64);
    let reader = store(&reader_key).await;
    reader.find_or_insert_user(ALICE).await.unwrap();
    // The reader's row is the newer one.
    ::sqlx::query("UPDATE users SET updated_at = ?")
        .bind(chrono::Utc::now() + chrono::Duration::days(1))
        .execute(reader.writer())
        .await
        .unwrap();
    let r = mgr.sync_from_reader(ALICE, reader.clone()).await;
    let active = active_storage_of(&act, ALICE).await;
    println!(
        "WITNESS C2 sync_from_reader: {:?}; active storage now {active:?}",
        r.as_ref()
            .map(|r| (r.inserts, r.updates))
            .map_err(|e| e.to_string())
    );
    assert!(r.is_ok());
    assert_eq!(active, Some(SRC.to_string()));
}

/// A backup of a wallet to a fresh store completes: the manager makes the
/// store's user before any chunk.
#[tokio::test]
async fn a_backup_to_a_fresh_store_completes() {
    let act = store(SRC).await;
    let (u, _) = act.find_or_insert_user(ALICE).await.unwrap();
    seed_all(&act, u.user_id, 'a', true, true).await;
    let mgr = bsv_wallet_toolbox_rs::managers::WalletStorageManager::new(
        ALICE.to_string(),
        Some(act.clone() as Arc<dyn MonitorStorage>),
        None,
    );
    mgr.make_available().await.unwrap();
    let fresh = store(DST).await;
    let r = mgr.sync_to_writer(ALICE, fresh.clone()).await;
    let rows = count(&fresh, "SELECT COUNT(*) FROM transactions").await;
    println!(
        "WITNESS B2 sync_to_writer to a fresh store: {:?}; transactions rows {rows}",
        r.as_ref()
            .map(|r| (r.inserts, r.updates))
            .map_err(|e| e.to_string())
    );
    assert!(r.is_ok());
    assert_eq!(rows, 1);
}

/// One chunk, one transaction: a chunk whose transaction row fails leaves none
/// of the rows it wrote before it.
#[tokio::test]
async fn a_failing_chunk_leaves_none_of_its_rows() {
    let s = store(DST).await;
    let (bob, _) = s.find_or_insert_user(BOB).await.unwrap();
    s.find_or_insert_user(ALICE).await.unwrap();
    exec(
        &s,
        &format!(
            "INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,description,created_at,updated_at) \
             VALUES ({},'unproven','clash',0,0,'bob''s',datetime('now'),datetime('now'))",
            bob.user_id
        ),
    )
    .await;
    let mut chunk = chunk_for(ALICE);
    chunk.output_baskets = Some(vec![basket(7, "left-behind")]);
    chunk.transactions = Some(vec![transaction(9, "clash", None)]);
    let r = s.process_sync_chunk(args_for(ALICE), chunk).await;
    println!("WITNESS B20 refusal: {}", refusal(&r));
    // The chunk fails on its transaction row, after its basket row.
    assert!(
        refusal(&r).ends_with("UNIQUE constraint failed: transactions.reference"),
        "{r:?}"
    );
    let left = count(
        &s,
        "SELECT COUNT(*) FROM output_baskets WHERE name = 'left-behind'",
    )
    .await;
    let states = count(&s, "SELECT COUNT(*) FROM sync_states").await;
    println!("WITNESS B20 rows left by the failed chunk: baskets={left} sync_states={states}");
    assert_eq!((left, states), (0, 0));
}

/// Two rows of one chunk that claim one source id are refused, and nothing
/// of the chunk is written.
#[tokio::test]
async fn a_chunk_mapping_one_source_id_twice_is_refused() {
    let s = store(DST).await;
    s.find_or_insert_user(ALICE).await.unwrap();
    let mut chunk = chunk_for(ALICE);
    chunk.output_baskets = Some(vec![basket(5, "one"), basket(5, "two")]);
    let r = s.process_sync_chunk(args_for(ALICE), chunk).await;
    let rows = count(
        &s,
        "SELECT COUNT(*) FROM output_baskets WHERE name IN ('one','two')",
    )
    .await;
    println!(
        "WITNESS B22 chunk: {:?} rows={rows}",
        r.as_ref().map(|r| r.inserts).map_err(|e| e.to_string())
    );
    assert_eq!(
        refusal(&r),
        "Sync error: sync chunk outputBasket id 5 maps to local id 2 and 3"
    );
    assert_eq!(rows, 0);
}

/// The chunk's user row is merged for the chunk's user alone: a row naming
/// another user of the store, or an identity the store does not hold,
/// refuses the chunk, and no user row is written or made.
#[tokio::test]
async fn a_chunk_user_row_naming_another_user_is_refused() {
    let s = store(DST).await;
    s.find_or_insert_user(ALICE).await.unwrap();
    s.find_or_insert_user(BOB).await.unwrap();
    let mut alice_row = s.find_user(ALICE).await.unwrap().unwrap();
    alice_row.active_storage = Some("f".repeat(64));
    alice_row.updated_at = Utc::now() + Duration::days(1);
    let mut chunk = chunk_for(BOB);
    chunk.user = Some(alice_row.clone());
    let named = s.process_sync_chunk(args_for(BOB), chunk).await;
    let mut stranger = alice_row;
    stranger.identity_key = format!("03{}", "c".repeat(64));
    let mut chunk = chunk_for(BOB);
    chunk.user = Some(stranger);
    let unknown = s.process_sync_chunk(args_for(BOB), chunk).await;
    let actives = (
        active_storage_of(&s, ALICE).await,
        active_storage_of(&s, BOB).await,
    );
    let users = count(&s, "SELECT COUNT(*) FROM users").await;
    let text = |r: &bsv_wallet_toolbox_rs::Result<ProcessSyncChunkResult>| match r {
        Ok(r) => format!("Ok({}, {})", r.inserts, r.updates),
        Err(e) => e.to_string(),
    };
    println!(
        "WITNESS B1 chunk for bob naming alice: {}; naming an unknown identity: {}; active storage (alice, bob) = {actives:?}; users {users}",
        text(&named),
        text(&unknown)
    );
    let refusal = "Sync error: sync chunk user row names an identity other than the chunk's";
    assert_eq!(text(&named), refusal);
    assert_eq!(text(&unknown), refusal);
    assert_eq!(actives, (Some(DST.to_string()), Some(DST.to_string())));
    assert_eq!(users, 2);
}

/// A chunk never creates its user: a chunk for a user the store does not
/// hold is refused and the store holds no user after it.
#[tokio::test]
async fn a_chunk_for_an_unknown_user_is_refused() {
    let s = store(DST).await;
    let r = s
        .process_sync_chunk(args_for(ALICE), chunk_for(ALICE))
        .await;
    let users = count(&s, "SELECT COUNT(*) FROM users").await;
    println!(
        "WITNESS B2 empty chunk for an unknown user: {:?}; users rows {users}",
        r.as_ref().map(|r| r.done).map_err(|e| e.to_string())
    );
    assert_eq!(refusal(&r), format!("User not found: {ALICE}"));
    assert_eq!(users, 0);
}

/// An output naming a basket the chunk does not map refuses the chunk; none
/// of the chunk is written.
#[tokio::test]
async fn an_output_naming_an_unmapped_basket_is_refused() {
    let s = store(DST).await;
    s.find_or_insert_user(ALICE).await.unwrap();
    let t = "a".repeat(64);
    let mut out = output_row(9, 5, &t);
    out.basket_id = Some(77);
    let mut chunk = chunk_for(ALICE);
    chunk.transactions = Some(vec![transaction(5, "r1", Some(&t))]);
    chunk.outputs = Some(vec![out]);
    let r = s.process_sync_chunk(args_for(ALICE), chunk).await;
    let rows = count(&s, "SELECT COUNT(*) FROM outputs").await;
    println!(
        "WITNESS B15 output in an unmapped basket: {:?}; outputs rows {rows}",
        r.as_ref().map(|_| "ok").map_err(|e| e.to_string())
    );
    assert_eq!(
        refusal(&r),
        "Sync error: sync chunk output 9 names basket 77, which the chunk does not map"
    );
    assert_eq!(rows, 0);
}

/// A chunk whose source storage key, destination storage key or user
/// identity key differs from its request's is refused and writes nothing.
#[tokio::test]
async fn a_chunk_bound_to_another_request_is_refused() {
    let text = "Sync error: The chunk parameter must be bound to this sync source, destination and wallet identity";
    let nine = "9".repeat(64);
    let mut answers = Vec::new();
    for field in ["from", "to", "user"] {
        let s = store(DST).await;
        s.find_or_insert_user(ALICE).await.unwrap();
        let mut chunk = chunk_for(ALICE);
        match field {
            "from" => chunk.from_storage_identity_key = nine.clone(),
            "to" => chunk.to_storage_identity_key = nine.clone(),
            _ => chunk.user_identity_key = BOB.to_string(),
        }
        chunk.output_baskets = Some(vec![basket(1, "planted")]);
        let r = s.process_sync_chunk(args_for(ALICE), chunk).await;
        let planted = count(
            &s,
            "SELECT COUNT(*) FROM output_baskets WHERE name = 'planted'",
        )
        .await;
        answers.push((field, refusal(&r), planted));
    }
    println!("WITNESS M5 a chunk bound to another request: {answers:?}");
    for (field, answer, planted) in answers {
        assert_eq!(answer, text, "{field}");
        assert_eq!(planted, 0, "{field}");
    }
}

/// A transaction's and a request's proof link name the proof of the row's
/// own txid, by the id this store gave it; a link to a proof this store does
/// not hold is stored empty.
#[tokio::test]
async fn a_proof_link_is_mapped_through_the_chunks_proof_rows() {
    let s = store(DST).await;
    s.find_or_insert_user(ALICE).await.unwrap();
    // Another transaction's proof takes local id 1 ahead of the chunk's.
    hold(&s, &proof(0, 'c')).await;
    let mined = proof(7, 'd');
    let pending = proof(99, 'f').txid;
    let mut chunk = chunk_for(ALICE);
    chunk.proven_txs = Some(vec![mined.clone()]);
    chunk.proven_tx_reqs = Some(vec![
        request(3, &mined.txid, Some(7)),
        request(4, &pending, Some(99)),
    ]);
    let mut t_mined = transaction(5, "r-mined", Some(&mined.txid));
    t_mined.proof_txid = Some(mined.txid.clone());
    let mut t_numbered = transaction(6, "r-numbered", Some(&pending));
    t_numbered.proof_txid = Some("1".to_string());
    chunk.transactions = Some(vec![t_mined, t_numbered]);
    let r = s.process_sync_chunk(args_for(ALICE), chunk).await;
    assert_eq!(refusal(&r), "ok");
    let links = (
        stored_link(&s, "proven_tx_reqs", &mined.txid).await,
        stored_link(&s, "proven_tx_reqs", &pending).await,
        stored_link(&s, "transactions", &mined.txid).await,
        stored_link(&s, "transactions", &pending).await,
    );
    let own = Some(mined.txid);
    assert_eq!(links, (own.clone(), None, own, None));
}

/// A transaction's proof is the proof of its own txid: a row whose link names
/// another transaction's proof is linked to its own where this store holds
/// it, and to none, `unproven`, where it does not.
#[tokio::test]
async fn a_proof_link_naming_another_txid_is_the_rows_own_or_none() {
    let s = store(DST).await;
    s.find_or_insert_user(ALICE).await.unwrap();
    let other = proof(0, 'c');
    let own = proof(0, 'd');
    hold(&s, &other).await;
    hold(&s, &own).await;
    let bare = proof(0, 'f').txid;
    let mut chunk = chunk_for(ALICE);
    chunk.transactions = Some(
        [(5, "r-own", &own.txid), (6, "r-bare", &bare)]
            .map(|(id, reference, txid)| {
                let mut t = transaction(id, reference, Some(txid));
                t.status = TransactionStatus::Completed;
                t.proof_txid = Some(other.txid.clone());
                t
            })
            .to_vec(),
    );
    let r = s.process_sync_chunk(args_for(ALICE), chunk).await;
    assert_eq!(refusal(&r), "ok");
    let stored = [&own.txid, &bare].map(|txid| {
        let s = s.clone();
        let txid = txid.clone();
        async move {
            let status: String =
                ::sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
                    .bind(&txid)
                    .fetch_one(s.pool())
                    .await
                    .unwrap();
            (stored_link(&s, "transactions", &txid).await, status)
        }
    });
    let [own_row, bare_row] = stored;
    assert_eq!(own_row.await, (Some(own.txid), "completed".to_string()));
    assert_eq!(bare_row.await, (None, "unproven".to_string()));
}

/// Every row of every table of the store, as text.
async fn every_row(s: &StorageSqlx) -> Vec<String> {
    let tables: Vec<String> =
        ::sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .fetch_all(s.pool())
            .await
            .unwrap();
    let mut rows = Vec::new();
    for table in tables {
        let columns: Vec<String> = ::sqlx::query_scalar(
            "SELECT 'quote(\"' || name || '\")' FROM pragma_table_info(?) ORDER BY cid",
        )
        .bind(&table)
        .fetch_all(s.pool())
        .await
        .unwrap();
        let sql = format!(
            "SELECT '{table}: ' || {} FROM \"{table}\" ORDER BY rowid",
            columns.join(" || ',' || ")
        );
        let held: Vec<String> = ::sqlx::query_scalar(::sqlx::AssertSqlSafe(sql))
            .fetch_all(s.pool())
            .await
            .unwrap();
        rows.extend(held);
    }
    rows
}

/// A chunk of every entity whose last row fails leaves every table as it
/// was, its sync state and id map with them; sent again it is stored whole.
#[tokio::test]
async fn a_chunk_whose_last_row_fails_leaves_every_table_as_it_was() {
    let src = store(SRC).await;
    let (u, _) = src.find_or_insert_user(ALICE).await.unwrap();
    seed_all(&src, u.user_id, 'a', true, true).await;
    let mut chunk = src.get_sync_chunk(args_for(ALICE)).await.unwrap();
    for e in ENTITIES {
        assert!(rows_of(&chunk, e) > 0, "{e}");
    }
    let dst = store(DST).await;
    dst.find_or_insert_user(ALICE).await.unwrap();
    if let Some(user) = &mut chunk.user {
        user.active_storage = Some("f".repeat(64));
        user.updated_at = Utc::now() + Duration::days(1);
    }
    exec(&dst, "CREATE TRIGGER late BEFORE INSERT ON proven_tx_reqs BEGIN SELECT RAISE(ABORT, 'the last row'); END").await;
    let before = every_row(&dst).await;
    let r = dst.process_sync_chunk(args_for(ALICE), chunk.clone()).await;
    assert!(refusal(&r).ends_with("the last row"), "{r:?}");
    assert_eq!(every_row(&dst).await, before);

    exec(&dst, "DROP TRIGGER late").await;
    let r = dst.process_sync_chunk(args_for(ALICE), chunk).await;
    assert_eq!(refusal(&r), "ok");
    for table in ["proven_tx_reqs", "outputs", "commissions"] {
        assert_eq!(
            count(&dst, &format!("SELECT COUNT(*) FROM {table}")).await,
            1
        );
    }
}

/// One whole sync by the served road: each chunk is a `process_sync_chunk`
/// of its own, one row a chunk, as a remote peer calls it.
async fn served(src: &StorageSqlx, dst: &StorageSqlx) -> bsv_wallet_toolbox_rs::Result<()> {
    let mut args = args_for(ALICE);
    args.max_items = 1;
    loop {
        let chunk = src.get_sync_chunk(args.clone()).await?;
        let sent = args.clone();
        for o in &mut args.offsets {
            o.offset += rows_of(&chunk, &o.name);
        }
        if dst.process_sync_chunk(sent, chunk).await?.done {
            return Ok(());
        }
    }
}

/// The rows of `s` that name another row, each by what it names: an output
/// its basket and its spender, a label map, a tag map, a certificate field
/// and a commission their parents, a request the transactions of `notify`.
async fn links(s: &StorageSqlx) -> Vec<String> {
    let mut all = Vec::new();
    for sql in [
        "SELECT 'basket ' || b.name FROM outputs o JOIN output_baskets b USING (basket_id)",
        "SELECT 'spender ' || t.reference FROM outputs o JOIN transactions t ON t.transaction_id = o.spent_by",
        "SELECT 'label ' || l.label || ' ' || t.reference FROM tx_labels_map m JOIN tx_labels l USING (tx_label_id) JOIN transactions t USING (transaction_id)",
        "SELECT 'tag ' || g.tag || ' ' || o.txid FROM output_tags_map m JOIN output_tags g USING (output_tag_id) JOIN outputs o USING (output_id)",
        "SELECT 'field ' || c.type FROM certificate_fields f JOIN certificates c USING (certificate_id)",
        "SELECT 'commission ' || t.reference FROM commissions c JOIN transactions t USING (transaction_id)",
        "SELECT 'notify ' || t.reference FROM proven_tx_reqs r JOIN json_each(r.notify, '$.transactionIds') j JOIN transactions t ON t.transaction_id = j.value",
    ] {
        let mut rows: Vec<String> = ::sqlx::query_scalar(sql).fetch_all(s.pool()).await.unwrap();
        rows.sort();
        all.extend(rows);
    }
    all
}

/// Alice's rows of every entity for each of `tags`, each request naming its
/// transaction, in a store whose ids start past `skip` other rows.
async fn seeded(sik: &str, tags: &[char], skip: usize) -> Arc<StorageSqlx> {
    let s = store(sik).await;
    let (u, _) = s.find_or_insert_user(ALICE).await.unwrap();
    for i in 0..skip {
        exec(
            &s,
            &format!(
                "INSERT INTO output_baskets (user_id,name) VALUES ({},'skip{i}')",
                u.user_id
            ),
        )
        .await;
        exec(&s, &format!("INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,description) VALUES ({},'failed','skip{i}',0,0,'skipped')", u.user_id)).await;
    }
    for tag in tags {
        let txid = seed_all(&s, u.user_id, *tag, true, true).await;
        exec(&s, &format!("UPDATE proven_tx_reqs SET notify = (SELECT '{{\"transactionIds\":[' || transaction_id || ']}}' FROM transactions WHERE txid = '{txid}') WHERE txid = '{txid}'")).await;
    }
    s
}

/// A chunk names rows an earlier chunk brought: by the served road each finds
/// the row this store made of it.
#[tokio::test]
async fn a_served_chunk_finds_what_an_earlier_one_mapped() {
    let src = seeded(SRC, &['a', 'b'], 3).await;
    let dst = store(DST).await;
    dst.find_or_insert_user(ALICE).await.unwrap();
    assert_eq!(refusal(&served(&src, &dst).await), "ok");
    let expected = links(&src).await;
    assert_eq!(expected.len(), 14);
    assert_eq!(links(&dst).await, expected);
}

/// An output of a later chunk names its spender and its basket from an
/// earlier one.
#[tokio::test]
async fn a_spender_and_a_basket_from_an_earlier_chunk_are_linked() {
    let s = store(DST).await;
    s.find_or_insert_user(ALICE).await.unwrap();
    let (funding, spending) = ("a".repeat(64), "b".repeat(64));
    let mut first = chunk_for(ALICE);
    first.output_baskets = Some(vec![basket(70, "savings")]);
    first.transactions = Some(vec![
        transaction(50, "r-funding", Some(&funding)),
        transaction(51, "r-spending", Some(&spending)),
    ]);
    let r = s.process_sync_chunk(args_for(ALICE), first).await;
    assert_eq!(refusal(&r), "ok");
    let mut out = output_row(90, 50, &funding);
    out.basket_id = Some(70);
    out.spent_by = Some(51);
    out.spendable = false;
    let mut second = chunk_for(ALICE);
    second.outputs = Some(vec![out]);
    let mut args = args_for(ALICE);
    for o in &mut args.offsets {
        o.offset = match o.name.as_str() {
            "outputBasket" => 1,
            "transaction" => 2,
            _ => 0,
        };
    }
    let r = s.process_sync_chunk(args, second).await;
    assert_eq!(refusal(&r), "ok");
    assert_eq!(links(&s).await, ["basket savings", "spender r-spending"]);
}

/// A sync that starts over starts with no ids: a source rebuilt under its
/// own key, its rows under other ids, is not refused for what the last run
/// mapped.
#[tokio::test]
async fn a_new_run_is_not_refused_for_what_an_old_one_mapped() {
    let dst = store(DST).await;
    dst.find_or_insert_user(ALICE).await.unwrap();
    let src = seeded(SRC, &['a', 'b'], 0).await;
    assert_eq!(refusal(&served(&src, &dst).await), "ok");
    let rebuilt = seeded(SRC, &['b', 'a'], 2).await;
    assert_eq!(refusal(&served(&rebuilt, &dst).await), "ok");
    assert_eq!(links(&dst).await, links(&rebuilt).await);
}

/// The stored map reads as the reference's sync state does: a peer that
/// takes its next offsets from the counts there reaches the end, and the
/// counts are 0 again after it.
#[tokio::test]
async fn a_peer_that_reads_its_offsets_from_the_stored_map_reaches_the_end() {
    let src = seeded(SRC, &['a', 'b'], 1).await;
    let dst = store(DST).await;
    let (u, _) = dst.find_or_insert_user(ALICE).await.unwrap();
    let auth = AuthId::with_user_id(ALICE, u.user_id);
    dst.find_or_insert_sync_state(&auth, SRC, "peer")
        .await
        .unwrap();
    let mut chunks = 0;
    loop {
        let (state, _) = dst
            .find_or_insert_sync_state(&auth, SRC, "peer")
            .await
            .unwrap();
        let map: serde_json::Value = serde_json::from_str(&state.sync_map).unwrap();
        let mut args = args_for(ALICE);
        args.max_items = 5;
        if state.sync_map != "{}" {
            for o in &mut args.offsets {
                let entity = &map[&o.name];
                assert_eq!(entity["entityName"], o.name.as_str());
                assert!(entity["idMap"].is_object(), "{}", o.name);
                o.offset = entity["count"].as_u64().unwrap() as u32;
            }
        }
        let start = args.offsets.iter().all(|o| o.offset == 0);
        assert_eq!(start, chunks == 0, "the counts after chunk {chunks}");
        let chunk = src.get_sync_chunk(args.clone()).await.unwrap();
        if dst.process_sync_chunk(args, chunk).await.unwrap().done {
            break;
        }
        chunks += 1;
    }
    assert!(chunks > 3, "{chunks}");
    assert_eq!(links(&dst).await, links(&src).await);
    let left = count(
        &dst,
        "SELECT SUM(e.value ->> 'count') FROM sync_states s, json_each(s.sync_map) e",
    )
    .await;
    assert_eq!(left, 0);
}

/// A request's word that another write sets while a chunk waits for the
/// writer stands: the chunk compares its row with the one stored when it
/// writes.
#[tokio::test]
async fn a_word_written_while_a_chunk_waits_for_the_writer_stands() {
    let dir = tempfile::tempdir().unwrap();
    let s = StorageSqlx::open(dir.path().join("w.db").to_str().unwrap())
        .await
        .unwrap();
    s.migrate("rows", DST).await.unwrap();
    s.make_available().await.unwrap();
    let (u, _) = s.find_or_insert_user(ALICE).await.unwrap();
    let auth = AuthId::with_user_id(ALICE, u.user_id);
    s.find_or_insert_sync_state(&auth, SRC, "sync")
        .await
        .unwrap();
    let txid = proof(0, 'a').txid;
    let mut held = chunk_for(ALICE);
    held.proven_tx_reqs = Some(vec![request(3, &txid, None)]);
    s.process_sync_chunk(args_for(ALICE), held).await.unwrap();

    let mut newer = request(3, &txid, None);
    newer.status = ProvenTxReqStatus::Unsent;
    newer.updated_at = at(1);
    let mut chunk = chunk_for(ALICE);
    chunk.proven_tx_reqs = Some(vec![newer]);
    let mut write = s.write_tx().await.unwrap();
    let waiting = tokio::spawn({
        let s = s.clone();
        async move { s.process_sync_chunk(args_for(ALICE), chunk).await }
    });
    // Time for the chunk to reach the writer this test holds. A chunk that
    // is not there yet reads the row later still, so the answer below does
    // not turn on the wait.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    ::sqlx::query(
        "UPDATE proven_tx_reqs SET status = 'doubleSpend', updated_at = ? WHERE txid = ?",
    )
    .bind(at(2))
    .bind(&txid)
    .execute(&mut *write)
    .await
    .unwrap();
    write.commit().await.unwrap();
    let r = bounded("the waiting chunk", waiting).await.unwrap();
    assert_eq!(refusal(&r), "ok");
    assert_eq!(req_row(&s, &txid).await.0, "doubleSpend");
}

/// A block hash travels in lower case, whatever case it is held in.
#[tokio::test]
async fn a_held_block_hash_travels_in_lower_case() {
    let s = store(SRC).await;
    let (u, _) = s.find_or_insert_user(ALICE).await.unwrap();
    seed_all(&s, u.user_id, 'a', true, true).await;
    exec(&s, "UPDATE proven_txs SET block_hash = upper(block_hash)").await;
    let chunk = s.get_sync_chunk(args_for(ALICE)).await.unwrap();
    assert_eq!(chunk.proven_txs.unwrap()[0].block_hash, "e".repeat(64));
}
