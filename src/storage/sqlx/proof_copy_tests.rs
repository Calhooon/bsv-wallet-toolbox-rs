//! ONE READ of "the copy that hashes" (`proven_txs::hashing_copy_on`) for
//! the proof-row funnel and the proof pass: a held proof row whose own copy
//! is not its transaction's takes the copy that is when a proof is stored,
//! and the proof pass leaves a request out only where that same read's
//! copy is 64 bytes long, never by the request's own copy alone.

use std::sync::Arc;

use bsv_rs::transaction::MockChainTracker;
use chrono::Utc;

use super::reorg_tests::{
    insert_proven, insert_req, open_gate, seed_completed_tx, seed_user, storage,
};
use super::StorageSqlx;
use crate::proof_leaf::{honest_path, tx_of_len, txid_of};
use crate::services::mock::MockWalletServices;
use crate::storage::{MonitorStorage, ProofIngestOutcome, WalletStorageProvider};

const HEIGHT: u32 = 900;

async fn proof_row_bytes(s: &StorageSqlx, txid: &str) -> Vec<u8> {
    sqlx::query_scalar("SELECT raw_tx FROM proven_txs WHERE txid = ?")
        .bind(txid)
        .fetch_one(s.pool())
        .await
        .unwrap()
}

/// A proof row of `txid` holding another transaction's bytes, beside a
/// transaction row holding its own: a new proof at another block is
/// stored, and the row's bytes are the transaction's.
#[tokio::test]
async fn a_proof_row_whose_bytes_do_not_hash_takes_the_copy_that_does() {
    let s = storage().await;
    let raw = tx_of_len(65, 0x42);
    let txid = txid_of(&raw);
    let (old_path, _) = honest_path(&txid, HEIGHT - 1);
    let (path, root) = honest_path(&txid, HEIGHT);
    let (user_id, _) = seed_user(&s).await;
    let wrong = tx_of_len(65, 0x43);
    let proven = insert_proven(
        &s,
        &txid,
        HEIGHT - 1,
        &"d".repeat(64),
        &wrong,
        &old_path.to_binary().unwrap(),
    )
    .await;
    seed_completed_tx(&s, user_id, &txid, Some(proven), Some(&raw)).await;
    open_gate(&s, HEIGHT).await;
    let mut tracker = MockChainTracker::new(HEIGHT + 6);
    tracker.add_root(HEIGHT, root);
    s.set_chain_tracker(Arc::new(tracker)).await;
    let out = s
        .ingest_merkle_proof(
            &txid,
            &path.to_binary().unwrap(),
            HEIGHT,
            &"c".repeat(64),
            None,
        )
        .await
        .unwrap();
    println!("CELL heal: outcome {out:?}");
    assert!(matches!(out, ProofIngestOutcome::Ingested(_)), "{out:?}");
    assert_eq!(proof_row_bytes(&s, &txid).await, raw, "the row healed");
    let height: i64 = sqlx::query_scalar("SELECT height FROM proven_txs WHERE txid = ?")
        .bind(&txid)
        .fetch_one(s.pool())
        .await
        .unwrap();
    assert_eq!(height, i64::from(HEIGHT), "re-anchored by the new proof");
    // The funnel words the root it stores, with no header's root given, as
    // the path computes it: lower-case hex in display order, the word the
    // sync door of another store compares as bytes.
    let worded: String = sqlx::query_scalar("SELECT merkle_root FROM proven_txs WHERE txid = ?")
        .bind(&txid)
        .fetch_one(s.pool())
        .await
        .unwrap();
    assert_eq!(
        worded,
        path.compute_root(Some(crate::tid(&txid)))
            .unwrap()
            .to_string()
    );
}

/// A request of `txid` holding `req_raw` beside a transaction row holding
/// `tx_raw`, an unproven row: how many times the proof pass asks a source
/// about it in one pass (the triage ask ahead of a path), and whether it
/// left the note.
async fn asked(req_raw: &[u8], tx_raw: &[u8], txid: &str) -> (usize, bool) {
    let s = storage().await;
    let (user_id, _) = seed_user(&s).await;
    insert_req(&s, txid, req_raw, "unmined", 0, None, Utc::now()).await;
    let row = seed_completed_tx(&s, user_id, txid, None, Some(tx_raw)).await;
    sqlx::query("UPDATE transactions SET status = 'unproven' WHERE transaction_id = ?")
        .bind(row)
        .execute(s.writer())
        .await
        .unwrap();
    open_gate(&s, HEIGHT).await;
    s.set_chain_tracker(Arc::new(MockChainTracker::new(HEIGHT + 6)))
        .await;
    let services = Arc::new(MockWalletServices::new());
    s.set_services(services.clone());
    s.synchronize_transaction_statuses().await.unwrap();
    let history: String = sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_one(s.pool())
        .await
        .unwrap();
    (
        services.call_count("get_status_for_txids"),
        history.contains("pathProvesNothing"),
    )
}

#[tokio::test]
async fn a_request_whose_own_copy_is_64_bytes_of_filler_is_asked() {
    let raw = tx_of_len(65, 0x42);
    let txid = txid_of(&raw);
    let answer = asked(&[0xab; 64], &raw, &txid).await;
    println!("CELL request filler, transaction real: {answer:?}");
    assert_eq!(answer, (1, false));
}

#[tokio::test]
async fn a_request_whose_transaction_row_is_filler_is_asked() {
    let raw = tx_of_len(65, 0x42);
    let txid = txid_of(&raw);
    let answer = asked(&raw, &[0xab; 64], &txid).await;
    println!("CELL request real, transaction filler: {answer:?}");
    assert_eq!(answer, (1, false));
}

#[tokio::test]
async fn a_real_64_byte_transaction_in_both_copies_is_left_out_with_the_note() {
    let raw = tx_of_len(64, 0x42);
    let txid = txid_of(&raw);
    let answer = asked(&raw, &raw, &txid).await;
    println!("CELL both real 64: {answer:?}");
    assert_eq!(answer, (0, true));
}

/// A store whose proof row, request and action of one transaction each spell
/// its txid their own way, `own` the one that holds its bytes; the two others
/// hold another transaction's.
async fn spelled(own: &str) -> (StorageSqlx, String, Vec<u8>) {
    let s = storage().await;
    let (raw, wrong) = (tx_of_len(65, 0x42), tx_of_len(65, 0x43));
    let txid = txid_of(&raw);
    let of = |table: &str| if table == own { &raw } else { &wrong };
    let upper = txid.to_uppercase();
    let (path, _) = honest_path(&txid, HEIGHT);
    let path = path.to_binary().unwrap();
    let block = "d".repeat(64);
    insert_proven(&s, &upper, HEIGHT, &block, of("proven_txs"), &path).await;
    let request = of("proven_tx_reqs");
    insert_req(&s, &upper, request, "unmined", 0, None, Utc::now()).await;
    let (user_id, _) = seed_user(&s).await;
    seed_completed_tx(&s, user_id, &upper, None, Some(of("transactions"))).await;
    (s, txid, raw)
}

/// The copy that hashes to a txid is found whichever way the row that holds it
/// spells the txid, and whichever way it is asked.
#[tokio::test]
async fn the_copy_that_hashes_is_found_whichever_way_its_row_spells_the_txid() {
    for own in ["proven_txs", "proven_tx_reqs", "transactions"] {
        let (s, txid, raw) = spelled(own).await;
        let mut conn = s.pool().acquire().await.unwrap();
        for asked in [txid.clone(), txid.to_uppercase()] {
            let copy = super::storage_sqlx::hashing_copy_on(&mut conn, &asked, None).await;
            let copy = copy
                .unwrap()
                .unwrap_or_else(|| panic!("{own}, asked {asked}"));
            assert_eq!(copy.raw_tx, raw, "{own}");
            // The row asked by its own spelling is the one to heal.
            let heals = own != "proven_txs" && asked != txid;
            assert_eq!(copy.heals_proof_row, heals, "{own}, asked {asked}");
        }
    }
}

/// So is the transaction an input is read from.
#[tokio::test]
async fn the_held_transaction_is_found_whichever_way_its_row_spells_the_txid() {
    for own in ["proven_txs", "proven_tx_reqs", "transactions"] {
        let s = storage().await;
        let mut raw = tx_of_len(65, 0x42);
        raw[5..37].copy_from_slice(&[0x11; 32]);
        let txid = txid_of(&raw);
        let (user_id, _) = seed_user(&s).await;
        let upper = txid.to_uppercase();
        match own {
            "proven_txs" => {
                let (path, _) = honest_path(&txid, HEIGHT);
                let (path, block) = (path.to_binary().unwrap(), "d".repeat(64));
                insert_proven(&s, &upper, HEIGHT, &block, &raw, &path).await;
            }
            "proven_tx_reqs" => {
                insert_req(&s, &upper, &raw, "unmined", 0, None, Utc::now()).await;
            }
            _ => {
                seed_completed_tx(&s, user_id, &upper, None, Some(&raw)).await;
            }
        }
        let mut conn = s.pool().acquire().await.unwrap();
        for asked in [txid.clone(), upper] {
            let held = super::abort_recovery::held_transaction_on(&mut conn, &asked).await;
            let held = held.unwrap().map(|tx| tx.id());
            assert_eq!(held.as_deref(), Some(&txid[..]), "{own}, asked {asked}");
        }
    }
}

/// The gate open and a tracker that knows `HEIGHT`'s root, then a proof of
/// `txid` there kept.
async fn keep_proof(s: &StorageSqlx, txid: &str) -> ProofIngestOutcome {
    open_gate(s, HEIGHT).await;
    let (path, root) = honest_path(txid, HEIGHT);
    let mut tracker = MockChainTracker::new(HEIGHT + 6);
    tracker.add_root(HEIGHT, root);
    s.set_chain_tracker(Arc::new(tracker)).await;
    let (path, block) = (path.to_binary().unwrap(), "d".repeat(64));
    let kept = s.ingest_merkle_proof(txid, &path, HEIGHT, &block, None);
    kept.await.unwrap()
}

/// The rows of proofs: their ids, txids and bytes.
async fn proof_rows(s: &StorageSqlx) -> Vec<(i64, String, Vec<u8>)> {
    sqlx::query_as("SELECT proven_tx_id, txid, raw_tx FROM proven_txs")
        .fetch_all(s.pool())
        .await
        .unwrap()
}

/// To the store, a txid spelled in two ways is two rows: a proof is kept in the
/// row that spells its txid as it is given, with the copy that hashes from a row
/// of either spelling, and completes the action that spells it so. The row, the
/// action and the request of the other spelling are left as they are.
#[tokio::test]
async fn to_the_store_a_txid_spelled_in_two_ways_is_two_rows() {
    let (raw, wrong) = (tx_of_len(65, 0x42), tx_of_len(65, 0x43));
    let txid = txid_of(&raw);
    let upper = txid.to_uppercase();
    for (other, asked) in [(&upper, &txid), (&txid, &upper)] {
        let s = storage().await;
        let (path, _) = honest_path(&txid, HEIGHT - 1);
        let (path, block) = (path.to_binary().unwrap(), "e".repeat(64));
        let held = insert_proven(&s, other, HEIGHT - 1, &block, &wrong, &path).await;
        let (user_id, _) = seed_user(&s).await;
        let beside = seed_completed_tx(&s, user_id, other, Some(held), Some(&raw)).await;
        insert_req(&s, other, &wrong, "unmined", 0, None, Utc::now()).await;
        let action = seed_completed_tx(&s, user_id, asked, None, None).await;
        let kept = keep_proof(&s, asked).await;
        assert!(matches!(kept, ProofIngestOutcome::Ingested(_)), "{kept:?}");
        let rows = proof_rows(&s).await;
        let new = (rows[1].0, asked.clone(), raw.clone());
        assert_eq!(rows, [(held, other.clone(), wrong.clone()), new], "{asked}");
        let links: Vec<(i64, Option<i64>)> = sqlx::query_as(
            "SELECT transaction_id, proven_tx_id FROM transactions ORDER BY transaction_id",
        )
        .fetch_all(s.pool())
        .await
        .unwrap();
        let linked = [(beside, Some(held)), (action, Some(rows[1].0))];
        assert_eq!(links, linked, "{asked}");
        let request: (String, String, Vec<u8>) =
            sqlx::query_as("SELECT txid, status, raw_tx FROM proven_tx_reqs")
                .fetch_one(s.pool())
                .await
                .unwrap();
        assert_eq!(request, (other.clone(), "unmined".into(), wrong.clone()));
    }
}

/// A proof kept where no row holds its transaction's own bytes, and others, or
/// none, stand where they belong: its row holds empty ones.
#[tokio::test]
async fn a_proof_kept_with_no_right_copy_at_hand_holds_no_bytes() {
    let (raw, wrong) = (tx_of_len(65, 0x42), tx_of_len(65, 0x43));
    let txid = txid_of(&raw);
    for (name, action, request) in [
        ("others in both", Some(&wrong[..]), &wrong[..]),
        ("others on the action", Some(&wrong[..]), &[][..]),
        ("others on the request", None, &wrong[..]),
        ("none", None, &[][..]),
    ] {
        let s = storage().await;
        let (user_id, _) = seed_user(&s).await;
        insert_req(&s, &txid, request, "unmined", 0, None, Utc::now()).await;
        seed_completed_tx(&s, user_id, &txid, None, action).await;
        let kept = keep_proof(&s, &txid).await;
        assert!(
            matches!(kept, ProofIngestOutcome::Ingested(_)),
            "{name}: {kept:?}"
        );
        let bytes: Vec<_> = proof_rows(&s).await.into_iter().map(|row| row.2).collect();
        assert_eq!(bytes, [Vec::<u8>::new()], "{name}");
    }
}

/// So does a proof row that is held with another transaction's bytes, whether
/// it holds the proof that is kept or another.
#[tokio::test]
async fn a_held_proof_row_with_no_right_copy_at_hand_is_left_no_bytes() {
    let (raw, wrong) = (tx_of_len(65, 0x42), tx_of_len(65, 0x43));
    let txid = txid_of(&raw);
    for height in [HEIGHT, HEIGHT - 1] {
        let s = storage().await;
        let (path, _) = honest_path(&txid, height);
        let (path, block) = (path.to_binary().unwrap(), "d".repeat(64));
        let held = insert_proven(&s, &txid, height, &block, &wrong, &path).await;
        let (user_id, _) = seed_user(&s).await;
        seed_completed_tx(&s, user_id, &txid, None, Some(&wrong)).await;
        keep_proof(&s, &txid).await;
        let row = (held, txid.clone(), Vec::new());
        assert_eq!(proof_rows(&s).await, [row], "{height}");
    }
}

/// The transaction noted as one whose bytes cannot be read.
async fn noted(s: &StorageSqlx, txid: &str) -> bool {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM tx_inputs WHERE source_txid = '' AND txid = ?)",
    )
    .bind(txid)
    .fetch_one(s.pool())
    .await
    .unwrap()
}

/// A proof kept with the right copy ends the note of its transaction in that
/// write, and the action's row takes the copy.
#[tokio::test]
async fn a_proof_kept_with_the_right_copy_ends_the_note() {
    let (raw, wrong) = (tx_of_len(65, 0x42), tx_of_len(65, 0x43));
    let txid = txid_of(&raw);
    for held in [false, true] {
        let s = storage().await;
        let (user_id, _) = seed_user(&s).await;
        let action = seed_completed_tx(&s, user_id, &txid, None, Some(&wrong)).await;
        if held {
            let (path, _) = honest_path(&txid, HEIGHT);
            let (path, block) = (path.to_binary().unwrap(), "d".repeat(64));
            insert_proven(&s, &txid, HEIGHT, &block, &wrong, &path).await;
        }
        let mut write = s.write_tx().await.unwrap();
        super::recovery_records::record_inputs_on(&mut write, &txid, &wrong)
            .await
            .unwrap();
        super::storage_sqlx::commit(write).await.unwrap();
        assert!(noted(&s, &txid).await);
        insert_req(&s, &txid, &raw, "unmined", 0, None, Utc::now()).await;
        keep_proof(&s, &txid).await;
        assert!(!noted(&s, &txid).await, "{held}");
        let held: Vec<u8> =
            sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE transaction_id = ?")
                .bind(action)
                .fetch_one(s.pool())
                .await
                .unwrap();
        assert_eq!(held, raw);
    }
}

/// A stored proof marked checked keeps the right copy, from whichever row holds
/// it, or no bytes; what the copy spends is on record, and no stamp moves.
#[tokio::test]
async fn a_stored_proof_marked_checked_keeps_no_other_bytes() {
    let (raw, wrong) = (tx_of_len(65, 0x42), tx_of_len(65, 0x43));
    let txid = txid_of(&raw);
    let (path, root) = honest_path(&txid, HEIGHT);
    let (path, block) = (path.to_binary().unwrap(), "d".repeat(64));
    let none: &[u8] = &[];
    for (in_proof, in_request, kept) in [
        (&wrong[..], &raw[..], &raw[..]),
        (none, &raw, &raw),
        (&wrong, &wrong, none),
        (&wrong, none, none),
        (&raw, &wrong, &raw),
    ] {
        let s = storage().await;
        insert_proven(&s, &txid, HEIGHT, &block, in_proof, &path).await;
        insert_req(&s, &txid, in_request, "unmined", 0, None, Utc::now()).await;
        let stamp = "SELECT updated_at FROM proven_txs";
        let stamp = || sqlx::query_scalar::<_, String>(stamp).fetch_one(s.pool());
        let before = stamp().await.unwrap();
        let mut write = s.write_tx().await.unwrap();
        super::proof_root_checks::confirm_held_root_on(&mut write, &txid, HEIGHT, &root)
            .await
            .unwrap();
        super::storage_sqlx::commit(write).await.unwrap();
        assert_eq!(proof_row_bytes(&s, &txid).await, kept);
        assert_eq!(stamp().await.unwrap(), before);
        if kept == raw && in_proof != raw {
            let inputs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tx_inputs WHERE txid = ?")
                .bind(&txid)
                .fetch_one(s.pool())
                .await
                .unwrap();
            assert_eq!(inputs, 1);
        }
    }
}
