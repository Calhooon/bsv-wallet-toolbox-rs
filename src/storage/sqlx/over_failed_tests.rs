//! What a bundle stands on where a proof the store holds is no answer: the
//! roads are witnessed whole in `tests/ended_parent_*_tests.rs`.

use super::*;
use crate::proof_leaf::{honest_path, tx_of_len, txid_of};
use crate::services::mock::MockWalletServices;
use crate::services::WalletServices;
use crate::storage::sqlx::beef_verification::verify_beef_merkle_proofs;
use crate::storage::{BeefVerificationMode, WalletStorageWriter};

/// P, `failed`; the second transaction spends it and has `len` bytes.
async fn over(len: usize) -> (StorageSqlx, [Vec<u8>; 2]) {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("over failed", &"1".repeat(64)).await.unwrap();
    store.make_available().await.unwrap();
    let p = tx_of_len(100, 1);
    let mut child = tx_of_len(len, 2);
    child[5..37].copy_from_slice(&bsv_rs::primitives::hash::sha256d(&p));
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "INSERT INTO users (user_id, identity_key) VALUES (1, '02aa'); \
         INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, description, txid) \
         VALUES (1, 'failed', 'p', 1, 0, 'P, ended', '{}');",
        txid_of(&p)
    )))
    .execute(store.writer())
    .await
    .unwrap();
    (store, [p, child])
}

/// The store's proof of `raw`, its root checked once.
async fn proven(store: &StorageSqlx, raw: &[u8]) {
    let txid = txid_of(raw);
    let (path, root) = honest_path(&txid, 900_000);
    sqlx::query(
        "INSERT INTO proven_txs (txid, height, idx, merkle_path, raw_tx, block_hash, merkle_root) \
         VALUES (?, 900000, 0, ?, ?, ?, ?)",
    )
    .bind(&txid)
    .bind(path.to_binary().unwrap())
    .bind(raw)
    .bind("cc".repeat(32))
    .bind(&root)
    .execute(store.writer())
    .await
    .unwrap();
    let checked = "INSERT INTO proof_root_checks (txid, height, merkle_root) VALUES (?, 900000, ?)";
    let checked = sqlx::query(checked).bind(&txid).bind(&root);
    checked.execute(store.writer()).await.unwrap();
}

/// A path of a transaction of 64 bytes proves nothing (BRC-237), whether or not
/// the bundle still names it on the entry when it is read: no order of the two
/// changes what is answered.
#[tokio::test]
async fn a_path_named_on_a_transaction_of_64_bytes_is_no_proof_of_it() {
    for (len, stands) in [(64, true), (65, false)] {
        for unlinked in [false, true] {
            let (store, [p, child]) = over(len).await;
            let txid = txid_of(&child);
            let mut beef = Beef::new();
            beef.merge_raw_tx(p.clone(), None).unwrap();
            let path = beef.merge_bump(honest_path(&txid, 900_000).0);
            beef.merge_raw_tx(child, Some(path)).unwrap();
            if unlinked {
                crate::proof_leaf::unlink_unprovable(&mut beef);
            }
            let mut conn = store.pool().acquire().await.unwrap();
            let (mut pruned, roots) = (beef.clone(), [txid.clone()]);
            prune_beef_to_roots(&mut pruned, &roots).unwrap();
            let failed = failed_in(&mut conn, Proofs::default(), &mut pruned, &roots).await;
            assert_eq!(failed.unwrap(), stands.then(|| txid_of(&p)), "{len}");
            // A bundle stored before is read with its entries as they were written.
            let raw = spender_of(&txid);
            let stored = beef.to_binary().unwrap();
            let refused = refuse_over_failed_on(&mut conn, Some(&stored), None, &raw).await;
            assert_eq!(refused.is_err(), stands, "{len} {unlinked}");
        }
    }
}

/// A transaction that spends `txid`.
fn spender_of(txid: &str) -> Vec<u8> {
    let mut raw = tx_of_len(100, 3);
    let mut source = bsv_rs::Txid::from_hex(txid).unwrap().to_display_bytes();
    source.reverse();
    raw[5..37].copy_from_slice(&source);
    raw
}

/// The store's proof cuts the bundle where the headers hold its root, and not
/// where they refuse it.
#[tokio::test]
async fn a_proof_whose_root_the_headers_refuse_cuts_nothing() {
    for held in [true, false] {
        let (store, [p, child]) = over(100).await;
        proven(&store, &child).await;
        let roots = [txid_of(&child)];
        let mut beef = Beef::new();
        beef.merge_raw_tx(p.clone(), None).unwrap();
        beef.merge_raw_tx(child, None).unwrap();
        let services = MockWalletServices::builder().roots_valid(held).build();
        let proofs = Proofs {
            writer: None,
            tracker: Some(services.get_chain_tracker().await.unwrap()),
        };
        let mut conn = store.pool().acquire().await.unwrap();
        let failed = failed_in(&mut conn, proofs, &mut beef, &roots).await;
        assert_eq!(failed.unwrap(), (!held).then(|| txid_of(&p)));
        assert_eq!(beef.txs().len(), if held { 1 } else { 2 });
    }
}

/// The headers that refuse one root.
struct AllBut(String);

#[async_trait::async_trait]
impl ChainTracker for AllBut {
    async fn is_valid_root_for_height(
        &self,
        root: &str,
        _: u32,
    ) -> std::result::Result<bool, bsv_rs::transaction::ChainTrackerError> {
        Ok(root != self.0)
    }
    async fn current_height(
        &self,
    ) -> std::result::Result<u32, bsv_rs::transaction::ChainTrackerError> {
        Ok(900_100)
    }
}

/// Of two payments made on one proven transaction the headers hold the root of
/// the failed one's stored proof and refuse the other's: nothing leaves the
/// bundle, and the refused path is not in it, so a receiver takes it.
#[tokio::test]
async fn a_path_the_headers_refuse_does_not_leave_with_the_bundle() {
    let fund = tx_of_len(100, 9);
    let spending_fund = |len| {
        let mut raw = tx_of_len(len, 2);
        raw[5..37].copy_from_slice(&bsv_rs::primitives::hash::sha256d(&fund));
        raw
    };
    let (p, other) = (spending_fund(100), spending_fund(101));
    let (store, _) = over(100).await;
    let is_p = "UPDATE transactions SET txid = ? WHERE status = 'failed'";
    let is_p = sqlx::query(is_p).bind(txid_of(&p)).execute(store.writer());
    is_p.await.unwrap();
    for raw in [&p, &other] {
        proven(&store, raw).await;
    }
    let mut beef = Beef::new();
    let path = beef.merge_bump(honest_path(&txid_of(&fund), 899_000).0);
    beef.merge_raw_tx(fund.clone(), Some(path)).unwrap();
    for raw in [&p, &other] {
        beef.merge_raw_tx(raw.clone(), None).unwrap();
    }
    let headers = AllBut(honest_path(&txid_of(&other), 900_000).1);
    let proofs = Proofs {
        writer: None,
        tracker: Some(&headers),
    };
    let roots = [txid_of(&p), txid_of(&other)];
    let mut conn = store.pool().acquire().await.unwrap();
    let failed = failed_in(&mut conn, proofs, &mut beef, &roots).await;
    assert_eq!(failed.unwrap(), None);
    assert_eq!(beef.txs().len(), 3);
    let mut sent = Beef::from_binary(&beef.to_binary().unwrap()).unwrap();
    let (mode, known) = (BeefVerificationMode::Strict, HashSet::new());
    let received = verify_beef_merkle_proofs(&mut sent, &headers, mode, &known).await;
    assert!(received.unwrap());
    let named: HashSet<usize> = beef.txs().iter().filter_map(BeefTx::bump_index).collect();
    assert_eq!(named.len(), beef.bumps().len());
}

/// The failed payment itself has a proof since, and what it was built on is
/// spent beside it: nothing leaves the bundle, and the one answered carries
/// that proof.
#[tokio::test]
async fn a_proof_that_drops_nothing_is_in_the_bundle_that_is_answered() {
    let fund = tx_of_len(100, 9);
    let mut p = tx_of_len(100, 2);
    p[5..37].copy_from_slice(&bsv_rs::primitives::hash::sha256d(&fund));
    let (store, _) = over(100).await;
    let is_p = "UPDATE transactions SET txid = ? WHERE status = 'failed'";
    let is_p = sqlx::query(is_p).bind(txid_of(&p)).execute(store.writer());
    is_p.await.unwrap();
    let mut beef = Beef::new();
    let path = beef.merge_bump(honest_path(&txid_of(&fund), 899_000).0);
    beef.merge_raw_tx(fund.clone(), Some(path)).unwrap();
    beef.merge_raw_tx(p.clone(), None).unwrap();
    let stored = beef.to_binary().unwrap();
    let inputs = [&p, &fund].map(|raw| {
        let source = bsv_rs::Txid::from_hex(&txid_of(raw)).unwrap();
        let mut input = bsv_rs::transaction::TransactionInput::new(source, 0);
        input.unlocking_script = Some(bsv_rs::script::UnlockingScript::new());
        input
    });
    let raw = bsv_rs::transaction::Transaction::with_params(1, inputs.into(), Vec::new(), 0);
    let raw = raw.to_binary();
    for held in [false, true] {
        if held {
            proven(&store, &p).await;
        }
        let mut conn = store.pool().acquire().await.unwrap();
        let answered = refuse_over_failed_on(&mut conn, Some(&stored), None, &raw).await;
        if held {
            let cut = Beef::from_binary(&answered.unwrap().unwrap()).unwrap();
            assert_eq!(cut.txs().len(), 2);
            assert!(cut.unproven_txids().is_empty());
        } else {
            assert!(matches!(answered, Err(Error::FailedAncestor { .. })));
        }
    }
}
