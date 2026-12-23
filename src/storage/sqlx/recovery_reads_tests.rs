//! Each record of migration 010 answers one of three: the yes and the no that
//! were written, and not known for everything else. A fact of an action is
//! never a "no".

use sqlx::{AssertSqlSafe, SqliteConnection};

use super::proof_root_checks::record_root_checked_on;
use super::recovery_reads::{
    action_fact, held_out, related, spender_proven, spends, ActionFact, Recorded,
};
use super::recovery_records::{record_inputs_on, record_posted_on};
use super::StorageSqlx;
use crate::storage::traits::WalletStorageWriter;
use Recorded::{No, Unknown, Yes};

const KEY: &str = "02aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

async fn store() -> StorageSqlx {
    let storage = StorageSqlx::in_memory().await.unwrap();
    storage.migrate("reads", KEY).await.unwrap();
    storage.find_or_insert_user(KEY).await.unwrap();
    storage
}

async fn run(conn: &mut SqliteConnection, sql: &str) {
    sqlx::query(AssertSqlSafe(sql))
        .execute(conn)
        .await
        .expect(sql);
}

async fn action(conn: &mut SqliteConnection, reference: &str) -> i64 {
    run(
        conn,
        &format!(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
             version, lock_time, description, created_at, updated_at) VALUES (1, 'unsigned', \
             '{reference}', 1, 0, 1, 0, 'an action', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
        ),
    )
    .await;
    sqlx::query_scalar("SELECT last_insert_rowid()")
        .fetch_one(conn)
        .await
        .unwrap()
}

/// A transaction that spends outputs 0 and 7 of `parent`, and its txid.
fn spending(parent: &str) -> (Vec<u8>, String) {
    let mut raw = vec![1, 0, 0, 0, 2];
    for vout in [0u32, 7] {
        let mut source = hex::decode(parent).unwrap();
        source.reverse();
        raw.extend(source);
        raw.extend(vout.to_le_bytes());
        raw.extend([1, 0x51, 0xff, 0xff, 0xff, 0xff]);
    }
    raw.extend([1, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0x51, 0, 0, 0, 0]);
    let mut txid = bsv_rs::primitives::sha256d(&raw);
    txid.reverse();
    (raw, hex::encode(txid))
}

#[tokio::test]
async fn what_a_transaction_spends() {
    let storage = store().await;
    let mut c = storage.writer().acquire().await.unwrap();
    let parent = "ab".repeat(32);
    let (raw, txid) = spending(&parent);

    assert_eq!(spends(&mut c, &txid, &parent, 0).await.unwrap(), Unknown);
    // Bytes of another transaction say nothing of this one.
    record_inputs_on(&mut c, &"cd".repeat(32), &raw)
        .await
        .unwrap();
    assert_eq!(
        spends(&mut c, &"cd".repeat(32), &parent, 0).await.unwrap(),
        Unknown
    );
    // Two spenders known by name alone, on one coin.
    for named in [&txid, &"ef".repeat(32)] {
        run(
            &mut c,
            &format!("INSERT INTO tx_inputs (source_txid, source_vout, txid) VALUES ('{parent}', 0, '{named}')"),
        )
        .await;
        assert_eq!(spends(&mut c, named, &parent, 0).await.unwrap(), Unknown);
        assert_eq!(spends(&mut c, named, &parent, 1).await.unwrap(), Unknown);
    }
    // Its bytes come: the named row takes its place among the inputs.
    record_inputs_on(&mut c, &txid.to_uppercase(), &raw)
        .await
        .unwrap();
    // The bytes, in each place the store holds a transaction's: the "no" is
    // read from its inputs, the "yes" needs none.
    let upper = txid.to_uppercase();
    let bytes = hex::encode(&raw);
    let id = action(&mut c, "held").await;
    for (put, take) in [
        (
            format!("UPDATE transactions SET txid = '{upper}', raw_tx = x'{bytes}' WHERE transaction_id = {id}"),
            "UPDATE transactions SET raw_tx = NULL",
        ),
        (
            format!("INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) VALUES ('{txid}', 1, 0, '', '', x'', x'{bytes}')"),
            "DELETE FROM proven_txs",
        ),
        (
            format!("INSERT INTO proven_tx_reqs (txid, raw_tx) VALUES ('{txid}', x'{bytes}')"),
            "DELETE FROM proven_tx_reqs",
        ),
        (
            format!("INSERT INTO spenders (txid, raw_tx, status) VALUES ('{txid}', x'{bytes}', 'named')"),
            "DELETE FROM spenders",
        ),
    ] {
        run(&mut c, &put).await;
        for (vout, answer) in [(0, Yes), (7, Yes), (1, No)] {
            for spelling in [parent.clone(), parent.to_uppercase()] {
                assert_eq!(
                    spends(&mut c, &txid, &spelling, vout).await.unwrap(),
                    answer,
                    "{vout} {put}"
                );
            }
        }
        run(&mut c, take).await;
        assert_eq!(spends(&mut c, &txid, &parent, 7).await.unwrap(), Yes);
        assert_eq!(spends(&mut c, &txid, &parent, 1).await.unwrap(), Unknown);
    }
    // Bytes held and nothing recorded of them, as an earlier version leaves.
    run(&mut c, "DELETE FROM tx_inputs").await;
    run(
        &mut c,
        &format!("UPDATE transactions SET raw_tx = x'{bytes}'"),
    )
    .await;
    for vout in [0, 1] {
        assert_eq!(spends(&mut c, &txid, &parent, vout).await.unwrap(), Unknown);
    }
    record_inputs_on(&mut c, &txid, &raw).await.unwrap();
    let vins: Vec<i64> =
        sqlx::query_scalar("SELECT vin FROM tx_inputs WHERE txid = ? ORDER BY source_vout")
            .bind(&txid)
            .fetch_all(&mut *c)
            .await
            .unwrap();
    assert_eq!(vins, [0, 1]);
    // Any one of them missing, none of the rest is a "no", and nor is it.
    for missing in vins {
        run(
            &mut c,
            &format!("DELETE FROM tx_inputs WHERE vin = {missing}"),
        )
        .await;
        let gone = [0, 7][missing as usize];
        for vout in [gone, 1] {
            assert_eq!(spends(&mut c, &txid, &parent, vout).await.unwrap(), Unknown);
        }
        record_inputs_on(&mut c, &txid, &raw).await.unwrap();
        assert_eq!(spends(&mut c, &txid, &parent, 1).await.unwrap(), No);
    }
}

#[tokio::test]
async fn a_spender_a_relation_and_a_mark() {
    let storage = store().await;
    let mut c = storage.writer().acquire().await.unwrap();
    let txid = "ab".repeat(32);
    let upper = txid.to_uppercase();

    assert_eq!(spender_proven(&mut c, &txid).await.unwrap(), Unknown);
    run(
        &mut c,
        &format!("INSERT INTO spenders (txid, status) VALUES ('{txid}', 'named')"),
    )
    .await;
    assert_eq!(spender_proven(&mut c, &txid).await.unwrap(), Unknown);
    assert_eq!(
        related(&mut c, 1, &txid, "replaces").await.unwrap(),
        Unknown
    );
    assert_eq!(held_out(&mut c, 1).await.unwrap(), Unknown);
    run(&mut c, &format!("INSERT INTO action_relations (transaction_id, other_txid, kind, holds) VALUES (1, '{txid}', 'replaces', 0)")).await;
    run(
        &mut c,
        "INSERT INTO output_marks (output_id, held, kind, state) VALUES (1, 0, 'proof', 'open')",
    )
    .await;
    for (written, answer) in [(0, No), (1, Yes)] {
        run(&mut c, &format!("UPDATE spenders SET proven = {written}")).await;
        run(
            &mut c,
            &format!("UPDATE action_relations SET holds = {written}"),
        )
        .await;
        run(&mut c, &format!("UPDATE output_marks SET held = {written}")).await;
        assert_eq!(spender_proven(&mut c, &upper).await.unwrap(), answer);
        assert_eq!(
            related(&mut c, 1, &upper, "replaces").await.unwrap(),
            answer
        );
        assert_eq!(held_out(&mut c, 1).await.unwrap(), answer);
        assert_eq!(related(&mut c, 1, &txid, "other").await.unwrap(), Unknown);
        assert_eq!(
            related(&mut c, 2, &txid, "replaces").await.unwrap(),
            Unknown
        );
        assert_eq!(held_out(&mut c, 2).await.unwrap(), Unknown);
    }
}

#[tokio::test]
async fn each_fact_of_an_action() {
    let storage = store().await;
    let mut c = storage.writer().acquire().await.unwrap();
    let unrecorded = action(&mut c, "older").await;
    let id = action(&mut c, "ours").await;
    let (_, txid) = spending(&"ab".repeat(32));
    run(
        &mut c,
        &format!("UPDATE transactions SET txid = '{txid}' WHERE transaction_id = {id}"),
    )
    .await;
    run(
        &mut c,
        &format!("INSERT INTO action_records (transaction_id, txid) VALUES ({id}, '{txid}')"),
    )
    .await;
    for (fact, column) in ActionFact::ALL.into_iter().zip([
        "posted",
        "bytes_returned",
        "taken",
        "spends_received",
        "over_unproven",
        "void_by_word",
        "ended",
        "offers",
        "asks",
    ]) {
        assert_eq!(
            action_fact(&mut c, unrecorded, fact).await.unwrap(),
            Unknown
        );
        // A 0 is not known too: an earlier version acts and writes none.
        for (written, answer) in [("NULL", Unknown), ("0", Unknown), ("1", Yes)] {
            run(
                &mut c,
                &format!("UPDATE action_records SET {column} = {written}"),
            )
            .await;
            assert_eq!(
                action_fact(&mut c, id, fact).await.unwrap(),
                answer,
                "{column}"
            );
        }
    }
}

/// The "yes" is the transaction's, not the row's: a row deleted and made again
/// with the same txid reads it, whatever the case the txid is stored in, and
/// so does another user's row of it. A row of another transaction does not.
#[tokio::test]
async fn a_row_made_again_with_the_same_txid_still_reads_yes() {
    let storage = store().await;
    let mut c = storage.writer().acquire().await.unwrap();
    let (_, txid) = spending(&"ab".repeat(32));
    let id = action(&mut c, "ours").await;
    let name = |id: i64, txid: &str| {
        format!("UPDATE transactions SET txid = '{txid}' WHERE transaction_id = {id}")
    };
    run(&mut c, &name(id, &txid)).await;
    run(&mut c, &format!("INSERT INTO action_records (transaction_id, txid, posted, bytes_returned) VALUES ({id}, '{txid}', 1, 1)")).await;
    run(
        &mut c,
        &format!("DELETE FROM transactions WHERE transaction_id = {id}"),
    )
    .await;

    let again = action(&mut c, "again").await;
    assert_ne!(again, id);
    for fact in [ActionFact::Posted, ActionFact::BytesReturned] {
        for (named, answer) in [
            ("cd".repeat(32), Unknown),
            (txid.clone(), Yes),
            (txid.to_uppercase(), Yes),
        ] {
            run(&mut c, &name(again, &named)).await;
            let read = action_fact(&mut c, again, fact).await.unwrap();
            assert_eq!(read, answer, "{fact:?} {named}");
        }
    }
}

/// A post writes its "yes" on every row of the txid, each once, in lower case,
/// and on no other.
#[tokio::test]
async fn a_post_is_recorded_on_every_row_of_its_txid() {
    let storage = store().await;
    storage
        .find_or_insert_user(&format!("03{}", "bb".repeat(32)))
        .await
        .unwrap();
    let mut c = storage.writer().acquire().await.unwrap();
    let (_, txid) = spending(&"ab".repeat(32));
    let mut rows = Vec::new();
    for (reference, user, named) in [
        ("one", 1, txid.clone()),
        ("two", 2, txid.to_uppercase()),
        ("other", 1, "cd".repeat(32)),
    ] {
        let id = action(&mut c, reference).await;
        run(&mut c, &format!("UPDATE transactions SET txid = '{named}', user_id = {user} WHERE transaction_id = {id}")).await;
        rows.push(id);
    }
    for _ in 0..2 {
        record_posted_on(&mut c, &[txid.clone(), "ef".repeat(32)])
            .await
            .unwrap();
    }
    let written: Vec<(i64, String, i64)> = sqlx::query_as(
        "SELECT transaction_id, txid, posted FROM action_records ORDER BY transaction_id",
    )
    .fetch_all(&mut *c)
    .await
    .unwrap();
    assert_eq!(written, [(rows[0], txid.clone(), 1), (rows[1], txid, 1)]);
}

/// A transaction the store holds a checked proof of gets no row and reads
/// "yes" from the proof; one with no proof, or with one never checked, gets
/// its row. The demotion of the proof leaves the row it stood for.
#[tokio::test]
async fn a_proof_is_the_yes_and_no_row_is_written_beside_it() {
    let storage = store().await;
    let mut c = storage.writer().acquire().await.unwrap();
    let mut made = Vec::new();
    for (reference, parent) in [("checked", "ab"), ("unchecked", "cd"), ("unproven", "ef")] {
        let (raw, txid) = spending(&parent.repeat(32));
        let id = action(&mut c, reference).await;
        run(&mut c, &format!("UPDATE transactions SET status = 'unproven', txid = '{txid}' WHERE transaction_id = {id}")).await;
        if reference != "unproven" {
            run(&mut c, &format!("INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) VALUES ('{txid}', 5, 0, '', '{txid}', x'', x'{}')", hex::encode(raw))).await;
        }
        made.push((id, txid));
    }
    let (checked, txid) = made[0].clone();
    assert_eq!(
        action_fact(&mut c, checked, ActionFact::Posted)
            .await
            .unwrap(),
        Unknown
    );
    record_root_checked_on(&mut c, &txid, 5, &txid)
        .await
        .unwrap();

    let txids: Vec<String> = made.iter().map(|(_, txid)| txid.clone()).collect();
    record_posted_on(&mut c, &txids).await.unwrap();
    let rows = "SELECT transaction_id FROM action_records WHERE posted = 1 ORDER BY 1";
    let written: Vec<i64> = sqlx::query_scalar(rows).fetch_all(&mut *c).await.unwrap();
    assert_eq!(written, [made[1].0, made[2].0]);
    for (id, _) in &made {
        let posted = action_fact(&mut c, *id, ActionFact::Posted).await.unwrap();
        assert_eq!(posted, Yes);
        for fact in &ActionFact::ALL[1..] {
            assert_eq!(action_fact(&mut c, *id, *fact).await.unwrap(), Unknown);
        }
    }

    super::storage_sqlx::demote_stale_proof_on(&mut c, &txid)
        .await
        .unwrap();
    let written: Vec<i64> = sqlx::query_scalar(rows).fetch_all(&mut *c).await.unwrap();
    assert_eq!(written, [checked, made[1].0, made[2].0]);
    let posted = action_fact(&mut c, checked, ActionFact::Posted).await;
    assert_eq!(posted.unwrap(), Yes);
}

/// The proof is found whatever the case its row, its root check and the
/// action's row spell the txid in, and its "yes" is written when it goes.
#[tokio::test]
async fn a_checked_proof_is_the_yes_in_either_case() {
    for (of_the_proof, of_the_action) in [(true, false), (false, true), (true, true)] {
        let spelt = |upper: bool, txid: &str| {
            if upper {
                txid.to_uppercase()
            } else {
                txid.to_string()
            }
        };
        let storage = store().await;
        let mut c = storage.writer().acquire().await.unwrap();
        let (raw, txid) = spending(&"ab".repeat(32));
        let id = action(&mut c, "ours").await;
        run(&mut c, &format!("UPDATE transactions SET status = 'unproven', txid = '{}' WHERE transaction_id = {id}", spelt(of_the_action, &txid))).await;
        let proof = spelt(of_the_proof, &txid);
        run(&mut c, &format!("INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) VALUES ('{proof}', 5, 0, '', '{txid}', x'', x'{}')", hex::encode(raw))).await;
        record_root_checked_on(&mut c, &proof, 5, &txid)
            .await
            .unwrap();
        let case = format!("proof upper {of_the_proof}, action upper {of_the_action}");
        let posted = action_fact(&mut c, id, ActionFact::Posted).await;
        assert_eq!(posted.unwrap(), Yes, "{case}");
        // No row beside the proof.
        record_posted_on(&mut c, std::slice::from_ref(&txid))
            .await
            .unwrap();
        let rows = "SELECT COUNT(*) FROM action_records WHERE posted = 1";
        let written: i64 = sqlx::query_scalar(rows).fetch_one(&mut *c).await.unwrap();
        assert_eq!(written, 0, "{case}");
        super::storage_sqlx::demote_stale_proof_on(&mut c, &proof)
            .await
            .unwrap();
        let written: i64 = sqlx::query_scalar(rows).fetch_one(&mut *c).await.unwrap();
        assert_eq!(written, 1, "{case}");
        let posted = action_fact(&mut c, id, ActionFact::Posted).await;
        assert_eq!(posted.unwrap(), Yes, "{case}");
    }
}

/// A store that holds a proof twice, a checked one in upper case beside one in
/// lower case never checked, keeps the check with the proof it is of: the
/// action's rows are put in lower case and still read "yes".
#[tokio::test]
async fn a_checked_proof_beside_its_twin_keeps_its_check() {
    use super::recovery_records::lower_case_rows_of;
    let storage = store().await;
    let mut c = storage.writer().acquire().await.unwrap();
    let (raw, txid) = spending(&"ab".repeat(32));
    let upper = txid.to_uppercase();
    let id = action(&mut c, "ours").await;
    run(
        &mut c,
        &format!("UPDATE transactions SET txid = '{upper}' WHERE transaction_id = {id}"),
    )
    .await;
    for (proof, height) in [(&upper, 5), (&txid, 6)] {
        run(&mut c, &format!("INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) VALUES ('{proof}', {height}, 0, '', '{txid}', x'', x'{}')", hex::encode(&raw))).await;
    }
    record_root_checked_on(&mut c, &upper, 5, &txid)
        .await
        .unwrap();
    lower_case_rows_of(&mut c, std::slice::from_ref(&txid))
        .await
        .unwrap();
    let named: String = sqlx::query_scalar("SELECT txid FROM transactions")
        .fetch_one(&mut *c)
        .await
        .unwrap();
    assert_eq!(named, txid);
    let posted = action_fact(&mut c, id, ActionFact::Posted).await;
    assert_eq!(posted.unwrap(), Yes);
}

/// A proof stored over a checked one of the same block that leaves the row
/// with a root the check is not of: the "yes" the checked one gave is written
/// first, whether the row keeps its own root or takes the new one. A proof
/// that is itself checked in its place needs none.
#[tokio::test]
async fn a_proof_stored_over_a_checked_one_leaves_its_yes() {
    use super::storage_sqlx::{store_validated_proof_on, ValidatedProofRow};
    use bsv_rs::transaction::MerklePath;
    // The held block, the new one, and the root the new row is given.
    for (hash, height, root, checked, row) in [
        ("aa", 5, "11", "11", true),
        ("bb", 6, "11", "22", true),
        ("bb", 6, "11", "11", false),
    ] {
        let storage = store().await;
        crate::MonitorStorage::set_max_acceptable_proof_height(&storage, 100)
            .await
            .unwrap();
        let mut c = storage.writer().acquire().await.unwrap();
        let (raw, txid) = spending(&"ab".repeat(32));
        let id = action(&mut c, "ours").await;
        run(&mut c, &format!("UPDATE transactions SET status = 'completed', txid = '{txid}' WHERE transaction_id = {id}")).await;
        let path = |height| {
            MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&txid).unwrap(), height)
                .to_binary()
                .unwrap()
        };
        for (hash, height, root, checked) in [
            ("aa".to_string(), 5, txid.clone(), txid.clone()),
            (
                hash.to_string(),
                height,
                root.repeat(32),
                checked.repeat(32),
            ),
        ] {
            store_validated_proof_on(
                &mut c,
                &ValidatedProofRow {
                    txid: &txid,
                    block_height: height,
                    checked_root: &checked,
                    block_hash: &hash.repeat(if hash.len() == 2 { 32 } else { 1 }),
                    merkle_root: &root,
                    merkle_path: &path(height),
                    idx: 0,
                    raw_tx: Some(&raw),
                },
            )
            .await
            .unwrap();
        }
        let posted = action_fact(&mut c, id, ActionFact::Posted).await;
        assert_eq!(posted.unwrap(), Yes, "{hash} {checked}");
        let written: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM action_records")
            .fetch_one(&mut *c)
            .await
            .unwrap();
        assert_eq!(written, i64::from(row), "{hash} {checked}");
    }
}

/// Two stores migration 010 was run on, with two `noSend` actions made on them,
/// and an earlier release then opened and drove through its own wallet: it
/// kept one action, aborted one and posted two, the second of them with ours
/// beside it, and aborted our other. Every record of an action of its own
/// reads unknown, and so does what was done with the bytes of ours.
/// The files hold no row of `action_records`, as this version writes none for
/// a `noSend` action, and were rebuilt at the 512-byte page for their size.
#[tokio::test]
async fn what_an_earlier_release_wrote_reads_unknown() {
    let stores: [(&str, &[u8]); 2] = [
        (
            "0.13.1",
            include_bytes!("../../../tests/stores/v0_13_1_on_010.bin"),
        ),
        (
            "0.14.0-beta.10",
            include_bytes!("../../../tests/stores/v0_14_0_beta_10_on_010.bin"),
        ),
    ];
    for (release, bytes) in stores {
        let dir = tempfile::tempdir().unwrap();
        let path = super::recovery_records_tests::db_path(&dir);
        std::fs::write(&path, bytes).unwrap();
        let storage = StorageSqlx::open(&path).await.unwrap();
        storage.make_available().await.unwrap();
        let mut c = storage.writer().acquire().await.unwrap();

        let actions: Vec<(i64, String, String, Vec<u8>)> = sqlx::query_as(
            "SELECT transaction_id, status, txid, raw_tx FROM transactions \
             WHERE description = 'a payment' ORDER BY transaction_id",
        )
        .fetch_all(&mut *c)
        .await
        .unwrap();
        let statuses: Vec<&str> = actions.iter().map(|(_, s, _, _)| s.as_str()).collect();
        let theirs = ["nosend", "failed", "unproven", "unproven"];
        assert_eq!(statuses[..2], ["sending", "failed"], "{release}");
        assert_eq!(statuses[2..], theirs, "{release}");

        for (id, _, txid, raw) in &actions[2..] {
            for fact in ActionFact::ALL {
                let read = action_fact(&mut c, *id, fact).await.unwrap();
                assert_eq!(read, Unknown, "{release} {fact:?}");
            }
            let tx = bsv_rs::transaction::Transaction::from_binary(raw).unwrap();
            for (source, vout) in super::competitor_proof::inputs_of(&tx) {
                for vout in [vout, vout + 1] {
                    let read = spends(&mut c, txid, &source, vout).await.unwrap();
                    assert_eq!(read, Unknown, "{release}");
                }
                assert_eq!(
                    related(&mut c, *id, &source, "replaces").await.unwrap(),
                    Unknown
                );
            }
            assert_eq!(spender_proven(&mut c, txid).await.unwrap(), Unknown);
            let outputs: Vec<i64> =
                sqlx::query_scalar("SELECT output_id FROM outputs WHERE transaction_id = ?")
                    .bind(id)
                    .fetch_all(&mut *c)
                    .await
                    .unwrap();
            assert!(!outputs.is_empty(), "{release}");
            for output in outputs {
                assert_eq!(held_out(&mut c, output).await.unwrap(), Unknown);
            }
        }
        for fact in [ActionFact::Posted, ActionFact::BytesReturned] {
            let posted = action_fact(&mut c, actions[0].0, fact).await.unwrap();
            assert_eq!(posted, Unknown, "{release} {fact:?}, ours that it posted");
            let aborted = action_fact(&mut c, actions[1].0, fact).await.unwrap();
            // Not a "no": this version writes none.
            assert_eq!(aborted, Unknown, "{release} {fact:?}, ours that it aborted");
        }
    }
}
