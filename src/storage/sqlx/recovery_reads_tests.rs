//! Each record of migration 010 answers one of three: the yes and the no that
//! were written, and not known for everything else.

use sqlx::{AssertSqlSafe, SqliteConnection};

use super::recovery_reads::{
    action_fact, held_out, related, spender_proven, spends, ActionFact, Recorded,
};
use super::recovery_records::{
    record_created_on, record_inputs_on, record_signed_on, stamp_request_on, unsettled_no_on,
};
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
    for (vout, answer) in [(0, Yes), (7, Yes), (1, No)] {
        for spelling in [parent.clone(), parent.to_uppercase()] {
            assert_eq!(
                spends(&mut c, &txid, &spelling, vout).await.unwrap(),
                answer,
                "{vout}"
            );
        }
    }
    let vins: Vec<i64> =
        sqlx::query_scalar("SELECT vin FROM tx_inputs WHERE txid = ? ORDER BY source_vout")
            .bind(&txid)
            .fetch_all(&mut *c)
            .await
            .unwrap();
    assert_eq!(vins, [0, 1]);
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
    record_created_on(&mut c, id).await.unwrap();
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
        for (written, answer) in [("NULL", Unknown), ("0", No), ("1", Yes)] {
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

/// What an earlier version leaves when it acts on an action of this one: a
/// "no" beside it is not known, and a "yes" stands. A write of this version
/// to the request keeps a "no" that stood and makes none of one that did not.
#[tokio::test]
async fn a_no_beside_the_marks_of_an_earlier_version_is_not_known() {
    let (raw, txid) = spending(&"ab".repeat(32));
    let later = "UPDATE proven_tx_reqs SET status = 'unsent', updated_at = '2099-01-01'";
    let posted = format!(
        "INSERT INTO broadcast_seen (txid, provider, status) VALUES ('{txid}', 'arc', 'accepted')"
    );
    let another = format!("UPDATE transactions SET txid = '{}'", "cd".repeat(32));
    for (left, answer) in [
        ("SELECT 1", No),
        (later, Unknown),
        ("DELETE FROM proven_tx_reqs", Unknown),
        (
            r#"UPDATE proven_tx_reqs SET history = '{"notes":[{"what":"sendWaitingHint"}]}'"#,
            Unknown,
        ),
        (&posted, Unknown),
        (&another, Unknown),
    ] {
        let storage = store().await;
        let mut c = storage.writer().acquire().await.unwrap();
        let id = action(&mut c, "ours").await;
        record_created_on(&mut c, id).await.unwrap();
        record_signed_on(&mut c, id, &txid, &raw).await.unwrap();
        run(
            &mut c,
            &format!("UPDATE transactions SET status = 'nosend', txid = '{txid}'"),
        )
        .await;
        run(&mut c, &format!("INSERT INTO proven_tx_reqs (txid, status, raw_tx, history, notify, created_at, updated_at) VALUES ('{txid}', 'nosend', X'00', '{{}}', '{{}}', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)")).await;
        stamp_request_on(&mut c, &txid).await.unwrap();
        run(&mut c, left).await;
        for writes_again in [false, true] {
            if writes_again {
                unsettled_no_on(&mut c, &txid).await.unwrap();
                run(
                    &mut c,
                    "UPDATE proven_tx_reqs SET updated_at = '2100-01-01'",
                )
                .await;
                stamp_request_on(&mut c, &txid).await.unwrap();
            }
            for fact in [ActionFact::Posted, ActionFact::BytesReturned] {
                let read = action_fact(&mut c, id, fact).await.unwrap();
                assert_eq!(read, answer, "{left}, written again: {writes_again}");
            }
        }
        run(&mut c, "UPDATE action_records SET posted = 1").await;
        assert_eq!(
            action_fact(&mut c, id, ActionFact::Posted).await.unwrap(),
            Yes
        );
    }
}

/// Two stores this version migrated, and made two `noSend` actions on whose
/// bytes stayed inside, and an earlier release then opened and drove through
/// its own wallet: it kept one action, aborted one and posted two, the second
/// of them with ours beside it, and aborted our other. Every record of an
/// action of its own reads unknown, and so do ours of the one it posted.
/// The files were rebuilt at the 512-byte page, for their size alone.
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
            assert_eq!(aborted, No, "{release} {fact:?}, ours that it aborted");
        }
    }
}
