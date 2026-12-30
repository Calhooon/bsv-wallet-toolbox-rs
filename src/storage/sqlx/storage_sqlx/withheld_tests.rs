//! What was kept is answered while the store stands still, and never after a
//! commit, whoever made it.

use super::super::StorageSqlx;
use crate::storage::sqlx::contested_change::WithheldOnce;
use crate::storage::WalletStorageWriter;

/// A failed payment, one built on its change, and the change of that one:
/// the output withheld. Returns the store's first user and the output.
async fn withholding(s: &StorageSqlx) -> (i64, i64) {
    let mut c = s.writer().acquire().await.unwrap();
    let user: i64 = sqlx::query_scalar(
        "INSERT INTO users (identity_key, active_storage, created_at, updated_at) \
         VALUES ('02aa', 'x', '2026-01-01', '2026-01-01') RETURNING user_id",
    )
    .fetch_one(&mut *c)
    .await
    .unwrap();
    let mut ids = Vec::new();
    for (n, status) in ["failed", "unproven"].into_iter().enumerate() {
        let tx: i64 = sqlx::query_scalar(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
               description, txid, created_at, updated_at) \
             VALUES (?, ?, ?, 1, 0, 'a payment', ?, '2026-01-01', '2026-01-01') \
             RETURNING transaction_id",
        )
        .bind(user)
        .bind(status)
        .bind(format!("r{n}"))
        .bind(format!("{:064x}", n + 1))
        .fetch_one(&mut *c)
        .await
        .unwrap();
        let output: i64 = sqlx::query_scalar(
            "INSERT INTO outputs (user_id, transaction_id, spendable, change, vout, satoshis, \
               provided_by, purpose, type, txid, created_at, updated_at) \
             VALUES (?, ?, 1, 1, 0, 100, 'storage', 'change', 'P2PKH', ?, '2026-01-01', \
               '2026-01-01') RETURNING output_id",
        )
        .bind(user)
        .bind(tx)
        .bind(format!("{:064x}", n + 1))
        .fetch_one(&mut *c)
        .await
        .unwrap();
        ids.push((tx, output));
    }
    sqlx::query("UPDATE outputs SET spendable = 0, spent_by = ? WHERE output_id = ?")
        .bind(ids[1].0)
        .bind(ids[0].1)
        .execute(&mut *c)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO monitor_events (event, details, created_at, updated_at) VALUES \
         ('inputHeldByAnother', json_object('transactionId', ?, 'outputId', ?), '2026-01-01', \
          '2026-01-01')",
    )
    .bind(ids[1].0)
    .bind(ids[0].1)
    .execute(&mut *c)
    .await
    .unwrap();
    (user, ids[1].1)
}

/// The kept answer and a fresh one say the same after every commit, of this
/// store's writer or of another store over the file, and nothing is read
/// again where there was none.
async fn follows_every_commit(s: &StorageSqlx, other: &StorageSqlx) {
    let nobody = s.withheld_change_of(1).await.unwrap();
    assert!(nobody.ids.is_empty() && s.withheld.lock().await.is_none());
    let (user, output) = withholding(s).await;
    let first = s.withheld_change_of(user).await.unwrap();
    assert_eq!(first.ids, [output]);
    assert_eq!((first.counted(None), first.counted(Some(7))), (1, 0));
    let again = s.withheld_change_of(user).await.unwrap();
    assert!(std::sync::Arc::ptr_eq(&first, &again), "read again");
    for (writer, status) in [
        (s, "completed"),
        (other, "failed"),
        (s, "completed"),
        (other, "failed"),
    ] {
        sqlx::query("UPDATE transactions SET status = ? WHERE reference = 'r0'")
            .bind(status)
            .execute(writer.writer())
            .await
            .unwrap();
        let fresh = {
            let mut c = s.pool().acquire().await.unwrap();
            let mut once = WithheldOnce::default();
            once.read(&mut c, user).await.unwrap().to_vec()
        };
        assert_eq!(fresh.is_empty(), status == "completed");
        let kept = s.withheld_change_of(user).await.unwrap();
        assert_eq!(kept.ids, fresh, "after {status}");
    }
}

#[tokio::test]
async fn what_was_kept_follows_every_commit_in_memory() {
    let s = crate::storage::sqlx::reorg_tests::storage().await;
    follows_every_commit(&s, &s.clone()).await;
}

#[tokio::test]
async fn what_was_kept_follows_every_commit_to_a_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.db");
    let path = path.to_str().unwrap();
    let s = StorageSqlx::open(path).await.unwrap();
    s.migrate("w", &"1".repeat(64)).await.unwrap();
    let other = StorageSqlx::open(path).await.unwrap();
    follows_every_commit(&s, &other).await;
}

/// An action not signed that names an output of a withheld payment, one the
/// store holds no row of, is withheld with it: the kept answer goes with the
/// write that starts it.
#[tokio::test]
async fn an_action_that_names_an_output_with_no_row_is_read_with_the_payment() {
    let s = crate::storage::sqlx::reorg_tests::storage().await;
    let (user, _) = withholding(&s).await;
    let first = s.withheld_change_of(user).await.unwrap();
    assert_eq!(
        first.makers.len(),
        2,
        "the payment that ended and the one on it"
    );
    let mut write = s.write_tx().await.unwrap();
    let action: i64 = sqlx::query_scalar(
        "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
           description, created_at, updated_at) \
         VALUES (?, 'unsigned', 'r2', 1, 0, 'an action', '2026-01-01', '2026-01-01') \
         RETURNING transaction_id",
    )
    .bind(user)
    .fetch_one(&mut *write)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO action_relations (transaction_id, other_txid, kind, holds) \
         VALUES (?, ?, 'names:5', 1)",
    )
    .bind(action)
    .bind(format!("{:064x}", 2))
    .execute(&mut *write)
    .await
    .unwrap();
    write.commit().await.unwrap();
    let kept = s.withheld_change_of(user).await.unwrap();
    assert!(kept.makers.contains_key(&action), "{:?}", kept.makers);
}

/// An ordinary write keeps what was read: another payment, its request, a
/// coin of its own, an event, a mark, and one rolled back.
#[tokio::test]
async fn a_write_that_cannot_change_it_keeps_it() {
    let s = crate::storage::sqlx::reorg_tests::storage().await;
    let (user, _) = withholding(&s).await;
    let tx = |n: u8| {
        let mut tx = bsv_rs::transaction::Transaction::new();
        let source = bsv_rs::transaction::TransactionInput::new(
            format!("{:064x}", 0xff - n).parse().unwrap(),
            0,
        );
        tx.add_input(source).unwrap();
        tx
    };
    let first = s.withheld_change_of(user).await.unwrap();
    let raw = tx(1).to_binary();
    let insert = "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
           description, txid, raw_tx, created_at, updated_at) \
         VALUES (?1, 'unproven', ?2, 1, 0, 'a payment', ?2, ?3, '2026-01-01', '2026-01-01')";
    sqlx::query(insert)
        .bind(user)
        .bind(tx(1).id())
        .bind(&raw)
        .execute(s.writer())
        .await
        .unwrap();
    for write in [
        "INSERT INTO outputs (user_id, transaction_id, spendable, change, vout, satoshis, \
           provided_by, purpose, type, created_at, updated_at) \
         SELECT 1, MAX(transaction_id), 1, 1, 0, 100, 'storage', 'change', 'P2PKH', '2026-01-01', \
           '2026-01-01' FROM transactions",
        "INSERT INTO proven_tx_reqs (txid, status, history, notify, raw_tx, created_at, updated_at) \
         SELECT txid, 'unmined', '{}', '{}', raw_tx, '2026-01-01', '2026-01-01' \
         FROM transactions ORDER BY transaction_id DESC LIMIT 1",
        "UPDATE proven_tx_reqs SET attempts = attempts + 1",
        "UPDATE transactions SET status = 'completed' WHERE raw_tx IS NOT NULL",
        "INSERT INTO monitor_events (event, details, created_at, updated_at) \
         VALUES ('other', '', '2026-01-01', '2026-01-01')",
        "INSERT INTO monitor_state (key, value) VALUES ('other', 1)",
    ] {
        sqlx::query(write).execute(s.writer()).await.unwrap();
        let kept = s.withheld_change_of(user).await.unwrap();
        assert!(std::sync::Arc::ptr_eq(&first, &kept), "read again after {write}");
    }
    // A payment that spends the withheld change, by its bytes alone.
    let mut child = bsv_rs::transaction::Transaction::new();
    let withheld =
        bsv_rs::transaction::TransactionInput::new(format!("{:064x}", 2).parse().unwrap(), 0);
    child.add_input(withheld).unwrap();
    sqlx::query(insert)
        .bind(user)
        .bind(child.id())
        .bind(child.to_binary())
        .execute(s.writer())
        .await
        .unwrap();
    let after = s.withheld_change_of(user).await.unwrap();
    assert!(!std::sync::Arc::ptr_eq(&first, &after), "not read again");
}

/// A read during a write answers what is committed, and keeps nothing that a
/// later one would take for the state after it.
#[tokio::test]
async fn a_read_during_a_write_is_not_taken_for_one_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.db");
    let s = StorageSqlx::open(path.to_str().unwrap()).await.unwrap();
    s.migrate("w", &"1".repeat(64)).await.unwrap();
    let (user, output) = withholding(&s).await;
    for kept_before in [false, true] {
        if kept_before {
            s.withheld_change_of(user).await.unwrap();
        }
        let mut write = s.write_tx().await.unwrap();
        sqlx::query("UPDATE transactions SET status = 'completed' WHERE reference = 'r0'")
            .execute(&mut *write)
            .await
            .unwrap();
        assert_eq!(s.withheld_change_of(user).await.unwrap().ids, [output]);
        write.commit().await.unwrap();
        assert!(s.withheld_change_of(user).await.unwrap().ids.is_empty());
        sqlx::query("UPDATE transactions SET status = 'failed' WHERE reference = 'r0'")
            .execute(s.writer())
            .await
            .unwrap();
        assert_eq!(s.withheld_change_of(user).await.unwrap().ids, [output]);
    }
}

/// A row that holds no amount is named by the listing that would show it, and
/// not by one its coin is withheld from.
#[tokio::test]
async fn a_withheld_row_that_holds_no_amount_is_not_named() {
    use crate::storage::sqlx::stored_index_tests::warnings::Warnings;
    let (heard, _guard) = Warnings::heard();
    let s = crate::storage::sqlx::reorg_tests::storage().await;
    let (user, output) = withholding(&s).await;
    let auth = crate::storage::AuthId::with_user_id("02aa", user);
    let args: bsv_rs::wallet::ListOutputsArgs =
        serde_json::from_value(serde_json::json!({"basket": "default"})).unwrap();
    let basket = s.find_or_create_default_basket(user).await.unwrap();
    for (root, named) in [("failed", 0), ("completed", 1)] {
        for change in [
            format!(
                "UPDATE outputs SET satoshis = -1, basket_id = {}",
                basket.basket_id
            ),
            format!("UPDATE transactions SET status = '{root}' WHERE reference = 'r0'"),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(change))
                .execute(s.writer())
                .await
                .unwrap();
        }
        heard.with("");
        let listed = crate::storage::WalletStorageReader::list_outputs(&s, &auth, args.clone());
        assert_eq!(listed.await.unwrap().total_outputs, 0);
        let said = heard.with("holds no amount");
        assert_eq!(said.len(), named, "{root}: {said:?}");
        let words = format!("outputs.outputId {output} holds -1");
        assert!(said.iter().all(|s| s.contains(&words)), "{said:?}");
    }
}
