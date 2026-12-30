//! What a purge leaves of a payment: its signed bytes, its bundle, what was
//! said of it, and why it ended. The Monitor's purge and the user's own, in
//! both orders.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/end_roads.rs"]
mod end_roads;
#[path = "common/standing.rs"]
mod standing;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::Transaction;
use bsv_rs::wallet::WalletInterface;
use bsv_wallet_toolbox_rs::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::GetStatusForTxidsResult;
use bsv_wallet_toolbox_rs::storage::PurgeParams;
use bsv_wallet_toolbox_rs::{AuthId, MonitorStorage, StorageSqlx, WalletStorageWriter};
use end_roads::*;
use standing::*;

const YEAR: i64 = 60 * 24 * 365;

/// Which purge runs first.
#[derive(Debug, Clone, Copy)]
enum First {
    Monitors,
    Users,
}

const ORDERS: [First; 2] = [First::Monitors, First::Users];

fn params(max_age_days: u32) -> PurgeParams {
    PurgeParams {
        max_age_days,
        purge_completed: true,
        purge_failed: true,
    }
}

async fn monitors(store: &StorageSqlx, days: u32) {
    MonitorStorage::purge_data(store, params(days))
        .await
        .unwrap();
}

async fn users(store: &StorageSqlx, days: u32) {
    let (id, identity): (i64, String) = sqlx::query_as("SELECT user_id, identity_key FROM users")
        .fetch_one(store.pool())
        .await
        .unwrap();
    let user = AuthId::with_user_id(identity, id);
    WalletStorageWriter::purge_data(store, &user, params(days))
        .await
        .unwrap();
}

/// Both purges of what is over `days` old.
async fn purges(store: &StorageSqlx, first: First, days: u32) {
    // A purge of what is over 0 days old leaves what was stamped just now.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    match first {
        First::Monitors => {
            monitors(store, days).await;
            users(store, days).await;
        }
        First::Users => {
            users(store, days).await;
            monitors(store, days).await;
        }
    }
}

// ---- a request stays as long as an ended row of its transaction does

/// Services by which no source knows any transaction or holds a proof.
fn knows_nothing() -> MockWalletServices {
    nobody_knows()
        .get_merkle_path_response(MockResponse::Error(
            MockErrorKind::ServiceError,
            "no proof".into(),
        ))
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            name: "status".into(),
            status: "success".into(),
            error: None,
            results: Vec::new(),
            heard: Vec::new(),
        }))
        .build()
}

/// How the payment ended.
#[derive(Debug, Clone, Copy)]
enum Ended {
    Aborted,
    Beaten,
    ReceivedAndLost,
}

/// A store with one payment that ended so, and its txid.
async fn ended(how: Ended) -> (StorageSqlx, String) {
    match how {
        Ended::Aborted | Ended::Beaten => {
            let road = match how {
                Ended::Aborted => Road::AbortSending,
                _ => Road::Beaten,
            };
            let mut line = line("sending", "unsent").await;
            line.ready(road).await;
            line.take(road).await.unwrap();
            (line.store, line.p)
        }
        Ended::ReceivedAndLost => received_and_lost().await,
    }
}

/// What the request holds: its word, the bytes, the bundle, the history.
type Held = (String, Vec<u8>, Option<Vec<u8>>, serde_json::Value);

async fn held(store: &StorageSqlx, txid: &str) -> Option<Held> {
    type Row = (String, Vec<u8>, Option<Vec<u8>>, String);
    let row: Option<Row> = sqlx::query_as(
        "SELECT status, raw_tx, input_beef, history FROM proven_tx_reqs WHERE txid = ?",
    )
    .bind(txid)
    .fetch_optional(store.pool())
    .await
    .unwrap();
    row.map(|(word, raw, bundle, history)| {
        (word, raw, bundle, serde_json::from_str(&history).unwrap())
    })
}

/// A year on, with the unfail pass run or not: the request of an ended
/// payment is there after both purges, whatever its word, with all it held.
#[tokio::test]
async fn both_purges_leave_the_request_of_an_ended_payment_whole() {
    let mut lost = Vec::new();
    for how in [Ended::Aborted, Ended::Beaten, Ended::ReceivedAndLost] {
        for word in [
            "as it ended",
            "failed",
            "invalid",
            "doubleSpend",
            "completed",
        ] {
            for (first, unfail) in [
                (First::Monitors, false),
                (First::Users, false),
                (First::Monitors, true),
            ] {
                let (store, txid) = ended(how).await;
                assert_eq!(standing::word(&store, &txid).await, "failed", "{how:?}");
                let posts = "UPDATE proven_tx_reqs SET history = json_set(history, '$.posts', \
                     json('{\"words\":{\"arc\":{\"status\":\"refused\"}}}')) WHERE txid = ?";
                sql(&store, posts, &txid).await;
                if word != "as it ended" {
                    sqlx::query("UPDATE proven_tx_reqs SET status = ? WHERE txid = ?")
                        .bind(word)
                        .bind(&txid)
                        .execute(store.writer())
                        .await
                        .unwrap();
                }
                pass(&store, YEAR).await;
                let before = held(&store, &txid).await.unwrap();
                assert!(before.2.is_some(), "{how:?}: a bundle");
                if unfail {
                    serve(&store, knows_nothing());
                    MonitorStorage::un_fail(&store).await.unwrap();
                    pass(&store, YEAR).await;
                }
                purges(&store, first, 30).await;
                let cell = format!("{how:?}, {word}, {first:?} first, unfail {unfail}");
                match held(&store, &txid).await {
                    None => lost.push(cell),
                    Some(after) => {
                        assert_eq!((&after.0, &after.1), (&before.0, &before.1), "{cell}");
                        assert_eq!(after.2, before.2, "{cell}");
                        for key in ["posts", "abort"] {
                            assert_eq!(after.3.get(key), before.3.get(key), "{cell}: {key}");
                        }
                        let notes = |of: &Held| of.3["notes"].as_array().cloned();
                        let (was, is) = (notes(&before).unwrap_or_default(), notes(&after));
                        let is = is.unwrap_or_default();
                        assert_eq!(is[..was.len()], was, "{cell}: the notes");
                    }
                }
            }
        }
    }
    assert!(lost.is_empty(), "requests deleted:\n{}", lost.join("\n"));
}

// ---- the last copy of a transaction's bytes

/// One transaction of a store: what its row and its request read, and where
/// its bytes are.
#[derive(Debug, Clone, Copy)]
struct Kind {
    /// The row's word; no row where `None`.
    row: Option<&'static str>,
    row_has_bytes: bool,
    /// The request's word; no request where `None`.
    request: Option<&'static str>,
    proof: Proof,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Proof {
    None,
    /// A proof row with the bytes, which the payment's row does not name.
    Unnamed,
    /// The same, named by the row and by the request.
    Named,
}

/// The `n`th transaction: bytes no other has.
fn nth(n: usize) -> Transaction {
    let mut tx = competitor(&format!("{:064x}", n + 1));
    tx.outputs_mut()[0].satoshis = Some(1_000 + n as u64);
    tx
}

const BUNDLE: &[u8] = b"a bundle";

/// A store of one transaction a kind, last touched `days` ago, and the txids
/// in that order.
async fn store_of(kinds: &[Kind], days: i64) -> (StorageSqlx, Vec<String>) {
    let root = PrivateKey::random();
    let (store, _) = open(&root, "1").await;
    store
        .find_or_insert_user(&root.public_key().to_hex())
        .await
        .unwrap();
    let at = chrono::Utc::now() - chrono::Duration::days(days);
    let mut txids = Vec::new();
    let mut write = store.write_tx().await.unwrap();
    for (n, kind) in kinds.iter().enumerate() {
        let tx = nth(n);
        let (raw, txid) = (tx.to_binary(), tx.id());
        if kind.proof != Proof::None {
            sqlx::query(
                "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, \
                 merkle_path, raw_tx) VALUES (?, 900000, 0, 'bb', 'cc', x'00', ?)",
            )
            .bind(&txid)
            .bind(&raw)
            .execute(&mut *write)
            .await
            .unwrap();
        }
        if let Some(word) = kind.row {
            sqlx::query(
                "INSERT INTO transactions (user_id, status, reference, is_outgoing, description, \
                 txid, raw_tx, input_beef, proven_tx_id, created_at, updated_at) \
                 SELECT MIN(user_id), ?1, ?2, 1, 'a payment', ?3, ?4, ?5, \
                 iif(?6, (SELECT proven_tx_id FROM proven_txs WHERE txid = ?3), NULL), ?7, ?7 \
                 FROM users",
            )
            .bind(word)
            .bind(format!("kind-{n}"))
            .bind(&txid)
            .bind(kind.row_has_bytes.then_some(raw.clone()))
            .bind(kind.row_has_bytes.then_some(BUNDLE))
            .bind(kind.proof == Proof::Named)
            .bind(at)
            .execute(&mut *write)
            .await
            .unwrap();
        }
        if let Some(word) = kind.request {
            sqlx::query(
                "INSERT INTO proven_tx_reqs (status, txid, raw_tx, input_beef, proven_tx_id, \
                 created_at, updated_at) VALUES (?1, ?2, ?3, ?4, \
                 iif(?5, (SELECT proven_tx_id FROM proven_txs WHERE txid = ?2), NULL), ?6, ?6)",
            )
            .bind(word)
            .bind(&txid)
            .bind(&raw)
            .bind(BUNDLE)
            .bind(kind.proof == Proof::Named)
            .bind(at)
            .execute(&mut *write)
            .await
            .unwrap();
        }
        txids.push(txid);
    }
    write.commit().await.unwrap();
    (store, txids)
}

/// Whether the store holds a copy of `txid` that hashes to it.
async fn has_a_copy(store: &StorageSqlx, txid: &str) -> bool {
    let copies: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT raw_tx FROM transactions WHERE txid = ?1 AND raw_tx IS NOT NULL \
         UNION ALL SELECT raw_tx FROM proven_tx_reqs WHERE txid = ?1 \
         UNION ALL SELECT raw_tx FROM proven_txs WHERE txid = ?1",
    )
    .bind(txid)
    .fetch_all(store.pool())
    .await
    .unwrap();
    let mut copies = copies.iter();
    copies.any(|raw| Transaction::from_binary(raw).is_ok_and(|tx| tx.id() == txid))
}

async fn has_a_bundle(store: &StorageSqlx, txid: &str) -> bool {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM transactions WHERE txid = ?1 AND input_beef = ?2) \
         OR EXISTS (SELECT 1 FROM proven_tx_reqs WHERE txid = ?1 AND input_beef = ?2)",
    )
    .bind(txid)
    .bind(BUNDLE)
    .fetch_one(store.pool())
    .await
    .unwrap()
}

/// The kinds of `kinds` the store holds no copy of, or, with no proof, no
/// bundle of, each with its count.
async fn without_a_copy(
    store: &StorageSqlx,
    kinds: &[Kind],
    txids: &[String],
) -> std::collections::BTreeMap<String, usize> {
    let mut without = std::collections::BTreeMap::new();
    for (kind, txid) in kinds.iter().zip(txids) {
        if !has_a_copy(store, txid).await {
            *without.entry(format!("{kind:?}")).or_default() += 1;
        }
        let bundled = kind.row_has_bytes || kind.request.is_some();
        if bundled && kind.proof == Proof::None && !has_a_bundle(store, txid).await {
            *without
                .entry(format!("the bundle of {kind:?}"))
                .or_default() += 1;
        }
    }
    without
}

/// Every word a row reads beside every word a request reads, wherever the
/// bytes are: after both purges, in both orders, at thirty days and at none,
/// each transaction the store held bytes of has a copy that hashes to it.
#[tokio::test]
async fn no_purge_removes_the_last_copy_of_a_transactions_bytes() {
    let rows = [
        None,
        Some("nosend"),
        Some("unsigned"),
        Some("unprocessed"),
        Some("sending"),
        Some("unproven"),
        Some("completed"),
        Some("failed"),
        Some("nonfinal"),
        Some("unfail"),
    ];
    let requests = [
        None,
        Some("nosend"),
        Some("unsent"),
        Some("unmined"),
        Some("completed"),
        Some("failed"),
        Some("invalid"),
        Some("doubleSpend"),
    ];
    let mut kinds = Vec::new();
    for row in rows {
        for request in requests {
            for proof in [Proof::None, Proof::Unnamed, Proof::Named] {
                for row_has_bytes in [false, true] {
                    let bytes = row_has_bytes || request.is_some() || proof != Proof::None;
                    if !bytes || (row.is_none() && row_has_bytes) {
                        continue;
                    }
                    kinds.push(Kind {
                        row,
                        row_has_bytes,
                        request,
                        proof,
                    });
                }
            }
        }
    }
    let mut wrong = String::new();
    for days in [30, 0] {
        for first in ORDERS {
            let (store, txids) = store_of(&kinds, 60).await;
            purges(&store, first, days).await;
            // And again, over what the first left.
            purges(&store, first, days).await;
            for (kind, n) in without_a_copy(&store, &kinds, &txids).await {
                wrong += &format!("{days} days, {first:?} first: {n} of {kind}\n");
            }
        }
    }
    assert!(wrong.is_empty(), "no copy is left:\n{wrong}");
}

/// A store as one of an older version is: 756 transactions with no bytes on
/// their own row, whose requests hold them.
#[tokio::test]
async fn a_store_whose_requests_hold_the_only_bytes_keeps_them() {
    let kind = |row, request, proof| Kind {
        row: Some(row),
        row_has_bytes: false,
        request: Some(request),
        proof,
    };
    let mut kinds = Vec::new();
    for n in 0..714 {
        let proof = [Proof::Named, Proof::Unnamed, Proof::None][n % 3];
        let word = ["completed", "invalid", "failed"][n / 3 % 3];
        kinds.push(kind("completed", word, proof));
    }
    kinds.extend([kind("failed", "doubleSpend", Proof::None)].repeat(30));
    kinds.extend([kind("failed", "invalid", Proof::None)].repeat(11));
    kinds.push(kind("nosend", "nosend", Proof::None));
    assert_eq!(kinds.len(), 756);
    let mut wrong = String::new();
    for days in [30, 0] {
        for first in ORDERS {
            let (store, txids) = store_of(&kinds, 60).await;
            purges(&store, first, days).await;
            for (kind, n) in without_a_copy(&store, &kinds, &txids).await {
                wrong += &format!("{days} days, {first:?} first: {n} of {kind}\n");
            }
        }
    }
    assert!(wrong.is_empty(), "no copy is left:\n{wrong}");
}

// ---- what a payment that left the wallet was

/// A payment to somebody, told as its caller tells it.
async fn told(w: &W, n: usize) -> String {
    let mut args = payment_of(700, true, true);
    args.description = format!("payment {n}");
    args.labels.as_mut().unwrap().push(format!("order-{n}"));
    let output = &mut args.outputs.as_mut().unwrap()[0];
    output.output_description = format!("to somebody, {n}");
    output.custom_instructions = Some(format!("{{\"payee\":\"02{n:064x}\"}}"));
    output.basket = Some("paid".into());
    output.tags = Some(vec![format!("payee-{n}")]);
    let paid = w.create_action(args, APP).await.unwrap();
    paid.txid.unwrap().to_string()
}

/// What the store says of what `txid` paid: each output's rows with its tags,
/// the payment's description and labels, and its proof.
async fn paid_and_proven(store: &StorageSqlx, txid: &str) -> Vec<String> {
    let outputs = "SELECT json_array(o.vout, o.satoshis, hex(o.locking_script), \
          o.output_description, o.custom_instructions, o.derivation_prefix, \
          o.derivation_suffix, o.sender_identity_key, o.type, o.purpose, o.change, o.txid, \
          (SELECT json_group_array(g.tag) FROM output_tags_map m \
             JOIN output_tags g USING (output_tag_id) WHERE m.output_id = o.output_id)) \
        FROM outputs o JOIN transactions t USING (transaction_id) WHERE t.txid = ?1 \
        ORDER BY o.vout";
    let payment = "SELECT json_array(t.description, t.reference, t.satoshis, \
          (SELECT json_group_array(l.label) FROM tx_labels_map m \
             JOIN tx_labels l USING (tx_label_id) WHERE m.transaction_id = t.transaction_id)) \
        FROM transactions t WHERE t.txid = ?1";
    let proof = "SELECT json_array(height, block_hash, merkle_root, hex(merkle_path)) \
        FROM proven_txs WHERE txid = ?1";
    let mut said = Vec::new();
    for read in [payment, outputs, proof] {
        let rows: Vec<String> = sqlx::query_scalar(read)
            .bind(txid)
            .fetch_all(store.pool())
            .await
            .unwrap();
        said.extend(rows);
    }
    said
}

/// A payment of every word a row reads, and mined ones with their proof: after
/// both purges, at thirty days and at none, each has its signed bytes, the
/// rows of what it paid with all its caller said of them, the derivation of
/// the wallet's own output, and once mined its proof.
#[tokio::test]
async fn every_payment_keeps_its_bytes_what_it_paid_and_its_proof() {
    for days in [30, 0] {
        for first in ORDERS {
            let root = PrivateKey::random();
            let (store, w) = open(&root, "1").await;
            let mut payments = Vec::new();
            for (n, (row, request)) in [
                ("nosend", "nosend"),
                ("unprocessed", "unprocessed"),
                ("sending", "unsent"),
                ("unproven", "unmined"),
                ("nonfinal", "nonfinal"),
                ("failed", "invalid"),
                ("failed", "failed"),
                ("failed", "doubleSpend"),
                ("unfail", "unfail"),
                ("completed", "completed"),
                ("completed", "invalid"),
                // Mined by an older store's word: no proof row.
                ("completed", "failed"),
            ]
            .into_iter()
            .enumerate()
            {
                let suffix = bsv_rs::primitives::to_base64(format!("suffix-{n}").as_bytes());
                fund(&root, &w, &suffix).await;
                let txid = told(&w, n).await;
                if (row, request) == ("completed", "completed") {
                    seen(&store, &txid).await;
                    mined(&store, &txid).await;
                } else {
                    set_words(&store, &txid, row, request).await;
                }
                payments.push((txid, row, request));
            }
            pass(&store, YEAR).await;
            let mut before = Vec::new();
            for (txid, row, request) in &payments {
                assert_eq!(word(&store, txid).await, *row);
                let said = paid_and_proven(&store, txid).await;
                // The payment, what it paid and its change; a proof if mined.
                let proven = usize::from(*request == "completed");
                assert_eq!(said.len(), 3 + proven, "{said:?}");
                assert!(said[1].contains("payee") && said[1].contains("somebody"));
                before.push(said);
            }
            purges(&store, first, days).await;
            for ((txid, row, request), before) in payments.iter().zip(before) {
                let cell = format!("{row}/{request}, {days} days, {first:?} first");
                assert!(has_a_copy(&store, txid).await, "{cell}: the bytes");
                assert_eq!(paid_and_proven(&store, txid).await, before, "{cell}");
            }
        }
    }
}

// ---- the record of a hand-over is evidence for a person alone

/// A `noSend` payment is recorded as given to its caller. With the record and
/// with it taken away: the abort, the pick, the listing, a sync's merge, each
/// pass of the Monitor and both purges answer the same.
#[tokio::test]
async fn the_record_of_a_hand_over_decides_nothing() {
    let mut answers = Vec::new();
    for recorded in [true, false] {
        let root = PrivateKey::random();
        let identity = root.public_key().to_hex();
        let (store, w) = open(&root, "1").await;
        let mut payments = Vec::new();
        for suffix in &SUFFIXES[..2] {
            fund(&root, &w, suffix).await;
            let made = w.create_action(payment_of(1000, true, true), APP).await;
            payments.push(made.unwrap().txid.unwrap().to_string());
        }
        let count = "SELECT COUNT(*) FROM action_records WHERE bytes_returned = 1";
        let given: i64 = sqlx::query_scalar(count)
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(given, 2);
        if !recorded {
            for txid in &payments {
                let gone = "DELETE FROM action_records WHERE txid = ?";
                sql(&store, gone, txid).await;
            }
        }
        let [kept, given_up] = [&payments[0], &payments[1]];
        serve(&store, knows_nothing());
        let mut said = vec![format!("{:?}", try_abort(&w, given_up).await)];
        let (other, _) = open(&root, "2").await;
        sync(&store, &other, &identity).await;
        for step in 0..4 {
            match step {
                0 => {}
                1 => {
                    pass(&store, 60 * 24).await;
                    MonitorStorage::abort_abandoned(&store, std::time::Duration::ZERO)
                        .await
                        .unwrap();
                    MonitorStorage::send_waiting_transactions(&store, std::time::Duration::ZERO)
                        .await
                        .unwrap();
                    MonitorStorage::synchronize_transaction_statuses(&store)
                        .await
                        .unwrap();
                    MonitorStorage::un_fail(&store).await.unwrap();
                    MonitorStorage::review_status(&store).await.unwrap();
                }
                2 => {
                    pass(&store, YEAR).await;
                    purges(&store, First::Monitors, 0).await;
                }
                _ => {
                    let made = w.create_action(payment_of(700, true, true), APP).await;
                    said.push(format!("a payment: {}", made.is_ok()));
                    said.push(format!("{:?}", try_abort(&w, kept).await));
                }
            }
            for store in [&store, &other] {
                for txid in [kept, given_up] {
                    said.push(format!(
                        "{} {:?} {}",
                        word(store, txid).await,
                        request(store, txid).await,
                        coin(store, txid).await.0,
                    ));
                }
            }
            said.push(listed(&w).await.len().to_string());
        }
        answers.push(said);
    }
    assert_eq!(answers[0], answers[1]);
}

// ---- a rival's bytes outlive its proof

/// A payment, received or the wallet's own, lost to a rival's proof, and the
/// block then leaves: the proof row goes, and the rival's signed bytes, which
/// no other table holds, stay with where its proof stood, through both purges.
#[tokio::test]
async fn a_rivals_bytes_outlive_its_proof() {
    for received in [true, false] {
        let (store, rival) = if received {
            let (store, _, funds) = funded(1).await;
            let rival = lose(&store, &funds[0]).await;
            (store, rival)
        } else {
            let mut line = line("sending", "unsent").await;
            line.ready(Road::Beaten).await;
            line.take(Road::Beaten).await.unwrap();
            let rival = competitor(&line.funds[0]).id();
            (line.store, rival)
        };
        assert!(has_a_copy(&store, &rival).await);
        assert!(store.demote_stale_proof(&rival).await.unwrap());
        assert!(!has_a_copy(&store, &rival).await, "of the wallet's tables");
        pass(&store, YEAR).await;
        purges(&store, First::Monitors, 0).await;
        type Kept = (Vec<u8>, i64, i64, String);
        let kept: Option<Kept> = sqlx::query_as(
            "SELECT raw_tx, proven, height, merkle_root FROM spenders WHERE txid = ?",
        )
        .bind(&rival)
        .fetch_optional(store.pool())
        .await
        .unwrap();
        let (raw, proven, height, root) = kept.expect("the rival's bytes");
        assert_eq!(Transaction::from_binary(&raw).unwrap().id(), rival);
        assert_eq!((proven, height), (0, i64::from(HEIGHT)));
        assert_eq!(root.len(), 64);
    }
}

/// A demotion of a proof of the wallet's own payment, whose rows hold its
/// bytes already, keeps no second copy.
#[tokio::test]
async fn a_payment_the_store_holds_is_not_kept_twice() {
    let (store, w, _) = funded(1).await;
    let p = pay(&w, 1000).await;
    seen(&store, &p).await;
    mined(&store, &p).await;
    pass(&store, YEAR).await;
    purges(&store, First::Users, 30).await;
    assert!(store.demote_stale_proof(&p).await.unwrap());
    assert!(has_a_copy(&store, &p).await);
    let kept: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM spenders")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(kept, 0);
}
