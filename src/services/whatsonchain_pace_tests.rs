//! WhatsOnChain serves three requests a second to a caller with no API key.
//! Each test stands local servers in the explorers' places and reads the
//! times the requests reached WhatsOnChain's. Nothing here touches the
//! network.

use super::*;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

type Arrivals = StdArc<Mutex<Vec<Instant>>>;

/// The status of a request that is never answered.
const NEVER: u16 = 0;

/// A server that answers each path by `answer` after 50 ms, and the times
/// its requests arrived.
async fn server(
    answer: impl Fn(&str) -> (u16, String) + Send + Sync + 'static,
) -> (String, Arrivals) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let arrivals = Arrivals::default();
    let (seen, answer) = (arrivals.clone(), StdArc::new(answer));
    tokio::spawn(async move {
        loop {
            let (mut c, _) = listener.accept().await.unwrap();
            let (seen, answer) = (seen.clone(), answer.clone());
            tokio::spawn(async move {
                let mut head = Vec::new();
                let mut b = [0u8; 4096];
                while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                    match c.read(&mut b).await {
                        Ok(n) if n > 0 => head.extend_from_slice(&b[..n]),
                        _ => return,
                    }
                }
                seen.lock().unwrap().push(Instant::now());
                let head = String::from_utf8_lossy(&head).to_string();
                tokio::time::sleep(Duration::from_millis(50)).await;
                let (status, body) = answer(head.split(' ').nth(1).unwrap());
                if status == NEVER {
                    std::future::pending::<()>().await;
                }
                let _ = c
                    .write_all(
                        format!(
                            "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\n\
                             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await;
            });
        }
    });
    (url, arrivals)
}

/// The most requests that arrived within any one second.
fn peak(arrivals: &Arrivals) -> usize {
    let times = arrivals.lock().unwrap();
    times
        .iter()
        .map(|from| {
            times
                .iter()
                .filter(|t| **t >= *from && **t < *from + Duration::from_secs(1))
                .count()
        })
        .max()
        .unwrap_or(0)
}

/// The coins of [`a_pass_due`]: half withheld, half due a re-check.
#[cfg(feature = "sqlite")]
const COINS: usize = 16;

/// A store whose next pass of the unfail task has eight outputs withheld and
/// eight re-checks to ask about, the real ladder over local servers, and the
/// times WhatsOnChain's was asked. A transaction has no proof at any of them.
#[cfg(feature = "sqlite")]
async fn a_pass_due() -> (crate::StorageSqlx, StdArc<Services>, Arrivals) {
    use crate::storage::{WalletStorageProvider, WalletStorageWriter};
    let txid = "ab".repeat(32);
    let script = vec![0x51u8, 0x02];
    let (listed, sh) = (txid.clone(), hex::encode(&script));
    let (woc_url, woc) = server(move |path| {
        if !path.contains("/unspent/all") {
            return (404, String::new());
        }
        let rows: Vec<String> = (0..COINS)
            .map(|i| format!(r#"{{"height":1,"tx_pos":{i},"tx_hash":"{listed}","value":1}}"#))
            .collect();
        (
            200,
            format!(r#"{{"script":"x","result":[{}]}}"#, rows.join(",")),
        )
    })
    .await;
    let (bananablocks_url, _) = server(move |path| {
        if !path.contains("/txo/") {
            return (404, String::new());
        }
        (200, format!(r#"{{"script_pubkey":"{sh}","spent":false}}"#))
    })
    .await;
    let listed = txid.clone();
    let (bitails_url, _) = server(move |path| {
        if !path.contains("/unspent") {
            return (404, String::new());
        }
        let rows: Vec<String> = (0..COINS)
            .map(|i| format!(r#"{{"txid":"{listed}","vout":{i},"satoshis":1}}"#))
            .collect();
        (200, format!(r#"{{"unspent":[{}]}}"#, rows.join(",")))
    })
    .await;
    let services = StdArc::new(super::rule_28_tests::services_with_three(
        crate::services::arcade_test_options().with_chaintracks_url("http://127.0.0.1:9"),
        &woc_url,
        &bananablocks_url,
        &bitails_url,
    ));

    let s = crate::StorageSqlx::in_memory().await.unwrap();
    s.migrate("pace", &"1".repeat(64)).await.unwrap();
    s.make_available().await.unwrap();
    let (user, _) = s.find_or_insert_user(&"02".repeat(33)).await.unwrap();
    for (reference, status, tx) in [
        ("source", "completed", txid.clone()),
        ("holder", "failed", "cd".repeat(32)),
    ] {
        sqlx::query(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, description, txid, raw_tx) \
             VALUES (?, ?, ?, 1, 'd', ?, X'00')",
        )
        .bind(user.user_id)
        .bind(status)
        .bind(reference)
        .bind(tx)
        .execute(s.writer())
        .await
        .unwrap();
    }
    for i in 0..COINS {
        let withheld = i < COINS / 2;
        let id = sqlx::query(
            "INSERT INTO outputs (user_id, transaction_id, spendable, change, vout, satoshis, \
             provided_by, purpose, type, txid, spent_by, locking_script) \
             VALUES (?, 1, 0, 1, ?, 1, 'storage', 'change', 'P2PKH', ?, ?, ?)",
        )
        .bind(user.user_id)
        .bind(i as i64)
        .bind(&txid)
        .bind((!withheld).then_some(2i64))
        .bind(&script)
        .execute(s.writer())
        .await
        .unwrap()
        .last_insert_rowid();
        if withheld {
            sqlx::query("INSERT INTO monitor_events (event, details) VALUES ('outputWithheld', ?)")
                .bind(format!("outputId={id} {txid}.{i}"))
                .execute(s.writer())
                .await
                .unwrap();
        }
    }
    s.set_services(services.clone());
    (s, services, woc)
}

/// Eight outputs withheld and eight re-checks due, in one pass of the unfail
/// task over the real ladder, a caller's own read beside it: WhatsOnChain
/// gets at most three requests in any one second, and every coin opens.
#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_sends_whatsonchain_at_most_three_requests_a_second() {
    use crate::storage::MonitorStorage;
    let (s, services, woc) = a_pass_due().await;

    let began = Instant::now();
    let pass = tokio::spawn(async move { (s.un_fail().await, s) });
    // A door that asks WhatsOnChain while the pass runs.
    let mut longest = Duration::ZERO;
    while !pass.is_finished() {
        let asked = Instant::now();
        services
            .whatsonchain
            .get_spender(&"ef".repeat(32), 0)
            .await
            .expect("a 404 is an answer");
        longest = longest.max(asked.elapsed());
        tokio::time::sleep(Duration::from_millis(900)).await;
    }
    let (passed, s) = pass.await.unwrap();
    passed.expect("the pass");
    let open: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM outputs WHERE spendable = 1")
        .fetch_one(s.pool())
        .await
        .unwrap();
    let sent = woc.lock().unwrap().len();
    println!(
        "{sent} requests in {:?}, at most {} a second; the door's longest answer {longest:?}",
        began.elapsed(),
        peak(&woc)
    );
    assert_eq!(open, COINS as i64);
    assert!(peak(&woc) <= 3, "{} in one second", peak(&woc));
}

/// [`a_pass_due`] with a user who holds eight payments no block has, each
/// older than the age a proof is asked for at, their one parent proven.
#[cfg(feature = "sqlite")]
async fn eight_payments_beside_a_pass() -> (crate::StorageSqlx, i64, Arrivals) {
    use bsv_rs::transaction::{MerklePath, MerklePathLeaf, MockChainTracker};
    let (s, _, woc) = a_pass_due().await;
    s.set_chain_tracker(StdArc::new(MockChainTracker::always_valid(900_000)))
        .await;
    let spend_of = |parent: &str, vout: u32| {
        let mut tx = bsv_rs::transaction::Transaction::new();
        let parent = bsv_rs::Txid::from_hex(parent).unwrap();
        let mut input = bsv_rs::transaction::TransactionInput::new(parent, vout);
        input.unlocking_script = Some(bsv_rs::script::UnlockingScript::from_hex("51").unwrap());
        tx.inputs_mut().push(input);
        for _ in 0..8 {
            tx.outputs_mut()
                .push(bsv_rs::transaction::TransactionOutput {
                    satoshis: Some(1_000),
                    locking_script: bsv_rs::script::LockingScript::from_hex("51").unwrap(),
                    change: false,
                });
        }
        (tx.id().to_string(), tx.to_binary())
    };
    let (parent, raw) = spend_of(&"11".repeat(32), 0);
    let path = MerklePath {
        block_height: 800_000,
        path: vec![vec![MerklePathLeaf::new_txid(
            0,
            bsv_rs::Txid::from_hex(&parent).unwrap(),
        )]],
    };
    sqlx::query(
        "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
         VALUES (?, 800000, 0, 'b', ?, ?, ?)",
    )
    .bind(&parent)
    .bind(&parent)
    .bind(path.to_binary().unwrap())
    .bind(raw)
    .execute(s.writer())
    .await
    .unwrap();
    let user: i64 = sqlx::query_scalar("SELECT MIN(user_id) FROM users")
        .fetch_one(s.pool())
        .await
        .unwrap();
    let basket = s.find_or_create_default_basket(user).await.unwrap();
    for vout in 0..8 {
        let (txid, raw) = spend_of(&parent, vout);
        let id = sqlx::query(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, description, txid, raw_tx, created_at) \
             VALUES (?, 'unproven', ?, 0, 'd', ?, ?, '2026-01-01 00:00:00')",
        )
        .bind(user)
        .bind(&txid)
        .bind(&txid)
        .bind(raw)
        .execute(s.writer())
        .await
        .unwrap()
        .last_insert_rowid();
        sqlx::query(
            "INSERT INTO outputs (user_id, transaction_id, basket_id, spendable, change, vout, satoshis, \
             provided_by, purpose, type, txid, locking_script) \
             VALUES (?, ?, ?, 1, 0, 0, 1000, 'storage', 'receive', 'P2PKH', ?, X'51')",
        )
        .bind(user)
        .bind(id)
        .bind(basket.basket_id)
        .bind(&txid)
        .execute(s.writer())
        .await
        .unwrap();
    }
    (s, user, woc)
}

/// `listOutputs` with whole transactions: how long it took, and its BEEF,
/// which passes the crate's own check.
#[cfg(feature = "sqlite")]
async fn listed_beef(s: &crate::StorageSqlx, user: i64) -> (Duration, bsv_rs::transaction::Beef) {
    use crate::storage::{beef_verification::verify_beef_merkle_proofs, BeefVerificationMode};
    use bsv_rs::transaction::{Beef, MockChainTracker};
    let args = bsv_rs::wallet::ListOutputsArgs {
        basket: "default".into(),
        tags: None,
        tag_query_mode: None,
        include: Some(bsv_rs::wallet::OutputInclude::EntireTransactions),
        include_custom_instructions: None,
        include_tags: None,
        include_labels: None,
        limit: Some(100),
        offset: None,
        seek_permission: None,
    };
    let auth = crate::AuthId::with_user_id("02".repeat(33), user);
    let asked = Instant::now();
    let listed = crate::WalletStorageReader::list_outputs(s, &auth, args)
        .await
        .unwrap();
    let took = asked.elapsed();
    let mut beef = Beef::from_binary(&listed.beef.unwrap()).unwrap();
    assert!(beef.verify_valid(false).valid);
    let tracker = MockChainTracker::always_valid(900_000);
    let known = Default::default();
    let mode = BeefVerificationMode::Strict;
    assert!(verify_beef_merkle_proofs(&mut beef, &tracker, mode, &known)
        .await
        .unwrap());
    (took, beef)
}

/// [`listed_beef`]'s time, its BEEF holding the eight and their parent.
#[cfg(feature = "sqlite")]
async fn listed(s: &crate::StorageSqlx, user: i64) -> Duration {
    let (took, beef) = listed_beef(s, user).await;
    assert_eq!(beef.txs().len(), 9);
    took
}

/// Issue #927: a door that builds a BEEF does not wait at the gate for proofs
/// it can answer without. Beside a running pass, eight transactions of the
/// wallet waiting for their block: the first call spends its one second on
/// them, the next asks nothing, and three at once answer as one does.
#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_door_does_not_queue_for_proofs_beside_a_pass() {
    use crate::storage::MonitorStorage;
    let proofs = |woc: &Arrivals| woc.lock().unwrap().len();
    let (s, user, _) = eight_payments_beside_a_pass().await;
    let pass = tokio::spawn({
        let s = s.clone();
        async move { s.un_fail().await }
    });
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let first = listed(&s, user).await;
    let second = listed(&s, user).await;
    assert!(!pass.is_finished(), "the pass ran beside both calls");
    pass.abort();

    let (s, user, woc) = eight_payments_beside_a_pass().await;
    let pass = tokio::spawn({
        let s = s.clone();
        async move { s.un_fail().await }
    });
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let at_once = futures::future::join_all((0..3).map(|_| listed(&s, user))).await;
    assert!(!pass.is_finished(), "the pass ran beside the three");
    pass.abort();
    let _ = pass.await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let sent = proofs(&woc);
    listed(&s, user).await;
    let more = proofs(&woc) - sent;

    println!(
        "first {first:?}, second {second:?}, three at once {at_once:?}, {more} requests after"
    );
    assert!(first < Duration::from_millis(1500), "{first:?}");
    assert!(second < Duration::from_millis(100), "{second:?}");
    assert!(
        at_once.iter().all(|t| *t < Duration::from_secs(2)),
        "{at_once:?}"
    );
    assert_eq!(more, 0, "a call after them sends no request");
}

/// Eight transactions waiting for their block, of which only the last a walk
/// comes to is mined, and no monitor pass: the gate lets a call ask for three,
/// and each interval's call begins with those the one before did not come to.
/// `chained`: each spends the next and the wallet lists the newest alone, so
/// a walk meets the mined one only at the end of the chain.
#[cfg(feature = "sqlite")]
async fn the_eighths_proof_is_carried_by_the_third_interval(chained: bool) {
    use crate::storage::{MonitorStorage, WalletStorageProvider};
    use bsv_rs::transaction::{MerklePath, MerklePathLeaf};
    let (s, user, _) = eight_payments_beside_a_pass().await;
    s.set_max_acceptable_proof_height(u32::MAX).await.unwrap();
    if chained {
        chain_the_eight(&s).await;
    }
    // In the order a walk comes to them.
    let order = if chained { "DESC" } else { "ASC" };
    let waiting: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT txid FROM transactions WHERE status = 'unproven' ORDER BY transaction_id {order}"
    )))
    .fetch_all(s.pool())
    .await
    .unwrap();
    assert_eq!(waiting.len(), 8);
    let mined = waiting[7].clone();

    let asked = StdArc::new(Mutex::new(Vec::<usize>::new()));
    let (seen, of, block) = (asked.clone(), mined.clone(), "b".repeat(64));
    let sibling = "c".repeat(64);
    let id = bsv_rs::Txid::from_hex(&mined).unwrap();
    let leaves = vec![
        MerklePathLeaf::new_txid(0, id),
        MerklePathLeaf::new(
            1,
            bsv_rs::transaction::MerkleHash::from_hex(&sibling).unwrap(),
        ),
    ];
    let path = MerklePath {
        block_height: 800_001,
        path: vec![leaves],
    };
    let root = path.compute_root(Some(id)).unwrap().to_string();
    let (woc_url, woc) = server(move |path| {
        let Some(i) = waiting.iter().position(|t| path.contains(t.as_str())) else {
            return (404, String::new());
        };
        seen.lock().unwrap().push(i + 1);
        if !path.contains("proof/tsc") || !path.contains(&of) {
            return (404, String::new());
        }
        let proof =
            format!(r#"[{{"index":0,"txOrId":"{of}","target":"{block}","nodes":["{sibling}"]}}]"#);
        (200, proof)
    })
    .await;
    let (headers_url, _) = server(move |_| {
        let header = serde_json::json!({
            "status": "success",
            "value": {
                "version": 536870912u32, "previousHash": "0".repeat(64), "merkleRoot": root,
                "time": 1700000000u32, "bits": 402917821u32, "nonce": 7u32,
                "height": 800001, "hash": "b".repeat(64),
            },
        });
        (200, header.to_string())
    })
    .await;
    let (none_url, _) = server(|_| (404, String::new())).await;
    s.set_services(StdArc::new(super::rule_28_tests::services_with_three(
        crate::services::arcade_test_options().with_chaintracks_url(&headers_url),
        &woc_url,
        &none_url,
        &none_url,
    )));

    let mut carried_by = None;
    for interval in 1..=3 {
        asked.lock().unwrap().clear();
        let (first, beef) = listed_beef(&s, user).await;
        let sent = woc.lock().unwrap().len();
        let (second, _) = listed_beef(&s, user).await;
        let more = woc.lock().unwrap().len() - sent;
        let proven = beef.find_txid(id).unwrap().bump_index().is_some();
        println!(
            "chained {chained}, interval {interval}: first {first:?} asked {:?}, \
             second {second:?} {more} requests, the eighth's proof carried {proven}",
            asked.lock().unwrap()
        );
        assert!(first < Duration::from_millis(1500), "{first:?}");
        assert!(second < Duration::from_millis(100), "{second:?}");
        assert_eq!(more, 0, "a call within the interval sends no request");
        if proven {
            carried_by.get_or_insert(interval);
        }
        // The interval passes, and the gate's second with it.
        s.proof_asks().backdate(Duration::from_secs(90));
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert!(carried_by.is_some(), "not within three intervals");
}

/// [`eight_payments_beside_a_pass`]'s eight made a chain, each spending the
/// one before it, and only the newest one's output listed.
#[cfg(feature = "sqlite")]
async fn chain_the_eight(s: &crate::StorageSqlx) {
    let rows: Vec<(i64, Vec<u8>)> = sqlx::query_as(
        "SELECT transaction_id, raw_tx FROM transactions WHERE status = 'unproven' \
         ORDER BY transaction_id",
    )
    .fetch_all(s.pool())
    .await
    .unwrap();
    let mut before = None;
    for (id, raw) in rows {
        let mut tx = bsv_rs::transaction::Transaction::from_binary(&raw).unwrap();
        if let Some(parent) = before {
            let mut input = bsv_rs::transaction::TransactionInput::new(parent, 0);
            input.unlocking_script = Some(bsv_rs::script::UnlockingScript::from_hex("51").unwrap());
            *tx.inputs_mut() = vec![input];
        }
        let raw = tx.to_binary();
        let txid = bsv_rs::transaction::Transaction::from_binary(&raw)
            .unwrap()
            .id();
        before = Some(bsv_rs::Txid::from_hex(&txid).unwrap());
        for (sql, blob) in [
            (
                "UPDATE transactions SET txid = ?, raw_tx = ? WHERE transaction_id = ?",
                raw,
            ),
            (
                "UPDATE outputs SET txid = ?, locking_script = ? WHERE transaction_id = ?",
                vec![0x51],
            ),
        ] {
            sqlx::query(sql)
                .bind(&txid)
                .bind(blob)
                .bind(id)
                .execute(s.writer())
                .await
                .unwrap();
        }
    }
    sqlx::query(
        "DELETE FROM outputs WHERE purpose = 'receive' \
         AND output_id < (SELECT MAX(output_id) FROM outputs)",
    )
    .execute(s.writer())
    .await
    .unwrap();
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_walks_asks_take_turns_across_intervals() {
    the_eighths_proof_is_carried_by_the_third_interval(false).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_walks_asks_down_a_chain_take_turns_across_intervals() {
    the_eighths_proof_is_carried_by_the_third_interval(true).await;
}

/// WhatsOnChain answers no request: the ask that had a call's whole second
/// had its turn, and the next interval's call begins with another.
#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ask_never_answered_does_not_keep_its_place() {
    use crate::storage::WalletStorageProvider;
    let (s, user, _) = eight_payments_beside_a_pass().await;
    let asked = StdArc::new(Mutex::new(Vec::<String>::new()));
    let seen = asked.clone();
    let (woc_url, _) = server(move |path| {
        seen.lock().unwrap().push(path.to_string());
        (NEVER, String::new())
    })
    .await;
    let (none_url, _) = server(|_| (404, String::new())).await;
    s.set_services(StdArc::new(super::rule_28_tests::services_with_three(
        crate::services::arcade_test_options().with_chaintracks_url("http://127.0.0.1:9"),
        &woc_url,
        &none_url,
        &none_url,
    )));
    for _ in 0..3 {
        listed(&s, user).await;
        s.proof_asks().backdate(Duration::from_secs(90));
    }
    // The server notes a path 50 ms after it came.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let asked = asked.lock().unwrap();
    let different: std::collections::HashSet<_> = asked.iter().collect();
    assert_eq!((asked.len(), different.len()), (3, 3), "{asked:?}");
}

/// The break-glass header read of WhatsOnChain waits its turn too.
#[tokio::test]
async fn the_break_glass_root_read_is_held_to_three_a_second() {
    use bsv_rs::transaction::ChainTracker;
    let (woc_url, woc) = server(|_| (404, String::new())).await;
    let primary = ChaintracksServiceClient::new(ChaintracksConfig {
        url: "http://127.0.0.1:9".to_string(),
        api_key: None,
    });
    let tracker = FallbackChainTracker::with_break_glass_explorers(primary, &woc_url, &woc_url);
    for height in 1..=5 {
        let _ = tracker
            .is_valid_root_for_height(&"a".repeat(64), height)
            .await;
    }
    assert_eq!(woc.lock().unwrap().len(), 5);
    assert!(peak(&woc) <= 3, "{} in one second", peak(&woc));
}

/// An API key buys its own rate, which the provider does not know: a keyed
/// provider sends at once.
#[tokio::test]
async fn a_keyed_provider_is_not_paced() {
    let (woc_url, woc) = server(|_| (404, String::new())).await;
    let keyed = WhatsOnChain::with_base_url_and_config(
        Chain::Main,
        &woc_url,
        WhatsOnChainConfig::with_api_key("a-key"),
    );
    let txid = "ef".repeat(32);
    let asks = (0..6).map(|vout| keyed.get_spender(&txid, vout));
    for answer in futures::future::join_all(asks).await {
        assert_eq!(answer.unwrap(), None);
    }
    assert_eq!(peak(&woc), 6);
}
