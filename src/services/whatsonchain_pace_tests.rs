//! WhatsOnChain serves three requests a second to a caller with no API key.
//! Each test stands local servers in the explorers' places and reads the
//! times the requests reached WhatsOnChain's. Nothing here touches the
//! network.

use super::*;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

type Arrivals = StdArc<Mutex<Vec<Instant>>>;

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

/// Eight outputs withheld and eight re-checks due, in one pass of the unfail
/// task over the real ladder, a caller's own read beside it: WhatsOnChain
/// gets at most three requests in any one second, and every coin opens.
#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_sends_whatsonchain_at_most_three_requests_a_second() {
    use crate::storage::{MonitorStorage, WalletStorageProvider, WalletStorageWriter};
    const EACH: usize = 8;
    const COINS: usize = 2 * EACH;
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
    let (bananablocks_url, _) =
        server(move |_| (200, format!(r#"{{"script_pubkey":"{sh}","spent":false}}"#))).await;
    let listed = txid.clone();
    let (bitails_url, _) = server(move |_| {
        let rows: Vec<String> = (0..COINS)
            .map(|i| format!(r#"{{"txid":"{listed}","vout":{i},"satoshis":1}}"#))
            .collect();
        (200, format!(r#"{{"unspent":[{}]}}"#, rows.join(",")))
    })
    .await;
    let services = StdArc::new(super::rule_28_tests::services_with_three(
        crate::services::arcade_test_options(),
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
        let withheld = i < EACH;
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
