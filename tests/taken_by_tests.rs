//! Each broadcaster says which word its success is (`TakenBy`): it has the
//! bytes, a node holds the transaction, or a block does; and the broadcast
//! memory records that word. The crate's own `Services` over recorded
//! answers, nothing leaving the process.

#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/internalize_payment.rs"]
mod common;

use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;

use bsv_wallet_toolbox_rs::benchmark_support::{LoopbackAnswer, LoopbackTable};
use bsv_wallet_toolbox_rs::services::services::PostBeefMode;
use bsv_wallet_toolbox_rs::services::{
    BroadcastMemory, Chain, InMemoryBroadcastMemory, Services, ServicesOptions, TakenBy,
    WalletServices,
};

const ARCADE: &str = "arcade.test";
const TAAL: &str = "taal.test";
const BITAILS: &str = "api.bitails.io";
const WOC: &str = "api.whatsonchain.com";

fn json(status: u16, body: String) -> LoopbackAnswer {
    LoopbackAnswer::status(status, body).with_header("content-type", "application/json")
}

/// The one answer `host` gives, every other rung silent: whose word the
/// success is, and the memory's word for the transaction.
#[allow(deprecated)] // the classic mode is named by its deprecated option
async fn heard(host: &str, path: &str, answer: impl Fn(&str) -> LoopbackAnswer) -> Heard {
    static KEY: AtomicUsize = AtomicUsize::new(0);
    let key = format!("taken-by-{}", KEY.fetch_add(1, SeqCst));
    let (beef, txid) = common::beef_paying(common::other_lock());
    let table = LoopbackTable::new();
    table.on("POST", host, path, answer(&txid));
    let options = ServicesOptions::mainnet()
        .with_woc_api_key(&key)
        .with_bitails_api_key(&key)
        .without_bananablocks();
    let options = if host == TAAL {
        options.with_classic_arc(format!("http://{TAAL}"), None)
    } else {
        options.with_arcade(format!("http://{ARCADE}"), None)
    };
    let mut services = table
        .building(|| Services::with_options(Chain::Main, options))
        .unwrap();
    services.post_beef_mode = PostBeefMode::PromiseAll;
    let memory = Arc::new(InMemoryBroadcastMemory::new());
    services.set_broadcast_memory(memory.clone());
    let answers = services
        .post_beef(&beef, std::slice::from_ref(&txid))
        .await
        .unwrap();
    let took: Vec<TakenBy> = answers
        .iter()
        .filter(|a| a.is_success())
        .flat_map(|a| &a.txid_results)
        .filter(|r| r.txid == txid && r.is_success())
        .map(|r| r.taken_by)
        .collect();
    let words = memory.broadcast_records(None, &[txid]).await.unwrap();
    Heard {
        took,
        memory: words.into_iter().map(|r| r.status).collect(),
    }
}

#[derive(Debug, PartialEq)]
struct Heard {
    took: Vec<TakenBy>,
    memory: Vec<String>,
}

fn is(taken_by: TakenBy, word: &str) -> Heard {
    Heard {
        took: vec![taken_by],
        memory: vec![word.to_string()],
    }
}

#[tokio::test]
async fn arc_and_arcade_say_it_by_their_status_word() {
    for (host, path) in [(ARCADE, "/tx"), (TAAL, "/v1/tx")] {
        for (word, taken_by, memory) in [
            ("RECEIVED", TakenBy::Broadcaster, "accepted"),
            ("SENT_TO_NETWORK", TakenBy::Broadcaster, "accepted"),
            ("ACCEPTED_BY_NETWORK", TakenBy::Broadcaster, "accepted"),
            ("SEEN_ON_NETWORK", TakenBy::Node, "seen"),
            ("SEEN_MULTIPLE_NODES", TakenBy::Node, "seen"),
            ("MINED", TakenBy::Block, "mined"),
            ("IMMUTABLE", TakenBy::Block, "mined"),
        ] {
            let heard = heard(host, path, |txid| {
                json(200, format!(r#"{{"txid":"{txid}","txStatus":"{word}"}}"#))
            })
            .await;
            println!("{host} {word}: {heard:?}");
            assert_eq!(heard, is(taken_by, memory), "{host} {word}");
        }
    }
}

#[tokio::test]
async fn an_explorers_success_is_its_nodes_own() {
    let woc = "/v1/bsv/main/tx/raw";
    let bitails = "/tx/broadcast/multi";
    let node = || is(TakenBy::Node, "seen");
    let taken = heard(WOC, woc, |txid| json(200, format!("\"{txid}\""))).await;
    assert_eq!(taken, node(), "WhatsOnChain takes it");
    let has = heard(WOC, woc, |_| {
        json(
            400,
            "\"unexpected response code 500: Transaction already in the mempool\"\n".into(),
        )
    })
    .await;
    assert_eq!(has, node(), "WhatsOnChain has it");
    let taken = heard(BITAILS, bitails, |txid| {
        json(201, format!(r#"[{{"txid":"{txid}"}}]"#))
    })
    .await;
    assert_eq!(taken, node(), "Bitails takes it");
    let has = heard(BITAILS, bitails, |_| {
        json(
            201,
            r#"[{"error":{"code":-27,"message":"already-in-mempool"}}]"#.into(),
        )
    })
    .await;
    assert_eq!(has, node(), "Bitails has it");
}
