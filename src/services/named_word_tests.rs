//! What the services keep of a provider's word about one txid: the
//! acceptance they remember beside another provider's double-spend word,
//! and the status they read from an entry that is no word about the txid.
//! Each real provider client against a local mock server.

use bsv_rs::transaction::{Beef, MerklePath};

use super::provider_entry_tests::spending;
use super::services::PostBeefMode;
use super::*;

/// A proven parent and an unproven T spending it: the BEEF and T's txid.
fn one() -> (Vec<u8>, String) {
    let parent = spending(&"11".repeat(32), 5_000);
    let t = spending(&parent.id(), 4_500);
    let mut beef = Beef::new();
    let bump = beef.merge_bump(MerklePath::from_coinbase_txid(parent.txid(), 800_000));
    beef.merge_raw_tx(parent.to_binary(), Some(bump)).unwrap();
    beef.merge_raw_tx(t.to_binary(), None).unwrap();
    (beef.to_binary().unwrap(), t.id())
}

/// Arcade accepts T by name, Bitails names T a double spend: the memory
/// holds no `accepted` row a later reader would take for a take.
#[tokio::test]
async fn an_acceptance_beside_a_double_spend_word_is_remembered_as_handed() {
    let (beef, t) = one();
    let mut server = super::mock_server().await;
    let accepted = format!(r#"{{"txid":"{t}","txStatus":"SEEN_ON_NETWORK"}}"#);
    let conflict = r#"[{"error":{"code":-25,"message":"txn-mempool-conflict: double spend"}}]"#;
    for (path, code, body) in [
        ("/tx", 200, accepted.as_str()),
        ("/bitails/tx/broadcast/multi", 201, conflict),
        ("/woc/tx/raw", 500, "no answer"),
    ] {
        server
            .mock("POST", path)
            .with_status(code)
            .with_header("content-type", "application/json")
            .with_body(body)
            .create_async()
            .await;
    }
    let (woc, bitails) = (
        format!("{}/woc", server.url()),
        format!("{}/bitails/", server.url()),
    );
    let services = Services::with_explorers(
        Chain::Main,
        ServicesOptions::mainnet().with_arcade(server.url(), None),
        std::sync::Arc::new(WhatsOnChain::with_base_url(Chain::Main, &woc)),
        std::sync::Arc::new(Bitails::with_base_url(Chain::Main, &bitails)),
        None,
    )
    .unwrap();
    assert_eq!(services.post_beef_mode, PostBeefMode::PromiseAll);
    let memory = std::sync::Arc::new(InMemoryBroadcastMemory::new());
    services.set_broadcast_memory(memory.clone());
    let results = services
        .post_beef(&beef, std::slice::from_ref(&t))
        .await
        .unwrap();
    assert!(results[0].is_success(), "{results:?}");
    assert!(results[1].txid_results[0].double_spend, "{results:?}");
    let rows = memory
        .broadcast_records(None, std::slice::from_ref(&t))
        .await
        .unwrap();
    let words: Vec<_> = rows.iter().map(|r| (&*r.provider, &*r.status)).collect();
    assert_eq!(words, vec![("ArcadeV2", "handed")]);
}

/// A `WhatsOnChain` status entry carrying an error word, confirmations or
/// not, is no word that the transaction is held or mined; its own word for
/// one it does not hold is `unknown`, any other is no word at all ("").
#[tokio::test]
async fn whatsonchain_status_entry_with_an_error_word_is_not_held() {
    let t = "ab".repeat(32);
    // (the entry's other fields, the status read)
    let cells = [
        (r#""error":"unknown""#, "unknown"),
        (r#""error":"Not Found""#, "unknown"),
        (r#""error":"internal error""#, ""),
        (r#""error":"""#, "known"),
        (r#""error":null"#, "known"),
        (
            r#""blockhash":"00","blockheight":800000,"blocktime":1,"confirmations":3"#,
            "mined",
        ),
        (
            r#""error":"unknown","blockhash":"00","blockheight":800000,"blocktime":1,"confirmations":3"#,
            "",
        ),
        (
            r#""error":"internal error","blockhash":"00","blockheight":800000,"blocktime":1,"confirmations":3"#,
            "",
        ),
        (
            r#""error":"","blockhash":"00","blockheight":800000,"blocktime":1,"confirmations":3"#,
            "mined",
        ),
    ];
    for (fields, want) in cells {
        let mut server = super::mock_server().await;
        let _status = server
            .mock("POST", "/txs/status")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(format!(r#"[{{"txid":"{t}",{fields}}}]"#))
            .create_async()
            .await;
        let woc = WhatsOnChain::with_base_url(Chain::Main, &server.url());
        let got = woc
            .get_status_for_txids(std::slice::from_ref(&t))
            .await
            .unwrap();
        let word = got.results.first().map_or("", |d| d.status.as_str());
        assert_eq!(word, want, "{fields}");
    }
}

/// A Bitails document about another txid is no word about the one asked.
#[tokio::test]
async fn bitails_document_naming_another_txid_is_left_out() {
    let t = "ab".repeat(32);
    let (upper, other) = (t.to_uppercase(), "cd".repeat(32));
    let cells = [
        (&t, "", "known"),
        (&t, r#","blockHeight":800000"#, "mined"),
        (&upper, "", "known"),
        (&other, "", ""),
        (&other, r#","blockHeight":800000"#, ""),
    ];
    for (named, block, want) in cells {
        let mut server = super::mock_server().await;
        let _document = server
            .mock("GET", format!("/tx/{t}").as_str())
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(format!(r#"{{"txid":"{named}"{block}}}"#))
            .create_async()
            .await;
        let bitails = Bitails::with_base_url(Chain::Main, &format!("{}/", server.url()));
        let got = bitails
            .get_status_for_txids(std::slice::from_ref(&t))
            .await
            .unwrap();
        let word = got.results.first().map_or("", |d| d.status.as_str());
        assert_eq!(word, want, "{named} {block}");
    }
}

/// The name an Arcade or ARC status document of T gives, and whether it is
/// a word about T.
fn named(t: &str) -> [(String, bool); 3] {
    [
        (t.to_string(), true),
        (t.to_uppercase(), true),
        ("cd".repeat(32), false),
    ]
}

async fn document(server: &mut super::MockServer, path: String, body: String) -> mockito::Mock {
    server
        .mock("GET", path.as_str())
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(body)
        .create_async()
        .await
}

/// An Arcade status document about another txid is no word about the one
/// asked: the status leaves it out, and every other read of it answers as
/// for a transaction Arcade does not hold.
#[tokio::test]
async fn arcade_document_naming_another_txid_is_left_out() {
    let t = "ab".repeat(32);
    for (name, about_t) in named(&t) {
        for (word, held) in [("MINED", "mined"), ("SEEN_ON_NETWORK", "known")] {
            let mut server = super::mock_server().await;
            let body = format!(r#"{{"txid":"{name}","txStatus":"{word}"}}"#);
            let _document = document(&mut server, format!("/tx/{t}"), body).await;
            let arcade = Arcade::new(server.url(), None, None).unwrap();
            let info = arcade.get_tx_status(&t).await.unwrap();
            assert_eq!(info.is_some(), about_t, "{name} {word}");
            let got = arcade
                .get_status_for_txids(std::slice::from_ref(&t))
                .await
                .unwrap();
            let want = if about_t { held } else { "" };
            let answered = got.results.first().map_or("", |d| d.status.as_str());
            assert_eq!(answered, want, "{name} {word}");
        }
    }
}

/// The same for classic ARC's status document, its merkle path included.
#[tokio::test]
async fn arc_document_naming_another_txid_is_unknown() {
    let t = "ab".repeat(32);
    for (name, about_t) in named(&t) {
        let mut server = super::mock_server().await;
        let body = format!(r#"{{"txid":"{name}","txStatus":"MINED","merklePath":"00"}}"#);
        let _document = document(&mut server, format!("/v1/tx/{t}"), body).await;
        let arc = Arc::new(server.url(), None, None).unwrap();
        assert_eq!(arc.get_tx_data(&t).await.unwrap().is_some(), about_t);
        let path = arc.get_merkle_path(&t).await.unwrap().merkle_path;
        assert_eq!(path.is_some(), about_t, "{name}");
    }
}

/// `get_broadcaster_statuses` answers `Unknown` for a document about
/// another txid, from Arcade and from each classic ARC.
#[tokio::test]
#[allow(deprecated)]
async fn broadcaster_statuses_read_only_a_document_about_the_txid_asked() {
    let t = "ab".repeat(32);
    for (name, about_t) in named(&t) {
        let want = if about_t {
            BroadcastStatus::Seen
        } else {
            BroadcastStatus::Unknown
        };
        let mut server = super::mock_server().await;
        let body = format!(r#"{{"txid":"{name}","txStatus":"SEEN_ON_NETWORK"}}"#);
        let _arcade = document(&mut server, format!("/tx/{t}"), body.clone()).await;
        let _arc = document(&mut server, format!("/v1/tx/{t}"), body).await;
        let arcade = ServicesOptions::mainnet().with_arcade(server.url(), None);
        let classic = ServicesOptions::mainnet()
            .with_classic_arc(server.url(), None)
            .with_gorillapool(server.url(), None);
        for (options, count) in [(arcade, 1), (classic, 2)] {
            let services = Services::with_options(Chain::Main, options).unwrap();
            let got = services.get_broadcaster_statuses(&t).await;
            assert_eq!(got.len(), count, "{got:?}");
            assert!(got.iter().all(|(_, s)| *s == want), "{name}: {got:?}");
        }
    }
}
