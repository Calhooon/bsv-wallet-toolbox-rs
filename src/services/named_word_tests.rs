//! The status read from an entry that is no word about the txid asked:
//! each real provider client against a local mock server.

use super::*;

/// A `WhatsOnChain` status entry carrying an error word and no
/// confirmations is no word that the transaction is held.
#[tokio::test]
async fn whatsonchain_status_entry_with_an_error_word_is_unknown() {
    let t = "ab".repeat(32);
    // (the entry's other fields, the status read)
    let cells = [
        (r#""error":"unknown""#, "unknown"),
        (r#""error":"Not Found""#, "unknown"),
        (r#""error":"internal error""#, "unknown"),
        (r#""error":"""#, "known"),
        (r#""error":null"#, "known"),
        (
            r#""blockhash":"00","blockheight":800000,"blocktime":1,"confirmations":3"#,
            "mined",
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
        assert_eq!(got.results[0].status, want, "{fields}");
    }
}

/// A Bitails document about another txid is no word about the one asked.
#[tokio::test]
async fn bitails_document_naming_another_txid_is_unknown() {
    let t = "ab".repeat(32);
    let (upper, other) = (t.to_uppercase(), "cd".repeat(32));
    let cells = [
        (&t, "", "known"),
        (&t, r#","blockHeight":800000"#, "mined"),
        (&upper, "", "known"),
        (&other, "", "unknown"),
        (&other, r#","blockHeight":800000"#, "unknown"),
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
        assert_eq!(got.results[0].txid, t);
        assert_eq!(got.results[0].status, want, "{named} {block}");
    }
}
