//! The receive door's storage answer across the storage wire: the JSON a
//! local store's result serialises to, byte for byte, and the same bytes read
//! back as a remote store's answer is. The bytes are
//! `vectors/received_answer_wire.json`, taken from the store before the call
//! that reads them was there; `{txid}` and `{rival}` stand for the two ids,
//! `{other}` for a third. Its last cases are answers this crate's store does not write.

#[cfg(feature = "sqlite")]
#[path = "common/received_word.rs"]
mod common;
#[cfg(feature = "sqlite")]
#[path = "common/received_roads.rs"]
mod roads;
#[cfg(feature = "sqlite")]
#[path = "common/received_scenes.rs"]
mod scenes;

use bsv_wallet_toolbox_rs::storage::StorageInternalizeActionResult;
use bsv_wallet_toolbox_rs::ReceivedAnswer;

/// The cases: what each is, its bytes, and what the call reads them as.
fn cases() -> Vec<[String; 3]> {
    serde_json::from_str(include_str!("vectors/received_answer_wire.json")).unwrap()
}

/// The answer in the words of the vectors' third column.
fn said(answer: ReceivedAnswer) -> String {
    let (kind, status, competitors) = match answer {
        ReceivedAnswer::Taken => return "taken".to_string(),
        ReceivedAnswer::Held {
            status,
            competitors,
        } => ("held", status, competitors),
        ReceivedAnswer::Failed {
            status,
            competitors,
        } => ("failed", status, competitors),
        other => panic!("{other:?}"),
    };
    let status = serde_json::to_value(status).unwrap();
    let status = status.as_str().unwrap();
    format!("{kind} {status} [{}]", competitors.join(", "))
}

#[test]
fn the_recorded_bytes_read_back_as_what_the_store_answered() {
    let ids = |text: &str| {
        let text = text.replace("{txid}", &"ab".repeat(32));
        let text = text.replace("{rival}", &"cd".repeat(32));
        text.replace("{other}", &"ef".repeat(32))
    };
    for [what, bytes, answer] in cases() {
        let decoded: StorageInternalizeActionResult = serde_json::from_str(&ids(&bytes)).unwrap();
        assert!(decoded.base.accepted, "{what}");
        assert_eq!(said(decoded.answer()), ids(&answer), "{what}");
        if !what.starts_with("not this store's") {
            assert_eq!(serde_json::to_string(&decoded).unwrap(), ids(&bytes));
        }
    }
}

#[cfg(feature = "sqlite")]
mod local {
    use super::{cases, common};
    use std::sync::Arc;

    use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
    use bsv_wallet_toolbox_rs::services::TakenBy;
    use bsv_wallet_toolbox_rs::{WalletStorageProvider, WalletStorageWriter};
    use common::{accepted, Post, World};

    /// The bytes of the store's answer to the payment presented.
    async fn answered(w: &World, rival: &str) -> String {
        let (auth, args) = (w.auth().await, w.paid.unmined.clone());
        let result = w.store().internalize_action(&auth, args).await.unwrap();
        let bytes = serde_json::to_string(&result).unwrap();
        let bytes = bytes.replace(&w.paid.txid, "{txid}");
        if rival.is_empty() {
            bytes
        } else {
            bytes.replace(rival, "{rival}")
        }
    }

    #[tokio::test]
    async fn a_local_stores_answer_serialises_to_the_recorded_bytes() {
        let known = &["unknown"];
        let node = Post::Takes(TakenBy::Node);
        let taken = World::new(&[node], known).await;
        let held = World::new(&[Post::Silent], known).await;
        let mut written = vec![
            ("taken", answered(&taken, "").await),
            ("taken, merged", answered(&taken, "").await),
            ("held", answered(&held, "").await),
            ("held, presented again", answered(&held, "").await),
        ];

        let rival = "cc".repeat(32);
        let beside = World::new(&[node], known).await;
        let mut word = accepted(&beside.paid.txid);
        word.status = "error".to_string();
        let entry = &mut word.txid_results[0];
        entry.status = "rejected".to_string();
        entry.double_spend = true;
        entry.competing_txs = Some(vec![rival.clone()]);
        let services = MockWalletServices::builder()
            .post_beef_response(MockResponse::Success(vec![word]))
            .build();
        beside.store().set_services(Arc::new(services));
        written.push(("held beside a competitor", answered(&beside, &rival).await));

        let refuted = World::new(&[node], known).await;
        let rival = refuted.beside_a_proven_rival().await.txid;
        written.push(("refuted", answered(&refuted, &rival).await));

        for (what, bytes) in &written {
            println!("{what}: {bytes}");
        }
        for (what, bytes) in written {
            let case = cases().into_iter().find(|[name, ..]| name == what);
            assert_eq!(case.expect(what)[1], bytes, "{what}");
        }
    }
}
