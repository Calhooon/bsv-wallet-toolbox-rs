//! "Absent" is every status source's clean answer (#943): the real status
//! ladder over a table of answers, read by the three places that act on an
//! absence: the ladder's own answer, the offer of a forgotten payment, and
//! the retire of a payment nobody took.
#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/sendwith_seed.rs"]
mod sendwith_seed;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::{CreateActionArgs, CreateActionOptions, CreateActionOutput, WalletInterface};
use bsv_wallet_toolbox_rs::benchmark_support::{LoopbackAnswer as Answer, LoopbackTable};
use bsv_wallet_toolbox_rs::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::{
    Chain, MonitorStorage, Services, ServicesOptions, StorageSqlx, Wallet, WalletServices,
    WalletStorageProvider, WalletStorageWriter,
};
use serde_json::json;

const WOC: &str = "api.whatsonchain.com";
const BITAILS: &str = "api.bitails.io";
const BANANABLOCKS: &str = "bananablocks.com";
const ARCADE: &str = "arcade-v2-us-1.bsvblockchain.tech";

/// What the four sources answer about one transaction; `None` does not
/// answer at all.
struct Says {
    arcade: Option<Answer>,
    woc: Option<Answer>,
    bitails: Option<Answer>,
    bananablocks: Option<Answer>,
}

/// A clean "I do not know it" from all four.
fn nobody_knows(txid: &str) -> Says {
    Says {
        arcade: status(404),
        woc: woc_error(txid, "unknown"),
        bitails: status(404),
        bananablocks: status(404),
    }
}

fn status(code: u16) -> Option<Answer> {
    Some(Answer::status(code, ""))
}

fn woc_error(txid: &str, word: &str) -> Option<Answer> {
    Some(Answer::json(200, &json!([{ "txid": txid, "error": word }])))
}

fn arcade_word(txid: &str, word: &str) -> Option<Answer> {
    Some(Answer::json(
        200,
        &json!({ "txid": txid, "txStatus": word }),
    ))
}

/// Every case: its name, the sources' answers, the ladder's word ("" for
/// none).
fn cases(t: &str) -> Vec<(&'static str, Says, &'static str)> {
    let other = "ab".repeat(32);
    let clean = || nobody_knows(t);
    vec![
        ("all four answer unknown", clean(), "unknown"),
        (
            "arcade rejected it",
            Says {
                arcade: arcade_word(t, "REJECTED"),
                ..clean()
            },
            "unknown",
        ),
        (
            "bananablocks 503",
            Says {
                bananablocks: status(503),
                ..clean()
            },
            "",
        ),
        (
            "bananablocks unreachable",
            Says {
                bananablocks: None,
                ..clean()
            },
            "",
        ),
        (
            "bananablocks 429",
            Says {
                bananablocks: status(429),
                ..clean()
            },
            "",
        ),
        (
            "arcade 503",
            Says {
                arcade: status(503),
                ..clean()
            },
            "",
        ),
        (
            "arcade unreachable",
            Says {
                arcade: None,
                ..clean()
            },
            "",
        ),
        (
            "arcade and bananablocks unreachable",
            Says {
                arcade: None,
                bananablocks: None,
                ..clean()
            },
            "",
        ),
        (
            "arcade names another transaction",
            Says {
                arcade: arcade_word(&other, "SEEN_ON_NETWORK"),
                ..clean()
            },
            "",
        ),
        (
            "arcade's word is not one of its words",
            Says {
                arcade: arcade_word(t, "BOGUS"),
                ..clean()
            },
            "",
        ),
        (
            "arcade holds it (SEEN_MULTIPLE_NODES)",
            Says {
                arcade: arcade_word(t, "SEEN_MULTIPLE_NODES"),
                ..clean()
            },
            "known",
        ),
        (
            "arcade holds it, the network perhaps not",
            Says {
                arcade: arcade_word(t, "ACCEPTED_BY_NETWORK"),
                ..clean()
            },
            "",
        ),
        (
            "arcade will try it again",
            Says {
                arcade: arcade_word(t, "PENDING_RETRY"),
                ..clean()
            },
            "",
        ),
        (
            "bananablocks holds it",
            Says {
                bananablocks: Some(Answer::json(
                    200,
                    &json!({"txid": t, "block_hash": null, "block_height": null}),
                )),
                ..clean()
            },
            "known",
        ),
        (
            "whatsonchain's entry carries another error",
            Says {
                woc: woc_error(t, "internal error: upstream timeout"),
                ..clean()
            },
            "",
        ),
        (
            "whatsonchain's list leaves it out",
            Says {
                woc: Some(Answer::json(200, &json!([]))),
                ..clean()
            },
            "",
        ),
        (
            "whatsonchain 503",
            Says {
                woc: status(503),
                ..clean()
            },
            "",
        ),
        (
            "bitails 503",
            Says {
                bitails: status(503),
                ..clean()
            },
            "",
        ),
        (
            "bitails names another transaction",
            Says {
                bitails: Some(Answer::json(200, &json!({"txid": other, "blockheight": 5}))),
                ..clean()
            },
            "",
        ),
    ]
}

/// The real ladder over `says`; a post of `txid` is taken. The keys and the
/// base name the transaction, so no case waits on another's rate limit.
fn ladder(txid: &str, says: Says) -> (Arc<LoopbackTable>, Arc<Services>) {
    let table = LoopbackTable::new();
    let on = |method: &str, host: &str, path: &str, answer: Option<Answer>| {
        table.on(method, host, path, answer.unwrap_or(Answer::SendFault));
    };
    on("GET", ARCADE, &format!("/tx/{txid}"), says.arcade);
    on("POST", WOC, "/v1/bsv/main/txs/status", says.woc);
    on("GET", BITAILS, &format!("/tx/{txid}"), says.bitails);
    on(
        "GET",
        BANANABLOCKS,
        &format!("/{txid}/tx/{txid}"),
        says.bananablocks,
    );
    on("POST", ARCADE, "/tx", arcade_word(txid, "SEEN_ON_NETWORK"));
    on("GET", ARCADE, "/tx/*", status(404));
    on("GET", BITAILS, "/tx/*", status(404));
    on("GET", BANANABLOCKS, &format!("/{txid}/tx/*"), status(404));
    let options = ServicesOptions::mainnet()
        .with_woc_api_key(txid)
        .with_bitails_api_key(txid)
        .with_bananablocks_base(format!("https://{BANANABLOCKS}/{txid}"));
    let services = table.building(|| Services::with_options(Chain::Main, options).unwrap());
    (table, Arc::new(services))
}

/// A wallet that paid someone, and the payment's txid.
async fn paid(taken: bool) -> (Wallet<StorageSqlx, MockWalletServices>, String) {
    let storage = StorageSqlx::in_memory().await.unwrap();
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    storage.migrate("absent", &identity).await.unwrap();
    storage.make_available().await.unwrap();
    let (user, _) = storage.find_or_insert_user(&identity).await.unwrap();
    sendwith_seed::seed_coins(&storage, &root, user.user_id, 1, 50_000).await;
    let builder = MockWalletServices::builder();
    let mock = if taken {
        builder.build()
    } else {
        let fault = MockResponse::Error(MockErrorKind::NetworkError, "refused".into());
        builder.post_beef_response(fault).build()
    };
    let wallet = Wallet::new(Some(root), storage, mock).await.unwrap();
    let args = CreateActionArgs {
        description: "pay someone".to_string(),
        input_beef: None,
        inputs: None,
        outputs: Some(vec![CreateActionOutput {
            locking_script: sendwith_seed::p2pkh_lock(&[2; 33]),
            satoshis: 1_000,
            output_description: "payment".to_string(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: None,
        options: Some(CreateActionOptions {
            accept_delayed_broadcast: Some(false),
            ..Default::default()
        }),
    };
    let made = wallet.create_action(args, Some("app.test")).await.unwrap();
    (wallet, made.txid.unwrap().to_string())
}

/// The ladder's word, and a forgotten payment is offered again on
/// `unknown` alone.
#[tokio::test]
async fn a_payment_is_offered_again_only_when_every_source_answers_that_it_is_absent() {
    let mut wrong = Vec::new();
    for n in 0..cases("").len() {
        let (wallet, t) = paid(true).await;
        let long_ago = chrono::Utc::now() - chrono::Duration::minutes(100);
        offer_clock::last_post_at(wallet.storage(), &t, long_ago).await;
        let (name, says, word) = cases(&t).swap_remove(n);
        let (table, services) = ladder(&t, says);
        let answer = services
            .get_status_for_txids(std::slice::from_ref(&t), false)
            .await
            .unwrap();
        let got = answer.results.first().map_or("", |d| d.status.as_str());
        if (got, answer.error.is_some()) != (word, word.is_empty()) {
            wrong.push(format!("{name}: {word:?} expected, {answer:?}"));
        }
        let store = wallet.storage();
        WalletStorageProvider::set_services(store, services as Arc<dyn WalletServices>);
        store
            .set_max_acceptable_proof_height(200_001)
            .await
            .unwrap();
        store.synchronize_transaction_statuses().await.unwrap();
        let posted = |r: &&String| r.starts_with("POST") && r.contains(ARCADE);
        let offers = table.requests().iter().filter(posted).count();
        if offers != usize::from(word == "unknown") {
            wrong.push(format!(
                "{name}: offered {offers} times, {:?}",
                table.requests()
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The retire of a payment nobody took frees its coins on `unknown` alone;
/// short of it the call ends nothing.
#[tokio::test]
async fn a_payment_is_retired_only_when_every_source_answers_that_it_is_absent() {
    let mut wrong = Vec::new();
    for n in 0..cases("").len() {
        for poisoned in [false, true] {
            let (wallet, t) = paid(false).await;
            let (name, says, word) = cases(&t).swap_remove(n);
            let (_table, services) = ladder(&t, says);
            let store = wallet.storage();
            let answer = if poisoned {
                let call = store.retire_poisoned_chain(&*services, &t, "invalid", true);
                format!("{:?}", call.await.map_err(|e| e.to_string()))
            } else {
                let call = store.retire_undeliverable_txid(&*services, &t, "invalid");
                format!("{:?}", call.await.map_err(|e| e.to_string()))
            };
            let row: String = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
                .bind(&t)
                .fetch_one(store.pool())
                .await
                .unwrap();
            println!("{name}, poisoned {poisoned}: {row}, {answer}");
            let expected = match word {
                "unknown" => "failed",
                "known" => "unproven",
                _ => "sending",
            };
            if row != expected {
                wrong.push(format!("{name}, poisoned {poisoned}: {row}, {answer}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
