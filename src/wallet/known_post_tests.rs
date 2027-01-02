//! `knownTxids` reaches the answer its caller gets and nothing else: what the
//! wallet posts is whole under it, and every transaction that post carries
//! whole with no proof has its record of a post ahead of it (#991, #1033).
//!
//! A cell is a store (this crate's own, or a server of it behind the client),
//! a door (signed in the call, or by `signAction`), what the request names as
//! its input, and an option. Every scene has the same key and the same draws,
//! so a cell's post is compared byte for byte with the one of the same
//! request with no option. The record is read while the post is out, by the
//! read `abortAction` decides on.

use super::whole_bundle_tests::{lacks, made_by, request, scene, Ask, Known, Made, Named, Over};
use crate::storage::WalletStorageReader;
use bsv_rs::transaction::Beef;
use bsv_rs::Txid;
use std::sync::{Arc, Mutex};

/// What the request says beside the payment.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Says {
    Nothing,
    /// `knownTxids` names the source of each input.
    KnowsSources,
    /// `knownTxids` names the action's own txid.
    KnowsItself,
    KnowsBoth,
    /// `returnTXIDOnly`.
    TxidOnly,
}

const SAYS: [Says; 5] = [
    Says::Nothing,
    Says::KnowsSources,
    Says::KnowsItself,
    Says::KnowsBoth,
    Says::TxidOnly,
];

/// Signed in the call, or by `signAction`, and the input the request names.
const DOORS: [(bool, Named); 6] = [
    (true, Named::Nothing),
    (true, Named::Stored),
    (true, Named::WithBytes),
    (false, Named::Nothing),
    (false, Named::Stored),
    (false, Named::Later),
];

/// The posted transactions that were whole with no proof, each with whether
/// the store had it written as leaving as the post went out.
type Records = Vec<(Txid, bool)>;

async fn posted(
    over: Over,
    (now, named): (bool, Named),
    says: Says,
    known: &[Txid],
) -> (Made, Records) {
    let remote = scene(over).await;
    let ask = Ask {
        named,
        known: Known::Nothing,
        txid_only: says == Says::TxidOnly,
        now,
        no_send: false,
        with: false,
    };
    let mut args = request(&remote, ask).await;
    if !known.is_empty() {
        args.options.as_mut().unwrap().known_txids = Some(known.to_vec());
    }

    let store = remote.scene.wallet.storage().clone();
    let auth = remote.scene.wallet.auth();
    let records = Arc::new(Mutex::new(Records::new()));
    let kept = Arc::clone(&records);
    let look = Arc::new(move |post: Vec<u8>| {
        let (store, auth, kept) = (store.clone(), auth.clone(), Arc::clone(&kept));
        let read: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> =
            Box::pin(async move {
                let beef = Beef::from_binary(&post).unwrap();
                let whole = beef.txs().iter();
                let whole = whole.filter(|tx| !tx.is_txid_only() && !tx.has_proof());
                let whole: Vec<Txid> = whole.map(|tx| tx.txid()).collect();
                for txid in whole {
                    let record = store.post_record(&auth, &txid.to_string()).await;
                    let written = record.unwrap().written_as_leaving;
                    kept.lock().unwrap().push((txid, written));
                }
            });
        read
    });

    let made = match over {
        Over::Own => {
            remote.scene.wallet.services().at_post(look);
            made_by(&remote, &remote.scene.wallet, args).await
        }
        _ => {
            remote.wallet.services().at_post(look);
            made_by(&remote, &remote.wallet, args).await
        }
    };
    let records = std::mem::take(&mut *records.lock().unwrap());
    (made, records)
}

/// Every cell of one store; the red ones named together.
async fn every_cell(over: Over) {
    let mut red = Vec::new();
    for door in DOORS {
        let (plain, _) = posted(over, door, Says::Nothing, &[]).await;
        let itself = plain.txid.unwrap();
        let bundle = Beef::from_binary(&plain.posts[0]).unwrap();
        let sources = bundle.find_txid(itself).unwrap().input_txids().to_vec();
        for says in SAYS {
            let known = match says {
                Says::Nothing | Says::TxidOnly => Vec::new(),
                Says::KnowsSources => sources.clone(),
                Says::KnowsItself => vec![itself],
                Says::KnowsBoth => [sources.clone(), vec![itself]].concat(),
            };
            let (made, records) = posted(over, door, says, &known).await;
            let cell = format!("{over:?}, now {}, {:?}, {says:?}", door.0, door.1);
            assert_eq!(made.txid, Some(itself), "{cell}: {:?}", made.answers);
            assert_eq!(made.posts.len(), 1, "{cell}");
            let post = Beef::from_binary(&made.posts[0]).unwrap();
            let lacking = lacks(&post, itself);
            let whole = lacking.is_empty() && made.posts == plain.posts;
            let unproven = bundle.txs().iter().filter(|tx| !tx.has_proof()).count();
            let recorded = records.iter().filter(|(_, written)| *written).count();
            let all = recorded == records.len() && recorded > 0;
            println!(
                "{cell}: whole {whole} (lacks {}), recorded {recorded} of {} carried with no proof \
                 ({unproven} with no option), {} bytes ({} with no option)",
                lacking.len(),
                records.len(),
                made.posts[0].len(),
                plain.posts[0].len(),
            );
            if !(whole && all) {
                red.push(format!("{cell}: whole {whole}, recorded {all}"));
            }
        }
    }
    assert!(red.is_empty(), "{} red:\n{}", red.len(), red.join("\n"));
}

#[tokio::test]
async fn over_the_own_store_a_post_is_whole_and_on_record_whatever_the_caller_knows() {
    every_cell(Over::Own).await;
}

#[tokio::test]
async fn over_a_remote_store_a_post_is_whole_and_on_record_whatever_the_caller_knows() {
    every_cell(Over::ThisCrate).await;
}
