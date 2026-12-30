//! What a host's own post (#1020) is about: exactly the payments of the
//! wallet's that the store held when its start was written, those it names
//! and those its bundle carries whole. That set is the handle's, and its
//! report writes about that set and nothing else; a report that answers an
//! error leaves no payment of it freer than before. Through the REAL LADDER
//! (`common/real_ladder.rs`), as `host_post_tests.rs`.

#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/bundle.rs"]
mod bundle;
#[path = "common/internalize_payment.rs"]
mod common;
#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/real_ladder.rs"]
mod real_ladder;
#[path = "common/sendwith_seed.rs"]
mod seed;
#[path = "common/with_and_without.rs"]
mod with_and_without;

use std::sync::Arc;
use with_and_without::{scenes, the_same_each_time};

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{Beef, MerklePath, MockChainTracker, Transaction, TransactionOutput};
use bsv_rs::wallet::{BasketInsertion, InternalizeOutput, WalletInterface};
use bsv_wallet_toolbox_rs::services::services::PostBeefMode;
use bsv_wallet_toolbox_rs::services::*;
use bsv_wallet_toolbox_rs::storage::sqlx::StorageSqlxOptions;
use bsv_wallet_toolbox_rs::storage::{MonitorStorage, RequestSyncChunkArgs, SyncOffset};
use bsv_wallet_toolbox_rs::{
    Error, Result, StorageSqlx, Wallet, WalletStorageManager, WalletStorageProvider,
    WalletStorageSync, WalletStorageWriter,
};
use real_ladder::*;

type Ladder = (Mode, PostBeefMode);

/// What the ladder answers a post of `beef` for `txids`, about `of`.
async fn words(
    ladder: Ladder,
    says: Says,
    beef: &[u8],
    txids: &[String],
    of: &str,
) -> Vec<PostBeefResult> {
    let (services, table) = services(ladder, &|_| says, of);
    let words = services.post_beef(beef, txids).await.unwrap();
    assert!(posts(&table) > 0);
    words
}

/// One post of the payment by the host, alone, that every rung answers `says`.
async fn alone(p: &Payment, ladder: Ladder, says: Says) -> Result<()> {
    let (beef, txids) = (bundle_of(p).await, [p.txid.clone()]);
    let post = p.store.host_post(&beef, &txids).await?;
    let words = words(ladder, says, &beef, &txids, &p.txid).await;
    post.report(&words).await
}

/// A post that names a transaction the store does not hold and carries a
/// payment P of the wallet's: each broadcaster's word is recorded on P, its
/// own entry or silent. So a later post of P alone to other broadcasters does
/// not free it, as after the store's own post, and one to all of them does.
/// By the store and by a manager over it.
#[tokio::test]
async fn a_named_transaction_not_held_records_the_words_on_what_it_carries() {
    let (arcade, classic) = (LADDERS[0], LADDERS[2]);
    let mut wrong = Vec::new();
    for by_manager in [false, true] {
        for own_entry in [false, true] {
            let p = payment(arcade, true, &|_| Says::Silent).await;
            let manager = WalletStorageManager::new(
                p.auth.identity_key.clone(),
                Some(Arc::new(p.store.clone())),
                None,
            );
            let store: &dyn WalletStorageProvider = if by_manager { &manager } else { &p.store };
            let (beef, child) = child_of(&p).await;
            let named = [child.clone()];
            let post = store.host_post(&beef, &named).await.unwrap();
            let mut heard = words(arcade, Says::Refuses, &beef, &named, &child).await;
            if own_entry {
                // The first broadcaster also has a word about P: it took it.
                let mut entry = heard[0].txid_results[0].clone();
                entry.txid = p.txid.clone();
                entry.status = "success".to_string();
                entry.service_error = false;
                entry.holding = Holding::Holds;
                heard[0].txid_results.push(entry);
            }
            post.report(&heard).await.unwrap();
            let at = format!("by the manager {by_manager}, its own entry {own_entry}");
            let mut kept = Vec::new();
            for answer in p.read().await.answers {
                kept.push((answer.broadcaster, answer.answer, answer.keeps_nothing));
            }
            kept.sort();
            let mut told = Vec::new();
            for word in &heard {
                let first = own_entry && word.name == heard[0].name;
                told.push((
                    word.name.clone(),
                    first.then(|| "success".to_string()),
                    false,
                ));
            }
            told.sort();
            if kept != told {
                wrong.push(format!("{at}: recorded {kept:?}, told {told:?}"));
            }
            // The other ladder has no Arcade: what Arcade holds is not known.
            alone(&p, classic, Says::Refuses).await.unwrap();
            let others = p.abort().await;
            if others != HELD {
                wrong.push(format!("{at}: after the others refused, {others:?}"));
                continue;
            }
            alone(&p, arcade, Says::Refuses).await.unwrap();
            let all = p.abort().await;
            if all != FREED {
                wrong.push(format!("{at}: after all refused, {all:?}"));
            }
        }
    }
    all_as_told(&wrong);
}

/// How a transaction the store did not hold enters it.
#[derive(Clone, Copy, Debug)]
enum Entry {
    Internalize,
    NoSend,
    Sync,
}

/// A wallet of `root`'s over a store of its own with two coins, the same draws
/// in every store: the same `createAction` makes the same transaction.
async fn twin(root: &PrivateKey, key: &str) -> (StorageSqlx, Wallet<StorageSqlx, Services>) {
    let options = StorageSqlxOptions {
        rng_seed: Some([7; 32]),
        ..Default::default()
    };
    let store = StorageSqlx::new_with_options("sqlite::memory:", options).await;
    let store = store.unwrap();
    store.migrate(key, &key.repeat(33)).await.unwrap();
    store.make_available().await.unwrap();
    let tracker = MockChainTracker::always_valid(800_000);
    store.set_chain_tracker(Arc::new(tracker)).await;
    let identity = root.public_key().to_hex();
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    seed::seed_coins(&store, root, user.user_id, 1, 9500).await;
    let silent = services(LADDERS[0], &|_| Says::Silent, "").0;
    let wallet = Wallet::new(Some(root.clone()), store.clone(), silent).await;
    (store, wallet.unwrap())
}

/// `createAction` of a payment kept from every broadcaster: its txid.
async fn no_send(wallet: &Wallet<StorageSqlx, Services>) -> String {
    let mut args = pay(false);
    args.options.as_mut().unwrap().no_send = Some(true);
    let made = wallet.create_action(args, Some(ORIGIN)).await.unwrap();
    made.txid.unwrap().to_string()
}

/// Output 0 of the bundle `tx` put into a basket.
async fn internalize<V: WalletServices + 'static>(
    wallet: &Wallet<StorageSqlx, V>,
    tx: Vec<u8>,
) -> Result<()> {
    let output = InternalizeOutput {
        output_index: 0,
        protocol: "basket insertion".to_string(),
        payment_remittance: None,
        insertion_remittance: Some(BasketInsertion {
            basket: "kept".to_string(),
            custom_instructions: None,
            tags: None,
        }),
    };
    let done = wallet.internalize_action(common::args(tx, output), Some(ORIGIN));
    done.await.map(|_| ()).map_err(Error::from)
}

/// Every row that says something of a payment's state.
async fn rows(store: &StorageSqlx) -> Vec<String> {
    let mut all = Vec::new();
    for read in [
        "SELECT txid || status || attempts || history || updated_at FROM proven_tx_reqs",
        "SELECT coalesce(txid, '') || status || updated_at FROM transactions",
        "SELECT coalesce(txid, '') || coalesce(posted, '-') FROM action_records",
        "SELECT txid || provider || status FROM broadcast_seen",
        "SELECT output_id || spendable || coalesce(spent_by, '-') FROM outputs",
    ] {
        let read = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(read));
        all.extend(read.fetch_all(store.pool()).await.unwrap());
        all.push(String::new());
    }
    all
}

/// A named transaction that enters the store while the post is out, by each
/// way in: the post is not one of it, so its report, a take or a refusal by
/// every rung, writes nothing about it and moves nothing of it.
#[tokio::test]
async fn a_transaction_taken_in_while_the_post_is_out_is_not_reported_on() {
    let mut wrong = Vec::new();
    for entry in [Entry::Internalize, Entry::NoSend, Entry::Sync] {
        for says in [Says::Takes, Says::Refuses] {
            let root = PrivateKey::random();
            let identity = root.public_key().to_hex();
            let (ours, wallet) = twin(&root, "aa").await;
            let (theirs, their_wallet) = twin(&root, "bb").await;
            let (beef, txid) = match entry {
                Entry::Internalize => {
                    let (beef, _, txid) = bundle::bundle_paying(bundle::anyone_lock());
                    (beef, txid)
                }
                Entry::NoSend | Entry::Sync => {
                    let txid = no_send(&their_wallet).await;
                    (stored_bundle(&theirs, &txid).await, txid)
                }
            };
            let named = [txid.clone()];
            let post = ours.host_post(&beef, &named).await.unwrap();
            let heard = words(LADDERS[0], says, &beef, &named, &txid).await;
            match entry {
                // Nobody answers this wallet's own post of it: held.
                Entry::Internalize => drop(internalize(&wallet, beef.clone()).await),
                Entry::NoSend => assert_eq!(no_send(&wallet).await, txid, "the same draws"),
                Entry::Sync => {
                    let names = [
                        "outputBasket",
                        "provenTx",
                        "provenTxReq",
                        "transaction",
                        "output",
                    ];
                    let args = RequestSyncChunkArgs {
                        from_storage_identity_key: theirs.storage_identity_key(),
                        to_storage_identity_key: ours.storage_identity_key(),
                        identity_key: identity.clone(),
                        since: None,
                        max_rough_size: 10_000_000,
                        max_items: 1000,
                        offsets: names
                            .map(|name| SyncOffset {
                                name: name.to_string(),
                                offset: 0,
                            })
                            .to_vec(),
                    };
                    let chunk = theirs.get_sync_chunk(args.clone()).await.unwrap();
                    ours.process_sync_chunk(args, chunk).await.unwrap();
                }
            }
            let entered: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM transactions t JOIN proven_tx_reqs r ON r.txid = t.txid \
                 WHERE t.txid = ?",
            )
            .bind(&txid)
            .fetch_one(ours.pool())
            .await
            .unwrap();
            assert_eq!(entered, 1, "{entry:?}");
            let before = rows(&ours).await;
            let done = post.report(&heard).await;
            let after = rows(&ours).await;
            if done.is_err() || after != before {
                let moved = after.iter().filter(|row| !before.contains(row));
                let moved: Vec<_> = moved.collect();
                wrong.push(format!("{entry:?} {says:?}: {done:?}, written {moved:?}"));
            }
        }
    }
    all_as_told(&wrong);
}

/// The host names the payment in upper case: the post is of it, whichever
/// case the words name it in.
#[tokio::test]
async fn a_payment_named_in_upper_case_is_reported_on() {
    let mut wrong = Vec::new();
    for ladder in LADDERS {
        for upper_words in [false, true] {
            for (says, status, answer) in [
                (Says::Refuses, ("sending", "unsent"), FREED),
                (Says::Takes, ("unproven", "unmined"), HELD),
            ] {
                let p = payment(ladder, true, &|_| Says::Silent).await;
                let (beef, named) = (bundle_of(&p).await, [p.txid.to_ascii_uppercase()]);
                let post = p.store.host_post(&beef, &named).await.unwrap();
                let posted = if upper_words {
                    named.clone()
                } else {
                    [p.txid.clone()]
                };
                let heard = words(ladder, says, &beef, &posted, &p.txid).await;
                post.report(&heard).await.unwrap();
                let read = status_of(&p).await;
                let got = p.abort().await;
                if (&read.0[..], &read.1[..]) != status || got != answer {
                    let at = format!("{ladder:?} {says:?}, words in upper case {upper_words}");
                    wrong.push(format!("{at}: {read:?} {got:?}"));
                }
            }
        }
    }
    all_as_told(&wrong);
}

/// The post names a transaction held with its proof and no request row, and
/// its bundle carries a payment: the report is no error, and the payment has
/// each broadcaster's word.
#[tokio::test]
async fn a_named_transaction_with_no_request_does_not_stop_the_report() {
    let ladder = LADDERS[0];
    let p = payment(ladder, true, &|_| Says::Silent).await;
    let mut mined = Transaction::new();
    mined.inputs_mut().push(bundle::input(&"22".repeat(32), 0));
    mined.outputs_mut().push(TransactionOutput {
        satoshis: Some(700),
        locking_script: bundle::anyone_lock(),
        change: false,
    });
    let path = MerklePath::from_coinbase_txid(mined.txid(), 799_000);
    let with_proof = |beef: &mut Beef| {
        let bump = beef.merge_bump(path.clone());
        beef.merge_raw_tx(mined.to_binary(), Some(bump)).unwrap();
    };
    let mut received = Beef::new();
    with_proof(&mut received);
    let gate = MonitorStorage::set_max_acceptable_proof_height(&p.store, u32::MAX);
    gate.await.unwrap();
    let services = mock::MockWalletServices::builder().build();
    let wallet = Wallet::new(Some(p.root.clone()), p.store.clone(), services).await;
    let received = received.to_binary_atomic(mined.txid()).unwrap();
    internalize(&wallet.unwrap(), received).await.unwrap();
    let held: (String, i64) = sqlx::query_as(
        "SELECT status, (SELECT count(*) FROM proven_tx_reqs r WHERE r.txid = t.txid) \
         FROM transactions t WHERE txid = ?",
    )
    .bind(mined.id())
    .fetch_one(p.store.pool())
    .await
    .unwrap();
    assert_eq!(held, ("completed".to_string(), 0));

    let mut beef = Beef::from_binary(&bundle_of(&p).await).unwrap();
    with_proof(&mut beef);
    let (beef, named) = (beef.to_binary().unwrap(), [mined.id()]);
    let post = p.store.host_post(&beef, &named).await.unwrap();
    // The answers, as a broadcaster gives them about the one it was asked of.
    let mut heard = words(
        ladder,
        Says::Refuses,
        &bundle_of(&p).await,
        std::slice::from_ref(&p.txid),
        "",
    )
    .await;
    for word in &mut heard {
        for entry in &mut word.txid_results {
            entry.txid = mined.id();
        }
    }
    post.report(&heard).await.unwrap();
    let record = p.read().await;
    assert_eq!(record.answers.len(), ladder.0.rungs().len(), "{record:?}");
    assert!(
        record.answers.iter().all(|a| a.answer.is_none()),
        "{record:?}"
    );
}

/// A write of the store's that fails, by the write.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Fails {
    /// Any write of the post's words on a request.
    Words,
    /// The one that lets a payment's mark go.
    LetsGo,
    /// The status write after a refusal, and after a take.
    Hint,
    Lift,
}

/// `fails`, for the rows of `txid`, until [`dropped`].
async fn failing(store: &StorageSqlx, fails: Fails, txid: &str) {
    let (of, when) = match fails {
        Fails::Words => (
            "history ON proven_tx_reqs",
            "NEW.status = OLD.status AND NEW.history LIKE '%processActionPost%' AND ",
        ),
        Fails::LetsGo => (
            "history ON proven_tx_reqs",
            "json_extract(NEW.history, '$.posts.dirty') = 0 AND ",
        ),
        Fails::Hint => ("attempts ON proven_tx_reqs", ""),
        Fails::Lift => ("status ON transactions", ""),
    };
    let made = format!(
        "CREATE TRIGGER failing BEFORE UPDATE OF {of} WHEN {when} NEW.txid = '{txid}' \
         BEGIN SELECT RAISE(ABORT, 'the disk is gone'); END"
    );
    sqlx::query(sqlx::AssertSqlSafe(made))
        .execute(store.writer())
        .await
        .unwrap();
}

async fn dropped(store: &StorageSqlx) {
    let drop = sqlx::query("DROP TRIGGER failing").execute(store.writer());
    drop.await.unwrap();
}

/// A store's fault in any write of the report is the report's error, and the
/// payment is as held as before it: in no order of the writes does a refusal
/// by every rung free it. The statuses that could move have. The next post of
/// it alone settles it.
#[tokio::test]
async fn a_report_that_answers_an_error_frees_nothing() {
    let mut wrong = Vec::new();
    for (fails, says) in [
        (Fails::Words, Says::Refuses),
        (Fails::LetsGo, Says::Refuses),
        (Fails::Hint, Says::Refuses),
        (Fails::Words, Says::Takes),
        (Fails::Lift, Says::Takes),
    ] {
        let ladder = LADDERS[0];
        let p = payment(ladder, true, &|_| Says::Silent).await;
        let (beef, txids) = (bundle_of(&p).await, [p.txid.clone()]);
        let post = p.store.host_post(&beef, &txids).await.unwrap();
        failing(&p.store, fails, &p.txid).await;
        let heard = words(ladder, says, &beef, &txids, &p.txid).await;
        let done = post.report(&heard).await;
        dropped(&p.store).await;
        let record = p.read().await;
        let kept = record.answers.len();
        let status = status_of(&p).await.0;
        let answer = p.abort().await;
        let told_kept = if fails == Fails::Words {
            0
        } else {
            heard.len()
        };
        let told_status = if (fails, says) == (Fails::Words, Says::Takes) {
            "unproven"
        } else {
            "sending"
        };
        if done.is_ok() || answer != HELD || kept != told_kept || status != told_status {
            wrong.push(format!(
                "{fails:?} {says:?}: {done:?}, {answer:?}, {kept} words, {status}: {record:?}"
            ));
            continue;
        }
        if says == Says::Refuses {
            alone(&p, ladder, says).await.unwrap();
            let after = p.abort().await;
            if after != FREED {
                wrong.push(format!("{fails:?} {says:?}, then alone: {after:?}"));
            }
        }
    }
    all_as_told(&wrong);
}

/// A post of two transactions of the wallet's, and the statuses of the other
/// cannot be written: the payment whose own writes all went well is not freed
/// either by a report that answers an error.
#[tokio::test]
async fn a_fault_about_one_of_two_frees_neither() {
    for faulty in [true, false] {
        let ladder = LADDERS[0];
        let p = payment(ladder, true, &|_| Says::Silent).await;
        let (other, _, t) = bundle::bundle_paying(bundle::anyone_lock());
        let silent = services(ladder, &|_| Says::Silent, "").0;
        let wallet = Wallet::new(Some(p.root.clone()), p.store.clone(), silent).await;
        drop(internalize(&wallet.unwrap(), other.clone()).await);
        let mut beef = Beef::from_binary(&bundle_of(&p).await).unwrap();
        beef.merge_beef(&Beef::from_binary(&other).unwrap())
            .unwrap();
        let (beef, named) = (beef.to_binary().unwrap(), [p.txid.clone(), t.clone()]);
        let post = p.store.host_post(&beef, &named).await.unwrap();
        let mut heard = words(
            ladder,
            Says::Refuses,
            &bundle_of(&p).await,
            &named[..1],
            &p.txid,
        )
        .await;
        for word in &mut heard {
            let mut entry = word.txid_results[0].clone();
            entry.txid = t.clone();
            word.txid_results.push(entry);
        }
        if faulty {
            failing(&p.store, Fails::Hint, &t).await;
        }
        let done = post.report(&heard).await;
        assert_eq!(done.is_err(), faulty, "{done:?}");
        let told = if faulty { HELD } else { FREED };
        assert_eq!(p.abort().await, told, "{}", p.record().await);
    }
}

/// THE RECORD OF WHAT EACH SERVICE SAID IS NO GROUND OF THE ABORT (#1094):
/// every scene here, with it, without it and with one that says all.
#[test]
fn the_abort_answers_the_same_with_and_without_the_record() {
    the_same_each_time(
        include_str!("host_post_held_tests.rs"),
        scenes![
            a_named_transaction_not_held_records_the_words_on_what_it_carries,
            a_transaction_taken_in_while_the_post_is_out_is_not_reported_on,
            a_payment_named_in_upper_case_is_reported_on,
            a_named_transaction_with_no_request_does_not_stop_the_report,
            a_report_that_answers_an_error_frees_nothing,
            a_fault_about_one_of_two_frees_neither
        ],
    );
}
