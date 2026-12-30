//! A host's own post of a stored payment (#1020) through the REAL LADDER
//! (`common/real_ladder.rs`): the host makes it by the chain services alone,
//! `services.post_beef(&beef, &[txid])` over the store's own stored bundle of
//! the payment with its raw bytes merged in, between
//! `WalletStorageProvider::host_post` and `HostPost::report`. It counts as
//! the store's own post does. Each row is run by the call before it too
//! (`Road::Before`: the guard and the report, no start), which says what the
//! call changed.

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

use async_trait::async_trait;
use bsv_rs::transaction::ChainTracker;
use bsv_rs::wallet::{CreateActionArgs, CreateActionOptions, WalletInterface};
use bsv_wallet_toolbox_rs::services::services::PostBeefMode;
use bsv_wallet_toolbox_rs::services::*;
use bsv_wallet_toolbox_rs::storage::{classify_broadcast_results, MonitorStorage, PostRecord};
use bsv_wallet_toolbox_rs::{
    Error, Result, StorageSqlx, Wallet, WalletStorageManager, WalletStorageProvider,
    WalletStorageWriter,
};
use real_ladder::*;
use tokio::sync::Semaphore;

/// How the host posts: with the call of #1020, or as it did before it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Road {
    Now,
    Before,
}

/// One post of the host's, by `road`, through a ladder that answers `says`:
/// how many rungs were posted to, and the call's error.
async fn host_posts(
    p: &Payment,
    ladder: (Mode, PostBeefMode),
    says: &dyn Fn(usize) -> Says,
    road: Road,
) -> (usize, Option<Error>) {
    let (services, table) = services(ladder, says, &p.txid);
    let (beef, txids) = (bundle_of(p).await, [p.txid.clone()]);
    let done: Result<()> = async {
        match road {
            Road::Now => {
                let post = p.store.host_post(&beef, &txids).await?;
                let words = services.post_beef(&beef, &txids).await?;
                post.report(&words).await
            }
            Road::Before => {
                let guard = p.store.post_in_flight(&txids).await;
                let words = services.post_beef(&beef, &txids).await?;
                let outcome = classify_broadcast_results(&words);
                let report = p
                    .store
                    .update_transaction_status_after_post(&p.txid, &outcome, &words, None);
                guard.present(report).await
            }
        }
    }
    .await;
    (posts(&table), done.err())
}

/// Alone, and refused by every broadcaster it reached: the abort is granted
/// and the coin is free, with no Monitor of this crate. The payment was held
/// by a post nobody answered. Before: held for good.
#[tokio::test]
async fn a_hosts_post_alone_that_every_rung_refuses_frees_the_payment() {
    let mut wrong = Vec::new();
    for ladder in LADDERS {
        for refusal in [Says::Refuses, Says::MissingInputs, Says::ScriptFails] {
            for (road, told) in [(Road::Now, FREED), (Road::Before, HELD)] {
                let p = payment(ladder, false, &|_| Says::Silent).await;
                let held = p.abort().await;
                let (posted, error) = host_posts(&p, ladder, &|_| refusal, road).await;
                assert!(posted == ladder.0.rungs().len() && error.is_none());
                let record = p.record().await;
                let answers = (held, p.abort().await);
                if answers != (HELD, told) {
                    wrong.push(format!(
                        "{ladder:?} {refusal:?} {road:?}: {answers:?} {record}"
                    ));
                }
            }
        }
    }
    all_as_told(&wrong);
}

/// Any one rung takes it: the statuses are those the store's own pass leaves
/// after the same answers, and the abort is refused. (Beside a take a
/// double-spend word of another rung leaves the payment `sending`, by either.)
#[tokio::test]
async fn a_hosts_post_that_one_rung_takes_moves_the_status() {
    let mut wrong = Vec::new();
    for ladder in LADDERS {
        for taker in 0..ladder.0.rungs().len() {
            for refusal in [Says::ScriptFails, Says::Refuses] {
                let one = |place| [refusal, Says::Takes][usize::from(place == taker)];
                let own = payment(ladder, true, &|_| Says::Silent).await;
                own.posted(ladder, &one).await;
                let own = status_of(&own).await;
                let p = payment(ladder, true, &|_| Says::Silent).await;
                let (_, error) = host_posts(&p, ladder, &one, Road::Now).await;
                assert!(error.is_none(), "{error:?}");
                let status = status_of(&p).await;
                let answer = p.abort().await;
                let moved = (&status.0[..], &status.1[..]) == ("unproven", "unmined");
                if status != own || answer != HELD || (refusal == Says::ScriptFails && !moved) {
                    let at = format!("{ladder:?} rung {taker} {refusal:?}");
                    wrong.push(format!("{at}: {status:?}, by the pass {own:?}, {answer:?}"));
                }
            }
        }
    }
    all_as_told(&wrong);
}

/// One rung silent, each in turn, over a payment nobody posted yet: held,
/// and the next post alone that every rung refuses frees it. Before, the post
/// left no mark and the payment was freed though a rung may hold it.
#[tokio::test]
async fn a_hosts_post_that_one_rung_does_not_answer_holds() {
    let mut wrong = Vec::new();
    for ladder in LADDERS {
        for silent in 0..ladder.0.rungs().len() {
            for (road, told) in [(Road::Now, HELD), (Road::Before, FREED)] {
                let p = payment(ladder, true, &|_| Says::Silent).await;
                let one = |place| [Says::Refuses, Says::Silent][usize::from(place == silent)];
                host_posts(&p, ladder, &one, road).await;
                let record = p.record().await;
                let answer = p.abort().await;
                if answer != told {
                    let at = format!("{ladder:?} rung {silent} {road:?}");
                    wrong.push(format!("{at}: {answer:?} {record}"));
                }
                if road == Road::Now {
                    host_posts(&p, ladder, &|_| Says::Refuses, road).await;
                    let after = p.abort().await;
                    if after != FREED {
                        wrong.push(format!("{ladder:?} rung {silent}, then alone: {after:?}"));
                    }
                }
            }
        }
    }
    all_as_told(&wrong);
}

/// The payment ended before the host's post: refused at its start by a typed
/// error that names it, nothing sent and nothing marked. Before, every rung
/// was handed the bytes of a payment whose coins are free.
#[tokio::test]
async fn a_payment_that_ended_is_not_posted_by_the_host() {
    for ladder in LADDERS {
        for road in [Road::Now, Road::Before] {
            let p = payment(ladder, true, &|_| Says::Silent).await;
            assert_eq!(p.abort().await, FREED);
            let before = p.read().await;
            let (posted, error) = host_posts(&p, ladder, &|_| Says::Refuses, road).await;
            if road == Road::Before {
                assert_eq!(posted, ladder.0.rungs().len(), "{ladder:?}");
                continue;
            }
            assert_eq!(posted, 0, "{ladder:?}: nothing is sent");
            let ended = matches!(&error, Some(Error::FailedAncestor { txid }) if *txid == p.txid);
            assert!(ended, "{ladder:?}: {error:?}");
            assert_eq!(p.read().await, before, "nothing is marked");
            assert!(!before.written_as_leaving && !before.in_flight);
        }
    }
}

/// The payment's bundle carries a payment of the wallet's that has ended:
/// refused, by that one's txid.
#[tokio::test]
async fn a_bundle_that_carries_an_ended_payment_is_not_posted_by_the_host() {
    let p = payment(LADDERS[0], true, &|_| Says::Silent).await;
    let (beef, child) = child_of(&p).await;
    // While the payment stands, the post holds it: it is carried whole.
    let post = p
        .store
        .host_post(&beef, std::slice::from_ref(&child))
        .await
        .unwrap();
    assert!(p.read().await.in_flight);
    assert_eq!(p.abort().await, HELD);
    // A word about the child alone says nothing of the payment.
    let (services, _) = services(LADDERS[0], &|_| Says::Refuses, &child);
    let words = services
        .post_beef(&beef, std::slice::from_ref(&child))
        .await
        .unwrap();
    post.report(&words).await.unwrap();
    let record = p.read().await;
    assert!(!record.in_flight && record.unanswered, "{record:?}");
    host_posts(&p, LADDERS[0], &|_| Says::Refuses, Road::Now).await;
    assert_eq!(p.abort().await, FREED);
    let refused = p
        .store
        .host_post(&beef, std::slice::from_ref(&child))
        .await
        .unwrap_err();
    assert!(
        matches!(&refused, Error::FailedAncestor { txid } if *txid == p.txid),
        "{refused:?}"
    );
}

/// A post the host never reports (its call erred, it gave up): nothing is
/// left in flight, the payment is held, and the next post of it alone that
/// every rung refuses frees it.
#[tokio::test]
async fn a_hosts_post_with_no_report_holds_until_the_next_one_alone() {
    let ladder = LADDERS[0];
    let p = payment(ladder, true, &|_| Says::Silent).await;
    let txids = [p.txid.clone()];
    let post = p.store.host_post(&bundle_of(&p).await, &txids).await;
    let post = post.unwrap();
    assert!(p.read().await.in_flight);
    drop(post);
    let record = p.read().await;
    assert!(!record.in_flight && record.unanswered && record.written_as_leaving);
    assert_eq!(p.abort().await, HELD);
    host_posts(&p, ladder, &|_| Says::Refuses, Road::Now).await;
    assert_eq!(p.abort().await, FREED);
}

/// A transaction the store does not hold beside another party's unmined one:
/// the host's post is made, nothing is written of either, and the report has
/// nothing to write and is no error.
#[tokio::test]
async fn a_transaction_the_store_does_not_hold_is_posted_and_marks_nothing() {
    let p = payment(LADDERS[0], true, &|_| Says::Silent).await;
    let (beef, a, t) = bundle::bundle_paying(bundle::anyone_lock());
    let written = || async {
        let rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT txid, history, cast(updated_at AS TEXT) FROM proven_tx_reqs \
             UNION ALL SELECT coalesce(txid, ''), '', cast(posted AS TEXT) FROM action_records",
        )
        .fetch_all(p.store.pool())
        .await
        .unwrap();
        rows
    };
    let before = written().await;
    let post = p.store.host_post(&beef, std::slice::from_ref(&t)).await;
    let post = post.unwrap();
    let (services, table) = services(LADDERS[0], &|_| Says::Takes, &t);
    let words = services.post_beef(&beef, std::slice::from_ref(&t)).await;
    assert!(posts(&table) > 0);
    post.report(&words.unwrap()).await.unwrap();
    assert_eq!(written().await, before, "{a} {t}");
    // Nothing to post, and bytes that are no bundle: errors, nothing marked.
    assert!(p.store.host_post(&beef, &[]).await.is_err());
    assert!(p.store.host_post(b"no bundle", &[t]).await.is_err());
    assert_eq!(written().await, before);
}

/// Real services whose answers are kept back until they are let go.
struct KeptBack {
    inner: Services,
    /// A permit for each post that has its answer from the ladder.
    answered: Arc<Semaphore>,
    let_go: Arc<Semaphore>,
}

#[async_trait]
impl WalletServices for KeptBack {
    async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<Vec<PostBeefResult>> {
        let words = self.inner.post_beef(beef, txids).await;
        self.answered.add_permits(1);
        self.let_go.acquire().await.unwrap().forget();
        words
    }
    async fn get_broadcaster_statuses(&self, txid: &str) -> Vec<(String, BroadcastStatus)> {
        self.inner.get_broadcaster_statuses(txid).await
    }
    async fn get_chain_tracker(&self) -> Result<&dyn ChainTracker> {
        self.inner.get_chain_tracker().await
    }
    async fn get_height(&self) -> Result<u32> {
        self.inner.get_height().await
    }
    async fn get_header_for_height(&self, height: u32) -> Result<Vec<u8>> {
        self.inner.get_header_for_height(height).await
    }
    async fn hash_to_header(&self, hash: &str) -> Result<BlockHeader> {
        self.inner.hash_to_header(hash).await
    }
    async fn get_raw_tx(&self, txid: &str, use_next: bool) -> Result<GetRawTxResult> {
        self.inner.get_raw_tx(txid, use_next).await
    }
    async fn get_merkle_path(&self, txid: &str, use_next: bool) -> Result<GetMerklePathResult> {
        self.inner.get_merkle_path(txid, use_next).await
    }
    async fn get_utxo_status(
        &self,
        output: &str,
        format: Option<GetUtxoStatusOutputFormat>,
        outpoint: Option<&str>,
        use_next: bool,
    ) -> Result<GetUtxoStatusResult> {
        let asked = self
            .inner
            .get_utxo_status(output, format, outpoint, use_next);
        asked.await
    }
    async fn get_status_for_txids(
        &self,
        txids: &[String],
        use_next: bool,
    ) -> Result<GetStatusForTxidsResult> {
        self.inner.get_status_for_txids(txids, use_next).await
    }
    async fn get_bsv_exchange_rate(&self) -> Result<f64> {
        self.inner.get_bsv_exchange_rate().await
    }
    async fn get_fiat_exchange_rate(
        &self,
        currency: FiatCurrency,
        base: Option<FiatCurrency>,
    ) -> Result<f64> {
        self.inner.get_fiat_exchange_rate(currency, base).await
    }
    fn hash_output_script(&self, script: &[u8]) -> String {
        self.inner.hash_output_script(script)
    }
    async fn is_utxo(&self, txid: &str, vout: u32, lock: &[u8]) -> UtxoVerdict {
        self.inner.is_utxo(txid, vout, lock).await
    }
    async fn n_lock_time_is_final(&self, n_lock_time: u32) -> Result<bool> {
        self.inner.n_lock_time_is_final(n_lock_time).await
    }
    async fn n_lock_time_is_final_for_tx(&self, input: NLockTimeInput) -> Result<bool> {
        self.inner.n_lock_time_is_final_for_tx(input).await
    }
    async fn get_beef(&self, txid: &str, known_txids: &[String]) -> Result<GetBeefResult> {
        self.inner.get_beef(txid, known_txids).await
    }
}

/// The post of this crate's own that the host's overlaps.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Other {
    /// The send-waiting pass.
    Pass,
    /// A wallet's `sendWith` that names the payment.
    SendWith,
}

/// `sendWith` alone of `txid`.
fn send_with(txid: &str) -> CreateActionArgs {
    let mut args = pay(false);
    args.outputs = None;
    args.options = Some(CreateActionOptions {
        send_with: Some(vec![bsv_rs::Txid::from_hex(txid).unwrap()]),
        ..Default::default()
    });
    args
}

/// The host's post out beside one of this crate's own, each refused by every
/// rung, in either order of start and of report: neither frees the payment,
/// in flight or after, and the next post alone that every rung refuses does.
#[tokio::test]
async fn a_hosts_post_beside_another_frees_nothing_until_one_alone() {
    let mut wrong = Vec::new();
    for ladder in LADDERS {
        for other in [Other::Pass, Other::SendWith] {
            for (host_starts, host_reports) in
                [(true, true), (true, false), (false, true), (false, false)]
            {
                let p = payment(ladder, true, &|_| Says::Silent).await;
                let txids = [p.txid.clone()];
                let beef = bundle_of(&p).await;
                let (answered, let_go) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
                let kept_back = Arc::new(KeptBack {
                    inner: services(ladder, &|_| Says::Refuses, &p.txid).0,
                    answered: answered.clone(),
                    let_go: let_go.clone(),
                });
                let wallet = Wallet::new(
                    Some(p.root.clone()),
                    p.store.clone(),
                    services(ladder, &|_| Says::Silent, &p.txid).0,
                );
                let wallet = wallet.await.unwrap();
                p.store.set_services(kept_back);
                let mut host = None;
                if host_starts {
                    host = Some(p.store.host_post(&beef, &txids).await.unwrap());
                }
                p.last_posted_a_day_ago().await;
                let theirs = async {
                    match other {
                        Other::Pass => p.pass().await,
                        Other::SendWith => {
                            let sent = wallet.create_action(send_with(&p.txid), Some(ORIGIN));
                            sent.await.unwrap();
                        }
                    }
                };
                let ours = async {
                    answered.acquire().await.unwrap().forget();
                    let host = match host.take() {
                        Some(host) => host,
                        None => p.store.host_post(&beef, &txids).await.unwrap(),
                    };
                    let (services, table) = services(ladder, &|_| Says::Refuses, &p.txid);
                    let words = services.post_beef(&beef, &txids).await.unwrap();
                    assert!(posts(&table) > 0);
                    let mut seen = vec![p.abort().await];
                    if host_reports {
                        host.report(&words).await.unwrap();
                        seen.push(p.abort().await);
                        let_go.add_permits(1);
                        return (seen, None);
                    }
                    let_go.add_permits(1);
                    (seen, Some((host, words)))
                };
                let ((), (mut seen, left)) = tokio::join!(theirs, ours);
                if let Some((host, words)) = left {
                    seen.push(p.abort().await);
                    host.report(&words).await.unwrap();
                }
                seen.push(p.abort().await);
                let record = p.record().await;
                host_posts(&p, ladder, &|_| Says::Refuses, Road::Now).await;
                let alone = p.abort().await;
                if seen != [HELD; 3] || alone != FREED {
                    wrong.push(format!(
                        "{ladder:?} {other:?} host starts first {host_starts}, reports first \
                         {host_reports}: {seen:?}, then alone {alone:?} {record}"
                    ));
                }
            }
        }
    }
    all_as_told(&wrong);
}

/// A manager hands the call to its active store: the same post, and the same
/// answers.
#[tokio::test]
async fn a_manager_takes_a_hosts_post_to_its_active_store() {
    let ladder = LADDERS[0];
    let p = payment(ladder, false, &|_| Says::Silent).await;
    let manager = WalletStorageManager::new(
        p.auth.identity_key.clone(),
        Some(Arc::new(p.store.clone()) as Arc<dyn MonitorStorage>),
        None,
    );
    let (beef, txids) = (bundle_of(&p).await, [p.txid.clone()]);
    let post = manager.host_post(&beef, &txids).await.unwrap();
    assert!(p.read().await.in_flight);
    assert_eq!(p.abort().await, HELD);
    let (services, _) = services(ladder, &|_| Says::Refuses, &p.txid);
    let words = services.post_beef(&beef, &txids).await.unwrap();
    post.report(&words).await.unwrap();
    assert_eq!(p.abort().await, FREED);
    let refused = manager.host_post(&beef, &txids).await.unwrap_err();
    assert!(matches!(refused, Error::FailedAncestor { .. }));
}

/// One queued payment in a file that two processes hold open, each seen as
/// one of them sees it: two openings of one file share no memory.
async fn two_openings() -> (tempfile::TempDir, Payment, Payment) {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("wallet.db");
    let path = path.to_str().unwrap();
    let store = StorageSqlx::open(path).await.unwrap();
    let ours = payment_in(store, LADDERS[0], true, &|_| Says::Silent).await;
    let store = StorageSqlx::open(path).await.unwrap();
    store.make_available().await.unwrap();
    let theirs = Payment {
        root: ours.root.clone(),
        auth: ours.auth.clone(),
        store,
        txid: ours.txid.clone(),
        coins: ours.coins.clone(),
    };
    (folder, ours, theirs)
}

/// ANOTHER PROCESS on the file, while a host's post of this one is out and
/// after it: the post is not in flight there, but the mark its start left on
/// disk is read, so the abort is refused from the start's commit to the
/// report; after the report of a post alone that every rung refused it is
/// granted.
#[tokio::test]
async fn another_process_reads_the_mark_of_a_hosts_post_and_not_the_post() {
    let (_folder, ours, theirs) = two_openings().await;
    let (beef, txids) = (bundle_of(&ours).await, [ours.txid.clone()]);
    let before = theirs.read().await;
    assert!(!before.written_as_leaving && !before.may_have_left());

    let post = ours.store.host_post(&beef, &txids).await.unwrap();
    let (here, there) = (ours.read().await, theirs.read().await);
    assert!(here.in_flight && here.unanswered);
    assert!(!there.in_flight && there.unanswered && there.written_as_leaving);
    assert_eq!((ours.abort().await, theirs.abort().await), (HELD, HELD));
    let (services, _) = services(LADDERS[0], &|_| Says::Refuses, &ours.txid);
    let words = services.post_beef(&beef, &txids).await.unwrap();
    assert_eq!(theirs.abort().await, HELD, "answered, not reported yet");

    post.report(&words).await.unwrap();
    let there = theirs.read().await;
    assert!(!there.unanswered && !there.may_have_left(), "{there:?}");
    assert_eq!(theirs.abort().await, FREED);
    // And the abort of that process ends the next post of this one.
    let refused = ours.store.host_post(&beef, &txids).await;
    assert!(matches!(refused, Err(Error::FailedAncestor { .. })));
}

/// THE LIMIT: two processes that post one payment at the same time. Each
/// takes its own post for one that was out alone, so the first to report a
/// refusal by every rung clears the mark while the other's bytes are still
/// out. The process whose post is out refuses the abort; the other, which
/// cannot know of it, grants it.
#[tokio::test]
async fn two_processes_that_post_one_payment_each_take_theirs_as_alone() {
    let (_folder, ours, theirs) = two_openings().await;
    let (beef, txids) = (bundle_of(&ours).await, [ours.txid.clone()]);
    let still_out = theirs.store.host_post(&beef, &txids).await.unwrap();
    host_posts(&ours, LADDERS[0], &|_| Says::Refuses, Road::Now).await;
    assert!(theirs.read().await.in_flight);
    assert_eq!(theirs.abort().await, HELD, "it knows its own post");
    assert_eq!(ours.abort().await, FREED, "it knows nothing of that post");
    drop(still_out);
}

/// A STALE ANSWER IS TOLD FROM A CURRENT ONE. Post one: the first rung does
/// not hold it, the next has no entry for it (silent). Post two fails whole
/// and reports nothing. The kept words are those of post one: the read says so.
#[tokio::test]
async fn a_read_after_a_post_that_failed_whole_is_not_the_read_before_it() {
    let ladder = LADDERS[0];
    let p = payment(ladder, true, &|_| Says::Silent).await;
    let (beef, txids) = (bundle_of(&p).await, [p.txid.clone()]);
    let post = p.store.host_post(&beef, &txids).await.unwrap();
    let (services, _) = services(ladder, &|_| Says::Refuses, &p.txid);
    let mut words = services.post_beef(&beef, &txids).await.unwrap();
    words.truncate(2);
    words[1].txid_results.clear();
    post.report(&words).await.unwrap();
    let first = p.read().await;
    drop(p.store.host_post(&beef, &txids).await.unwrap());
    let second = p.read().await;
    assert_eq!(first.answers, second.answers, "no word was recorded since");
    assert_ne!(first, second, "the read tells post two from post one");
    assert!(first.unanswered && !first.unreported, "{first:?}");
    assert!(second.unanswered && second.unreported, "{second:?}");
    let (one, two) = (first.last_started_at, second.last_started_at);
    assert!(one.is_some() && two > one);
    for answer in &second.answers {
        assert!(answer.recorded_at > one && answer.recorded_at < two);
    }

    // Post three, alone, reports: the words are current again. A word that a
    // refusal heard beside another post does not replace keeps its time.
    let current = |record: &PostRecord| {
        let since = record.last_started_at;
        !record.unreported && record.answers.iter().all(|a| a.recorded_at >= since)
    };
    let take = |place| [Says::Takes, Says::Refuses][usize::from(place > 0)];
    host_posts(&p, ladder, &take, Road::Now).await;
    let third = p.read().await;
    assert!(current(&third), "{third:?}");
    let beside = p.store.host_post(&beef, &txids).await.unwrap();
    host_posts(&p, ladder, &|_| Says::Refuses, Road::Now).await;
    drop(beside);
    let fourth = p.read().await;
    assert!(fourth.unreported && !current(&fourth));
    let of = |record: &PostRecord, name: &str| {
        let mut answers = record.answers.iter();
        answers.find(|a| a.broadcaster == name).cloned().unwrap()
    };
    assert_eq!(of(&fourth, "ArcadeV2"), of(&third, "ArcadeV2"));
    assert!(of(&fourth, "Bitails").recorded_at > of(&third, "Bitails").recorded_at);
}

/// A remote store refuses it by a type of error, and nothing is sent.
#[cfg(feature = "remote")]
#[tokio::test]
async fn a_remote_store_refuses_a_hosts_post_and_sends_nothing() {
    let mut server = mockito::Server::new_async().await;
    let none = server.mock("POST", mockito::Matcher::Any).expect(0);
    let none = none.create_async().await;
    let client = bsv_wallet_toolbox_rs::StorageClient::new_unauthenticated(
        bsv_rs::wallet::ProtoWallet::new(None),
        server.url(),
    );
    let refused = client.host_post(&[1], &["aa".repeat(32)]).await;
    assert!(matches!(refused, Err(Error::InvalidOperation(_))));
    none.assert_async().await;
}

/// THE RECORD OF WHAT EACH SERVICE SAID IS NO GROUND OF THE ABORT (#1094):
/// every scene here, with it, without it and with one that says all.
#[cfg(feature = "remote")]
#[test]
fn the_abort_answers_the_same_with_and_without_the_record() {
    the_same_each_time(
        include_str!("host_post_tests.rs"),
        scenes![
            a_hosts_post_alone_that_every_rung_refuses_frees_the_payment,
            a_hosts_post_that_one_rung_takes_moves_the_status,
            a_hosts_post_that_one_rung_does_not_answer_holds,
            a_payment_that_ended_is_not_posted_by_the_host,
            a_bundle_that_carries_an_ended_payment_is_not_posted_by_the_host,
            a_hosts_post_with_no_report_holds_until_the_next_one_alone,
            a_transaction_the_store_does_not_hold_is_posted_and_marks_nothing,
            a_hosts_post_beside_another_frees_nothing_until_one_alone,
            a_manager_takes_a_hosts_post_to_its_active_store,
            another_process_reads_the_mark_of_a_hosts_post_and_not_the_post,
            two_processes_that_post_one_payment_each_take_theirs_as_alone,
            a_read_after_a_post_that_failed_whole_is_not_the_read_before_it,
            a_remote_store_refuses_a_hosts_post_and_sends_nothing
        ],
    );
}
