//! WHERE THE COINS OF A PAYMENT GO WHEN IT ENDS (#989). A payment that a
//! competing spend's checked proof has beaten gives its other coins back in the
//! write that ends it, on that same proof, and so does what is built on it:
//! nobody is asked about them, then or later. A coin that something else may
//! still take does not come back so, nor do the coins of a payment that ended
//! on anything less than such a proof, but for an action never signed, which
//! nothing can send: those wait for the re-check of locked
//! inputs, which asks an explorer. Each coin, the balance and every call to a
//! service are read in the write that ends the payment, after the Monitor's next
//! pass of each task ten minutes later, and a day after that. The words of a
//! reading: `common/coins_back.rs`.
#![cfg(feature = "sqlite")]

#[path = "common/coins_back.rs"]
mod coins_back;
#[path = "common/received_spend.rs"]
mod common;

use bsv_rs::transaction::{Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::WalletInterface;
use bsv_wallet_toolbox_rs::storage::{
    AuthId, PostRecord, SentEndCause, SentMay, SentStanding, SentState, WalletStorageReader,
    WalletStorageWriter,
};
use coins_back::*;

/// The proof of X, a stranger's that spends `coin` of P, is checked by the
/// Monitor's proof task.
async fn beaten_at(s: &mut Scene, coin: &str) {
    let x = s.stranger("X", coin);
    s.net.mines(&x);
    s.event("P", "DOUBLE_SPEND_ATTEMPTED", &["X"]).await;
    s.proof_task().await;
}

/// The coins of `names` that the wallet lists.
async fn listed(s: &Scene, names: &[&str]) -> Vec<String> {
    let args = serde_json::json!({ "basket": "default", "limit": 1000 });
    let args = serde_json::from_value(args).unwrap();
    let found = s.w.list_outputs(args, APP).await.unwrap().outputs;
    let found: Vec<String> = found.iter().map(|o| o.outpoint.txid.to_string()).collect();
    let names = names.iter().filter(|name| found.contains(&s.txid(name)));
    names.map(|name| (*name).to_string()).collect()
}

// ---- what comes back on the proof

/// The write that ends P on X's checked proof gives P's other coin B back:
/// listed, in the balance, and asked about by nobody that day. A stays spent.
#[tokio::test]
async fn the_other_coin_of_a_beaten_payment_is_free_in_the_write_that_ends_it() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.pay("P", &["A", "B"], 12_000, Made::Posted).await;
    s.reads(
        "P is taken",
        "A: held by P
        B: held by P
        P unproven/unmined, outputs free
        balance 7962
        asked: post P x1, root A x1, root B x1",
    )
    .await;
    beaten_at(&mut s, "A").await;
    s.reads(
        "X's proof is checked",
        "A: held by P (spent-proven)
        B: free
        P failed/doubleSpend, outputs closed
        balance 10000
        asked: bytes X x1, path X x1, root X x1",
    )
    .await;
    s.next_pass().await;
    s.reads(
        "the next pass",
        "A: held by P (spent-proven)
        B: free
        P failed/doubleSpend, outputs closed
        balance 10000
        asked: header x1",
    )
    .await;
    s.the_day().await;
    s.reads(
        "a day later",
        "A: held by P (spent-proven)
        B: free
        P failed/doubleSpend, outputs closed
        balance 10000
        asked: header x428, path P x23, status P x23",
    )
    .await;
}

/// The same while every explorer and status source is down: the store holds what
/// makes B free, and a new payment spends it.
#[tokio::test]
async fn the_other_coin_of_a_beaten_payment_is_free_while_no_explorer_answers() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.pay("P", &["A", "B"], 12_000, Made::Posted).await;
    beaten_at(&mut s, "A").await;
    s.net.down(true);
    s.next_pass().await;
    s.reads(
        "the next pass",
        "A: held by P (spent-proven)
        B: free
        P failed/doubleSpend, outputs closed
        balance 10000
        asked: bytes X x1, header x1, path X x1, post P x1, root A x1, root B x1, root X x1",
    )
    .await;
    s.the_day().await;
    s.reads(
        "a day later",
        "A: held by P (spent-proven)
        B: free
        P failed/doubleSpend, outputs closed
        balance 10000
        asked: header x428, path P x23, status P x23",
    )
    .await;
    s.pay("N", &["B"], 2_000, Made::Queued).await;
}

/// P2, built on P's change, ends in P's write whatever it reads, one a node took
/// too, and its other coin C is free in that write as P's B is.
#[tokio::test]
async fn what_is_built_on_a_beaten_payment_ends_with_it_and_gives_its_other_coin_back() {
    // P2's words while it stands and once it ended, its own outputs and the
    // balance, whether it was posted, and who was asked of it in the day.
    let cases = [
        (
            Made::Unsigned,
            ("unsigned/no request", "failed/no request"),
            ("closed", 0, ""),
            ("", ""),
        ),
        (
            Made::NoSend,
            ("nosend/nosend", "failed/invalid"),
            ("free", 5924, ""),
            (", path P2 x23", ", status P2 x23"),
        ),
        (
            Made::Queued,
            ("sending/unsent", "failed/invalid"),
            ("free", 5924, ""),
            (", path P2 x22", ", status P2 x22"),
        ),
        (
            Made::Posted,
            ("unproven/unmined", "failed/invalid"),
            ("free", 5924, ", post P2 x1"),
            (", path P2 x22", ", status P2 x22"),
        ),
    ];
    for (made, (stands, ended), (own, balance, post), (path, status)) in cases {
        let mut s = Scene::with(&["A", "B", "C"]).await;
        s.pay("P", &["A", "B"], 12_000, Made::Posted).await;
        s.pay("P2", &["P", "C"], 12_000, made).await;
        s.reads(
            &format!("P2 {made:?}"),
            &format!(
                "A: held by P
                 B: held by P
                 C: held by P2
                 P unproven/unmined, outputs held by P2
                 P2 {stands}, outputs {own}
                 balance {balance}
                 asked: post P x1{post}, root A x2, root B x2, root C x1"
            ),
        )
        .await;
        let back = format!(
            "A: held by P (spent-proven)
             B: free
             C: free
             P failed/doubleSpend, outputs held by P2
             P2 {ended}, outputs closed
             balance 20000
             asked:"
        );
        beaten_at(&mut s, "A").await;
        s.reads(
            &format!("P2 {made:?}: X's proof is checked"),
            &format!("{back} bytes X x1, path X x1, root X x1"),
        )
        .await;
        s.next_pass().await;
        s.reads(
            &format!("P2 {made:?}: the next pass"),
            &format!("{back} header x1"),
        )
        .await;
        s.the_day().await;
        s.reads(
            &format!("P2 {made:?}: a day later"),
            &format!("{back} header x428, path P x23{path}, status P x23{status}"),
        )
        .await;
    }
}

/// A, an action of the wallet, spends K, one anyone may spend, and B; R, a
/// payment to the wallet, spends K too.
async fn action_beside_a_payment_in(s: &mut Scene) {
    s.open_coin("K").await;
    s.act_on("A", "K", 1_000).await.unwrap();
    s.reads(
        "A is taken",
        "B: held by A
        K: held by A
        A unproven/unmined, outputs free
        balance 18969
        asked: post A x1, root B x1, root K x1",
    )
    .await;
}

/// R waits beside A until the proof task checks its proof, which ends A in that
/// write and gives A's other coin B back in it.
#[tokio::test]
async fn the_proof_of_a_payment_in_gives_back_the_other_coin_of_the_action_it_beats() {
    let mut s = Scene::with(&["B"]).await;
    action_beside_a_payment_in(&mut s).await;
    let (r, told) = s.payment_in("R", "K", 9_000);
    s.unmined_to_us("R", &r, "K", told).await.unwrap_err();
    s.reads(
        "R is received, and no block holds it",
        "B: held by A
        K: held by A
        A unproven/unmined, outputs free
        R unproven/unmined, outputs free, not listed
        balance 18969
        asked: post R x1, root K x1",
    )
    .await;
    s.net.mines(&r);
    s.proof_task().await;
    s.reads(
        "R's proof is checked",
        "B: free
        K: held by A (spent-proven)
        A failed/doubleSpend, outputs closed
        R completed/completed, outputs free
        balance 19000
        asked: path R x1, root R x1, status A x1, status R x1",
    )
    .await;
    s.next_pass().await;
    s.reads(
        "the next pass",
        "B: free
        K: held by A (spent-proven)
        A failed/doubleSpend, outputs closed
        R completed/completed, outputs free
        balance 19000
        asked: header x1",
    )
    .await;
    for _ in 0..3 {
        s.the_day().await;
    }
    s.reads(
        "three days later",
        "B: free
        K: held by A (spent-proven)
        A failed/doubleSpend, outputs closed
        R completed/completed, outputs free
        balance 19000
        asked: header x1286, path A x24, status A x24",
    )
    .await;
    assert_eq!(s.act_on("N", "A", 300).await.unwrap_err(), "Failed ancestor: A is failed in this wallet; nothing built on it is assembled or broadcast");
}

/// The same where R is received with its proof.
#[tokio::test]
async fn a_payment_received_with_its_proof_gives_back_the_other_coin_of_the_action_it_beats() {
    let mut s = Scene::with(&["B"]).await;
    action_beside_a_payment_in(&mut s).await;
    let (r, told) = s.payment_in("R", "K", 9_000);
    let height = s.net.mines(&r);
    s.paid_to_us("R", &r, height, told).await.unwrap();
    s.reads(
        "R is received with its proof",
        "B: free
        K: held by A (spent-proven)
        A failed/doubleSpend, outputs closed
        R completed/no request, outputs free
        balance 19000
        asked: header x1, root R x1",
    )
    .await;
    s.next_pass().await;
    s.reads(
        "the next pass",
        "B: free
        K: held by A (spent-proven)
        A failed/doubleSpend, outputs closed
        R completed/no request, outputs free
        balance 19000
        asked: header x1",
    )
    .await;
    s.the_day().await;
    s.reads(
        "a day later",
        "B: free
        K: held by A (spent-proven)
        A failed/doubleSpend, outputs closed
        R completed/no request, outputs free
        balance 19000
        asked: header x428, path A x23, status A x23",
    )
    .await;
    assert_eq!(s.act_on("N", "A", 300).await.unwrap_err(), "Failed ancestor: A is failed in this wallet; nothing built on it is assembled or broadcast");
}

/// T, given up by this wallet, is mined; its completion ends P, which spent T's
/// coin A again, and P's other coin B is free in that write.
#[tokio::test]
async fn the_other_coin_of_a_payment_a_completed_one_beats_is_free_in_that_write() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.pay("T", &["A"], 2_000, Made::NoSend).await;
    let raw = s.bytes("T").await;
    assert_eq!(s.abort("T").await, "aborted: true");
    s.pay("P", &["A", "B"], 12_000, Made::Posted).await;
    s.reads(
        "P spends A after T",
        "A: held by P
        B: held by P
        T failed/invalid, outputs free, not listed
        P unproven/unmined, outputs free
        balance 7962
        asked: post P x1, root A x2, root B x1",
    )
    .await;
    s.net.mines_bytes(&s.txid("T"), raw);
    assert_eq!(s.proof_pushed("T").await, "Some(Ingested");
    s.reads(
        "T's proof is checked",
        "A: held by P (spent-proven)
        B: free
        T completed/completed, outputs free
        P failed/doubleSpend, outputs closed
        balance 17977
        asked: root T x1",
    )
    .await;
    s.next_pass().await;
    s.reads(
        "the next pass",
        "A: held by P (spent-proven)
        B: free
        T completed/completed, outputs free
        P failed/doubleSpend, outputs closed
        balance 17977
        asked: header x1",
    )
    .await;
    s.the_day().await;
    s.reads(
        "a day later",
        "A: held by P (spent-proven)
        B: free
        T completed/completed, outputs free
        P failed/doubleSpend, outputs closed
        balance 17977
        asked: header x428, path P x23, status P x23",
    )
    .await;
}

/// F was beaten by a checked proof of its own, so it can never be mined: U, which
/// it spent too, comes back at P's end as it did at F's.
#[tokio::test]
async fn a_coin_of_an_ended_payment_a_proof_shows_dead_is_free_again() {
    let mut s = Scene::with(&["U", "D", "E"]).await;
    s.pay("F", &["U", "E"], 12_000, Made::Posted).await;
    let y = s.stranger("Y", "E");
    s.net.mines(&y);
    s.event("F", "DOUBLE_SPEND_ATTEMPTED", &["Y"]).await;
    s.proof_task().await;
    s.pay("P", &["U", "D"], 12_000, Made::Posted).await;
    s.forget_who_was_asked();
    beaten_at(&mut s, "D").await;
    s.reads(
        "X's proof is checked",
        "U: free
        D: held by P (spent-proven)
        E: held by F (spent-proven)
        F failed/doubleSpend, outputs closed
        P failed/doubleSpend, outputs closed
        balance 10000
        asked: bytes X x1, path X x1, root X x1",
    )
    .await;
}

// ---- what does not

/// A coin that another payment which stands spends stays with that one: Q was
/// given up, P spent Q's coin U, and a node is then seen to have Q. P's end opens
/// U to no one, at once or later.
#[tokio::test]
async fn a_coin_a_standing_payment_spends_is_not_given_back() {
    let mut s = Scene::with(&["U", "D"]).await;
    s.pay("Q", &["U"], 2_000, Made::NoSend).await;
    let raw = s.bytes("Q").await;
    assert_eq!(s.abort("Q").await, "aborted: true");
    s.pay("P", &["U", "D"], 12_000, Made::Posted).await;
    s.net.knows(&s.txid("Q"), raw);
    s.event("Q", "SEEN_ON_NETWORK", &[]).await;
    beaten_at(&mut s, "D").await;
    let none: [&str; 0] = [];
    assert_eq!(listed(&s, &["U", "D"]).await, none, "X's proof is checked");
    s.next_pass().await;
    assert_eq!(listed(&s, &["U", "D"]).await, none, "the next pass");
    s.the_day().await;
    assert_eq!(listed(&s, &["U", "D"]).await, none, "a day later");
}

/// Each coin that the checked proof spends stays closed, however many they are.
#[tokio::test]
async fn every_coin_the_proof_spends_stays_closed() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.pay("P", &["A", "B"], 12_000, Made::Posted).await;
    let mut x = Transaction::new();
    for coin in ["A", "B"] {
        let mut input = TransactionInput::new(s.txid(coin).parse().unwrap(), 0);
        input.unlocking_script = Some(common::anyone_unlock());
        x.inputs_mut().push(input);
    }
    x.outputs_mut()
        .push(TransactionOutput::new(777, common::other_lock()));
    s.name("X", &x.id());
    s.net.mines(&x);
    s.event("P", "DOUBLE_SPEND_ATTEMPTED", &["X"]).await;
    s.proof_task().await;
    s.the_day().await;
    s.forget_who_was_asked();
    s.reads(
        "a day later",
        "A: held by P (spent-proven)
        B: held by P (spent-proven)
        P failed/doubleSpend, outputs closed
        balance 0
        asked: nobody",
    )
    .await;
}

/// F spends `coin`, every broadcaster refuses it, it ends on that word, and then
/// the event stream says that the network has it.
async fn ended_then_taken(s: &mut Scene, coin: &str) {
    s.net.answers_any(Word::Refuses);
    s.pay("F", &[coin], 2_000, Made::Posted).await;
    assert!(s.host_says("F", false).await);
    s.net.answers_any(Word::Takes);
    s.event("F", "SEEN_ON_NETWORK", &[]).await;
}

/// A node has F, which ended, so F may still be mined: its coin U, which P spent
/// too, is held at P's end and comes back at the next pass on an explorer's word.
#[tokio::test]
async fn a_coin_of_an_ended_payment_a_node_has_waits_for_an_explorer() {
    let mut s = Scene::with(&["U", "D"]).await;
    ended_then_taken(&mut s, "U").await;
    s.reads(
        "F ended, and a node has it",
        "U: held by F
        D: free
        F failed/invalid, outputs closed
        balance 10000
        asked: post F x1, root U x1, status F x1",
    )
    .await;
    s.next_pass().await;
    s.reads(
        "the pass after F's end",
        "U: free
        D: free
        F failed/invalid, outputs closed
        balance 20000
        asked: header x1, is unspent U x1",
    )
    .await;
    s.pay("P", &["U", "D"], 12_000, Made::Posted).await;
    beaten_at(&mut s, "D").await;
    s.reads(
        "X's proof is checked",
        "U: held by P (unknown)
        D: held by P (spent-proven)
        F failed/invalid, outputs closed
        P failed/doubleSpend, outputs closed
        balance 0
        asked: bytes X x1, path X x1, post P x1, root D x1, root U x1, root X x1",
    )
    .await;
    s.next_pass().await;
    s.reads(
        "the next pass",
        "U: free
        D: held by P (spent-proven)
        F failed/invalid, outputs closed
        P failed/doubleSpend, outputs closed
        balance 10000
        asked: header x2, is unspent U x1",
    )
    .await;
    s.the_day().await;
    s.reads(
        "a day later",
        "U: free
        D: held by P (spent-proven)
        F failed/invalid, outputs closed
        P failed/doubleSpend, outputs closed
        balance 10000
        asked: header x429, path F x22, path P x23, status F x22, status P x23",
    )
    .await;
}

/// The chain disagrees with the end: P2, built on P, is mined, and so is X, which
/// spends P's coin A. Nothing is given back on X's proof, and B waits.
#[tokio::test]
async fn nothing_is_given_back_where_what_is_built_on_the_payment_is_mined() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.pay("P", &["A", "B"], 12_000, Made::Posted).await;
    s.pay("P2", &["P"], 2_000, Made::Posted).await;
    s.net.mines_bytes(&s.txid("P2"), s.bytes("P2").await);
    assert_eq!(s.proof_pushed("P2").await, "Some(Ingested");
    s.forget_who_was_asked();
    beaten_at(&mut s, "A").await;
    s.reads(
        "X's proof is checked",
        "A: held by P (spent-proven)
        B: held by P (unknown)
        P failed/doubleSpend, outputs held by P2
        P2 completed/completed, outputs free
        balance 5939
        asked: bytes X x1, path X x1, root X x1",
    )
    .await;
}

/// The store holds bytes it cannot read, so it does not know all that is spent: B
/// waits for an explorer.
#[tokio::test]
async fn nothing_is_given_back_beside_bytes_that_cannot_be_read() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.pay("P", &["A", "B"], 12_000, Made::Posted).await;
    let note = "INSERT INTO tx_inputs (source_txid, source_vout, txid) VALUES ('', 1, ?)";
    s.sql(note, &[&"ab".repeat(32)]).await;
    s.forget_who_was_asked();
    beaten_at(&mut s, "A").await;
    s.reads(
        "X's proof is checked",
        "A: held by P (spent-proven)
        B: held by P (unknown)
        P failed/doubleSpend, outputs closed
        balance 0
        asked: bytes X x1, path X x1, root X x1",
    )
    .await;
}

/// How the store is told that X, which no block holds, spends a coin of P.
#[derive(Clone, Copy, Debug)]
enum Named {
    /// The broadcaster's answer to the post names X.
    ThePost,
    /// Its event stream names X beside a conflict.
    AnEvent,
    /// A host passes the word "double spend" on, with no name.
    AWord,
}

/// A name or a word ends nothing, so P and both its coins stay as they are; X's
/// bytes and proof are asked for at every pass where it is named.
#[tokio::test]
async fn a_rival_only_named_ends_nothing_and_is_asked_after_at_every_pass() {
    // P's words, and who is asked when it is posted, at the next pass and in
    // the day.
    let posted = "post P x1, root A x1, root B x1";
    let offered = "post P x4, root A x4, root B x4, status P x4";
    let cases = [
        (
            Named::ThePost,
            "sending/unsent",
            format!("{posted}, status P x1"),
            "bytes X x1, header x1, path X x1",
            format!("bytes X x143, header x428, path X x143, {offered}"),
        ),
        (
            Named::AnEvent,
            "unproven/unmined",
            posted.to_string(),
            "bytes X x1, header x1, path X x1, status P x1",
            format!("bytes X x143, header x428, path X x143, {offered}"),
        ),
        (
            Named::AWord,
            "unproven/unmined",
            posted.to_string(),
            "header x1, status P x1",
            format!("header x428, {offered}"),
        ),
    ];
    for (how, words, at_once, next, day) in cases {
        let mut s = Scene::with(&["A", "B"]).await;
        let x = s.stranger("X", "A");
        s.net.knows(&x.id(), x.to_binary());
        match how {
            Named::ThePost => {
                s.net.answers_any(Word::DoubleSpendOf(x.id()));
                s.pay("P", &["A", "B"], 12_000, Made::Posted).await;
            }
            Named::AnEvent => {
                s.pay("P", &["A", "B"], 12_000, Made::Posted).await;
                s.event("P", "DOUBLE_SPEND_ATTEMPTED", &["X"]).await;
            }
            Named::AWord => {
                s.pay("P", &["A", "B"], 12_000, Made::Posted).await;
                assert!(!s.host_says("P", true).await, "it ended something");
            }
        }
        let held = format!(
            "A: held by P
             B: held by P
             P {words}, outputs free
             balance 7962
             asked:"
        );
        s.reads(&format!("{how:?}"), &format!("{held} {at_once}"))
            .await;
        s.next_pass().await;
        let moment = format!("{how:?}: the next pass");
        s.reads(&moment, &format!("{held} {next}")).await;
        s.the_day().await;
        let moment = format!("{how:?}: a day later");
        s.reads(&moment, &format!("{held} {day}")).await;
    }
}

/// A post that every broadcaster refuses ends nothing; the Monitor offers P again
/// through the day, and its coins stay held.
#[tokio::test]
async fn a_payment_every_broadcaster_refuses_is_not_ended_and_is_offered_again() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.net.answers_any(Word::Refuses);
    s.pay("P", &["A", "B"], 12_000, Made::Posted).await;
    s.reads(
        "P is refused",
        "A: held by P
        B: held by P
        P sending/unsent, outputs free
        balance 7962
        asked: post P x1, root A x1, root B x1, status P x1",
    )
    .await;
    s.next_pass().await;
    s.reads(
        "the next pass",
        "A: held by P
        B: held by P
        P sending/unsent, outputs free
        balance 7962
        asked: header x1",
    )
    .await;
    s.the_day().await;
    s.reads(
        "a day later",
        "A: held by P
        B: held by P
        P sending/unsent, outputs free
        balance 7962
        asked: header x428, post P x4, root A x4, root B x4, status P x4",
    )
    .await;
}

/// Ended on a refusal a host passes on, or retired by it, P keeps both coins in
/// that write, and they come back at the next pass because an explorer lists them:
/// the store holds no proof of who spends them.
#[tokio::test]
async fn the_coins_of_a_payment_ended_on_a_refusal_wait_for_an_explorer() {
    // P's request, what its coins' re-check reads, who is asked in the write
    // that ends it, and how often in the day.
    let cases = [
        ("a refusal", "invalid", "", "nobody", 22),
        ("a double spend", "doubleSpend", "", "nobody", 22),
        ("a retire", "invalid", " (unknown)", "status P x1", 21),
    ];
    for (how, request, check, asked, daily) in cases {
        let mut s = Scene::with(&["A", "B"]).await;
        s.net.answers_any(Word::Refuses);
        s.pay("P", &["A", "B"], 12_000, Made::Posted).await;
        s.forget_who_was_asked();
        match how {
            "a retire" => assert_eq!(
                s.host_retires("P").await,
                "Retired { restored: 0, kept: 2 }"
            ),
            _ => assert!(s.host_says("P", how == "a double spend").await),
        }
        s.reads(
            how,
            &format!(
                "A: held by P{check}
                 B: held by P{check}
                 P failed/{request}, outputs closed
                 balance 0
                 asked: {asked}"
            ),
        )
        .await;
        let back = format!(
            "A: free
             B: free
             P failed/{request}, outputs closed
             balance 20000
             asked:"
        );
        s.next_pass().await;
        let next = format!("{back} header x1, is unspent A x1, is unspent B x1");
        s.reads(how, &next).await;
        s.the_day().await;
        let day = format!("{back} header x428, path P x{daily}, status P x{daily}");
        s.reads(how, &day).await;
    }
}

/// The abort of a P that every broadcaster refused gives both coins back in its own
/// write, with nobody asked.
#[tokio::test]
async fn the_abort_of_a_refused_payment_gives_its_coins_back_at_once() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.net.answers_any(Word::Refuses);
    s.pay("P", &["A", "B"], 12_000, Made::Posted).await;
    s.reads(
        "P is refused",
        "A: held by P
        B: held by P
        P sending/unsent, outputs free
        balance 7962
        asked: post P x1, root A x1, root B x1, status P x1",
    )
    .await;
    assert_eq!(s.abort("P").await, "aborted: true");
    s.reads(
        "P is aborted",
        "A: free
        B: free
        P failed/invalid, outputs closed
        balance 20000
        asked: nobody",
    )
    .await;
}

// ---- an action never signed

/// B, P and C as they read once P, queued, is aborted and C, never signed and
/// built on P's change, has ended with it.
const ENDED_WITH_P: &str = "A: free
    B: free
    P failed/invalid, outputs held by C
    C failed/no request, outputs closed
    balance 20000
    asked:";

/// An action never signed ends in the write that aborts what it is built on, and
/// its other coin B is free in that write: nobody is asked about it, then or in
/// the day after. Its own abort is refused, and it can not be signed any more.
#[tokio::test]
async fn an_unsigned_action_ends_with_its_aborted_parent_and_its_other_coin_is_free() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.pay("P", &["A"], 2_000, Made::Queued).await;
    s.pay_on_waiting("C", ("P", &["B"]), 12_000, Made::Unsigned)
        .await;
    s.reads(
        "C is made on P, which waits to be posted",
        "A: held by P
        B: held by C
        P sending/unsent, outputs held by C
        C unsigned/no request, outputs closed
        balance 0
        asked: root A x2, root B x1",
    )
    .await;
    assert_eq!(s.abort("P").await, "aborted: true");
    s.reads("P is aborted", &format!("{ENDED_WITH_P} nobody"))
        .await;
    assert_eq!(s.abort("C").await, "Invalid transaction status: cannot abort action: action with status 'failed' cannot be aborted");
    let refused = s.sign("C").await;
    assert_ne!(refused, "signed");
    s.reads(
        "C's abort and its signature",
        &format!("{ENDED_WITH_P} nobody"),
    )
    .await;
    s.next_pass().await;
    s.reads("the next pass", &format!("{ENDED_WITH_P} header x1"))
        .await;
    s.the_day().await;
    let day = format!("{ENDED_WITH_P} header x428, path P x22, status P x22");
    s.reads("a day later", &day).await;
}

/// The same with every explorer down, and a new payment spends the coin.
#[tokio::test]
async fn the_other_coin_of_an_unsigned_action_is_spent_again_while_no_explorer_answers() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.pay("P", &["A"], 2_000, Made::Queued).await;
    s.pay_on_waiting("C", ("P", &["B"]), 12_000, Made::Unsigned)
        .await;
    s.net.down(true);
    assert_eq!(s.abort("P").await, "aborted: true");
    assert_eq!(listed(&s, &["A", "B"]).await, ["A", "B"]);
    s.pay("N", &["B"], 2_000, Made::Queued).await;
}

/// The abort of a `noSend` parent is refused while the unsigned action spends its
/// change; aborted first, the action gives B back at once, and the parent then
/// gives A back at once, with nobody asked.
#[tokio::test]
async fn an_unsigned_action_keeps_its_no_send_parent_until_it_is_aborted_itself() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.pay("P", &["A"], 2_000, Made::NoSend).await;
    s.pay_on_waiting("C", ("P", &["B"]), 12_000, Made::Unsigned)
        .await;
    assert_eq!(s.abort("P").await, "Invalid transaction status: cannot abort action: transaction has outputs that have been spent");
    s.reads(
        "P's abort is refused",
        "A: held by P
        B: held by C
        P nosend/nosend, outputs held by C
        C unsigned/no request, outputs closed
        balance 0
        asked: root A x2, root B x1",
    )
    .await;
    assert_eq!(s.abort("C").await, "aborted: true");
    s.reads(
        "C is aborted",
        "A: held by P
        B: free
        P nosend/nosend, outputs free
        C failed/no request, outputs closed
        balance 17977
        asked: nobody",
    )
    .await;
    assert_eq!(s.abort("P").await, "aborted: true");
    s.reads(
        "P is aborted",
        "A: free
        B: free
        P failed/invalid, outputs free, not listed
        C failed/no request, outputs closed
        balance 20000
        asked: nobody",
    )
    .await;
}

/// A child whose bytes were returned to its caller, by `createAction` or by
/// `signAction`, or that is queued ends with its aborted parent and keeps its other
/// coin until an explorer lists it; one that a node took keeps the parent's abort
/// closed.
#[tokio::test]
async fn a_signed_child_of_an_aborted_payment_keeps_its_other_coin() {
    for (made, signed_later) in [
        (Made::NoSend, false),
        (Made::Queued, false),
        (Made::Unsigned, true),
        (Made::Posted, false),
    ] {
        let mut s = Scene::with(&["A", "B"]).await;
        s.pay("P", &["A"], 2_000, Made::Queued).await;
        s.pay_on_waiting("C", ("P", &["B"]), 12_000, made).await;
        if signed_later {
            assert_eq!(s.sign("C").await, "signed");
        }
        s.forget_who_was_asked();
        let case = format!("{made:?}, signed later: {signed_later}");
        let aborted = s.abort("P").await;
        let none: [&str; 0] = [];
        if made == Made::Posted {
            assert!(aborted.contains("cannot abort action"), "{case}: {aborted}");
            assert_eq!(listed(&s, &["A", "B"]).await, none, "{case}");
            continue;
        }
        assert_eq!(aborted, "aborted: true", "{case}");
        assert_eq!(listed(&s, &["A", "B"]).await, ["A"], "{case}");
        s.next_pass().await;
        let said = s.reading().await;
        assert!(said.contains("B: free"), "{case}:\n{said}");
        assert!(said.contains("is unspent B x1"), "{case}:\n{said}");
    }
}

/// B, which C, never signed, holds, is spent too by Q, given up before and then
/// seen by a node: Q stands, so B is Q's and comes back to no one at C's end.
#[tokio::test]
async fn a_coin_of_an_unsigned_action_that_a_standing_payment_spends_stays_with_it() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.pay("Q", &["B"], 2_000, Made::NoSend).await;
    let raw = s.bytes("Q").await;
    assert_eq!(s.abort("Q").await, "aborted: true");
    s.pay("P", &["A"], 2_000, Made::Queued).await;
    s.pay_on_waiting("C", ("P", &["B"]), 12_000, Made::Unsigned)
        .await;
    s.net.knows(&s.txid("Q"), raw);
    s.event("Q", "SEEN_ON_NETWORK", &[]).await;
    assert_eq!(s.abort("P").await, "aborted: true");
    let said = s.reading().await;
    assert!(said.contains("B: held by Q"), "{said}");
    assert!(said.contains("C failed/no request"), "{said}");
    s.the_day().await;
    assert_eq!(listed(&s, &["A", "B"]).await, ["A"], "a day later");
}

/// The same while Q, which its caller may hold, reads `failed`: Q may still be
/// mined, so B waits for an explorer.
#[tokio::test]
async fn a_coin_of_an_unsigned_action_that_a_payment_given_up_spends_waits() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.pay("Q", &["B"], 2_000, Made::NoSend).await;
    assert_eq!(s.abort("Q").await, "aborted: true");
    s.pay("P", &["A"], 2_000, Made::Queued).await;
    s.pay_on_waiting("C", ("P", &["B"]), 12_000, Made::Unsigned)
        .await;
    assert_eq!(s.abort("P").await, "aborted: true");
    assert_eq!(listed(&s, &["A", "B"]).await, ["A"], "P is aborted");
    s.next_pass().await;
    assert_eq!(listed(&s, &["A", "B"]).await, ["A", "B"], "the next pass");
}

// ---- a payment its caller keeps

/// Who the wallet's user is to its store.
async fn auth(s: &Scene) -> AuthId {
    let key = s.root.public_key().to_hex();
    let (user, _) = s.store.find_or_insert_user(&key).await.unwrap();
    AuthId::with_user_id(&user.identity_key, user.user_id)
}

/// What the wallet tells a person of `name`.
async fn standing(s: &Scene, name: &str) -> SentStanding {
    let said = s.store.sent_standing(&auth(s).await, &s.txid(name)).await;
    said.unwrap().unwrap()
}

/// What the store keeps of the posts of `name` and of each broadcaster's word.
async fn record(s: &Scene, name: &str) -> PostRecord {
    let kept = s.store.post_record(&auth(s).await, &s.txid(name)).await;
    kept.unwrap()
}

/// P, signed with `noSend` and never posted here, ends in the write that stores
/// the checked proof of X, a payment in that spends A: B is free in that write,
/// with nobody asked. P then reads as any payment a proof has beaten.
#[tokio::test]
async fn a_no_send_payment_ends_on_a_rivals_checked_proof_and_gives_its_other_coin_back() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.pay("P", &["A", "B"], 12_000, Made::NoSend).await;
    let (x, told) = s.payment_in("X", "A", 9_000);
    let height = s.net.mines(&x);
    s.paid_to_us("X", &x, height, told).await.unwrap();
    let after = "A: held by P (spent-proven)
        B: free
        P failed/doubleSpend, outputs closed
        X completed/no request, outputs free
        balance 19000
        asked:";
    let asked = "header x1, root A x1, root B x1, root X x1";
    s.reads("X is received with its proof", &format!("{after} {asked}"))
        .await;
    let said = standing(&s, "P").await;
    let SentState::Ended(end) = &said.state else {
        panic!("{said:?}");
    };
    assert_eq!(end.cause, SentEndCause::RivalProven);
    assert_eq!(end.rival, Some((s.txid("X"), Some(height))));
    assert!(end.beaten);
    assert_eq!((said.may, said.because), (SentMay::PayAgain, None));
    assert_eq!(
        s.abort("P").await,
        "Invalid transaction status: cannot abort action: action with status 'failed' cannot be aborted"
    );
    s.next_pass().await;
    s.reads("the next pass", &format!("{after} header x1"))
        .await;
    s.the_day().await;
    let asked = "header x428, path P x24, status P x24";
    s.reads("a day later", &format!("{after} {asked}")).await;
    s.pay("N", &["B"], 2_000, Made::Queued).await;
}

/// P2, built on the change of the `noSend` P, ends in P's write whatever it
/// reads, and its other coin C is free in that write as P's B is.
#[tokio::test]
async fn what_is_built_on_a_beaten_no_send_payment_ends_with_it() {
    for (made, ended) in [
        (Made::Unsigned, "failed/no request"),
        (Made::NoSend, "failed/invalid"),
    ] {
        let mut s = Scene::with(&["A", "B", "C"]).await;
        s.pay("P", &["A", "B"], 12_000, Made::NoSend).await;
        s.pay_on_waiting("P2", ("P", &["C"]), 12_000, made).await;
        let (x, told) = s.payment_in("X", "A", 9_000);
        let height = s.net.mines(&x);
        s.forget_who_was_asked();
        s.paid_to_us("X", &x, height, told).await.unwrap();
        s.reads(
            &format!("P2 {made:?}"),
            &format!(
                "A: held by P (spent-proven)
                 B: free
                 C: free
                 P failed/doubleSpend, outputs held by P2
                 P2 {ended}, outputs closed
                 X completed/no request, outputs free
                 balance 29000
                 asked: header x1, root X x1"
            ),
        )
        .await;
    }
}

/// With no transaction beside it that spends its coins, a `noSend` payment is
/// its caller's: it stands, holding both, through the day, and the abort gives
/// both back.
#[tokio::test]
async fn a_no_send_payment_with_no_rival_keeps_its_coins_until_its_abort() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.pay("P", &["A", "B"], 12_000, Made::NoSend).await;
    s.forget_who_was_asked();
    s.next_pass().await;
    s.the_day().await;
    s.reads(
        "a day later",
        "A: held by P
        B: held by P
        P nosend/nosend, outputs free
        balance 7962
        asked: header x429, path P x1",
    )
    .await;
    assert_eq!(s.abort("P").await, "aborted: true");
    s.reads(
        "P is aborted",
        "A: free
        B: free
        P failed/invalid, outputs free, not listed
        balance 20000
        asked: nobody",
    )
    .await;
}

/// Where the event stream names X beside a `noSend` P, the proof task asks for
/// X's bytes and its proof, and the write that keeps the checked proof ends P: B
/// is free in it.
#[tokio::test]
async fn a_no_send_payment_ends_on_the_proof_of_a_rival_an_event_names() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.pay("P", &["A", "B"], 12_000, Made::NoSend).await;
    s.forget_who_was_asked();
    beaten_at(&mut s, "A").await;
    let after = "A: held by P (spent-proven)
        B: free
        P failed/doubleSpend, outputs closed
        balance 10000
        asked:";
    let asked = "bytes X x1, path X x1, root X x1";
    s.reads("X's proof is checked", &format!("{after} {asked}"))
        .await;
    assert_eq!(standing(&s, "P").await.may, SentMay::PayAgain);
    s.the_day().await;
    let asked = "header x426, path P x23, status P x23";
    s.reads("a day later", &format!("{after} {asked}")).await;
}

/// The refusal of P's abort while a broadcaster's word of a double spend stands.
const HELD_BY_THE_WORD: &str = "Invalid transaction status: cannot abort action: transaction P was handed to ArcadeV2, which answered 'doubleSpend'; only a transaction every broadcaster keeps nothing of can be aborted";

/// A rival that is only named ends nothing: its bytes and its path are asked for
/// once a pass, as beside any payment, and a broadcaster that says "double
/// spend" keeps both transactions, so P's abort waits for the answer. So it does
/// where a path is served and no header service answers for its root.
#[tokio::test]
async fn a_no_send_payment_beside_a_rival_only_named_stands_and_its_proof_is_asked_for() {
    for mined in [false, true] {
        let mut s = Scene::with(&["A", "B"]).await;
        s.pay("P", &["A", "B"], 12_000, Made::NoSend).await;
        s.forget_who_was_asked();
        let x = s.stranger("X", "A");
        if mined {
            s.net.mines(&x);
            s.net.root_of(&x.id(), Root::NoAnswer);
        } else {
            s.net.knows(&x.id(), x.to_binary());
        }
        s.event("P", "DOUBLE_SPEND_ATTEMPTED", &["X"]).await;
        let held = "A: held by P
            B: held by P
            P nosend/nosend, outputs free
            balance 7962
            asked:";
        let root = |times: usize| match mined {
            true => format!(", root X x{times}"),
            false => String::new(),
        };
        s.next_pass().await;
        let asked = format!("bytes X x1, header x1, path X x1{}", root(1));
        s.reads("the next pass", &format!("{held} {asked}")).await;
        s.the_day().await;
        let asked = format!(
            "bytes X x143, header x428, path P x1, path X x143{}",
            root(143)
        );
        s.reads("a day later", &format!("{held} {asked}")).await;
        assert_eq!(s.abort("P").await, HELD_BY_THE_WORD);
        assert_eq!(standing(&s, "P").await.may, SentMay::Wait);
    }
}

/// Where the headers refute the proof a source serves of X, X is not in that
/// block, and no more is known: the broadcaster's word stays on the record, P's
/// abort is refused and P holds both coins, at each pass. X's checked proof, in
/// another block, ends P and gives B back.
#[tokio::test]
async fn a_refuted_proof_of_a_rival_leaves_a_no_send_payment_held_until_a_checked_one() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.pay("P", &["A", "B"], 12_000, Made::NoSend).await;
    s.forget_who_was_asked();
    let x = s.stranger("X", "A");
    let refuted_at = s.net.mines(&x);
    s.net.root_of(&x.id(), Root::Gone);
    s.event("P", "DOUBLE_SPEND_ATTEMPTED", &["X"]).await;
    let word = record(&s, "P").await;
    for pass in ["the first pass", "the second pass"] {
        s.proof_task().await;
        s.reads(
            pass,
            "A: held by P
            B: held by P
            P nosend/nosend, outputs free
            balance 7962
            asked: bytes X x1, path X x1, root X x1",
        )
        .await;
        assert_eq!(s.abort("P").await, HELD_BY_THE_WORD, "{pass}");
        assert_eq!(record(&s, "P").await, word, "{pass}");
        assert_eq!(standing(&s, "P").await.may, SentMay::Wait, "{pass}");
    }
    assert_ne!(s.net.mines(&x), refuted_at);
    s.net.root_of(&x.id(), Root::Stands);
    s.proof_task().await;
    s.reads(
        "X's proof is checked",
        "A: held by P (spent-proven)
        B: free
        P failed/doubleSpend, outputs closed
        balance 10000
        asked: bytes X x1, path X x1, root X x1",
    )
    .await;
}

/// A `noSend` payment that its own checked proof has completed stands whatever a
/// broadcaster names beside it, and nobody is asked about that one.
#[tokio::test]
async fn a_mined_no_send_payment_stands_beside_a_named_rival() {
    let mut s = Scene::with(&["A", "B"]).await;
    s.pay("P", &["A", "B"], 12_000, Made::NoSend).await;
    let p = Transaction::from_binary(&s.bytes("P").await).unwrap();
    s.net.mines(&p);
    s.proof_pushed("P").await;
    s.forget_who_was_asked();
    beaten_at(&mut s, "A").await;
    s.next_pass().await;
    s.reads(
        "X is named",
        "A: held by P
        B: held by P
        P completed/completed, outputs free
        balance 7962
        asked: header x1",
    )
    .await;
}
