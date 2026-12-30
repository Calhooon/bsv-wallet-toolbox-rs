//! What this wallet does not judge of a confiscation transaction (a first
//! output script the library reads as one): whether it is on the list a node
//! holds. The receive door refuses it unproven, and an unproven spend of a
//! proven one's coin fewer than 1,000 blocks after it, as not judged; with a
//! proof of its own it is a proven payment as any other. Beside them, every
//! other answer of the library's `check_inputs`, `check_regular_transaction`
//! and `is_final` at the same door.

use super::*;
use bsv_rs::script::NotJudgedCause;

const TIP: u32 = ProtocolEra::MAINNET_CHRONICLE_HEIGHT + 2_000;
/// The first output script of the form, and one that differs in its last byte.
const FORM: &str = "006a04636674780101";
const NEAR: &str = "006a04636674790101";
/// What a host reads after the offset, the input and the txid.
const TEXT: &str = "input 0 not judged: this is a confiscation transaction, \
                    valid only on the node's confiscation whitelist.";

fn output(satoshis: u64, lock: &str) -> TransactionOutput {
    TransactionOutput::new(satoshis, LockingScript::from_hex(lock).unwrap())
}

/// A coin anybody spends, behind the first output `first`, made by a regular
/// transaction or a coinbase.
fn maker(first: &str, coinbase: bool) -> Transaction {
    let (mut tx, _) = payment("51");
    if coinbase {
        tx.inputs_mut()[0].source_txid = Some(crate::tid(&"00".repeat(32)));
        tx.inputs_mut()[0].source_output_index = u32::MAX;
        tx.inputs_mut()[0].unlocking_script = Some(UnlockingScript::from_hex("5152").unwrap());
    }
    *tx.outputs_mut() = vec![output(0, first), output(100, "51")];
    tx
}

/// A spend of `vout` of `parent`, its first output `first`.
fn spending(parent: &Transaction, vout: u32, first: &str) -> Transaction {
    let (_, mut tx) = payment("51");
    tx.inputs_mut()[0] = TransactionInput::new(crate::tid(&parent.id()), vout);
    tx.inputs_mut()[0].unlocking_script = Some(UnlockingScript::from_hex("").unwrap());
    *tx.outputs_mut() = vec![output(0, first), output(90, "51")];
    tx
}

fn assert_not_judged(result: crate::Result<()>, input: u32, case: &str) {
    match result {
        Err(Error::SpendRefused {
            input: Some(at),
            why:
                SpendRefusal::NotJudged {
                    input: named,
                    cause: NotJudgedCause::Confiscation,
                },
            ..
        }) => assert_eq!((at, named), (input, input), "{case}"),
        other => panic!("{case}: {other:?}"),
    }
}

/// `child` over `parent` proven at `height`, at `TIP`.
async fn over(parent: &Transaction, height: u32, child: Transaction) -> crate::Result<()> {
    let bump = proof(parent, height);
    let entries = vec![(parent.clone(), Some(0)), (child, None)];
    verify_entries(entries, vec![bump], TIP, "main").await
}

/// The form is the first output's alone, and the library's to define.
#[tokio::test]
async fn an_unproven_transaction_of_the_form_is_not_judged() {
    let parent = maker("51", false);
    let refused = over(&parent, TIP - 5, spending(&parent, 1, FORM)).await;
    let text = refused.as_ref().unwrap_err().to_string();
    assert!(text.ends_with(TEXT), "{text}");
    assert_not_judged(refused, 0, "the form");
    over(&parent, TIP - 5, spending(&parent, 1, NEAR))
        .await
        .expect("another first output");
    let mut second = spending(&parent, 1, "51");
    second.outputs_mut()[1].locking_script = LockingScript::from_hex(FORM).unwrap();
    over(&parent, TIP - 5, second)
        .await
        .expect("the form in the second output");
}

/// An ancestor of the form is met as the payment itself is.
#[tokio::test]
async fn an_unproven_ancestor_of_the_form_is_not_judged() {
    let parent = maker("51", false);
    let ancestor = spending(&parent, 1, FORM);
    let subject = spending(&ancestor, 1, "51");
    for entries in [
        vec![(ancestor.clone(), None), (subject.clone(), None)],
        vec![(subject, None), (ancestor, None)],
    ] {
        let entries = std::iter::once((parent.clone(), Some(0)))
            .chain(entries)
            .collect();
        let bump = proof(&parent, TIP - 5);
        let result = verify_entries(entries, vec![bump], TIP, "main").await;
        assert_not_judged(result, 0, "an ancestor");
    }
}

/// The depth is the next block's height less the maker's. A maker that is no
/// confiscation transaction asks for none; a coinbase for 100; one that is
/// both answers by the coinbase rule first.
#[tokio::test]
async fn a_coin_is_spent_at_the_depth_its_maker_asks() {
    let at = |depth: u32| TIP + 1 - depth;
    for (first, coinbase, depth, answer) in [
        (FORM, false, 1, "not judged"),
        (FORM, false, 999, "not judged"),
        (FORM, false, 1_000, "taken"),
        (NEAR, false, 1, "taken"),
        ("51", true, 99, "premature coinbase"),
        ("51", true, 100, "taken"),
        (FORM, true, 99, "premature coinbase"),
        (FORM, true, 100, "not judged"),
        (FORM, true, 999, "not judged"),
        (FORM, true, 1_000, "taken"),
    ] {
        let case = format!("{first} coinbase {coinbase} at depth {depth}");
        let parent = maker(first, coinbase);
        let result = over(&parent, at(depth), spending(&parent, 1, "51")).await;
        match answer {
            "taken" => result.expect(&case),
            "not judged" => assert_not_judged(result, 0, &case),
            _ => assert_eq!(
                spend_refusal(result),
                SpendRefusal::PrematureCoinbase {
                    height: u64::from(at(depth))
                },
                "{case}"
            ),
        }
    }
}

/// The input named is the one that spends the coin.
#[tokio::test]
async fn the_input_that_spends_the_coin_is_named() {
    let (plain, young) = (maker("51", false), maker(FORM, false));
    let mut child = spending(&plain, 1, "51");
    child
        .inputs_mut()
        .push(spending(&young, 1, "51").inputs()[0].clone());
    let bumps = vec![proof(&plain, TIP - 5), proof(&young, TIP - 6)];
    let entries = vec![(plain, Some(0)), (young, Some(1)), (child, None)];
    let result = verify_entries(entries, bumps, TIP, "main").await;
    assert_not_judged(result, 1, "the second input");
}

/// With no mining tip there is no depth to count: held, as a coinbase's coin
/// is. The form itself needs no tip.
#[tokio::test]
async fn with_no_tip_the_coin_is_held_and_the_form_not_judged() {
    for (first, check) in [(FORM, "ConfiscationMaturity"), ("51", "CoinbaseMaturity")] {
        let parent = maker(first, first == "51");
        let child = spending(&parent, 1, "51");
        let held = verify_without_tip(parent, child, false).await;
        let Err(Error::ServiceError(text)) = &held else {
            panic!("{held:?}")
        };
        assert!(text.contains(check), "{text}");
    }
    let parent = maker("51", false);
    let child = spending(&parent, 1, FORM);
    assert_not_judged(
        verify_without_tip(parent, child, false).await,
        0,
        "the form",
    );
}

impl bsv_rs::transaction::beef_stream::Headers for FixtureTracker {
    fn carries(&self, height: u64, root: &[u8; 32]) -> bool {
        self.roots.contains(&(height, *root))
    }

    fn mining_tip(&self) -> Option<ChainTip> {
        futures::executor::block_on(ChainTracker::mining_tip(self)).unwrap()
    }
}

/// The rows the store holds.
async fn rows(storage: &StorageSqlx) -> i64 {
    sqlx::query_scalar(
        "SELECT (SELECT COUNT(*) FROM transactions) + (SELECT COUNT(*) FROM outputs) \
              + (SELECT COUNT(*) FROM proven_tx_reqs) + (SELECT COUNT(*) FROM proven_txs)",
    )
    .fetch_one(storage.pool())
    .await
    .unwrap()
}

/// The door over a store: refused, nothing is stored; the same transaction
/// with its own proof is a proven payment.
#[tokio::test]
async fn internalize_stores_nothing_not_judged_and_takes_the_same_with_its_proof() {
    let form = {
        let parent = maker("51", false);
        let child = spending(&parent, 1, FORM);
        (parent, child)
    };
    let young = {
        let parent = maker(FORM, false);
        let child = spending(&parent, 1, "51");
        (parent, child)
    };
    for (parent, child) in [form, young] {
        let (bytes, root) = atomic_payment(&parent, child.clone(), TIP - 5);
        let roots = vec![root];
        let tracker = FixtureTracker { roots, tip: TIP };
        let (storage, result) = internalize_on("main", tracker, bytes).await;
        assert_not_judged(result.map(|_| ()), 0, "unproven");
        assert_eq!(rows(&storage).await, 0);

        let bump = proof(&child, TIP - 4);
        let mut root: [u8; 32] = hex::decode(child.id()).unwrap().try_into().unwrap();
        root.reverse();
        let mut beef = Beef::new();
        let index = beef.merge_bump(bump);
        beef.merge_raw_tx(child.to_binary(), Some(index)).unwrap();
        let bytes = beef.to_binary_atomic(crate::tid(&child.id())).unwrap();
        let roots = vec![(u64::from(TIP - 4), root)];
        let tracker = FixtureTracker { roots, tip: TIP };
        let (storage, result) = internalize_on("main", tracker, bytes).await;
        assert!(result.unwrap().base.accepted);
        let status: String = sqlx::query_scalar("SELECT status FROM transactions")
            .fetch_one(storage.pool())
            .await
            .unwrap();
        // Taken, its request the proof pass's: no block of this store has
        // opened the proof gate yet.
        assert_eq!(status, "unproven");
    }
}

/// A missing coin, by each road: a parent the BEEF does not carry, one it
/// names by txid alone, an output it never had.
#[tokio::test]
async fn a_missing_coin_is_refused_by_the_doors_own_roads() {
    let parent = maker("51", false);
    let absent = verify_entries(
        vec![(spending(&parent, 1, "51"), None)],
        vec![],
        TIP,
        "main",
    )
    .await;
    assert!(
        matches!(absent, Err(Error::InvalidBeef { .. })),
        "{absent:?}"
    );
    let refused = over(&parent, TIP - 5, spending(&parent, 2, "51")).await;
    assert_eq!(
        spend_refusal(refused),
        SpendRefusal::OutputNotAvailable { vout: 2 }
    );
}

/// `check_regular_transaction` and `is_final` beside the door: what each
/// refuses of an unproven transaction, the door refuses by its own road.
#[tokio::test]
async fn the_door_refuses_what_the_librarys_transaction_checks_refuse() {
    use bsv_rs::transaction::{check_regular_transaction, is_final};
    let main = bsv_rs::block::ChainParams::mainnet();
    let parent = maker("51", false);
    let base = spending(&parent, 1, "51");
    let with = |change: &dyn Fn(&mut Transaction)| {
        let mut tx = base.clone();
        change(&mut tx);
        tx
    };
    let cases = [
        ("no input", with(&|tx| tx.inputs_mut().clear())),
        ("no output", with(&|tx| tx.outputs_mut().clear())),
        (
            "an amount above the money limit",
            with(&|tx| tx.outputs_mut()[1].satoshis = Some(2_100_000_000_000_001)),
        ),
        (
            "a negative amount",
            with(&|tx| tx.outputs_mut()[1].satoshis = Some(u64::MAX)),
        ),
        (
            "a sum above the money limit",
            with(&|tx| {
                for output in tx.outputs_mut() {
                    output.satoshis = Some(2_100_000_000_000_000);
                }
            }),
        ),
        (
            "a script hash output",
            with(&|tx| {
                tx.outputs_mut()[1] = output(90, &format!("a914{}87", "22".repeat(20)));
            }),
        ),
        (
            "a null outpoint",
            with(&|tx| {
                let mut null = tx.inputs()[0].clone();
                null.source_txid = Some(crate::tid(&"00".repeat(32)));
                null.source_output_index = u32::MAX;
                tx.inputs_mut().push(null);
            }),
        ),
        (
            "one coin named twice",
            with(&|tx| {
                let again = tx.inputs()[0].clone();
                tx.inputs_mut().push(again);
            }),
        ),
    ];
    for (case, tx) in cases {
        let library = check_regular_transaction(&tx, TIP + 1, &main);
        assert!(library.is_err(), "{case}");
        let door = over(&parent, TIP - 5, tx).await;
        println!("{case}: library {library:?}; door {door:?}");
        assert!(door.is_err(), "{case}: the door took it");
    }
    let late = with(&|tx| {
        tx.set_lock_time(TIP + 1);
        tx.inputs_mut()[0].sequence = 0;
    });
    assert!(!is_final(&late, TIP + 1, 1_700_000_000));
    assert_eq!(
        spend_refusal(over(&parent, TIP - 5, late).await),
        SpendRefusal::NonFinal { lock_time: TIP + 1 }
    );
}

/// Beside the library's own reader: over makers and depths the door takes
/// exactly what the library takes.
#[tokio::test]
async fn the_door_takes_what_the_librarys_reader_takes() {
    use bsv_rs::transaction::beef_stream::{verify_stream_two_pass_with_chain_params, Verdict};
    for parent in [FORM, NEAR, "51"].map(|first| maker(first, false)) {
        for child in [FORM, NEAR, "51"].map(|first| spending(&parent, 1, first)) {
            for depth in [6, 998, 999, 1_000, 1_001] {
                let height = TIP + 1 - depth;
                let (bytes, root) = atomic_payment(&parent, child.clone(), height);
                let roots = vec![root];
                let headers = FixtureTracker { roots, tip: TIP };
                let library = verify_stream_two_pass_with_chain_params(
                    std::io::Cursor::new(&bytes),
                    &headers,
                    None,
                    &bsv_rs::block::ChainParams::mainnet(),
                )
                .unwrap();
                let door = over(&parent, height, child.clone()).await;
                assert_eq!(
                    door.is_ok(),
                    matches!(library, Verdict::Valid { .. }),
                    "{depth}: {door:?} {library:?}"
                );
            }
        }
    }
}
