//! WHAT A WALLET TAKES OUT OF A STORE OF SEVERAL (#981). A request two users
//! share is built for the one who copies it out, from what is the chain's and
//! what is that user's: every value of the others carries a mark here, and no
//! mark is in the copy. What a rule reads of a request's notes is in the one note
//! of the copy, which names nobody: the copy is never freer than its source.
#![cfg(all(feature = "sqlite", feature = "remote"))]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/several.rs"]
mod several;
#[path = "common/standing.rs"]
mod standing;

mod sync_support;

use std::collections::BTreeSet;
use std::sync::Arc;

use ::sqlx::SqliteConnection;
use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::Transaction;
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{StorageSqlx, WalletStorageManager};
use serde_json::{json, Value};
use several::{close, dump, wallet_of, Owner, Several, Users, SHARED};
use standing::*;

/// What every planted text holds.
const MARK: &str = "of-another-wallet";
/// The one note of a request taken out.
const TAKEN_OUT: &str = "copiedOutOfSeveral";

/// Moves every number of each user's rows to a range of its own, so that one
/// of another's is known wherever it is written.
async fn number_apart(file: &mut SqliteConnection, f: &mut Several) {
    for owner in &mut f.owners {
        let (was, far) = (owner.user_id, 710_000_000_000 * owner.user_id);
        for (table, column, of) in [
            ("outputs", "spent_by", "user_id"),
            ("outputs", "transaction_id", "user_id"),
            ("commissions", "transaction_id", "user_id"),
            ("transactions", "transaction_id", "user_id"),
            ("outputs", "output_id", "user_id"),
        ] {
            let sql = format!("UPDATE {table} SET {column} = {column} + {far} WHERE {of} = {was}");
            run(file, &sql).await;
        }
        let moved =
            format!("(SELECT transaction_id - {far} FROM transactions WHERE user_id = {was})");
        let sql = format!("UPDATE tx_labels_map SET transaction_id = transaction_id + {far} WHERE transaction_id IN {moved}");
        run(file, &sql).await;
        let moved = format!("(SELECT output_id - {far} FROM outputs WHERE user_id = {was})");
        let sql = format!(
            "UPDATE output_tags_map SET output_id = output_id + {far} WHERE output_id IN {moved}"
        );
        run(file, &sql).await;
        for table in [
            "transactions",
            "outputs",
            "output_baskets",
            "output_tags",
            "tx_labels",
            "certificates",
            "certificate_fields",
            "commissions",
            "users",
        ] {
            let sql = format!("UPDATE {table} SET user_id = {far} WHERE user_id = {was}");
            run(file, &sql).await;
        }
        owner.user_id = far;
    }
    let sql = "UPDATE proven_tx_reqs SET notify = json_object('transactionIds', json((SELECT \
               json_group_array(transaction_id) FROM transactions t WHERE t.txid = proven_tx_reqs.txid)))";
    run(file, sql).await;
}

async fn run(file: &mut SqliteConnection, sql: &str) {
    ::sqlx::raw_sql(::sqlx::AssertSqlSafe(sql.to_string()))
        .execute(file)
        .await
        .unwrap();
}

/// Every kind of note and key this version and the published 0.13.10 write on
/// a request, each saying something of `other`'s.
fn planted(other: &Owner, id: i64, coin: i64) -> String {
    let (user, txid) = (other.user_id, "b0".repeat(32));
    let words = json!([{"name": MARK, "status": "error", "txid": txid, "competingTxs": [txid]}]);
    let mut notes = vec![
        json!({"what": "takenAfterAbort", "transactionId": id, "outputs": [coin], "givenUpSpends": [coin], "by": [MARK]}),
        json!({"what": "takenAfterRelease", "transactionId": id, "outputs": [coin], "givenUpSpends": [coin]}),
        json!({"what": "provenOverFailed", "transactionId": id, "losers": [txid], "competitorOf": [txid], "inputsMarked": true}),
        json!({"what": "takeNotCounted", "competitor": txid, "why": MARK}),
        json!({"what": "takeHeldAsHint", "transactionIds": [id], "words": words}),
        json!({"what": "takeNotRecovered", "transactionIds": [id]}),
        json!({"what": "heldBesideUnreadable", "unreadable": [txid], "outputs": [coin]}),
        json!({"what": "refutedProofNotRecovered", "transactionIds": [id], "why": MARK}),
        json!({"what": "endedBesideUncheckedProof", "competitor": txid}),
        json!({"what": "doorPost", "door": "internalize", "user": user, "instance": MARK, "word": txid}),
        json!({"what": "holdEnded", "why": MARK, "offers": 9}),
        json!({"what": MARK, "evidenceOnRecord": {"transactionId": id, "spender": txid}}),
    ];
    for posted in [
        "processActionPost",
        "sendWaitingHint",
        "immediateBroadcastHint",
        "broadcasterRefusalHint",
        "lostProofAnnounce",
        "lostProofRefusal",
        "offeredAgain",
        "pathProvesNothing",
        "storedBytesNotATransaction",
    ] {
        notes.push(json!({"what": posted, "words": words, "competitor": txid, "verdict": MARK, "txids": [txid]}));
    }
    json!({
        "notes": notes,
        "previous": format!("{MARK} {txid}"),
        "abort": {"transactionId": id, "closed": [coin], "recovered": MARK},
        "competitorsQueued": [txid],
        "offers": {"posts": 7, "triedAt": "2026-01-01T00:00:00Z", "of": MARK},
        "reasks": {"reasks": 7, "of": MARK},
        "lastTake": {"by": [MARK]},
    })
    .to_string()
}

/// Every text and number of `value`, and every run of bytes in hex.
fn told(value: &Value, all: &mut Vec<String>) {
    match value {
        Value::Array(of)
            if of.len() > 8 && of.iter().all(|v| v.as_u64().is_some_and(|n| n < 256)) =>
        {
            let bytes = of
                .iter()
                .map(|v| u8::try_from(v.as_u64().unwrap()).unwrap());
            all.push(hex::encode(Vec::from_iter(bytes)));
        }
        Value::Array(of) => of.iter().for_each(|v| told(v, all)),
        Value::Object(of) => of.values().for_each(|v| told(v, all)),
        Value::String(text) => all.push(text.to_lowercase()),
        other => all.push(other.to_string()),
    }
}

/// The marks of everything that is the other users' alone: what a planted text
/// holds, their numbers' first digits, their identities and references, the
/// txids of the payments `owner` neither holds nor builds on. Who paid it is
/// `owner`'s own to know.
async fn marks(file: &mut SqliteConnection, f: &Several, owner: &Owner) -> Vec<String> {
    let mut marks = vec![MARK.to_string(), "b0".repeat(32)];
    let texts = |sql: &'static str| ::sqlx::query_scalar::<_, String>(sql).bind(owner.user_id);
    for other in f.owners.iter().filter(|o| o.user_id != owner.user_id) {
        marks.push(other.user_id.to_string()[..8].to_string());
        let paid =
            "SELECT EXISTS (SELECT 1 FROM outputs WHERE user_id = ? AND sender_identity_key = ?)";
        let paid = ::sqlx::query_scalar::<_, bool>(paid)
            .bind(owner.user_id)
            .bind(&other.identity);
        if !paid.fetch_one(&mut *file).await.unwrap() {
            marks.push(other.identity.to_lowercase());
        }
    }
    let references = "SELECT lower(reference) FROM transactions WHERE user_id <> ?";
    marks.extend(texts(references).fetch_all(&mut *file).await.unwrap());

    let own = "SELECT lower(txid) FROM transactions WHERE user_id = ? AND txid <> ''";
    let mut held = BTreeSet::from_iter(texts(own).fetch_all(&mut *file).await.unwrap());
    let mut line = Vec::from_iter(held.clone());
    while let Some(txid) = line.pop() {
        let raw: Option<Vec<u8>> =
            ::sqlx::query_scalar("SELECT raw_tx FROM proven_tx_reqs WHERE txid = ?")
                .bind(&txid)
                .fetch_optional(&mut *file)
                .await
                .unwrap();
        let Some(tx) = raw.and_then(|raw| Transaction::from_binary(&raw).ok()) else {
            continue;
        };
        for input in tx.inputs() {
            let source = input.get_source_txid().unwrap().to_string();
            if held.insert(source.clone()) {
                line.push(source);
            }
        }
    }
    let others = "SELECT lower(txid) FROM transactions WHERE user_id <> ? AND txid <> ''";
    for txid in texts(others).fetch_all(&mut *file).await.unwrap() {
        if !held.contains(&txid) {
            let mut wire = hex::decode(&txid).unwrap();
            wire.reverse();
            marks.extend([hex::encode(wire), txid]);
        }
    }
    marks
}

fn args_out(identity: &str) -> RequestSyncChunkArgs {
    RequestSyncChunkArgs {
        from_storage_identity_key: SHARED.into(),
        ..sync_support::args_for(identity)
    }
}

/// `owner`'s wallet copied out of the store at `path`, as the refusal says to.
async fn copied_out(path: &str, owner: &Owner) -> StorageSqlx {
    let old = Arc::new(StorageSqlx::open(path).await.unwrap());
    let own = StorageSqlx::in_memory().await.unwrap();
    own.migrate("own", &"3".repeat(64)).await.unwrap();
    let manager = WalletStorageManager::new(owner.identity.clone(), Some(old.clone()), None);
    manager.make_available().await.unwrap();
    manager
        .sync_to_writer(&owner.identity, Arc::new(own.clone()))
        .await
        .unwrap();
    own.make_available().await.unwrap();
    close((*old).clone()).await;
    own
}

/// THE COPY OF ONE HOLDS NOTHING OF ANOTHER, and works alone.
#[tokio::test]
async fn a_wallet_taken_out_of_a_store_of_several_carries_nothing_of_another() {
    let mut f = Several::new().await;
    let mut file = Users::of(&f.path).await.0;
    number_apart(&mut file, &mut f).await;
    // On each request, a word of each user who is not its reader: the copy of
    // one is held to the marks of the other two.
    let mut found = Vec::new();
    for owner in &f.owners {
        let other = f
            .owners
            .iter()
            .find(|o| o.user_id != owner.user_id)
            .unwrap();
        let (id, coin): (i64, i64) = ::sqlx::query_as(
            "SELECT MIN(transaction_id), MIN(output_id) FROM outputs WHERE user_id = ?",
        )
        .bind(other.user_id)
        .fetch_one(&mut file)
        .await
        .unwrap();
        ::sqlx::query("UPDATE proven_tx_reqs SET history = ?, batch = ?")
            .bind(planted(other, id, coin))
            .bind(format!("{MARK} batch"))
            .execute(&mut file)
            .await
            .unwrap();
        let marks = marks(&mut file, &f, owner).await;

        let store = f.open().await;
        let chunk = store
            .get_sync_chunk(args_out(&owner.identity))
            .await
            .unwrap();
        close(store).await;
        let mut texts = Vec::new();
        told(&serde_json::to_value(&chunk).unwrap(), &mut texts);
        let at = |mark: &String| texts.iter().find(|text| text.contains(mark));
        found.extend(marks.iter().filter_map(|mark| {
            let text = at(mark)?;
            Some(format!("{} sent {mark}: {text:.200}", owner.user_id))
        }));

        // The store it is copied into, every cell of every table.
        let own = copied_out(&f.path, owner).await;
        let cells = dump(&mut own.writer().acquire().await.unwrap()).await;
        let cells = cells.to_lowercase();
        let held = marks.iter().filter(|mark| cells.contains(*mark));
        found.extend(held.map(|mark| format!("{} holds {mark}", owner.user_id)));

        // And it works alone.
        let w = wallet_of(&owner.root, &own).await;
        assert!(!listed(&w).await.is_empty());
        let brought: String =
            ::sqlx::query_scalar("SELECT reference FROM transactions WHERE status = 'unsigned'")
                .fetch_one(own.pool())
                .await
                .unwrap();
        abort(&w, &brought).await;
        let made = unsigned(&w, 900).await;
        let sign = SignActionArgs {
            spends: Default::default(),
            reference: to_base64(&made),
            options: None,
        };
        w.sign_action(sign, APP).await.unwrap();
        let paid = pay(&w, 800).await;
        seen(&own, &paid).await;
        mined(&own, &paid).await;
        assert_eq!(word(&own, &paid).await, "completed");
        let last = pay(&w, 700).await;
        abort(&w, &last).await;
        assert_eq!(word(&own, &last).await, "failed");
        close(own).await;
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

/// Two users hold one coin and each spends it by a payment only that user
/// holds: neither one's request names the other's.
#[tokio::test]
async fn a_payment_taken_out_does_not_name_the_other_users_that_spends_its_coin() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rival.db").to_str().unwrap().to_string();
    let store = StorageSqlx::open(&path).await.unwrap();
    store.migrate("several", SHARED).await.unwrap();
    close(store).await;
    let mut users = Users::of(&path).await;
    let lock = LockingScript::from_hex(&format!("14{}757551", "00".repeat(20))).unwrap();
    let (beef, coin) = common::beef_paying(lock);
    let outpoint = Outpoint {
        txid: bsv_rs::Txid::from_hex(&coin).unwrap(),
        vout: 0,
    };
    let spend = |satoshis| CreateActionArgs {
        input_beef: Some(beef.clone()),
        inputs: Some(vec![CreateActionInput {
            outpoint: outpoint.clone(),
            input_description: "the shared coin".into(),
            unlocking_script: Some(vec![0]),
            unlocking_script_length: None,
            sequence_number: None,
        }]),
        ..payment_of(satoshis, true, true)
    };
    let (mut owners, mut wallets) = (Vec::new(), Vec::new());
    for (user_id, byte) in [(1, "11"), (2, "12")] {
        let root = PrivateKey::from_hex(&byte.repeat(32)).unwrap();
        let identity = root.public_key().to_hex();
        let owner = [Owner {
            root,
            identity,
            user_id,
        }];
        users.are(&owner).await;
        let store = StorageSqlx::open(&path).await.unwrap();
        store.make_available().await.unwrap();
        store.find_or_create_default_basket(user_id).await.unwrap();
        let w = wallet_of(&owner[0].root, &store).await;
        for number in 0..4 {
            let suffix = to_base64(format!("a coin, number {number}").as_bytes());
            fund(&owner[0].root, &w, &suffix).await;
        }
        let insertion = InternalizeActionArgs {
            tx: beef.clone(),
            outputs: vec![InternalizeOutput {
                output_index: 0,
                protocol: "basket insertion".into(),
                payment_remittance: None,
                insertion_remittance: Some(BasketInsertion {
                    basket: "shared coin".into(),
                    custom_instructions: None,
                    tags: None,
                }),
            }],
            description: "a coin both hold".into(),
            labels: None,
            seek_permission: None,
        };
        w.internalize_action(insertion, APP).await.unwrap();
        owners.extend(owner);
        wallets.push(w);
    }
    let paid = |w: CreateActionResult| w.txid.unwrap().to_string();
    users.are(&owners[..1]).await;
    let first = paid(wallets[0].create_action(spend(1_000), APP).await.unwrap());
    abort(&wallets[0], &first).await;
    users.are(&owners[1..]).await;
    let second = paid(wallets[1].create_action(spend(2_000), APP).await.unwrap());
    users.are(&owners).await;
    // The first's is seen after all, and each request comes to name the other
    // as an earlier version's take and proof write it.
    let file = &mut users.0;
    for (own, other) in [(&first, &second), (&second, &first)] {
        let history = json!({
            "notes": [{"what": "takenAfterAbort", "competitorOf": [other]}],
            "competitorsQueued": [other],
        });
        ::sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE txid = ?")
            .bind(history.to_string())
            .bind(own)
            .execute(&mut *file)
            .await
            .unwrap();
    }
    for w in &wallets {
        close(w.storage().clone()).await;
    }
    let store = StorageSqlx::open(&path).await.unwrap();
    for (owner, own, other) in [(0, &first, &second), (1, &second, &first)] {
        let args = args_out(&owners[owner].identity);
        let chunk = store.get_sync_chunk(args).await.unwrap();
        let request = chunk.proven_tx_reqs.as_ref().unwrap();
        assert!(request.iter().any(|r| r.txid == *own));
        let mut texts = Vec::new();
        told(&serde_json::to_value(&chunk).unwrap(), &mut texts);
        assert!(!texts.iter().any(|text| text.contains(other.as_str())));
    }
}

/// A COPY IS NEVER FREER THAN ITS SOURCE. A payment a broadcaster took, by any
/// of the records the store holds of it, is given up in the copy by no abort
/// and no retire, whatever word its request reads, whatever is written on the
/// request since and whatever a broadcaster answers the copy's own post. One
/// nobody took is given up there as in the store it came from.
#[tokio::test]
async fn a_payment_a_broadcaster_took_is_not_given_up_by_the_copy() {
    let f = Several::new().await;
    let carol = &f.owners[2];
    let paid: String = ::sqlx::query_scalar(
        "SELECT txid FROM transactions t WHERE user_id = 3 AND is_outgoing = 1 AND status = 'nosend' \
         AND (SELECT COUNT(*) FROM transactions o WHERE o.txid = t.txid) = 1 LIMIT 1",
    )
    .fetch_one(&mut f.file().await)
    .await
    .unwrap();
    // The word of the post's answer that another broadcaster refused.
    let note = json!({"notes": [{"what": "processActionPost", "words": [
        {"name": "one", "status": "success", "txid_results": [{"txid": paid, "status": "success"}]},
        {"name": "two", "status": "error", "txid_results": [{"txid": paid, "status": "error"}]}]}]});
    let note = format!("UPDATE proven_tx_reqs SET history = '{note}' WHERE txid = ?1");
    let taken = [
        ("a note", vec![note.as_str()]),
        (
            "the broadcasters' memory",
            vec!["INSERT INTO broadcast_seen (txid, provider, status) VALUES (?1, 'one', 'accepted')"],
        ),
        (
            "another user's row",
            vec!["INSERT INTO transactions (user_id, txid, status, reference, description, satoshis, version, lock_time, is_outgoing) \
                  VALUES (1, ?1, 'unproven', 'theirs', 'theirs', 0, 1, 0, 0)"],
        ),
        (
            "a mined payment of another's built on it",
            vec![
                "INSERT INTO transactions (transaction_id, user_id, txid, status, reference, description, satoshis, version, lock_time, is_outgoing) \
                 VALUES (9001, 1, ?1, 'sending', 'theirs', 'theirs', 0, 1, 0, 0), \
                        (9002, 1, 'c1' || substr(?1, 3), 'completed', 'built', 'theirs', 0, 1, 0, 1)",
                "INSERT INTO outputs (user_id, transaction_id, vout, satoshis, txid, spendable, spent_by, change, type, provided_by, purpose, output_description) \
                 VALUES (1, 9001, 77, 1, ?1, 0, 9002, 0, 'custom', 'you', '', '')",
            ],
        ),
        ("nothing", vec![]),
    ];
    for (record, writes) in taken {
        for (own_word, request) in [
            ("nosend", "nosend"),
            ("sending", "unsent"),
            ("sending", "sending"),
            ("unprocessed", "unsent"),
        ] {
            let case = format!("{record}, {own_word}/{request}");
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("several.db").to_str().unwrap().to_string();
            let mut file = f.file().await;
            ::sqlx::query("VACUUM INTO ?")
                .bind(&path)
                .execute(&mut file)
                .await
                .unwrap();
            let mut file = several::connect(&path).await;
            let words = [
                format!("UPDATE transactions SET status = '{own_word}' WHERE txid = ?1"),
                format!("UPDATE proven_tx_reqs SET status = '{request}' WHERE txid = ?1"),
            ];
            for sql in words
                .iter()
                .map(String::as_str)
                .chain(writes.iter().copied())
            {
                ::sqlx::query(::sqlx::AssertSqlSafe(sql))
                    .bind(&paid)
                    .execute(&mut file)
                    .await
                    .unwrap();
            }
            let own = copied_out(&path, carol).await;
            let w = wallet_of(&carol.root, &own).await;
            if record == "nothing" {
                abort(&w, &paid).await;
                assert_eq!(word(&own, &paid).await, "failed", "{case}");
                continue;
            }
            for since in ["nothing", "forty notes", "a refusal"] {
                let refused = try_abort(&w, &paid).await.unwrap_err();
                assert!(refused.contains("recorded acceptance"), "{case}: {refused}");
                let services = unspent();
                let retired = own.retire_undeliverable_txid(&services, &paid, "invalid");
                let refused = retired.await.unwrap_err().to_string();
                assert!(refused.contains("recorded acceptance"), "{case}: {refused}");
                assert_eq!(word(&own, &paid).await, own_word, "{case}");
                match since {
                    "nothing" => {
                        for _ in 0..40 {
                            MonitorStorage::note_lost_proof_refusal(&own, &paid, "no answer")
                                .await
                                .unwrap();
                        }
                    }
                    _ => sql(&own, "UPDATE proven_tx_reqs SET history = json_set(history, '$.offers.posts', 1) WHERE txid = ?", &paid).await,
                }
            }
        }
    }
}

/// A payment its user gave up and another user's row kept waiting to be sent
/// is not sent by the copy of the one who gave it up, whose coins are free;
/// nor is a coin of it opened by a later abort before it is asked of.
#[tokio::test]
async fn a_payment_given_up_is_not_sent_by_the_copy() {
    let f = Several::new().await;
    let mut file = f.file().await;
    for sql in [
        "UPDATE transactions SET status = 'failed' WHERE txid = ? AND user_id = 1",
        "UPDATE transactions SET status = 'sending' WHERE txid = ? AND user_id = 2",
        "UPDATE proven_tx_reqs SET status = 'unsent' WHERE txid = ?",
    ] {
        let write = ::sqlx::query(sql).bind(&f.aborted);
        write.execute(&mut file).await.unwrap();
    }
    for (owner, request) in [(0, "invalid"), (1, "unsent")] {
        let own = copied_out(&f.path, &f.owners[owner]).await;
        let left = standing::request(&own, &f.aborted).await;
        assert_eq!(left.as_deref(), Some(request));
    }
}

/// A request with no bytes, or with bytes that are another transaction's, is
/// taken out without them and ends no chunk.
#[tokio::test]
async fn a_shared_request_without_its_bytes_is_taken_out() {
    let f = Several::new().await;
    let mut file = f.file().await;
    for bytes in [Vec::new(), b"not a transaction".to_vec()] {
        ::sqlx::query("UPDATE proven_tx_reqs SET raw_tx = ? WHERE txid = ?")
            .bind(&bytes)
            .bind(&f.seen)
            .execute(&mut file)
            .await
            .unwrap();
        let store = f.open().await;
        for owner in &f.owners[1..] {
            let args = args_out(&owner.identity);
            let chunk = store.get_sync_chunk(args).await.unwrap();
            let requests = chunk.proven_tx_reqs.unwrap();
            let shared = requests.iter().find(|r| r.txid == f.seen).unwrap();
            assert_eq!(shared.raw_tx, None);
            assert_eq!(shared.input_beef, None);
            let said: Value = serde_json::from_str(&shared.history).unwrap();
            // The payment is on record as taken, and that is all it says.
            assert_eq!(
                said,
                json!({"notes": [{"what": TAKEN_OUT, "status": "accepted"}]})
            );
        }
        close(store).await;
        let own = copied_out(&f.path, &f.owners[2]).await;
        assert!(standing::request(&own, &f.seen).await.is_some());
    }
}

/// The way out of a store whatever its file is called.
#[tokio::test]
async fn a_store_of_any_file_name_is_opened_and_copied_out_of() {
    for name in [
        "a store?.db",
        "50%.db",
        "%3F.db",
        "a#b.db",
        "a&b=c.db",
        "a b+c.db",
        "?mode=ro.db",
    ] {
        let f = Several::named(name).await;
        assert!(std::path::Path::new(&f.path).exists(), "{name}");
        let refused = f.open().await.list_nothing().await;
        assert!(refused, "{name}");
        let own = copied_out(&f.path, &f.owners[0]).await;
        let w = wallet_of(&f.owners[0].root, &own).await;
        assert!(!listed(&w).await.is_empty(), "{name}");
    }
}

/// A file that has the name is the file opened; where there is none, what
/// follows a `?` is read as options.
#[tokio::test]
async fn a_path_is_a_files_name_before_it_is_options() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.db").to_str().unwrap().to_string();
    let asked = format!("{path}?mode=ro");
    let named = |store: StorageSqlx| async move {
        let name = store.make_available().await.unwrap().storage_name;
        let written = store.log_monitor_event("e", None).await.is_ok();
        close(store).await;
        (name, written)
    };
    let store = StorageSqlx::open(&path).await.unwrap();
    store.migrate("w.db", SHARED).await.unwrap();
    close(store).await;
    let answered = named(StorageSqlx::open(&asked).await.unwrap()).await;
    assert_eq!(answered, ("w.db".to_string(), false));
    // A file of that very name comes to be.
    let other = dir.path().join("other.db").to_str().unwrap().to_string();
    let store = StorageSqlx::open(&other).await.unwrap();
    store.migrate("the name", SHARED).await.unwrap();
    close(store).await;
    std::fs::rename(&other, &asked).unwrap();
    let answered = named(StorageSqlx::open(&asked).await.unwrap()).await;
    assert_eq!(answered, ("the name".to_string(), true));
}

trait ListNothing {
    async fn list_nothing(&self) -> bool;
}

impl ListNothing for StorageSqlx {
    /// Whether a read that is not of the way out is the refusal.
    async fn list_nothing(&self) -> bool {
        let answer = self.find_user_by_id(1).await;
        matches!(
            answer,
            Err(bsv_wallet_toolbox_rs::Error::SharedStore { .. })
        )
    }
}
