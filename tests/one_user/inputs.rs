//! What a signed transaction spends beside the coins its action holds, on a
//! store of one user, held to kept answers: the call, then the action given
//! up, which says whose coins the store had closed.
//!
//! The store judges no script here (it has no services), and the coins beside
//! the action's are written by SQL.

use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::AbortActionArgs;

use super::*;

const WAYS: [&str; 6] = [
    "signed with its action's coins",
    "spends a free coin beside",
    "spends a free coin its BEEF carries",
    "spends another action's coin beside",
    "spends a stranger's coin beside",
    "spends another coin than the one held",
];
const SENT: [&str; 3] = ["noSend", "acceptDelayedBroadcast", "plain"];

/// Every way, sent each way: the whole of it in a second.
pub(super) async fn all() -> Outcomes {
    let folder = tempfile::tempdir().unwrap();
    let seeded = seeded(folder.path()).await;
    let mut all = Outcomes::new();
    for way in WAYS {
        for (at, option) in SENT.into_iter().enumerate() {
            let left = one(&seeded, folder.path(), way, option, at).await;
            all.entry(way.to_string()).or_default().push(Some(left));
        }
    }
    all
}

async fn one(seeded: &Seeded, folder: &Path, way: &str, option: &str, at: usize) -> Vec<String> {
    let name = format!("{way}-{at}");
    let mut s = scene(seeded, folder, &name, false).await;
    let auth = AuthId::with_user_id(seeded.root.public_key().to_hex(), 1);
    let args = pay("plain", true, None);
    let made = s.store.create_action(&auth, args).await.unwrap();
    let mut spends: Vec<(String, u32)> = made
        .inputs
        .iter()
        .map(|i| (i.source_txid.clone(), i.source_vout))
        .collect();
    // The named payment's change and the parent's payment, as the wallet's.
    let free = (seeded.named.clone(), 1);
    match way {
        "spends a free coin beside" => {
            coin(&s, &free, "1, NULL").await;
            spends.push(free);
        }
        "spends a free coin its BEEF carries" => {
            let carried = (seeded.parent.clone(), 0);
            coin(&s, &carried, "1, NULL").await;
            spends.push(carried);
        }
        "spends another action's coin beside" => {
            let other = "(SELECT MIN(transaction_id) FROM transactions WHERE is_outgoing = 1)";
            coin(&s, &free, &format!("0, {other}")).await;
            spends.push(free);
        }
        "spends a stranger's coin beside" => spends.push(("5e".repeat(32), 0)),
        "spends another coin than the one held" => {
            coin(&s, &free, "1, NULL").await;
            spends = vec![free];
        }
        _ => {}
    }
    let inputs = spends.iter().map(|(txid, vout)| {
        let mut input = TransactionInput::new(bsv_rs::Txid::from_hex(txid).unwrap(), *vout);
        input.unlocking_script = Some(UnlockingScript::from_hex("51").unwrap());
        input
    });
    let mut outputs: Vec<_> = made.outputs.iter().collect();
    outputs.sort_by_key(|o| o.vout);
    let outputs = outputs.iter().map(|o| TransactionOutput {
        satoshis: Some(o.satoshis),
        locking_script: match o.locking_script.as_str() {
            "" => common::other_lock(),
            script => LockingScript::from_hex(script).unwrap(),
        },
        change: false,
    });
    let signed = Transaction::with_params(1, inputs.collect(), outputs.collect(), 0);
    // The same store with no services: nothing to judge a script by.
    s.store.pool().close().await;
    s.store.writer().close().await;
    let file = folder.join(&name);
    s.store = StorageSqlx::open(file.to_str().unwrap()).await.unwrap();
    s.store.make_available().await.unwrap();
    let action = Subject {
        txid: signed.id(),
        ..Default::default()
    };
    let names = Names::new(seeded, &action);
    let before = s.rows().await;
    let args = StorageProcessActionArgs {
        is_new_tx: true,
        is_send_with: false,
        is_no_send: option == "noSend",
        is_delayed: option == "acceptDelayedBroadcast",
        reference: Some(made.reference.clone()),
        txid: Some(action.txid.clone()),
        raw_tx: Some(signed.to_binary()),
        send_with: vec![],
    };
    let answer = s.store.process_action(&auth, args).await;
    let answer = Told::Said(format!("{:?}", answer.map(|a| a.send_with_results)));
    let processed = left(&s, &names, &before, answer).await;
    let before = s.rows().await;
    let reference = made.reference.clone();
    let given_up = s.store.abort_action(&auth, AbortActionArgs { reference });
    let answer = Told::Said(format!("{:?}", given_up.await));
    let ended = left(&s, &names, &before, answer).await;
    s.end(folder, &name).await;
    vec![processed, ended]
}

/// The wallet's row of the coin `txid:vout`, `spendable` and `spent_by` as
/// `state` says.
async fn coin(s: &Scene, (txid, vout): &(String, u32), state: &str) {
    let of = format!("transaction_id = (SELECT transaction_id FROM transactions WHERE txid = '{txid}') AND vout = {vout}");
    for sql in [
        format!("DELETE FROM outputs WHERE {of}"),
        format!(
            "INSERT INTO outputs (user_id, transaction_id, spendable, spent_by, change, vout, \
             satoshis, provided_by, purpose, type, txid) \
             SELECT 1, transaction_id, {state}, 0, {vout}, 700, 'you', '', 'custom', txid \
             FROM transactions WHERE txid = '{txid}'"
        ),
    ] {
        let done = sqlx::query(sqlx::AssertSqlSafe(sql));
        done.execute(s.store.writer()).await.unwrap();
    }
}
