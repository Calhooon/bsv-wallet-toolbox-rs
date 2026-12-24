//! A script kept out of its output's row (#997), spent: the caller's own
//! unlocking script, and the wallet's signing, each judged by the script
//! interpreter against the script the wallet answers, over a local store and
//! over the storage client and a server that holds a real store. In every
//! scene the row's place for the script is wrong: only the bytes are right.

use super::busy_door_tests::{fund_tagged, own_lock, wallet};
use super::long_script_tests::{
    action, at, listed_actions, listing, long_lock, made, place, TestWallet, ORIGINATOR,
};
use super::named_input_tests::{spend_map, subject};
use super::*;
use crate::services::mock::MockWalletServices;
use bsv_rs::primitives::bsv::sighash::{parse_transaction, TxSighashCache};
use bsv_rs::script::template::{SignOutputs, SigningContext};
use bsv_rs::script::{
    templates::P2PK, LockingScript, ProtocolEra, Script, ScriptFlags, Spend, TxSpendParams,
};
use bsv_rs::transaction::Transaction;
use bsv_rs::wallet::{CreateActionInput, OutputInclude, SignActionArgs};

/// A script of `length` bytes and 35 more that only `key`'s signature unlocks.
fn keyed_long_lock(key: &PrivateKey, length: usize) -> Vec<u8> {
    let mut lock = long_lock(length);
    lock.push(0x21);
    lock.extend(key.public_key().to_compressed());
    lock.push(0xac);
    lock
}

/// The script interpreter's word on input `vin` of `tx` over `lock`.
fn accepts(tx: &Transaction, vin: usize, lock: &[u8], satoshis: u64) -> bool {
    let raw = parse_transaction(&tx.to_binary()).unwrap();
    let transaction = TxSighashCache::new(raw.version, raw.inputs, raw.outputs, raw.locktime);
    let mut spend = Spend::with_transaction(TxSpendParams {
        transaction: Arc::new(transaction),
        input_index: vin,
        source_satoshis: satoshis,
        locking_script: LockingScript::from_binary(lock).unwrap(),
        unlocking_script: tx.inputs()[vin].unlocking_script.clone().unwrap(),
        memory_limit: None,
        work_limit: None,
    })
    .unwrap();
    spend.set_flags(ScriptFlags::standard(ProtocolEra::PostGenesis));
    spend.validate().unwrap_or(false)
}

/// A caller lists its long coin through `door`, signs against the script it
/// is given and spends it; a signature over another script is refused.
async fn assert_the_caller_spends_it<S>(
    door: &Wallet<S, MockWalletServices>,
    txid: &str,
    key: &PrivateKey,
) where
    S: WalletStorageProvider + Send + Sync + 'static,
{
    let listed = door
        .list_outputs(listing(OutputInclude::LockingScripts), Some(ORIGINATOR))
        .await
        .unwrap();
    let script_of = |vout| {
        let mut outputs = listed.outputs.iter();
        let coin = outputs.find(|o| o.outpoint == at(txid, vout)).unwrap();
        coin.locking_script.clone().unwrap()
    };
    let lock = script_of(0);
    assert!(lock == keyed_long_lock(key, 12_000), "listOutputs");

    let mut args = action(
        vec![vec![0x51]],
        Some(vec![CreateActionInput {
            outpoint: at(txid, 0),
            unlocking_script: None,
            unlocking_script_length: Some(73),
            input_description: "the long coin".to_string(),
            sequence_number: None,
        }]),
    );
    args.options.as_mut().unwrap().sign_and_process = Some(false);
    let made = door.create_action(args, Some(ORIGINATOR)).await.unwrap();
    let signable = made.signable_transaction.unwrap();
    let raw = subject(&signable.tx).to_binary();
    let signed_over = |lock: &[u8]| {
        let lock = Script::from_binary(lock).unwrap();
        P2PK::unlock(key, SignOutputs::All, true)
            .sign(&SigningContext::new(&raw, 0, 1_000, &lock))
            .unwrap()
            .to_binary()
    };
    let sign = |script| SignActionArgs {
        reference: bsv_rs::primitives::to_base64(&signable.reference),
        spends: spend_map(0, script, None),
        options: None,
    };
    let other = sign(signed_over(&script_of(1)));
    let refused = door.sign_action(other, Some(ORIGINATOR)).await.unwrap_err();
    assert!(
        refused.to_string().starts_with("spend refused at offset "),
        "{refused}"
    );
    let own = sign(signed_over(&lock));
    let done = door.sign_action(own, Some(ORIGINATOR)).await.unwrap();
    let tx = subject(&done.tx.unwrap());
    assert!(accepts(&tx, 0, &lock, 1_000), "its own script");
    assert!(!accepts(&tx, 0, &script_of(1), 1_000), "another script");
}

/// A store with a keyed long coin whose row points at the next output's script.
async fn keyed_coin() -> (tempfile::TempDir, TestWallet, String, PrivateKey) {
    let key = PrivateKey::from_bytes(&[7; 32]).unwrap();
    let (dir, wallet, txid) = made(vec![
        keyed_long_lock(&key, 12_000),
        keyed_long_lock(&key, 12_500),
    ])
    .await;
    let (_, length, offset) = super::long_script_tests::row(wallet.storage(), &txid, 1).await;
    place(wallet.storage(), &txid, 0, offset, length).await;
    (dir, wallet, txid, key)
}

#[tokio::test]
async fn a_caller_spends_a_long_script_with_its_own_signature() {
    let (_dir, wallet, txid, key) = keyed_coin().await;
    assert_the_caller_spends_it(&wallet, &txid, &key).await;
}

/// A wallet whose one free balance is the change of its own posted action, the
/// rows without their scripts and with a wrong place for them.
async fn change_without_scripts() -> (tempfile::TempDir, TestWallet) {
    let (dir, wallet) = wallet().await;
    fund_tagged(&wallet, &own_lock(&wallet), 0).await;
    let mut args = action(vec![vec![0x51]], None);
    args.options.as_mut().unwrap().no_send = None;
    wallet.create_action(args, Some(ORIGINATOR)).await.unwrap();
    let bare = sqlx::query(
        "UPDATE outputs SET locking_script = NULL, script_offset = 5, script_length = 25 \
         WHERE change = 1 AND spendable = 1",
    )
    .execute(wallet.storage().writer())
    .await
    .unwrap();
    assert!(bare.rows_affected() > 0);
    (dir, wallet)
}

/// The wallet signs its own change through `door`; every input is accepted
/// over the source script `listActions` answers.
async fn assert_the_wallet_signs_it<S>(door: &Wallet<S, MockWalletServices>)
where
    S: WalletStorageProvider + Send + Sync + 'static,
{
    let done = door
        .create_action(action(vec![vec![0x52]], None), Some(ORIGINATOR))
        .await
        .unwrap();
    let tx = Transaction::from_binary(&done.tx.unwrap()).unwrap();
    let actions = door
        .list_actions(listed_actions(false), Some(ORIGINATOR))
        .await
        .unwrap()
        .actions;
    let action = actions.iter().find(|a| a.txid == tx.id());
    let sources = action.unwrap().inputs.as_ref().unwrap();
    assert!(!tx.inputs().is_empty() && sources.len() == tx.inputs().len());
    for (vin, input) in tx.inputs().iter().enumerate() {
        let outpoint = at(
            &input.get_source_txid().unwrap().to_string(),
            input.source_output_index,
        );
        let mut sources = sources.iter();
        let source = sources.find(|s| s.source_outpoint == outpoint).unwrap();
        let lock = source.source_locking_script.as_ref().unwrap();
        assert_eq!(lock.len(), 25, "a P2PKH script of the wallet's");
        assert!(
            accepts(&tx, vin, lock, source.source_satoshis),
            "input {vin}"
        );
    }
}

#[tokio::test]
async fn the_wallet_signs_its_own_coin_by_the_script_in_the_bytes() {
    let (_dir, wallet) = change_without_scripts().await;
    assert_the_wallet_signs_it(&wallet).await;
}

#[cfg(feature = "remote")]
mod through_the_client {
    use super::super::long_script_tests::{auth, chunk_args, forget_bytes, funded};
    use super::super::remote_refusal_tests::served;
    use super::*;
    use crate::storage::client::StorageClient;
    use crate::storage::{FindOutputsArgs, WalletStorageReader, WalletStorageSync};
    use crate::StorageSqlx;

    /// The same user's wallet over a client of a server that holds its store.
    async fn remote(wallet: &TestWallet) -> Wallet<StorageClient<ProtoWallet>, MockWalletServices> {
        let root = wallet.proto_wallet.key_deriver().root_key().clone();
        let store: StorageSqlx = wallet.storage().clone();
        let (_server, client) = served(store, root.clone()).await;
        Wallet::new(Some(root), client, MockWalletServices::new())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_caller_spends_a_long_script_with_its_own_signature() {
        let (_dir, wallet, txid, key) = keyed_coin().await;
        assert_the_caller_spends_it(&remote(&wallet).await, &txid, &key).await;
    }

    #[tokio::test]
    async fn the_wallet_signs_its_own_coin_by_the_script_in_the_bytes() {
        let (_dir, wallet) = change_without_scripts().await;
        assert_the_wallet_signs_it(&remote(&wallet).await).await;
    }

    /// Each reader of the client answers the script whole; with the bytes
    /// gone, the error that names the output, and the chunk's row as stored.
    #[tokio::test]
    async fn every_reader_answers_a_long_script_whole() {
        let (_dir, wallet) = funded(3).await;
        let lock = long_lock(100_000);
        let made = wallet
            .create_action(action(vec![lock.clone()], None), Some(ORIGINATOR))
            .await
            .unwrap();
        let txid = made.txid.unwrap().to_string();
        place(wallet.storage(), &txid, 0, Some(7), Some(9)).await;
        let door = remote(&wallet).await;
        let (client, auth) = (door.storage(), auth(&wallet));
        let find = || FindOutputsArgs {
            txid: Some(txid.clone()),
            vout: Some(0),
            ..Default::default()
        };
        let whole = Some(lock);

        let scripts = || listing(OutputInclude::LockingScripts);
        let listed = client.list_outputs(&auth, scripts()).await.unwrap();
        assert!(listed.outputs[0].locking_script == whole, "listOutputs");
        let found = client.find_outputs(&auth, find()).await.unwrap();
        assert!(found[0].locking_script == whole, "find_outputs");
        let actions = client.list_actions(&auth, listed_actions(true)).await;
        let actions = actions.unwrap().actions;
        let action = actions.iter().find(|a| a.txid == txid).unwrap();
        let output = &action.outputs.as_ref().unwrap()[0];
        assert!(output.locking_script == whole, "listActions");
        let chunk = || client.get_sync_chunk(chunk_args(wallet.identity_key()));
        let sent = |chunk: crate::storage::SyncChunk| {
            let mut outputs = chunk.outputs.unwrap().into_iter();
            outputs.find(|o| o.txid == txid && o.vout == 0).unwrap()
        };
        assert!(
            sent(chunk().await.unwrap()).locking_script == whole,
            "chunk"
        );

        forget_bytes(wallet.storage(), &txid).await;
        let named = format!("the locking script of output {txid}.0 is not held");
        for refused in [
            client.list_outputs(&auth, scripts()).await.map(|_| ()),
            client.find_outputs(&auth, find()).await.map(|_| ()),
            client
                .list_actions(&auth, listed_actions(true))
                .await
                .map(|_| ()),
        ] {
            let refused = refused.unwrap_err().to_string();
            assert!(refused.contains(&named), "{refused}");
        }
        let row = sent(chunk().await.unwrap());
        assert!(row.locking_script.is_none());
        assert_eq!((row.script_offset, row.script_length), (7, 9));
    }
}
