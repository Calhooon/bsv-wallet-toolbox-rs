//! The door that makes and signs in one step: whose inputs a signed
//! transaction spends is asked before its scripts are judged.
#![cfg(feature = "sqlite")]
#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Transaction, TransactionInput, TransactionOutput};
use bsv_rs::Txid;
use bsv_wallet_toolbox_rs::storage::{
    CreateActionDoor, DoorRefusal, SignAndProcess, StorageCreateActionResult,
    StorageProcessActionArgs,
};
use bsv_wallet_toolbox_rs::{AuthId, Error, WalletStorageWriter};
use standing::*;

/// `created` signed by a script that spends nothing, with the output 0 of
/// `beside` spent too.
fn signed(created: &StorageCreateActionResult, beside: Option<&str>) -> Vec<u8> {
    let own = created
        .inputs
        .iter()
        .map(|i| (&*i.source_txid, i.source_vout));
    let inputs = own.chain(beside.map(|txid| (txid, 0))).map(|(txid, vout)| {
        let mut input = TransactionInput::new(Txid::from_hex(txid).unwrap(), vout);
        input.unlocking_script = Some(UnlockingScript::from_hex("51").unwrap());
        input
    });
    let mut outputs: Vec<_> = created.outputs.iter().collect();
    outputs.sort_by_key(|o| o.vout);
    let outputs = outputs.iter().map(|o| {
        let script = match o.locking_script.as_str() {
            "" => common::other_lock(),
            script => LockingScript::from_hex(script).unwrap(),
        };
        TransactionOutput::new(o.satoshis, script)
    });
    Transaction::with_params(1, inputs.collect(), outputs.collect(), 0).to_binary()
}

#[tokio::test]
async fn the_door_asks_whose_inputs_they_are_before_it_judges_their_scripts() {
    let stranger = "5e".repeat(32);
    for beside in [None, Some(stranger.as_str())] {
        let (store, _w, funds) = funded(1).await;
        let (id, identity): (i64, String) =
            sqlx::query_as("SELECT user_id, identity_key FROM users")
                .fetch_one(store.pool())
                .await
                .unwrap();
        let auth = AuthId::with_user_id(identity, id);
        let sign = |created: &StorageCreateActionResult| Ok(signed(created, beside));
        let process = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with: false,
            is_no_send: true,
            is_delayed: false,
            reference: None,
            txid: None,
            raw_tx: None,
            send_with: vec![],
        };
        let door = CreateActionDoor {
            sign_and_process: Some(SignAndProcess {
                sign: &sign,
                process,
            }),
            ..CreateActionDoor::default()
        };
        let args = payment_of(1000, true, true);
        let made = store.create_action_at_door(&auth, args, door).await;
        let refused = made.map(|_| ()).map_err(DoorRefusal::into_error);
        let as_asked = match beside {
            None => matches!(refused, Err(Error::SpendRefused { .. })),
            Some(_) => matches!(refused, Err(Error::TransactionRefused(_))),
        };
        assert!(as_asked, "{beside:?}: {refused:?}");
        assert_eq!(coin(&store, &funds[0]).await, (true, None));
    }
}
