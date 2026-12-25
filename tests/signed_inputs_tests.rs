//! Whose inputs a signed transaction spends is asked before its scripts are
//! judged, at the door that makes and signs in one step and at the one that
//! takes an action made before.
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
use bsv_wallet_toolbox_rs::{AuthId, Error, StorageSqlx, WalletStorageWriter};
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

async fn auth_of(store: &StorageSqlx) -> AuthId {
    let (id, identity): (i64, String) = sqlx::query_as("SELECT user_id, identity_key FROM users")
        .fetch_one(store.pool())
        .await
        .unwrap();
    AuthId::with_user_id(identity, id)
}

#[tokio::test]
async fn the_door_asks_whose_inputs_they_are_before_it_judges_their_scripts() {
    let stranger = "5e".repeat(32);
    for beside in [None, Some(stranger.as_str())] {
        let (store, _w, funds) = funded(1).await;
        let auth = auth_of(&store).await;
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

/// The same of an action made before, one whose input BEEF the store keeps no
/// longer too, as of an action processed already: a wrong transaction does not
/// end that one, and its scripts are not judged; the call is refused by what
/// processAction says of such an action. Nothing is written either way.
#[tokio::test]
async fn an_action_made_before_is_asked_its_inputs_before_its_scripts() {
    let stranger = "5e".repeat(32);
    for with_beef in [true, false] {
        for beside in [None, Some(stranger.as_str())] {
            let (store, _w, funds) = funded(1).await;
            let auth = auth_of(&store).await;
            let args = payment_of(1000, false, false);
            let created = store.create_action(&auth, args).await.unwrap();
            if !with_beef {
                let none = "UPDATE transactions SET input_beef = NULL WHERE reference = ?";
                sql(&store, none, &created.reference).await;
            }
            let raw_tx = signed(&created, beside);
            let txid = Transaction::from_binary(&raw_tx).unwrap().id();
            let args = StorageProcessActionArgs {
                is_new_tx: true,
                is_send_with: false,
                is_no_send: true,
                is_delayed: false,
                reference: Some(created.reference.clone()),
                txid: Some(txid.to_string()),
                raw_tx: Some(raw_tx),
                send_with: vec![],
            };
            let held = coin(&store, &funds[0]).await;
            let refused = store.process_action(&auth, args).await.map(|_| ());
            let as_asked = match (beside, with_beef, &refused) {
                (None, _, Err(Error::SpendRefused { .. })) => true,
                (Some(_), true, Err(Error::TransactionRefused(_))) => true,
                (Some(_), false, Err(Error::ValidationError(why))) => why.contains("no inputBEEF"),
                _ => false,
            };
            assert!(as_asked, "{with_beef}, {beside:?}: {refused:?}");
            assert_eq!(coin(&store, &funds[0]).await, held);
            let status: String =
                sqlx::query_scalar("SELECT status FROM transactions WHERE reference = ?")
                    .bind(&created.reference)
                    .fetch_one(store.pool())
                    .await
                    .unwrap();
            assert_eq!(status, "unsigned");
        }
    }
}
