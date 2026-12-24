//! An `AuthId` is a pair: the identity key and the number this store gave it.
//! Every door of `StorageSqlx` that takes one answers it only when the
//! store's `users` row of that number carries that identity key.
#![cfg(feature = "sqlite")]

use std::time::Duration;

use bsv_rs::wallet::{
    AbortActionArgs, BasketInsertion, CreateActionArgs, CreateActionOutput, InternalizeActionArgs,
    InternalizeOutput, ListActionsArgs, ListCertificatesArgs, ListOutputsArgs, Outpoint,
    RelinquishCertificateArgs, RelinquishOutputArgs,
};
use bsv_wallet_toolbox_rs::storage::broadcast::BroadcastOutcome;
use bsv_wallet_toolbox_rs::storage::entities::{TableCertificate, TableCertificateField};
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{Error, Result, StorageSqlx};
use chrono::Utc;

const STORE_KEY: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const REFERENCE: &str = "bobs-unsigned-action";
const CERT_TYPE: &str = "dHlwZQ==";
const SERIAL: &str = "c2VyaWFs";

fn alice() -> String {
    format!("02{}", "aa".repeat(32))
}

fn bob() -> String {
    format!("02{}", "bb".repeat(32))
}

fn txid() -> String {
    "cd".repeat(32)
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Door {
    FindCertificates,
    FindOutputBaskets,
    FindOutputs,
    FindProvenTxReqs,
    ListActions,
    ListCertificates,
    ListOutputs,
    AbortAction,
    CreateAction,
    AtDoorCreate,
    CreateActionOffering,
    ProcessAction,
    InternalizeAction,
    InsertCertificate,
    InsertCertificateField,
    InsertCertificateWithFields,
    RelinquishCertificate,
    RelinquishOutput,
    AfterBroadcast,
    AfterPost,
    ReviewStatus,
    PurgeData,
    FindOrInsertSyncState,
    SetActive,
}

use Door::*;

const DOORS: [Door; 24] = [
    FindCertificates,
    FindOutputBaskets,
    FindOutputs,
    FindProvenTxReqs,
    ListActions,
    ListCertificates,
    ListOutputs,
    AbortAction,
    CreateAction,
    AtDoorCreate,
    CreateActionOffering,
    ProcessAction,
    InternalizeAction,
    InsertCertificate,
    InsertCertificateField,
    InsertCertificateWithFields,
    RelinquishCertificate,
    RelinquishOutput,
    AfterBroadcast,
    AfterPost,
    ReviewStatus,
    PurgeData,
    FindOrInsertSyncState,
    SetActive,
];

/// A store of two users, the second holding an unsigned action, an output, a
/// basket and a certificate.
struct Fixture {
    store: StorageSqlx,
    alice: i64,
    bob: i64,
    certificate: i64,
}

async fn fixture() -> Fixture {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("store", STORE_KEY).await.unwrap();
    store.make_available().await.unwrap();
    let alice = store.find_or_insert_user(&alice()).await.unwrap().0.user_id;
    let bob = store.find_or_insert_user(&bob()).await.unwrap().0.user_id;
    let old = Utc::now() - chrono::Duration::days(2);
    let transaction = ::sqlx::query(
        "INSERT INTO transactions (user_id, status, reference, is_outgoing, description, \
         created_at, updated_at) VALUES (?, 'unsigned', ?, 1, 'an old action', ?, ?)",
    )
    .bind(bob)
    .bind(REFERENCE)
    .bind(old)
    .bind(old)
    .execute(store.writer())
    .await
    .unwrap()
    .last_insert_rowid();
    ::sqlx::query(
        "INSERT INTO outputs (user_id, transaction_id, basket_id, spendable, vout, satoshis, \
         provided_by, purpose, type, txid, locking_script) \
         SELECT ?, ?, basket_id, 0, 0, 1000, 'you', '', 'custom', ?, X'51' \
         FROM output_baskets WHERE user_id = ?",
    )
    .bind(bob)
    .bind(transaction)
    .bind(txid())
    .bind(bob)
    .execute(store.writer())
    .await
    .unwrap();
    let certificate = ::sqlx::query(
        "INSERT INTO certificates (user_id, serial_number, type, certifier, subject, \
         revocation_outpoint, signature) VALUES (?, ?, ?, ?, ?, '', '')",
    )
    .bind(bob)
    .bind(SERIAL)
    .bind(CERT_TYPE)
    .bind(self::alice())
    .bind(self::bob())
    .execute(store.writer())
    .await
    .unwrap()
    .last_insert_rowid();
    Fixture {
        store,
        alice,
        bob,
        certificate,
    }
}

fn create_args() -> CreateActionArgs {
    CreateActionArgs {
        description: "a payment".into(),
        input_beef: None,
        inputs: None,
        outputs: Some(vec![CreateActionOutput {
            locking_script: vec![0x51],
            satoshis: 1_000,
            output_description: "an output".into(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: None,
        options: None,
    }
}

impl Fixture {
    fn certificate(&self, serial: &str) -> TableCertificate {
        TableCertificate {
            certificate_id: 0,
            user_id: self.bob,
            cert_type: CERT_TYPE.into(),
            serial_number: serial.into(),
            certifier: alice(),
            subject: bob(),
            verifier: None,
            revocation_outpoint: String::new(),
            signature: String::new(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
        }
    }

    fn field(&self) -> TableCertificateField {
        TableCertificateField {
            certificate_field_id: 0,
            certificate_id: self.certificate,
            user_id: self.bob,
            field_name: "name".into(),
            field_value: "value".into(),
            master_key: String::new(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
        }
    }

    /// `door` called with `auth`, its arguments naming the second user's rows.
    async fn call(&self, door: Door, auth: &AuthId) -> Result<()> {
        let s = &self.store;
        match door {
            FindCertificates => s
                .find_certificates(auth, FindCertificatesArgs::default())
                .await
                .map(|rows| assert_eq!(rows.len(), 1)),
            FindOutputBaskets => s
                .find_output_baskets(auth, FindOutputBasketsArgs::default())
                .await
                .map(|rows| assert_eq!(rows.len(), 1)),
            FindOutputs => s
                .find_outputs(auth, FindOutputsArgs::default())
                .await
                .map(|rows| assert_eq!(rows.len(), 1)),
            FindProvenTxReqs => s
                .find_proven_tx_reqs(auth, FindProvenTxReqsArgs::default())
                .await
                .map(drop),
            ListActions => {
                let args: ListActionsArgs = serde_json::from_str(r#"{"labels":[]}"#).unwrap();
                s.list_actions(auth, args).await.map(drop)
            }
            ListCertificates => {
                let args: ListCertificatesArgs =
                    serde_json::from_str(r#"{"certifiers":[],"types":[]}"#).unwrap();
                s.list_certificates(auth, args)
                    .await
                    .map(|r| assert_eq!(r.certificates.len(), 1))
            }
            ListOutputs => {
                let args: ListOutputsArgs =
                    serde_json::from_str(r#"{"basket":"default"}"#).unwrap();
                s.list_outputs(auth, args).await.map(drop)
            }
            AbortAction => {
                let reference = REFERENCE.to_string();
                s.abort_action(auth, AbortActionArgs { reference })
                    .await
                    .map(|r| assert!(r.aborted))
            }
            CreateAction => s.create_action(auth, create_args()).await.map(drop),
            AtDoorCreate => s
                .create_action_at_door(
                    auth,
                    create_args(),
                    CreateActionDoor {
                        offer: None,
                        must_spend: &[],
                        sign_and_process: None,
                    },
                )
                .await
                .map(drop)
                .map_err(DoorRefusal::into_error),
            CreateActionOffering => s
                .create_action_offering(auth, create_args(), &[], &[])
                .await
                .map(drop),
            ProcessAction => s
                .process_action(
                    auth,
                    StorageProcessActionArgs {
                        is_new_tx: true,
                        is_send_with: false,
                        is_no_send: true,
                        is_delayed: false,
                        reference: Some(REFERENCE.into()),
                        txid: Some(txid()),
                        raw_tx: Some(vec![0; 10]),
                        send_with: vec![],
                    },
                )
                .await
                .map(drop),
            InternalizeAction => s
                .internalize_action(
                    auth,
                    InternalizeActionArgs {
                        tx: vec![0; 10],
                        outputs: vec![InternalizeOutput {
                            output_index: 0,
                            protocol: "basket insertion".into(),
                            payment_remittance: None,
                            insertion_remittance: Some(BasketInsertion {
                                basket: "received".into(),
                                custom_instructions: None,
                                tags: None,
                            }),
                        }],
                        description: "a receipt".into(),
                        labels: None,
                        seek_permission: None,
                    },
                )
                .await
                .map(drop),
            InsertCertificate => s
                .insert_certificate(auth, self.certificate("bmV3"))
                .await
                .map(drop),
            InsertCertificateField => s
                .insert_certificate_field(auth, self.field())
                .await
                .map(drop),
            InsertCertificateWithFields => s
                .insert_certificate_with_fields(auth, self.certificate("bmV3"), vec![self.field()])
                .await
                .map(drop),
            RelinquishCertificate => s
                .relinquish_certificate(
                    auth,
                    RelinquishCertificateArgs {
                        certificate_type: CERT_TYPE.into(),
                        serial_number: SERIAL.into(),
                        certifier: alice(),
                    },
                )
                .await
                .map(|n| assert_eq!(n, 1)),
            RelinquishOutput => s
                .relinquish_output(
                    auth,
                    RelinquishOutputArgs {
                        basket: "default".into(),
                        output: Outpoint {
                            txid: bsv_rs::Txid::from_hex(&txid()).unwrap(),
                            vout: 0,
                        },
                    },
                )
                .await
                .map(|n| assert_eq!(n, 1)),
            AfterBroadcast => {
                s.update_transaction_status_after_broadcast(
                    auth,
                    &txid(),
                    &BroadcastOutcome::Success,
                )
                .await
            }
            AfterPost => {
                s.update_transaction_status_after_post(
                    auth,
                    &txid(),
                    &BroadcastOutcome::Success,
                    &[],
                    None,
                )
                .await
            }
            ReviewStatus => WalletStorageWriter::review_status(s, auth, Utc::now())
                .await
                .map(drop),
            PurgeData => WalletStorageWriter::purge_data(
                s,
                auth,
                PurgeParams {
                    max_age_days: 1,
                    purge_completed: true,
                    purge_failed: true,
                },
            )
            .await
            .map(drop),
            FindOrInsertSyncState => s
                .find_or_insert_sync_state(auth, &"22".repeat(32), "other")
                .await
                .map(drop),
            SetActive => s.set_active(auth, &"22".repeat(32)).await.map(drop),
        }
    }

    /// Every row of every table, as text.
    async fn rows(&self) -> Vec<String> {
        let tables: Vec<String> = ::sqlx::query_scalar(
            "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name",
        )
        .fetch_all(self.store.writer())
        .await
        .unwrap();
        assert!(tables.len() > 16);
        let mut all = Vec::new();
        for table in tables {
            let columns: Vec<String> = ::sqlx::query_scalar(
                "SELECT 'quote(\"' || name || '\")' FROM pragma_table_info(?)",
            )
            .bind(&table)
            .fetch_all(self.store.writer())
            .await
            .unwrap();
            let sql = format!(
                "SELECT '{table}: ' || {} FROM \"{table}\" ORDER BY 1",
                columns.join(" || ',' || ")
            );
            let rows: Vec<String> = ::sqlx::query_scalar(::sqlx::AssertSqlSafe(sql))
                .fetch_all(self.store.writer())
                .await
                .unwrap();
            all.extend(rows);
        }
        all
    }
}

/// The doors that answer `auth`, or change a row for it, where each must
/// refuse it with `Authentication required` and leave every row as it was.
async fn doors_not_refusing(pair: impl Fn(&Fixture) -> AuthId) -> Vec<String> {
    let mut open = Vec::new();
    for door in DOORS {
        let f = fixture().await;
        let auth = pair(&f);
        let before = f.rows().await;
        let answer = f.call(door, &auth).await;
        if !matches!(answer, Err(Error::AuthenticationRequired)) {
            open.push(format!("{door:?} answered {answer:?}"));
        }
        if f.rows().await != before {
            open.push(format!("{door:?} changed a row"));
        }
    }
    open
}

#[tokio::test]
async fn one_users_identity_with_anothers_number_is_refused_at_every_door() {
    let open = doors_not_refusing(|f| AuthId::with_user_id(alice(), f.bob)).await;
    assert!(open.is_empty(), "{open:#?}");
}

#[tokio::test]
async fn a_number_no_row_has_is_refused_at_every_door() {
    let open = doors_not_refusing(|f| AuthId::with_user_id(bob(), f.bob + 1)).await;
    assert!(open.is_empty(), "{open:#?}");
}

#[tokio::test]
async fn an_identity_with_no_number_is_refused_at_every_door() {
    let open = doors_not_refusing(|_| AuthId::new(bob())).await;
    assert!(open.is_empty(), "{open:#?}");
}

/// The pair the store gave is answered. Three create doors and two others
/// reach their own refusal (no coins, bytes that are no transaction), which
/// is past the check of the pair.
#[tokio::test]
async fn the_pair_the_store_gave_is_answered_at_every_door() {
    for door in DOORS {
        let f = fixture().await;
        let auth = AuthId::with_user_id(bob(), f.bob);
        let answer = f.call(door, &auth).await;
        match door {
            CreateAction | AtDoorCreate | CreateActionOffering => assert!(
                matches!(answer, Err(Error::InsufficientFunds { .. })),
                "{door:?}: {answer:?}"
            ),
            ProcessAction | InternalizeAction => assert!(
                matches!(&answer, Err(e) if !matches!(e, Error::AuthenticationRequired)),
                "{door:?}: {answer:?}"
            ),
            // Bob's action has no txid yet: past the pair, not found.
            AfterBroadcast | AfterPost => assert!(
                matches!(answer, Err(Error::NotFound { .. })),
                "{door:?}: {answer:?}"
            ),
            _ => assert!(answer.is_ok(), "{door:?}: {answer:?}"),
        }
    }
}

/// A right pair answered first does not open the number to another identity,
/// through a clone of the store either.
#[tokio::test]
async fn a_number_already_answered_is_refused_to_another_identity() {
    let f = fixture().await;
    let right = AuthId::with_user_id(bob(), f.bob);
    f.call(FindOutputs, &right).await.unwrap();
    let other = f.store.clone();
    for store in [&f.store, &other] {
        let answer = store
            .find_outputs(
                &AuthId::with_user_id(alice(), f.bob),
                FindOutputsArgs::default(),
            )
            .await;
        assert!(matches!(answer, Err(Error::AuthenticationRequired)));
    }
    assert_ne!(f.alice, f.bob);
}

/// A refusal is not remembered: the user inserted after it is answered.
#[tokio::test]
async fn a_user_inserted_after_a_refusal_is_answered() {
    let f = fixture().await;
    let carol = format!("02{}", "cc".repeat(32));
    let auth = AuthId::with_user_id(&carol, f.bob + 1);
    let refused = f.store.find_outputs(&auth, FindOutputsArgs::default());
    assert!(matches!(refused.await, Err(Error::AuthenticationRequired)));
    let (user, _) = f.store.find_or_insert_user(&carol).await.unwrap();
    assert_eq!(user.user_id, f.bob + 1);
    f.store
        .find_outputs(&auth, FindOutputsArgs::default())
        .await
        .unwrap();
}

/// A destroyed store numbers its users afresh: a pair it gave before is
/// refused once the number is another identity's.
#[tokio::test]
async fn a_pair_from_before_destroy_is_refused_after_it() {
    let f = fixture().await;
    let before = AuthId::with_user_id(alice(), f.alice);
    f.store
        .find_outputs(&before, FindOutputsArgs::default())
        .await
        .unwrap();
    f.store.destroy().await.unwrap();
    f.store.migrate("store", STORE_KEY).await.unwrap();
    f.store.make_available().await.unwrap();
    let (user, _) = f.store.find_or_insert_user(&bob()).await.unwrap();
    assert_eq!(user.user_id, f.alice, "the number is given again");
    let answer = f
        .store
        .find_outputs(&before, FindOutputsArgs::default())
        .await;
    assert!(matches!(answer, Err(Error::AuthenticationRequired)));
}

/// The monitor's abandoned-action task acts for the row's own user, with no
/// `AuthId`.
#[tokio::test]
async fn an_abandoned_action_is_aborted_for_its_own_user() {
    let f = fixture().await;
    f.store
        .abort_abandoned(Duration::from_secs(3600))
        .await
        .unwrap();
    let status: String =
        ::sqlx::query_scalar("SELECT status FROM transactions WHERE reference = ?")
            .bind(REFERENCE)
            .fetch_one(f.store.pool())
            .await
            .unwrap();
    assert_eq!(status, "failed");
}
