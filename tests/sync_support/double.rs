//! A store behind the storage traits that forwards to a local store, with
//! hooks: it can serve scripted chunks as a reader and record the order of
//! the offsets it is asked by, answer every chunk
//! with a fixed result or merge it and lose the answer, refuse
//! `set_active`, write its row and then lose the answer, write its row and then never answer or panic, refuse to
//! read its user row or never answer that read, and record its
//! `set_active` calls and count its user reads, wait inside one sync chunk
//! until released, or never answer `make_available`; count its
//! `make_available` calls, wait inside one `make_available` or one user
//! read until released, and record the reader and writer of each chunk it
//! takes as a writer. It records every `MonitorStorage` call with its
//! answer. Shared by the sync manager tests.
#![allow(dead_code)]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bsv_rs::wallet::InternalizeActionArgs;
use bsv_wallet_toolbox_rs::services::post_answer::Said;
use bsv_wallet_toolbox_rs::storage::entities::*;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{
    AbortActionArgs, AbortActionResult, Error, ListActionsArgs, ListActionsResult,
    ListCertificatesArgs, ListCertificatesResult, ListOutputsArgs, ListOutputsResult,
    RelinquishCertificateArgs, RelinquishOutputArgs, Result, StorageSqlx, WalletServices,
};
use chrono::{DateTime, Utc};

/// A forwarding store with hooks (see the module's head).
pub struct Double {
    pub inner: StorageSqlx,
    /// Chunks served as a reader.
    pub served: AtomicUsize,
    /// As a reader, the entity names of each request's offsets, in order.
    pub offsets: Mutex<Vec<Vec<String>>>,
    /// As a reader, serve these in order (then an empty chunk), when set.
    pub script: Mutex<Option<std::collections::VecDeque<SyncChunk>>>,
    /// Every `process_sync_chunk_mapped` answers this, when set.
    pub answer: Mutex<Option<ProcessSyncChunkResult>>,
    /// `process_sync_chunk_mapped` merges the chunk and then answers an
    /// error, when set.
    pub lose_sync_answer: AtomicBool,
    /// Chunks handed to this store as a writer.
    pub chunks: AtomicUsize,
    /// The user row's active storage of each chunk handed to this store as
    /// a writer that carries a user row.
    pub user_rows: Mutex<Vec<Option<String>>>,
    /// `set_active` refuses, when set.
    pub fail_set_active: AtomicBool,
    /// `set_active` writes the row and then answers an error, when set.
    pub lose_set_active_answer: AtomicBool,
    /// A lost answer also sets `refuse_user_reads`, when set.
    pub refuse_reads_after_lost_answer: AtomicBool,
    /// `set_active` writes the row and then never answers, when set.
    pub hang_after_write: AtomicBool,
    /// `set_active` writes the row and then panics, when set.
    pub panic_after_write: AtomicBool,
    /// `find_or_insert_user` refuses, when set.
    pub refuse_user_reads: AtomicBool,
    /// `find_or_insert_user` never answers, when set.
    pub hang_user_reads: AtomicBool,
    /// Notified when a call that never answers (`hang_after_write`,
    /// `hang_user_reads`) has begun its wait.
    pub hanging: tokio::sync::Notify,
    /// `find_or_insert_user` calls.
    pub user_reads: AtomicUsize,
    /// How long each `set_active` call takes before it answers.
    pub set_active_delay_ms: u64,
    /// `<storage name> enter|leave <key>` per `set_active` call.
    pub events: Arc<Mutex<Vec<String>>>,
    /// The next chunk handed to this store as a writer waits until
    /// `sync_release` is notified, when set (once: the flag is cleared).
    pub hold_sync: AtomicBool,
    /// Notified when a held chunk has arrived.
    pub sync_entered: tokio::sync::Notify,
    /// Releases a held chunk.
    pub sync_release: tokio::sync::Notify,
    /// `make_available` never answers, when set.
    pub hang_make_available: AtomicBool,
    /// Notified when a `make_available` that never answers (or a held one)
    /// has begun.
    pub make_available_entered: tokio::sync::Notify,
    /// `make_available` calls.
    pub make_available_calls: AtomicUsize,
    /// The next `make_available` waits until `make_available_release` is
    /// notified, when set (once: the flag is cleared).
    pub hold_make_available: AtomicBool,
    /// Releases a held `make_available`.
    pub make_available_release: tokio::sync::Notify,
    /// The next `find_or_insert_user` waits until `user_read_release` is
    /// notified, when set (once: the flag is cleared).
    pub hold_user_read: AtomicBool,
    /// Notified when a held user read has begun.
    pub user_read_entered: tokio::sync::Notify,
    /// Releases a held user read.
    pub user_read_release: tokio::sync::Notify,
    /// `(reader, writer)` storage identity keys of each chunk handed to
    /// this store as a writer.
    pub syncs: Mutex<Vec<(String, String)>>,
    /// Every `MonitorStorage` call this store took, in order: the method
    /// and its arguments, and the answer it gave.
    pub monitor_calls: Mutex<Vec<(String, String)>>,
    /// It keeps no task's last run and takes no proof it is handed, as a
    /// remote store, when set.
    pub as_a_remote_store: AtomicBool,
}

impl Double {
    pub fn new(inner: StorageSqlx) -> Self {
        Self {
            inner,
            served: AtomicUsize::new(0),
            offsets: Mutex::new(Vec::new()),
            script: Mutex::new(None),
            answer: Mutex::new(None),
            lose_sync_answer: AtomicBool::new(false),
            chunks: AtomicUsize::new(0),
            user_rows: Mutex::new(Vec::new()),
            fail_set_active: AtomicBool::new(false),
            lose_set_active_answer: AtomicBool::new(false),
            refuse_reads_after_lost_answer: AtomicBool::new(false),
            hang_after_write: AtomicBool::new(false),
            panic_after_write: AtomicBool::new(false),
            refuse_user_reads: AtomicBool::new(false),
            hang_user_reads: AtomicBool::new(false),
            hanging: tokio::sync::Notify::new(),
            user_reads: AtomicUsize::new(0),
            set_active_delay_ms: 0,
            events: Arc::new(Mutex::new(Vec::new())),
            hold_sync: AtomicBool::new(false),
            sync_entered: tokio::sync::Notify::new(),
            sync_release: tokio::sync::Notify::new(),
            hang_make_available: AtomicBool::new(false),
            make_available_entered: tokio::sync::Notify::new(),
            make_available_calls: AtomicUsize::new(0),
            hold_make_available: AtomicBool::new(false),
            make_available_release: tokio::sync::Notify::new(),
            hold_user_read: AtomicBool::new(false),
            user_read_entered: tokio::sync::Notify::new(),
            user_read_release: tokio::sync::Notify::new(),
            syncs: Mutex::new(Vec::new()),
            monitor_calls: Mutex::new(Vec::new()),
            as_a_remote_store: AtomicBool::new(false),
        }
    }

    /// Records a `MonitorStorage` call and its answer, and gives the answer.
    fn heard<R: std::fmt::Debug>(
        &self,
        method: &str,
        args: impl std::fmt::Debug,
        answer: Result<R>,
    ) -> Result<R> {
        let call = (format!("{method}{args:?}"), format!("{answer:?}"));
        self.monitor_calls.lock().unwrap().push(call);
        answer
    }
}

#[async_trait]
impl WalletStorageReader for Double {
    fn is_available(&self) -> bool {
        self.inner.is_available()
    }
    fn get_settings(&self) -> TableSettings {
        self.inner.get_settings()
    }
    fn get_services(&self) -> Result<Arc<dyn WalletServices>> {
        self.inner.get_services()
    }
    async fn find_certificates(
        &self,
        auth: &AuthId,
        args: FindCertificatesArgs,
    ) -> Result<Vec<TableCertificate>> {
        self.inner.find_certificates(auth, args).await
    }
    async fn find_output_baskets(
        &self,
        auth: &AuthId,
        args: FindOutputBasketsArgs,
    ) -> Result<Vec<TableOutputBasket>> {
        self.inner.find_output_baskets(auth, args).await
    }
    async fn find_outputs(&self, auth: &AuthId, args: FindOutputsArgs) -> Result<Vec<TableOutput>> {
        self.inner.find_outputs(auth, args).await
    }
    async fn find_proven_tx_reqs(
        &self,
        args: FindProvenTxReqsArgs,
    ) -> Result<Vec<TableProvenTxReq>> {
        self.inner.find_proven_tx_reqs(args).await
    }
    async fn find_transactions(&self, args: FindTransactionsArgs) -> Result<Vec<TableTransaction>> {
        self.inner.find_transactions(args).await
    }
    async fn list_actions(
        &self,
        auth: &AuthId,
        args: ListActionsArgs,
    ) -> Result<ListActionsResult> {
        self.inner.list_actions(auth, args).await
    }
    async fn list_certificates(
        &self,
        auth: &AuthId,
        args: ListCertificatesArgs,
    ) -> Result<ListCertificatesResult> {
        self.inner.list_certificates(auth, args).await
    }
    async fn list_outputs(
        &self,
        auth: &AuthId,
        args: ListOutputsArgs,
    ) -> Result<ListOutputsResult> {
        self.inner.list_outputs(auth, args).await
    }
}

#[async_trait]
impl WalletStorageWriter for Double {
    async fn make_available(&self) -> Result<TableSettings> {
        self.make_available_calls.fetch_add(1, Ordering::SeqCst);
        if self.hold_make_available.swap(false, Ordering::SeqCst) {
            self.make_available_entered.notify_one();
            self.make_available_release.notified().await;
        }
        if self.hang_make_available.load(Ordering::SeqCst) {
            self.make_available_entered.notify_one();
            std::future::pending::<()>().await;
        }
        self.inner.make_available().await
    }
    async fn migrate(&self, storage_name: &str, storage_identity_key: &str) -> Result<String> {
        self.inner.migrate(storage_name, storage_identity_key).await
    }
    async fn destroy(&self) -> Result<()> {
        self.inner.destroy().await
    }
    async fn destroy_for(&self, identity_key: &str) -> Result<()> {
        self.inner.destroy_for(identity_key).await
    }
    async fn find_or_insert_user(&self, identity_key: &str) -> Result<(TableUser, bool)> {
        self.user_reads.fetch_add(1, Ordering::SeqCst);
        if self.hold_user_read.swap(false, Ordering::SeqCst) {
            self.user_read_entered.notify_one();
            self.user_read_release.notified().await;
        }
        if self.hang_user_reads.load(Ordering::SeqCst) {
            self.hanging.notify_one();
            std::future::pending::<()>().await;
        }
        if self.refuse_user_reads.load(Ordering::SeqCst) {
            let name = self.inner.storage_name();
            return Err(Error::StorageError(format!("{name} refused the user read")));
        }
        self.inner.find_or_insert_user(identity_key).await
    }
    async fn abort_action(
        &self,
        auth: &AuthId,
        args: AbortActionArgs,
    ) -> Result<AbortActionResult> {
        self.inner.abort_action(auth, args).await
    }
    async fn create_action(
        &self,
        auth: &AuthId,
        args: bsv_rs::wallet::CreateActionArgs,
    ) -> Result<StorageCreateActionResult> {
        self.inner.create_action(auth, args).await
    }
    async fn create_action_at_door(
        &self,
        auth: &AuthId,
        args: bsv_rs::wallet::CreateActionArgs,
        door: CreateActionDoor<'_>,
    ) -> std::result::Result<CreateActionDone, DoorRefusal> {
        self.inner.create_action_at_door(auth, args, door).await
    }
    async fn process_action(
        &self,
        auth: &AuthId,
        args: StorageProcessActionArgs,
    ) -> Result<StorageProcessActionResults> {
        self.inner.process_action(auth, args).await
    }
    async fn internalize_action(
        &self,
        auth: &AuthId,
        args: InternalizeActionArgs,
    ) -> Result<StorageInternalizeActionResult> {
        self.inner.internalize_action(auth, args).await
    }
    async fn mark_internalized_tx_failed(&self, txid: &str) -> Result<()> {
        self.inner.mark_internalized_tx_failed(txid).await
    }
    async fn insert_certificate(
        &self,
        auth: &AuthId,
        certificate: TableCertificate,
    ) -> Result<i64> {
        self.inner.insert_certificate(auth, certificate).await
    }
    async fn insert_certificate_field(
        &self,
        auth: &AuthId,
        field: TableCertificateField,
    ) -> Result<i64> {
        self.inner.insert_certificate_field(auth, field).await
    }
    async fn insert_certificate_with_fields(
        &self,
        auth: &AuthId,
        certificate: TableCertificate,
        fields: Vec<TableCertificateField>,
    ) -> Result<i64> {
        self.inner
            .insert_certificate_with_fields(auth, certificate, fields)
            .await
    }
    async fn relinquish_certificate(
        &self,
        auth: &AuthId,
        args: RelinquishCertificateArgs,
    ) -> Result<i64> {
        self.inner.relinquish_certificate(auth, args).await
    }
    async fn relinquish_output(&self, auth: &AuthId, args: RelinquishOutputArgs) -> Result<i64> {
        self.inner.relinquish_output(auth, args).await
    }
    async fn update_transaction_status_after_broadcast(
        &self,
        txid: &str,
        outcome: &BroadcastOutcome,
    ) -> Result<()> {
        self.inner
            .update_transaction_status_after_broadcast(txid, outcome)
            .await
    }
    async fn review_status(
        &self,
        auth: &AuthId,
        aged_limit: DateTime<Utc>,
    ) -> Result<ReviewStatusResult> {
        WalletStorageWriter::review_status(&self.inner, auth, aged_limit).await
    }
    async fn purge_data(&self, auth: &AuthId, params: PurgeParams) -> Result<PurgeResults> {
        WalletStorageWriter::purge_data(&self.inner, auth, params).await
    }
    async fn begin_transaction(&self) -> Result<TrxToken> {
        self.inner.begin_transaction().await
    }
    async fn commit_transaction(&self, trx: TrxToken) -> Result<()> {
        self.inner.commit_transaction(trx).await
    }
    async fn rollback_transaction(&self, trx: TrxToken) -> Result<()> {
        self.inner.rollback_transaction(trx).await
    }
}

#[async_trait]
impl WalletStorageSync for Double {
    async fn find_or_insert_sync_state(
        &self,
        auth: &AuthId,
        storage_identity_key: &str,
        storage_name: &str,
    ) -> Result<(TableSyncState, bool)> {
        self.inner
            .find_or_insert_sync_state(auth, storage_identity_key, storage_name)
            .await
    }
    async fn set_active(&self, auth: &AuthId, key: &str) -> Result<i64> {
        let name = self.inner.storage_name();
        self.events
            .lock()
            .unwrap()
            .push(format!("{name} enter {key}"));
        tokio::time::sleep(std::time::Duration::from_millis(self.set_active_delay_ms)).await;
        let r = if self.fail_set_active.load(Ordering::SeqCst) {
            Err(Error::StorageError(format!("{name} refused set_active")))
        } else if self.hang_after_write.load(Ordering::SeqCst) {
            self.inner.set_active(auth, key).await?;
            self.hanging.notify_one();
            std::future::pending::<()>().await;
            unreachable!()
        } else if self.panic_after_write.load(Ordering::SeqCst) {
            self.inner.set_active(auth, key).await?;
            panic!("{name} panicked after its write");
        } else if self.lose_set_active_answer.load(Ordering::SeqCst) {
            self.inner.set_active(auth, key).await?;
            if self.refuse_reads_after_lost_answer.load(Ordering::SeqCst) {
                self.refuse_user_reads.store(true, Ordering::SeqCst);
            }
            Err(Error::StorageError(format!("{name} answer lost")))
        } else {
            self.inner.set_active(auth, key).await
        };
        self.events
            .lock()
            .unwrap()
            .push(format!("{name} leave {key}"));
        r
    }
    async fn get_sync_chunk(&self, args: RequestSyncChunkArgs) -> Result<SyncChunk> {
        self.offsets
            .lock()
            .unwrap()
            .push(args.offsets.iter().map(|o| o.name.clone()).collect());
        let scripted = self.script.lock().unwrap().as_mut().map(|chunks| {
            chunks.pop_front().unwrap_or_else(|| SyncChunk {
                from_storage_identity_key: args.from_storage_identity_key.clone(),
                to_storage_identity_key: args.to_storage_identity_key.clone(),
                user_identity_key: args.identity_key.clone(),
                ..Default::default()
            })
        });
        let chunk = match scripted {
            Some(chunk) => Ok(chunk),
            None => self.inner.get_sync_chunk(args).await,
        };
        self.served.fetch_add(1, Ordering::SeqCst);
        chunk
    }
    async fn process_sync_chunk(
        &self,
        args: RequestSyncChunkArgs,
        chunk: SyncChunk,
    ) -> Result<ProcessSyncChunkResult> {
        self.inner.process_sync_chunk(args, chunk).await
    }
    async fn process_sync_chunk_mapped(
        &self,
        args: RequestSyncChunkArgs,
        chunk: SyncChunk,
        sync_map: &mut SyncMap,
    ) -> Result<ProcessSyncChunkResult> {
        if self.hold_sync.swap(false, Ordering::SeqCst) {
            self.sync_entered.notify_one();
            self.sync_release.notified().await;
        }
        self.chunks.fetch_add(1, Ordering::SeqCst);
        self.syncs.lock().unwrap().push((
            args.from_storage_identity_key.clone(),
            args.to_storage_identity_key.clone(),
        ));
        if let Some(user) = chunk.user.as_ref() {
            self.user_rows
                .lock()
                .unwrap()
                .push(user.active_storage.clone());
        }
        if let Some(answer) = self.answer.lock().unwrap().clone() {
            return Ok(answer);
        }
        let r = self
            .inner
            .process_sync_chunk_mapped(args, chunk, sync_map)
            .await;
        if self.lose_sync_answer.load(Ordering::SeqCst) {
            r?;
            let name = self.inner.storage_name();
            return Err(Error::StorageError(format!("{name} sync answer lost")));
        }
        r
    }
}

#[async_trait]
impl WalletStorageProvider for Double {
    fn storage_identity_key(&self) -> String {
        self.inner.storage_identity_key()
    }
    fn storage_name(&self) -> String {
        self.inner.storage_name()
    }
    fn set_services(&self, services: Arc<dyn WalletServices>) {
        self.inner.set_services(services)
    }
}

#[async_trait]
impl MonitorStorage for Double {
    fn set_offer_pace(
        &self,
        pace: bsv_wallet_toolbox_rs::services::cadence::OfferPace,
    ) -> Result<()> {
        let answer = self.inner.set_offer_pace(pace);
        self.heard("set_offer_pace", (pace,), answer)
    }
    fn reask_is_due(&self) -> bool {
        let answer = MonitorStorage::reask_is_due(&self.inner);
        self.heard("reask_is_due", (), Ok(answer)).unwrap()
    }
    async fn ask_for_proof_next(&self, txid: &str) -> Result<()> {
        let answer = MonitorStorage::ask_for_proof_next(&self.inner, txid).await;
        self.heard("ask_for_proof_next", (txid,), answer)
    }
    async fn synchronize_transaction_statuses(&self) -> Result<Vec<TxSynchronizedStatus>> {
        let answer = MonitorStorage::synchronize_transaction_statuses(&self.inner).await;
        self.heard("synchronize_transaction_statuses", (), answer)
    }
    async fn max_acceptable_proof_height(&self) -> Result<u32> {
        let answer = MonitorStorage::max_acceptable_proof_height(&self.inner).await;
        self.heard("max_acceptable_proof_height", (), answer)
    }
    async fn set_max_acceptable_proof_height(&self, height: u32) -> Result<()> {
        let answer = MonitorStorage::set_max_acceptable_proof_height(&self.inner, height).await;
        self.heard("set_max_acceptable_proof_height", (height,), answer)
    }
    async fn load_header_tracker_state(&self) -> Result<Option<HeaderTrackerState>> {
        let answer = MonitorStorage::load_header_tracker_state(&self.inner).await;
        self.heard("load_header_tracker_state", (), answer)
    }
    async fn save_header_tracker_state(&self, state: &HeaderTrackerState) -> Result<()> {
        let answer = MonitorStorage::save_header_tracker_state(&self.inner, state).await;
        self.heard("save_header_tracker_state", (state,), answer)
    }
    async fn claim_task_run(
        &self,
        task: &str,
        every: std::time::Duration,
        again: std::time::Duration,
    ) -> Result<TaskTurn> {
        let asked = (task, every, again);
        if self.as_a_remote_store.load(Ordering::SeqCst) {
            return self.heard("claim_task_run", asked, Ok(TaskTurn::NotKept));
        }
        let answer = MonitorStorage::claim_task_run(&self.inner, task, every, again).await;
        self.heard("claim_task_run", asked, answer)
    }
    async fn keep_task_run(&self, task: &str) -> Result<()> {
        if self.as_a_remote_store.load(Ordering::SeqCst) {
            return self.heard("keep_task_run", (task,), Ok(()));
        }
        let answer = MonitorStorage::keep_task_run(&self.inner, task).await;
        self.heard("keep_task_run", (task,), answer)
    }
    async fn find_proven_txs_by_block_hash(&self, block_hash: &str) -> Result<Vec<ProvenTxAnchor>> {
        let answer = MonitorStorage::find_proven_txs_by_block_hash(&self.inner, block_hash).await;
        self.heard("find_proven_txs_by_block_hash", (block_hash,), answer)
    }
    async fn find_proven_txs_in_heights(
        &self,
        min_height: u32,
        max_height: u32,
    ) -> Result<Vec<ProvenTxAnchor>> {
        let answer =
            MonitorStorage::find_proven_txs_in_heights(&self.inner, min_height, max_height).await;
        self.heard(
            "find_proven_txs_in_heights",
            (min_height, max_height),
            answer,
        )
    }
    async fn demote_stale_proof(&self, txid: &str) -> Result<bool> {
        let answer = MonitorStorage::demote_stale_proof(&self.inner, txid).await;
        self.heard("demote_stale_proof", (txid,), answer)
    }
    async fn announce_lost_proof(&self, txid: &str) -> Result<BroadcastOutcome> {
        let answer = MonitorStorage::announce_lost_proof(&self.inner, txid).await;
        self.heard("announce_lost_proof", (txid,), answer)
    }
    async fn note_lost_proof_refusal(&self, txid: &str, verdict: &str) -> Result<()> {
        let answer = MonitorStorage::note_lost_proof_refusal(&self.inner, txid, verdict).await;
        self.heard("note_lost_proof_refusal", (txid, verdict), answer)
    }
    async fn set_proven_tx_block_hash_if_empty(
        &self,
        txid: &str,
        block_hash: &str,
    ) -> Result<bool> {
        let answer =
            MonitorStorage::set_proven_tx_block_hash_if_empty(&self.inner, txid, block_hash).await;
        self.heard(
            "set_proven_tx_block_hash_if_empty",
            (txid, block_hash),
            answer,
        )
    }
    async fn send_waiting_transactions(
        &self,
        min_transaction_age: std::time::Duration,
    ) -> Result<Option<StorageProcessActionResults>> {
        let answer =
            MonitorStorage::send_waiting_transactions(&self.inner, min_transaction_age).await;
        self.heard("send_waiting_transactions", (min_transaction_age,), answer)
    }
    async fn abort_abandoned(&self, timeout: std::time::Duration) -> Result<()> {
        let answer = MonitorStorage::abort_abandoned(&self.inner, timeout).await;
        self.heard("abort_abandoned", (timeout,), answer)
    }
    async fn un_fail(&self) -> Result<()> {
        let answer = MonitorStorage::un_fail(&self.inner).await;
        self.heard("un_fail", (), answer)
    }
    async fn review_status(&self) -> Result<ReviewStatusResult> {
        let answer = MonitorStorage::review_status(&self.inner).await;
        self.heard("review_status", (), answer)
    }
    async fn review_status_without_give_back(&self) -> Result<ReviewStatusResult> {
        let answer = self.inner.review_status_without_give_back().await;
        self.heard("review_status_without_give_back", (), answer)
    }
    async fn un_fail_without_recheck(&self) -> Result<()> {
        let answer = self.inner.un_fail_without_recheck().await;
        self.heard("un_fail_without_recheck", (), answer)
    }
    async fn purge_data(&self, params: PurgeParams) -> Result<PurgeResults> {
        let args = format!("{:?}", (&params,));
        let answer = MonitorStorage::purge_data(&self.inner, params).await;
        self.heard("purge_data", format_args!("{args}"), answer)
    }
    async fn compact_input_beefs(&self) -> Result<u32> {
        let answer = MonitorStorage::compact_input_beefs(&self.inner).await;
        self.heard("compact_input_beefs", (), answer)
    }
    async fn try_acquire_task_lock(
        &self,
        task_name: &str,
        instance_id: &str,
        ttl: std::time::Duration,
    ) -> Result<bool> {
        let answer =
            MonitorStorage::try_acquire_task_lock(&self.inner, task_name, instance_id, ttl).await;
        self.heard(
            "try_acquire_task_lock",
            (task_name, instance_id, ttl),
            answer,
        )
    }
    async fn release_task_lock(&self, task_name: &str, instance_id: &str) -> Result<()> {
        let answer = MonitorStorage::release_task_lock(&self.inner, task_name, instance_id).await;
        self.heard("release_task_lock", (task_name, instance_id), answer)
    }
    async fn mark_transaction_seen_on_network(&self, txid: &str) -> Result<bool> {
        let answer = MonitorStorage::mark_transaction_seen_on_network(&self.inner, txid).await;
        self.heard("mark_transaction_seen_on_network", (txid,), answer)
    }
    async fn mark_transaction_seen_on_network_by(
        &self,
        txid: &str,
        provider: &str,
    ) -> Result<bool> {
        let answer =
            MonitorStorage::mark_transaction_seen_on_network_by(&self.inner, txid, provider).await;
        self.heard(
            "mark_transaction_seen_on_network_by",
            (txid, provider),
            answer,
        )
    }
    async fn mark_transaction_rejected(&self, txid: &str, double_spend: bool) -> Result<bool> {
        let answer =
            MonitorStorage::mark_transaction_rejected(&self.inner, txid, double_spend).await;
        self.heard("mark_transaction_rejected", (txid, double_spend), answer)
    }
    async fn mark_transaction_rejected_by(
        &self,
        txid: &str,
        provider: &str,
        double_spend: bool,
    ) -> Result<bool> {
        let answer =
            MonitorStorage::mark_transaction_rejected_by(&self.inner, txid, provider, double_spend)
                .await;
        self.heard(
            "mark_transaction_rejected_by",
            (txid, provider, double_spend),
            answer,
        )
    }
    async fn hear_pushed_word(&self, txid: &str, provider: &str, said: &Said) -> Result<bool> {
        let answer = MonitorStorage::hear_pushed_word(&self.inner, txid, provider, said).await;
        self.heard("hear_pushed_word", (txid, provider, said), answer)
    }
    async fn queue_competitor_proof_asks(&self, txid: &str, competitors: &[String]) -> Result<()> {
        let answer =
            MonitorStorage::queue_competitor_proof_asks(&self.inner, txid, competitors).await;
        self.heard("queue_competitor_proof_asks", (txid, competitors), answer)
    }
    async fn ingest_push_proof(
        &self,
        txid: &str,
        merkle_path: &[u8],
        block_height: u32,
        block_hash: &str,
    ) -> Result<Option<ProofIngestOutcome>> {
        if self.as_a_remote_store.load(Ordering::SeqCst) {
            return self.heard("ingest_push_proof", (txid,), Ok(None));
        }
        let answer = MonitorStorage::ingest_push_proof(
            &self.inner,
            txid,
            merkle_path,
            block_height,
            block_hash,
        )
        .await;
        self.heard(
            "ingest_push_proof",
            (txid, merkle_path, block_height, block_hash),
            answer,
        )
    }
}
