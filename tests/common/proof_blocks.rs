//! Blocks that arrive for the Monitor's proof task, and how often each reads
//! the status of a payment.

use std::sync::Arc;

use bsv_wallet_toolbox_rs::monitor::tasks::CheckForProofsTask;
use bsv_wallet_toolbox_rs::monitor::MonitorTask;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{GetStatusForTxidsResult, TxStatusDetail};
use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx, WalletServices, WalletStorageProvider};

/// The Monitor's proof task over services that know every one of `held` and
/// have a proof of none; every status read by txid is on their record.
pub struct Blocks {
    store: StorageSqlx,
    services: Arc<MockWalletServices>,
    task: CheckForProofsTask<StorageSqlx, MockWalletServices>,
    height: u32,
}

impl Blocks {
    /// Over `store`, the last block it knows at `height`.
    pub fn over(store: &StorageSqlx, height: u32, held: &[&String]) -> Self {
        let details = held.iter().map(|t| TxStatusDetail::new(*t, "known", None));
        let answer = GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "status".into(),
            status: "success".into(),
            error: None,
            results: details.collect(),
        };
        let services = Arc::new(
            MockWalletServices::builder()
                .get_status_for_txids_response(MockResponse::Success(answer))
                .build(),
        );
        store.set_services(services.clone() as Arc<dyn WalletServices>);
        Self {
            store: store.clone(),
            task: CheckForProofsTask::new(Arc::new(store.clone()), services.clone()),
            services,
            height,
        }
    }

    /// `blocks` new blocks, the task run at each: how often each block read
    /// the status of each of `txids`. None of them posts anything.
    pub async fn reads<const N: usize>(
        &mut self,
        blocks: usize,
        txids: [&String; N],
    ) -> [Vec<usize>; N] {
        let mut reads = txids.map(|_| Vec::new());
        for _ in 0..blocks {
            self.height += 1;
            MonitorStorage::set_max_acceptable_proof_height(&self.store, self.height)
                .await
                .unwrap();
            self.services.reset_history();
            self.task.trigger();
            let ran = self.task.run().await.unwrap();
            assert!(ran.errors.is_empty(), "{:?}", ran.errors);
            let calls = self.services.call_history();
            assert!(calls.iter().all(|c| c.method != "post_beef"), "a post");
            for (txid, read) in txids.iter().zip(&mut reads) {
                let asked = calls
                    .iter()
                    .filter(|c| c.method == "get_status_for_txids" && c.args[0].contains(*txid));
                read.push(asked.count());
            }
        }
        reads
    }
}
