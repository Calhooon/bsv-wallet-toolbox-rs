// =============================================================================
// WalletStorageReader Implementation
// =============================================================================

use super::{
    async_trait, lock_read, Arc, AuthId, Error, FindCertificatesArgs, FindOutputBasketsArgs,
    FindOutputsArgs, FindProvenTxReqsArgs, FindTransactionsArgs, ListActionsArgs,
    ListActionsResult, ListCertificatesArgs, ListCertificatesResult, ListOutputsArgs,
    ListOutputsResult, Result, StorageSqlx, TableCertificate, TableOutput, TableOutputBasket,
    TableProvenTxReq, TableSettings, TableTransaction, WalletServices, WalletStorageReader,
};

#[async_trait]
impl WalletStorageReader for StorageSqlx {
    fn is_available(&self) -> bool {
        lock_read(&self.settings)
            .map(|s| s.is_some())
            .unwrap_or(false)
    }

    fn get_settings(&self) -> TableSettings {
        // A copy taken under the lock; the defaults before make_available().
        lock_read(&self.settings)
            .ok()
            .and_then(|settings| settings.clone())
            .unwrap_or_default()
    }

    fn get_services(&self) -> Result<Arc<dyn WalletServices>> {
        let guard = lock_read(&self.services)?;
        guard.clone().ok_or_else(|| {
            Error::InvalidOperation(
                "Must setServices first. Services are required for blockchain operations."
                    .to_string(),
            )
        })
    }

    async fn find_certificates(
        &self,
        auth: &AuthId,
        args: FindCertificatesArgs,
    ) -> Result<Vec<TableCertificate>> {
        let user_id = self.user_id_of(auth).await?;
        self.find_certificates_internal(user_id, &args).await
    }

    async fn find_output_baskets(
        &self,
        auth: &AuthId,
        args: FindOutputBasketsArgs,
    ) -> Result<Vec<TableOutputBasket>> {
        let user_id = self.user_id_of(auth).await?;
        self.find_output_baskets_internal(user_id, &args).await
    }

    async fn find_outputs(&self, auth: &AuthId, args: FindOutputsArgs) -> Result<Vec<TableOutput>> {
        let user_id = self.user_id_of(auth).await?;
        self.find_outputs_internal(user_id, &args).await
    }

    async fn post_record(&self, auth: &AuthId, of: &str) -> Result<crate::storage::PostRecord> {
        let user_id = self.user_id_of(auth).await?;
        self.post_record_of(user_id, of).await
    }

    async fn received_standing(
        &self,
        auth: &AuthId,
        txid: &str,
    ) -> Result<Option<crate::storage::ReceivedStanding>> {
        let user_id = self.user_id_of(auth).await?;
        let withheld = self.withheld_change_of(user_id).await?;
        let mut conn = self.pool().acquire().await?;
        super::super::received_standing::standing_on(&mut conn, user_id, &withheld, txid).await
    }

    async fn sent_standing(
        &self,
        auth: &AuthId,
        of: &str,
    ) -> Result<Option<crate::storage::SentStanding>> {
        let user_id = self.user_id_of(auth).await?;
        super::super::sent_standing::standing_of(self, user_id, of).await
    }

    // Not a write: the pool's connections are `query_only`.
    #[allow(clippy::disallowed_methods)]
    async fn received_payments(
        &self,
        auth: &AuthId,
    ) -> Result<Vec<crate::storage::ReceivedPayment>> {
        let user_id = self.user_id_of(auth).await?;
        let withheld = self.withheld_change_of(user_id).await?;
        let mut read = self.pool().begin().await?;
        let payments =
            super::super::received_standing::payments_on(&mut read, user_id, &withheld).await?;
        read.rollback().await?;
        Ok(payments)
    }

    async fn find_proven_tx_reqs(
        &self,
        args: FindProvenTxReqsArgs,
    ) -> Result<Vec<TableProvenTxReq>> {
        self.find_proven_tx_reqs_internal(&args).await
    }

    async fn find_transactions(
        &self,
        _args: FindTransactionsArgs,
    ) -> Result<Vec<TableTransaction>> {
        // TODO: Implement for SQLite storage
        Ok(vec![])
    }

    async fn list_actions(
        &self,
        auth: &AuthId,
        args: ListActionsArgs,
    ) -> Result<ListActionsResult> {
        self.list_actions_impl(auth, args).await
    }

    async fn list_certificates(
        &self,
        auth: &AuthId,
        args: ListCertificatesArgs,
    ) -> Result<ListCertificatesResult> {
        self.list_certificates_impl(auth, args).await
    }

    async fn list_outputs(
        &self,
        auth: &AuthId,
        args: ListOutputsArgs,
    ) -> Result<ListOutputsResult> {
        self.list_outputs_impl(auth, args).await
    }
}
