//! A monitor whose host names its own pace for offering a payment again.

use std::sync::Arc;

use super::{Monitor, MonitorOptions};
use crate::services::cadence::OfferPace;
use crate::services::WalletServices;
use crate::storage::MonitorStorage;
use crate::Result;

impl<S, V> Monitor<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    /// [`Monitor::with_options`] with the host's threshold, cap and count for
    /// offering a payment again ([`OfferPace`]; a monitor built any other way
    /// keeps the defaults: an hour, a day, eight). The pace is the store's:
    /// every handle of it follows the last one set.
    ///
    /// Refused where the threshold or the cap is below one second, and where
    /// the storage takes no pace (a remote store: the host that keeps it
    /// paces it).
    pub fn with_offer_pace(
        storage: Arc<S>,
        services: Arc<V>,
        options: MonitorOptions,
        pace: OfferPace,
    ) -> Result<Self> {
        storage.set_offer_pace(pace)?;
        Ok(Self::with_options(storage, services, options))
    }
}
