//! The one map between a request's stored word (`proven_tx_reqs.status`) and
//! its status: the public reader and its filter, the sync's reader and
//! writer, and the monitor's status write all read it here.

use crate::storage::entities::ProvenTxReqStatus as Status;

/// The spellings a store may hold of `status`: the one this line writes and
/// every query reads, then those earlier writers left.
pub(crate) const fn spellings(status: Status) -> &'static [&'static str] {
    match status {
        Status::Pending => &["pending"],
        Status::InProgress => &["inProgress", "inprogress", "in_progress"],
        Status::Completed => &["completed"],
        Status::Failed => &["failed"],
        Status::NotFound => &["notFound", "notfound", "not_found"],
        Status::Unsent => &["unsent"],
        Status::Sending => &["sending"],
        Status::Unmined => &["unmined"],
        Status::Unknown => &["unknown"],
        Status::Callback => &["callback"],
        Status::Unconfirmed => &["unconfirmed"],
        Status::Unfail => &["unfail"],
        Status::NoSend => &["nosend", "noSend"],
        Status::Invalid => &["invalid"],
        Status::DoubleSpend => &["doubleSpend", "doublespend", "double_spend"],
        Status::NonFinal => &["nonfinal", "nonFinal", "non_final"],
        Status::Unprocessed => &["unprocessed"],
    }
}

/// The word stored for `status`.
pub(crate) const fn stored(status: Status) -> &'static str {
    spellings(status)[0]
}

/// Every status, for [`read`].
pub(crate) const ALL: [Status; 17] = [
    Status::Pending,
    Status::InProgress,
    Status::Completed,
    Status::Failed,
    Status::NotFound,
    Status::Unsent,
    Status::Sending,
    Status::Unmined,
    Status::Unknown,
    Status::Callback,
    Status::Unconfirmed,
    Status::Unfail,
    Status::NoSend,
    Status::Invalid,
    Status::DoubleSpend,
    Status::NonFinal,
    Status::Unprocessed,
];

/// The status a stored word is. A word no writer of this line stores reads
/// `Unknown`, named in the log, never a status that a task acts on.
pub(crate) fn read(word: &str) -> Status {
    ALL.into_iter()
        .find(|status| spellings(*status).contains(&word))
        .unwrap_or_else(|| {
            tracing::warn!(
                status = word,
                "proven_tx_reqs: unrecognised status, read as unknown"
            );
            Status::Unknown
        })
}
