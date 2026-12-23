//! The no-sends task's last asks over a remote store, kept in the client's
//! memory: the server is not told of them.

use std::collections::{HashMap, HashSet};

use crate::storage::entities::{ProvenTxReqStatus, TableProvenTxReq};
use crate::storage::traits::{with_history_key, FindProvenTxReqsArgs, NoSendAsk};
use crate::Result;

/// The last ask of each `nosend` request the server holds, by txid. An ask is
/// forgotten once the server's requests, read to their end, are without its
/// request, so there are never more than the server has requests.
#[derive(Default)]
pub(super) struct NoSendAsks {
    asks: HashMap<String, NoSendAsk>,
    /// The read of the server's `nosend` requests being made, page by page.
    read: Option<Read>,
}

/// The pages read so far, from the first: the offset of the next one, and the
/// requests on them.
struct Read {
    next: u32,
    held: HashSet<String>,
}

impl NoSendAsks {
    /// Put the asks kept here in the `history` of `reqs`, the server's answer
    /// to `args`, in place of any the server keeps; and forget those of
    /// requests it holds no more, once `reqs` is the last page of them.
    pub(super) fn answer(
        &mut self,
        args: &FindProvenTxReqsArgs,
        reqs: &mut [TableProvenTxReq],
    ) -> Result<()> {
        for req in reqs.iter_mut() {
            if let Some(ask) = self.asks.get(&req.txid) {
                let ask = serde_json::to_value(ask)?;
                req.history = with_history_key(&req.history, NoSendAsk::KEY, ask);
            }
        }
        self.read_page(args, reqs);
        Ok(())
    }

    /// Follow a read of every `nosend` request, in pages. Two reads at once
    /// make one: a first page starts it again, and only the page after the
    /// last one read goes on with it.
    fn read_page(&mut self, args: &FindProvenTxReqsArgs, reqs: &[TableProvenTxReq]) {
        let every_no_send = args.status.as_deref() == Some(&[ProvenTxReqStatus::NoSend])
            && args.txids.as_ref().is_none_or(Vec::is_empty)
            && args.base.since.is_none()
            && !args.base.order_descending.unwrap_or(false);
        let paged = args.base.paged.as_ref();
        let Some((offset, limit)) = paged.and_then(|p| Some((p.offset.unwrap_or(0), p.limit?)))
        else {
            return;
        };
        if !every_no_send {
            return;
        }
        let mut read = match self.read.take() {
            _ if offset == 0 => Read {
                next: 0,
                held: HashSet::new(),
            },
            Some(read) if read.next == offset => read,
            other => {
                self.read = other;
                return;
            }
        };
        read.next += reqs.len() as u32;
        read.held.extend(reqs.iter().map(|req| req.txid.clone()));
        if reqs.len() < limit as usize {
            self.asks.retain(|txid, _| read.held.contains(txid));
        } else {
            self.read = Some(read);
        }
    }

    /// Keep `ask` in place of `last`, the one the caller read: the one kept
    /// here or, with none, whatever the server's `history` held. `false`:
    /// another run has asked since, and nothing is kept.
    pub(super) fn note(&mut self, txid: &str, last: Option<&NoSendAsk>, ask: &NoSendAsk) -> bool {
        let held = self.asks.get(txid);
        let unmoved = held.is_none() || held == last;
        if unmoved {
            self.asks.insert(txid.to_string(), ask.clone());
        }
        unmoved
    }

    #[cfg(all(test, feature = "sqlite"))]
    pub(super) fn len(&self) -> usize {
        self.asks.len()
    }
}
