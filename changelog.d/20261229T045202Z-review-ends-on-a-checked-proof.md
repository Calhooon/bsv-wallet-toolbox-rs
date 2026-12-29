### Changed

- The status review ends a received payment beside another transaction's stored proof only once that proof's root is checked. While the header service does not answer the payment stands, and the next review asks again; its request is kept from the purge meanwhile, as is that of a payment beside a proof the headers refuse.
