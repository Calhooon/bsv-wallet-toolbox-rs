### Changed

- The status review ends a received payment beside another transaction's stored proof only once that proof's root is checked. While the header service does not answer the payment stands, and the next review asks again. The purge leaves the request of a payment that still stands, however old it is.
