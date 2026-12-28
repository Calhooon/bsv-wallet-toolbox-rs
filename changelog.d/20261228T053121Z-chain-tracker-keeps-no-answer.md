### Changed

- The chain tracker asks the header service about a merkle root at every
  question and keeps no answer between calls. After a block is replaced, a proof
  into the new block is taken and one into the old block refused at once, where
  the replaced root was answered until the process restarted. Within one
  proof pass a root confirmed for a height is asked once, and once more at the
  end where several proofs were written on it, those of a block replaced
  meanwhile being taken back; nothing it confirmed is kept between passes.

### Added

- `WalletServices::get_merkle_path_checked_by`: `get_merkle_path` with the
  served path's root asked of the caller's chain tracker. The default is
  `get_merkle_path`.
