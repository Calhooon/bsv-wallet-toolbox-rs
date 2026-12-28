### Changed

- The chain tracker asks the header service about a merkle root at every
  question and keeps no answer between calls. After a block is replaced, a proof
  into the new block is taken and one into the old block refused at once, where
  the replaced root was answered until the process restarted.
