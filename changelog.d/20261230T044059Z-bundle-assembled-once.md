### Changed

- A bundle (BEEF) is assembled in work that grows with the count of its coins and proofs. Its paths and transactions are gathered first and merged once, where each was merged into the bundle as it came and each transaction looked for in every path. What a bundle holds, its bytes, the order of its entries, the coins picked and every refusal are the same.
  - `createAction` over received coins that have no proof yet, each received with its own bundle, on one machine: 250 coins took 0.96 s, take 0.18 s; 500 took 6.3 s, take 0.26 s; 1,000 took 45.7 s, take 0.71 s; 2,000 took 340 s, take 1.5 s. Over 1,000 proven coins it took 1.4 s, takes 0.6 s; over 4,393 it took 19.5 s, takes 3.6 s. A payment of one coin, and one over ten proofs, costs what it did.
  - The store's writer is held for less: with 1,000 received coins, the second assembly, under the write lock, took 22 s, takes 0.13 s.
  - An action that spends more than 16 coins reads the coins on offer once more and picks the rest from what it read, where each pick was a query over all of them. The order of the pick is the same.
  - `listOutputs` with whole transactions of 1,000 proven coins took 111 ms, takes 67 ms, and the monitor's send pass of an action over them 224 ms, takes 176 ms.
