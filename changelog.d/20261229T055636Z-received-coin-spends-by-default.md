### Changed, breaking

- A payment you receive is spent once a node has it. You are paid, a node holds the payment, your balance counts it, and your next payment can spend it: nothing to set, nothing to name. Before, the balance counted it and a plain `createAction` answered `Insufficient funds` until the payment was mined. This crate differs from the reference here.
  - `WalletOptions::received_take` says from which word a payment is counted, and from which it is spent. THE DEFAULT HAS MOVED: a host that wants the earlier answer sets `ReceivedTake::NodeCounted`, which is new.

    | `ReceivedTake` | counted and listed from | spent by an action that names no rule from | by one labelled `underReceivedRule` from |
    |---|---|---|---|
    | `Node` (the default) | a node's word | a node's word (*) | a node's word |
    | `NodeCounted` (new) | a node's word | its checked proof | a node's word |
    | `CheckedProof` | its checked proof | its checked proof | a node's word, its coin named by the action |

    (*) Except a payment that arrived over a parent with no proof: its coin is spent by no action that names no rule before its own checked proof, and by one labelled `underReceivedRule` once a node holds it, as any other.

    The same table answers every road to a coin: the wallet's pick and its count, the must-spend list of `create_action_offering`, a coin named in `inputs`, and `StorageSqlx::allocate_change_input`. Below a node's word no action reaches the coin (`Error::PaymentHeld`), and a payment another's checked proof has beaten is reached by none.
  - A RECEIVED COIN IS KNOWN BY ITS TRANSACTION, one the wallet did not make: a coin a sync brought is held to the same table whatever purpose its row holds. A payment merged into the wallet's own action is that action's.
  - RECORDED: at the default an action that is given such a coin carries the label `underReceivedRule`, written by the wallet, so `listActions` finds each payment made before its money was mined. An action given none carries nothing.
  - TAKEN LAST: proven coins and the wallet's own change are taken first, a received coin before its proof only while those do not cover the action.
  - ITS CHANGE is the wallet's own, spent again by any action with no label. At the other two values it waits for the payment's proof, or the label. At every value, and with the label too, it is offered to no action, nor is what is built on it, from the moment the checked proof of another transaction has beaten the payment, and while the payment is held again with no node's word known (its proof taken away). The balance and `listOutputs` count it meanwhile, as before.
  - ONE KIND WAITS: a payment whose bundle carried a parent with no proof is counted on a node's word, and spent by no action that names no rule before it is mined and its proof is checked, whatever the host sets. An action labelled `underReceivedRule` spends it once a node holds it, at every value, where it would spend any other received coin. An action that names its coin before that proof, and no rule, is refused with `Error::PaymentHeld`, which says that the coin can be spent once its proof is checked. A payment whose arrival the store cannot tell is held to the same.
  - A coin named in `inputs` is held to the same table whatever basket it is kept in: at `NodeCounted` and `CheckedProof` an action that names no rule is refused a received coin before its proof, by name; at `Node` too, where the payment arrived over a parent with no proof. A coin of the wallet's own action asks for no label.
  - The word and the setting are asked when a coin is picked or named: an action already prepared is sent as it was built.
  - Hosts: a `match` on `ReceivedTake` has a new arm. Nothing of the schema changes. How a payment arrived is read once from the bundle the store kept, at the first opening; a bundle that cannot be read is recorded as one over a parent with no proof, so the payment waits for its proof and the bundle is not read again. A store opened read-only reads no bundle, and a payment whose arrival is not on record waits for its proof there. An earlier beta reads `NodeCounted` in a store as its own `Node`, the same answer. A remote store takes the default alone.
