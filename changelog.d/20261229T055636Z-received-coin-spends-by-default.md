### Changed, breaking

- A payment you receive is spent once a node has it. You are paid, a node holds the payment, your balance counts it, and your next payment can spend it: nothing to set, nothing to name. Before, the balance counted it and a plain `createAction` answered `Insufficient funds` until the payment was mined. This crate differs from the reference here.
  - `WalletOptions::received_take` says from which word a payment is counted, and from which it is spent. THE DEFAULT HAS MOVED: a host that wants the earlier answer sets `ReceivedTake::NodeCounted`, which is new.

    | `ReceivedTake` | counted and listed from | spent by an action that names no rule from | by one labelled `underReceivedRule` from |
    |---|---|---|---|
    | `Node` (the default) | a node's word | a node's word | a node's word |
    | `NodeCounted` (new) | a node's word | its checked proof | a node's word |
    | `CheckedProof` | its checked proof | its checked proof | a node's word, its coin named by the action |

    The same table answers every road to a coin: the wallet's pick and its count, the must-spend list of `create_action_offering`, a coin named in `inputs`, and `StorageSqlx::allocate_change_input`. Below a node's word no action reaches the coin (`Error::PaymentHeld`), and a payment another's checked proof has beaten is reached by none.
  - RECORDED: at the default an action that is given such a coin carries the label `underReceivedRule`, written by the wallet, so `listActions` finds each payment made before its money was mined. An action given none carries nothing.
  - TAKEN LAST: proven coins and the wallet's own change are taken first, a received coin before its proof only while those do not cover the action.
  - ITS CHANGE is the wallet's own, spent again by any action with no label. At the other two values it waits for the payment's proof, or the label.
  - ONE KIND WAITS: a payment whose bundle carried a parent with no proof is counted on a node's word and spent by an action that names no rule once it is mined and its proof is checked.
  - A coin named in `inputs` is held to the same table by its transaction, whatever basket it is kept in: at `NodeCounted` and `CheckedProof` an action that names no rule is refused a received coin before its proof, by name. A coin of the wallet's own action asks for no label.
  - The word and the setting are asked when a coin is picked or named: an action already prepared is sent as it was built.
  - Hosts: a `match` on `ReceivedTake` has a new arm. Nothing of the schema changes. How a payment arrived is read once from the bundle the store kept, at the first opening; where that cannot be read the payment waits for its proof. An earlier beta reads `NodeCounted` in a store as its own `Node`, the same answer. A remote store takes the default alone.
