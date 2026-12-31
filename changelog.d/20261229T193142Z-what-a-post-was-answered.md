### Changed, breaking

- A provider's result for a post says what the broadcaster answered to that
  very post, of each transaction it was about: `PostBeefResult::answers`, read
  by `PostBeefResult::answer_to(txid)`. The answer is one of `NotKnown`,
  `NeverLeft` (no byte of the transaction left this process for it: no
  connection was made, or it was not in what was sent), `Refused` (the post
  itself was refused and nothing kept), `Has` (it holds the transaction or
  may: an orphan, a double-spend word, a refusing word inside an answer that
  accepted the post, a member of an accepted batch) and `Took`. The status
  word, the reason text (at most 512 bytes) and the code are three values,
  with the competing transactions the broadcaster named; a word read at a
  question right after the post is kept apart from the answer to the post.
  An instance that was not called is named in `answers.not_called`.
- `GetStatusForTxidsResult::heard` keeps what each source answered to a
  question by the id, "I do not have it" apart from "I cannot say now";
  `Arc::ask_by_id` answers the same for the classic broadcaster.
  `ArcadeTxInfo` has the document's code and competing transactions.
- `WalletServices::post_instances` lists each instance a post goes to, by the
  one name its results carry, with its kind; `None`, the default, is "not
  known". The result of a post that ended in an error is now named as every
  other result of that instance (`WoC`, and the classic broadcaster's own
  name).
- A post follows no redirect and is not sent again by the HTTP client itself.
- The broadcast memory (`broadcast_seen`) keeps a `DOUBLE_SPEND_ATTEMPTED` heard in
  a status read under a word of its own (`doubleSpend`,
  `BroadcastStatus::DoubleSpend`) where it read `rejected`: the broadcaster keeps
  both transactions. The ancestor goes back into the next package, as before. A
  status read writes the word there alone; one in a post's answer is written on the
  request's post record alone, and no refusing word of a post goes to
  `broadcast_seen`; one that an event stream pushes is written to both.
- Hosts: `PostBeefResult`, `GetStatusForTxidsResult` and `ArcadeTxInfo` each have new
  public fields, and `BroadcastStatus` a new variant: code that builds one of
  those by its fields, or matches the enum with no wildcard, is changed. New
  items: the module `services::post_answer` (`PostAnswer`, `PostAnswers`,
  `TxAnswer`, `Said`, `StatusWord`, `SAID_TEXT_MAX_BYTES`, `ByIdAnswer`, `Heard`,
  `PostInstance`, `PostInstanceKind`), `GetStatusForTxidsResult::answer_by_id`,
  `said()` on `ArcTxInfo`, `ArcadeTxInfo` and `ArcadeStatusEvent`, and
  `BROADCAST_STATUS_DOUBLE_SPEND`.
