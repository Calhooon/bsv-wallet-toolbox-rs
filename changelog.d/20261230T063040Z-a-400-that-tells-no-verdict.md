### Changed

- A broadcaster's refusal that may be somebody's fault is no longer a definitive
  rejection of the transaction. The answers below move, and the two after the
  table; no other does. Each of these was definitive (`status` the HTTP code, or
  `rejected`) and is now `status: "error"` with `service_error: true`. In the
  first five rows the body gives no refusing word. `holding` is as it was, but in
  the last two rows, where nothing is known of the transaction that was sent:
  `NotKnown`.

  | Answer | HTTP status | Body | Why it is a fault |
  |---|---|---|---|
  | Arcade, `POST /tx` | 400 (but with 476), 422, 460 to 469, 471 to 473 | tells of a timeout, in any field, under any code | the service's own check did not end |
  | ARC, `POST /v1/tx`, an item of `/v1/txs`, or that batch refused whole naming the transaction | 422, 460 to 468, 471 to 473 | the same | the same |
  | ARC, an item of `/v1/txs` | 469 | tells of a timeout in another field than the one that was read (`detail`, else `title`, else `extraInfo`); every other 469 that tells of one was a fault and is one | the same |
  | Arcade, `POST /tx` | 400 | no ARC code from 460 to 475 (476 was a fault) | a gateway's page reads the same |
  | Arcade, `POST /tx` | 422, 460 to 469, 471 to 473 | any | Arcade refuses with 400: it is the road's |
  | ARC, `POST /v1/txs` refused whole | 422, 460 to 469, 471 to 473 | any that does not name the transaction by its `txid` | several were sent, and it does not say which it is for |
  | ARC, `POST /v1/tx` | 2xx | `REJECTED`, `INVALID` or `MALFORMED`, naming a transaction the post did not name, or with an empty `txid` | it says nothing of those it named; the status of each is read, as before |
  | Arcade, `POST /tx` | 2xx | `REJECTED` or `DOUBLE_SPEND_ATTEMPTED`, naming a transaction the post did not name | it says nothing of those it named |

  ARC's `DOUBLE_SPEND_ATTEMPTED` to `POST /v1/tx` that names a transaction the
  post did not is read as the seventh row is. It was no definitive rejection, but
  its entry (`double_spend: true`, with the competitors it named) stood in the
  results, and what reads all of them took it for a word about the payment: the
  receive door answered `doubleSpend`, the send-waiting pass queued the
  competitors for a proof ask, and `classify_broadcast_results` gave
  `DoubleSpend`. `Arc::post_raw_tx` answers for the transaction posted in both
  cases: a fault, `holding` `NotKnown`, where it handed on the other one's entry
  (a BEEF posted with no `txids` is as it was: the transaction is not read from
  it). An EF posted with no `txids` is entered under its transaction's id, where
  it was under the hash of its bytes.

  A lock time that is out of range is no timeout, under any code. So one answer
  moves the other way: ARC's 469 that tells of such a range and of no timeout
  (`lock time out of range`), of `/v1/tx`, of a batch refused whole naming the
  transaction, or of an item in the field that was read, was a fault and is the
  definitive rejection it states (`status: "469"`); its `holding` stays
  `NotKnown`.

  A refusal that states its rule is as definitive as before: a refusing word
  (Arcade's `REJECTED`; ARC's, and its `INVALID` and `MALFORMED`) whatever code or
  text stands beside it, but a timeout under ARC's HTTP 469, which was a fault;
  Arcade's 400 with a code from 460 to 475, and ARC's 422, 460 to 469 and 471 to 473 as the
  status of the answer or of a batch's item.
- `PostBeefResult::answers`: Arcade's 400 with code 476 that tells of a timeout is
  `NotKnown`, where it was `Refused`; its entry is the fault it was. The word in
  ARC's or Arcade's 2xx that names another transaction than the one sent for,
  where the post named that one too, is that one's answer (`Has` for a refusing
  word, `Took` for an accepting one), as the entry under it already said; it was
  `NotKnown`, or `NeverLeft` where that one was not sent.
- Hosts: what each of these answers now meets.
  - `is_definitive_rejection` is false for it: a host that ends a payment after a
    number of rejections counts one fewer, and should post the payment again, as
    after a 5xx.
  - It is no broadcaster's answer: a received payment that hears nothing else
    comes no nearer the end of its hold, and stays held until a broadcaster takes
    it or refuses it with a verdict.
  - The provider that gave it is tried last at the next post.
  - `internalizeAction` does not ask the status sources after it, as after any
    fault; the send-waiting pass posts the payment again.
