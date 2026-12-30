### Changed

- A broadcaster's refusal that states no verdict is no longer a definitive
  rejection. An Arcade 400 that tells of a timeout, or whose body gives no ARC
  code of a verdict (460 to 475), and Arcade's `REJECTED` with no such code, are
  now `status: "error"` with `service_error: true`: the refusal is read as the
  broadcaster's own trouble. So is any refusal, Arcade's or ARC's, whose text
  tells of a timeout, whatever its code: until now only 469 was looked at, and
  only one field of the body. A refusal that states its rule (an unparsable
  transaction, a fee too low, a script that fails) is as definitive as before,
  and `holding` is `DoesNotHold` wherever it was.
- Hosts: a host that ends a payment after a number of definitive rejections
  (`is_definitive_rejection`) counts one fewer for each such answer. It should
  post the payment again, as it does after a 5xx.
