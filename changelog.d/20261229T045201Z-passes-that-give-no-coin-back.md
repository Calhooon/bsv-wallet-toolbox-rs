### Added

- The monitor's `unfail` task can run without its re-check of locked inputs, and its `review_status` task without giving coins back (#1085): `Monitor::with_options(..).unfail_without_recheck().review_status_without_give_back()`, or `UnfailTask::without_recheck` and `ReviewStatusTask::without_give_back` on a task a host builds itself. The default of both is unchanged.
  - `unfail` then still raises a failed payment the network holds, opens a recovered payment's withheld outputs and asks for the bytes of a payment that cannot be read. It asks about no input a failed payment holds.
  - `review_status` then still settles, completes and ends all it did. It asks no explorer about a coin, and the coins of what it ended wait for the re-check of locked inputs.
  - Hosts: no public struct gains a field. `MonitorStorage` gains `un_fail_without_recheck` and `review_status_without_give_back`, which refuse by default; a remote store refuses both.
