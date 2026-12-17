---
"@malloy-publisher/server": minor
---

BREAKING: the incremental step counter counts extracts too, labelled by `mechanism`, with one reason vocabulary

**[breaking] `publisher_materialization_incremental_step_total` gains a `mechanism` label, `stored` or `extract`, and counts an incremental extract's steps beside a stored table's.** An extract's full generation is counted when it is decided and a delta once it commits, as a stored table's are. One `reason` vocabulary covers both mechanisms, with two values new for an extract: `head_mismatch` (its prior generation is no longer its table's head) and `base_snapshot_missing` (that generation's snapshot or table is gone). An extract that reads another extract or a stored table is `upstream_generation_skipped`, one whose merge key is null or repeats is `merge_key_not_unique`, a reseed asked for or a host's full order is `forced`, and a first build is `no_boundary`. The log lines are unchanged. **Who is affected:** dashboards and alerts on the counter. **What to do:** add `mechanism="stored"` to a query that should keep counting stored tables alone, and drop `ledger_unreadable` and `ledger_unheld`, which are never counted from 0.27.0 and are removed in 0.28.0. See [docs/configuration.md](docs/configuration.md) and [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md#metrics).

## Upgrading

### Metrics

| Metric | After | What to do |
| --- | --- | --- |
| `publisher_materialization_incremental_step_total` | **Breaking:** a third label, `mechanism` (`stored` or `extract`), and an incremental extract's steps are counted too: a full generation when it is decided, a delta once it commits. One `reason` vocabulary covers both, with two new values for an extract, `head_mismatch` and `base_snapshot_missing` | A query or alert that sums the counter now counts extracts as well: add `mechanism="stored"` to keep its old meaning |

### Check before you upgrade

- **Dashboards on the step counter.** Find every query on
  `publisher_materialization_incremental_step_total`. One that sums it without a `mechanism` filter
  counts extract steps from 0.27.0; one that matches `ledger_unreadable` or `ledger_unheld` reads
  zero.
