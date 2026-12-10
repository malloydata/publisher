---
"@malloy-publisher/server": patch
---

Malloy tests: a build gate on incremental builds, generated join-integrity tests, CI selection and mutation testing

- An incremental extract's delta is gated on the table it leaves, and an incremental stored table's delta on its rows (`not_null`, `accepted_values`, `range`), before either reaches the table that serves.
- A source's `#(test)` takes `not_null=["col", …]`, so a stored table's output columns can be tested.
- Every `join_one` gets a generated test that it never repeats a row of its source (`<source>.<join>.join_one`); `publisher.json` `tests.joins: false` turns them off.
- `--check-tests-select changed` and `last-failed` select by content address against the state a run writes (`--check-tests-state`), and `--check-tests-shard i/n` runs one slice.
- `--check-tests-mutate N` plants up to N small bugs in the models after a passing run and reports the ones no test caught. Every fixture run also prints which sources and named queries have no test.

See [docs/testing.md](docs/testing.md).
