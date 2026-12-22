---
"@malloy-publisher/server": minor
---

Malloy tests: a build gate that can refuse a build, generated join-integrity tests, CI selection and mutation testing

Migration: a stored table's or an extract's build now runs its source's `error`-severity data tests on the new table before it serves, so a build that succeeded before can fail with `SourceFailure.code` `tests_failed` (and `failedTests`), while the previous table keeps serving. Run `publisher --check --check-tests --check-tests-on data` to see which tests fail on today's data, fix the data or the test, or create one run with `"skipTestGate": true` to build past the gate. Treat `SourceFailure.code` as an open set. See [docs/upgrading-to-0.30.md](docs/upgrading-to-0.30.md).

- An incremental extract's delta is gated on the table it leaves, and an incremental stored table's delta, staged once, on its rows (`not_null`, `accepted_values`, `range`), before either reaches the table that serves. A run that rebuilds a source anyway (`forceRefresh`) keeps its previous table serving when the gate refuses it.
- A source's `#(test)` takes `not_null=["col", …]`, so a stored table's output columns can be tested.
- Every `join_one` gets a generated test that it never repeats a row of its source (`<source>.<join>.join_one`); `publisher.json` `tests.joins: false` turns them off.
- `--check-tests-select changed` and `last-failed` select by content address against the state a run writes (`--check-tests-state`), and `--check-tests-shard i/n` runs one slice. A selection that picks no test fails the run.
- `--check-tests-mutate N` plants up to N small bugs in the models after a passing run and reports the ones no test caught. Every fixture run also prints which sources and named queries have no test.
- A fixture set that lacks a table a tested source reads is one `test-fixture-set-incomplete` error listing every missing fixture, and the sources it covers still run.

See [docs/testing.md](docs/testing.md).
