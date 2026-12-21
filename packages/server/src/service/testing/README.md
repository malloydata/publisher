# testing

## Purpose

Owns a package's tests: the `#(test)` notes written beside a model, the fixture sets and golden files
under `tests/`, and the runs that check them. A test is a query, so every test runs through the same
governed query path a reader's query takes. The user contract is
[`docs/testing.md`](../../../../../docs/testing.md); the design and its decisions are
[`docs/testing-design.md`](../../../../../docs/testing-design.md).

It does not read annotations itself: the `#(test)` route's keys are
[`../core/annotations/test_keys.ts`](../core/annotations/test_keys.ts), and the load's note checks are
[`../model/annotation_near_miss.ts`](../model/annotation_near_miss.ts). It does not build tables: the
build gate's checks run inside a build that [`../materialization/`](../materialization/) owns. The
`publisher --check --check-tests` command line is [`../../boot/check_tests.ts`](../../boot/check_tests.ts).

## Interface

**Public files:** every file; no rule declares this module's surface.

The files outside code imports:

- [`results_store.ts`](./results_store.ts): `testResults`, each test's latest result; read by
  `Package` (its warnings) and the package controller.
- [`test_files.ts`](./test_files.ts): the skip rule, read by every load (`package/`, `model/`).
- [`model_tests.ts`](./model_tests.ts): one model's test inventory, read in the package load worker.
- [`build_gate.ts`](./build_gate.ts): the gated tests a build runs, read by `Package` and
  `materialization/run/`.
- [`test_discovery.ts`](./test_discovery.ts), [`test_note.ts`](./test_note.ts): the authored notes,
  read by the load's annotation scan.

## Domain model

- A **test** is one `#(test)` note on a source, a field or a named query, with a stable name
  (`orders.unique`), a placement, a check and its settings (`on=`, `severity=`, `max_failures=`).
- A **fixture set** (`tests/fixtures/<set>/`) stands in for every connection a package names, as
  DuckDB tables loaded from its files; it covers a tested source whole, or the run names each missing
  fixture.
- A **test run** is a fixture run (`--check-tests`) or a data run (`--check-tests-on data`,
  `POST …/test-runs`, `run_tests`); its id is on the access record of every query it issues
  (`testRunId`).
- A **result** is one test's outcome in one run; the latest per test and package version is kept,
  keyed by its content and its `publisher.json` `tests` block.
- A **content address** of a test hashes what it reads (its declaration, the model files it reaches,
  its golden and fixtures), for the `changed` and `last-failed` selectors.

## Architecture

| File                                 | What it holds                                                                     |
| ------------------------------------ | --------------------------------------------------------------------------------- |
| `test_files.ts`                      | The skip rule: which files are test files a load leaves out                       |
| `test_note.ts`, `test_discovery.ts`  | Reading each `#(test)` note where it is written                                   |
| `model_tests.ts`                     | One compiled model's tests, generated join tests and run facts, in one IR walk    |
| `check_queries.ts`, `execute.ts`     | The Malloy each test runs, and running it through the query path                  |
| `compare.ts`, `criteria.ts`          | Comparing rows with an expectation, and what a result shows beside its name       |
| `fixtures.ts`, `fixture_coverage.ts` | Fixture sets as DuckDB connections, and whether a set covers a source             |
| `results.ts`, `results_store.ts`     | Reporting a run, and the latest result of each test                               |
| `context_notes.ts`                   | What `get_context` says about a package's latest data run                         |
| `build_gate.ts`                      | The build gate: a source's `error`-severity data tests on the table a build wrote |
| `coverage.ts`, `affects.ts`          | Coverage, and what a failing test affects                                         |
| `join_integrity.ts`                  | Generated `join_one` tests                                                        |
| `selection.ts`                       | Content addresses, the `changed` and `last-failed` selectors, and shards          |

The runs themselves (the runner, the server's data runs and mutation testing) are in
[`run/`](./run/README.md): they import the query path and the environment store, and this directory,
which the load and the builds import, imports neither, so no import cycle runs through it.

Results are kept in memory and, on a standalone server, in a file under the server root; test runs
are kept in memory only (the last 100). A run of one package version holds its slot until it ends
(`TEST_RUN_ACTIVE`). The specs beside each file guard it; `check_tests.e2e.spec.ts` runs the bundled
`examples/tested-shop` package end to end.

## Where to start reading

1. [`docs/testing.md`](../../../../../docs/testing.md), the contract.
2. [`run/runner.ts`](./run/runner.ts), then [`execute.ts`](./execute.ts).
3. [`build_gate.ts`](./build_gate.ts) for the gate, and [`run/test_runs.ts`](./run/test_runs.ts) for
   runs on a server.
