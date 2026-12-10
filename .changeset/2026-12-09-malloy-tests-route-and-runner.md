---
"@malloy-publisher/server": minor
---

`#(test)` is read, and `publisher --check --check-tests` runs a package's tests

Migration: a `#(test)` note was reserved and read by nothing, so a package could carry one of any shape. It is now a route, checked at load: a note that does not parse, writes a key the route does not read, or sits where a test cannot attach (a view, a join, the model, a given) fails the load as `test-unparseable`, `test-unknown-key` or `test-invalid`, and a near miss such as `#(tests)` fails it too. Fix or remove each note the load names. A load now also skips every `*.test.malloy` file and the `tests/` directory.

Tests are written beside the model: unit and access tests on named queries (`expect.rows`, `expect.file`, `expect.empty`, `expect.refused`, `cases=`), field tests (`unique`, `not_null`, `accepted_values`, `relationships`, `range.*`), source tests (composite `unique=[…]`, `rows.*`, `recency.*`) and custom tests (`use=`). `--check-tests` runs them on fixture sets in `tests/fixtures/`, with every connection replaced by DuckDB, so CI needs no credentials; `--check-tests-on data` runs them on the real connections. See [docs/testing.md](docs/testing.md).
