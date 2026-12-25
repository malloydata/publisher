---
section: operators
breaking: no
situation: `--check` with `--check-fail-on-warnings`, on a package that gets one of the new warnings
before: the check passes
after: the check exits 1 on `description-deprecated`, `markdown-misplaced`, `annotation-rule-in-text`, `upstream-types-unread`, `duckdb-regex-partial-match`, `duckdb-star-regex-match`, `duckdb-operator-order`, `duckdb-arrow-lambda` and `duckdb-division-by-zero`, and on `annotation-near-miss` for the words and places it did not cover before
action: fix what the warning names. `annotation-rule-in-text`, and a warning whose `codes` hold `annotation-access-near-miss`, can mean that an access rule is not applied, so do not turn `--check-fail-on-warnings` off to pass them
---
