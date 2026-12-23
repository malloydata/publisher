---
section: operators
breaking: no
situation: `--check` with `--check-fail-on-warnings`, when the column types of a table a package reads cannot be read, for example by a login that may query the table but not describe it
before: nothing is reported, and the check passes
after: the check prints the package warning `upstream-types-unread`, which names the table, and exits 1
action: let the check's login read the table's column types, or run the check without `--check-fail-on-warnings`
check: Look for `--check-fail-on-warnings` and `PUBLISHER_CHECK_FAIL_ON_WARNINGS`.
---
