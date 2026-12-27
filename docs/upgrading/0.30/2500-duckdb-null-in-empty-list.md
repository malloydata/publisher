---
section: authors
breaking: yes
situation: SQL on DuckDB that looks up a value in a list column, in hand-written SQL (`.sql()`, `setupSQL`) or in a DuckDB function called inside a Malloy model, such as `list_contains!boolean(l, tag)` or `sql_boolean("list_contains(${l}, ${tag})")`
before: a null looked up in an empty list gives null
after: it gives false, with no error and no warning, also in a version published before the upgrade. In SQL, a filter `a NOT IN l` or `NOT list_contains(l, a)`, which left out a row with a null `a` and an empty `l`, now keeps it, so a filter or an access rule can let more rows through. The same holds for `NOT IN` inside `sql_boolean("…")`. A function called inside a model keeps the same rows when a filter uses it alone or under Malloy's `not`. With `= false` it keeps more rows, with `is null` fewer, and a `pick` on null can give another value. As a selected value, the null becomes false. This is so for `a IN l` and `a NOT IN l` with no brackets around `l`, and for `list_contains()`, `list_has()`, `array_contains()`, `array_has()`, and `contains()` on a list. `a IN ('x', 'y')`, `IN` with a subquery, `= ANY(l)`, `<> ALL(l)`, Malloy's own `in` and `not in`, and the SQL that Publisher writes answer as before
action: for a filter in SQL, write `a IS NOT NULL AND a NOT IN l`. For a value, or anywhere under a `NOT`, write `CASE WHEN a IS NOT NULL THEN list_contains(l, a) END`: the first form inside a `NOT` keeps rows where `a` is null. Both read alike on both releases, so you can write them before the upgrade
check: Search your models and each `setupSQL` for `IN` followed by a column name, and for `list_contains`, `list_has`, `array_contains`, `array_has` and `contains`, also with a `!` after the name. `--check` does not find them.
---
