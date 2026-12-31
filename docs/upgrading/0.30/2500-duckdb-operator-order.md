---
section: authors
breaking: yes
situation: Hand-written DuckDB SQL with no brackets around `->` or `->>` after a comparison, `AND`, `OR` or `NOT`, as in `s = js ->> 'k'`, or with `==` before `IN`, `BETWEEN`, `LIKE`, `~` or `||`, as in `a == b IN (c)` ([all forms](../../packages.md#operators-read-in-another-order))
before: `s = js ->> 'k'` is read as `(s = js) ->> 'k'`, which is null, so as a filter it keeps no row. `a == b IN (c)` is read as `(a == b) IN (c)`
after: DuckDB 2.0.1 reads `s = (js ->> 'k')`, so the filter keeps the rows that match, and `NOT s = js ->> 'k'`, which also kept none, keeps the others. `a == b IN (c)` is read as `a == (b IN (c))`. So a filter or an access rule can let more rows through. With `->` or `->>`, this happens with no error when `js` is a text column, or when the other side is itself valid JSON, such as `7`. With a `JSON` column and any other text, 0.29.x already failed with a cast error, and 0.30.0 answers. A package gets a `duckdb-operator-order` warning for each use Publisher finds in its hand-written SQL, and still loads. **A version published before the upgrade answers in the new order at once.** Its warning is only in the `warnings` of `GET …/packages/{packageName}`, not in `/status` or the server log. No setting brings the old order back
action: put brackets around the part that belongs together, before the upgrade if you can: both releases read them alike. For `a IN l || m`, write `list_contains(l, a)` with the list you mean
check: Run `--check` of 0.30.0 on your packages and look for `duckdb-operator-order`. Search each `setupSQL`, SQL inside a string such as `query('…')`, and the views and macros stored in a database for `->` and `==`: the warning does not cover them.
---
