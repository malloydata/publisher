---
section: authors
breaking: yes
situation: Hand-written SQL on a MotherDuck connection that uses `~`, `!~`, a lambda with an arrow, or a division by zero, if MotherDuck refuses the DuckDB settings that keep them as they were
before: they work as in DuckDB 1.5.5
after: the connection opens without the refused setting, and the server log names it once. SQL or a `setupSQL` with `~`, `!~` or `NOT ~` is then refused with a 400 that says what to write, also inside `query('…')`, which then takes only one plain string. **Publisher does not see `~` in a view or a macro stored in the database, or in SQL that a function of MotherDuck's own runs: there it matches any part of the text, with no error, so a filter can let more rows through.** A division by zero, or a lambda `x -> x + 1`, fails the query
action: write `regexp_full_match(text, pattern)`, `lambda x: x + 1` and `nullif(d, 0)` before the upgrade. All three work on 0.29.x too
check: Search the views and macros stored in your MotherDuck databases for `~` and `!~`. We have not tested if MotherDuck refuses any of the settings. After the upgrade, look in the server log for a setting that a MotherDuck connection refused.
---
