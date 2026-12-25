---
section: authors
breaking: yes
situation: `round(x, n)` on a DuckDB source, in Malloy or in hand-written SQL, where `x` is a floating-point number and `n` is 1 or more
before: a number that looks like a half is rounded away from zero: `round(x, 1)` of 4.55 is 4.6
after: The number is rounded as it is stored. 4.55 is stored as a little less than 4.55, so `round(x, 1)` is 4.5; a half that is stored exactly, such as 2.25, still gives 2.3. A sum or a `group_by:` over a rounded value can change, and a filter or an access rule can let other rows through: `round(x, 1) < 4.6` is now true of 4.55. `round_even(x, n)` and `roundBankers(x, n)` in SQL change in the same way. `round(x)`, and `round` of a decimal, are the same as before. With a negative `n`, `round(x, -1)` keeps NaN and infinity, where 0.29.x gave 0, and fails with `Overflow in ROUND of integer` for a `BIGINT` near its limit, where 0.29.x gave a wrong number
action: to get the 0.29.x answer on both releases, round a decimal: `round(x::"DECIMAL(18,6)", 1)` in Malloy, `round(x::DECIMAL(18,6), 1)` in SQL. Choose a decimal with enough digits for your numbers
check: Search your models, saved queries and reports on DuckDB sources for `round(` with a second argument, above all in a `where:` or an access rule. `--check` does not find it.
---
