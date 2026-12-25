---
section: authors
breaking: no
situation: A math function on a DuckDB source, in Malloy or in hand-written SQL, given a value outside its range, such as `sqrt()` of a negative number, `ln(0)`, `acos(2)`, `sin()`, `cos()` or `tan()` of infinity, `gamma(0)`, or `stddev()` over infinity
before: the query fails, for example with `cannot take square root of a negative number`
after: the query answers, and the value is null in the JSON result. Inside DuckDB it is `NaN` or infinity, not `NULL`: `is null` is false for it, a filter such as `sqrt(x) > 1` keeps a `NaN` row, and one such row makes a sum or an average null in the result
action: if a value can be out of range, guard it: `pick sqrt(x) when x >= 0 else null`
---
