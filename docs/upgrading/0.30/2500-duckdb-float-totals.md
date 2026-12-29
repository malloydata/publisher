---
section: authors
breaking: no
situation: A sum or an average of floating-point numbers on a DuckDB source, in Malloy or in hand-written SQL
before: the same query over the same data gave the same digits each time in our test, for example `2098177.9700000403`
after: the last digits can differ from 0.29.x, and from one run of the same query to the next, for example `2098177.9699999993` and then `2098177.9700000263`
action: compare such values with a tolerance, or round them. Where exact digits matter, cast the column to a decimal before you add it up
---
