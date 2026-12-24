---
section: authors
breaking: yes
situation: Malloy's own `%` on a DuckDB source, when the right side can be zero
before: that row answers `null`
after: the whole query fails with 400 and `Division by zero in expression`, also when a measure divides, as in `sum(x) % min(d)`. `%` of floating-point numbers does not fail, nor do Malloy's `/` and `div()`
action: write `x % nullif(d, 0)`, which answers `null` for that row, as before
check: Search your models and saved queries on DuckDB sources for `%`. The package loads without a warning, so loading it does not find this.
---
