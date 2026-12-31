---
section: authors
breaking: no
situation: (0.32.x) A query under an access rule (a gate that reads a field, or an expression that reads a given that is `#(secure)` or that a gate of the package reads), over a source with stored tables
before: a stored table answers it where the table holds what the rule reads
after: a stored table answers it only when every condition in it compares unchanged stored columns of database tables ([what an access rule may compare](../../materialization.md#what-an-access-rule-may-compare)). Every other query under a rule is answered live, with the skip reason `ROW_LEVEL_GATE`: one with a condition on a cast, a function or other computed value, on a column of a database view or `.sql()`, or on a column whose database does not say that a table holds it, such as text on Snowflake or a date on BigQuery. The package warns `access-rule-answers-live` for each source like that, and `given-may-be-access-rule` for a `where:` that compares a given that nothing protects with a computed value
action: nothing is required. To have stored tables answer again, compare a stored column itself in the rule and the conditions beside it: store the computed value as a column of the table the source reads, and compare that
check: After the upgrade, read the package's warnings for `access-rule-answers-live` and `given-may-be-access-rule`, and mark `#(secure)` each given that decides which rows a caller may see.
---
