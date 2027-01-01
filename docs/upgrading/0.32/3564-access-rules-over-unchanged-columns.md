---
section: authors
breaking: no
situation: (0.32.6) A query under an access rule (a gate that reads a field, or an expression that reads a given that is `#(secure)` or that a gate of the package reads), over a source with stored tables
before: a stored table answers it where the table holds what the rule reads
after: a stored table answers it only when every condition in it compares unchanged stored columns of database tables ([what an access rule may compare](../../materialization.md#what-an-access-rule-may-compare)). Every other query under a rule is answered live, with the skip reason `ROW_LEVEL_GATE`: one with a condition on a cast, a function or other computed value, on a column of a database view or `.sql()`, or on a column whose database does not say that a table holds it, such as text on Snowflake or a date on BigQuery. The package warns `access-rule-answers-live` for each source like that, and `given-may-be-access-rule` for a `where:` that compares a given that nothing protects with a computed value
action: nothing is required. To have stored tables answer again, compare a stored column itself in the rule and the conditions beside it: store the computed value as a column of the table the source reads, and compare that
check: After the upgrade, read the package's warnings for `access-rule-answers-live` and `given-may-be-access-rule`, and mark `#(secure)` each given that decides which rows a caller may see. A source with such a given is then answered live, unless each of its conditions compares a stored column: a column of a view or of `.sql()` is not one.
rollback: On 0.32.5 and older, each row above that is marked (0.32.6), but for the one on the first start, is as its "0.31.x" column says: stored tables answer a query under an access rule that 0.32.6 answers live, and a listener bound to loopback answers any `Host`. The first start after the rollback plans the stored tables of every stored version again, so it takes longer than usual.
---
