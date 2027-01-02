---
section: clients
breaking: yes
situation: A client that reads a number column's subtype on BigQuery or Snowflake (`_columns[].subtype` of a query's answer)
before: a number with a number literal was typed `bigint`: `count() + 1`, `total - 1`, `lag(c) - 1`, and `x::number - 1`
after: the literal takes the other operand's number type (Malloy 0.0.443). An aggregate of integer subtype with a literal is `integer`, and a number with no recorded subtype with a literal has no subtype. The SQL and the values are the same. A FLOAT64, NUMERIC or integer column with a literal is typed as before, and so is a literal past 32 bits. No other database changes
action: Read the subtype again for such a column wherever you store or switch on it
---
