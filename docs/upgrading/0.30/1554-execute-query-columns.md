---
section: clients
breaking: no
situation: An MCP client that reads `execute_query` answers
before: a column's type, label, format and timezone are only in `_meta.schema`
after: `_columns` beside `rows` lists them for each column, a timestamp's `timezone` as `UTC` when none is set and absent only when it is not known; an answer over the result size budget leaves it out before it drops a row, so no answer has fewer rows
action: none; ignore `_columns` or read it instead of decoding `_meta.schema`
---
