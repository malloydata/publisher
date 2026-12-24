---
section: clients
breaking: no
situation: An MCP client that reads `execute_query` answers
before: a column's type, label, format and timezone are only in `_meta.schema`
after: `_columns` beside `rows` lists them for each column, a timestamp's `timezone` as `UTC` when none is set and absent only when it is not known; it is in every answer and counts toward the result size budget, so an answer over the budget can return fewer rows than before, marked as before by `_rows_truncated`, `_total_rows`, `_returned_rows` and `warning`
action: none; ignore `_columns` or read it instead of decoding `_meta.schema`
---
