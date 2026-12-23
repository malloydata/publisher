---
section: clients
breaking: no
situation: An MCP client that reads `execute_query` answers
before: a column's type, label, format and timezone are only in `_meta.schema`
after: `_columns` beside `rows` lists them for each column; it counts against the result size budget, so an answer cut to fit can keep a few rows fewer
action: none; ignore `_columns` or read it instead of decoding `_meta.schema`
---
