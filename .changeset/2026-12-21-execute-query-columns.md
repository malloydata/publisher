---
"@malloy-publisher/server": patch
---

`execute_query` says what each column is: `_columns`

An `execute_query` answer now carries `_columns` beside `rows`: one entry per column, in output order, with its `type`, and when they apply its numeric `subtype` (`integer`, `decimal`, `bigint`), `sql_type` (the database's own type, for a `sql_native` column), `timeframe` (the grain of a truncated date: `month`), `label`, `measure: true` for an aggregate, `format` (the display format the model or query declares, as re-serialized MOTLY: `currency`, `currency = usd0k`, `currency { scale = k decimals = 1 }`, `percent`, `number = "#,##0.0"`, `duration = minutes`), `timezone` (the zone a timestamp's wall clock reads in, from the query's `timezone:` or a nest's own; absent means UTC, or that the result does not say: a value an earlier stage of the query, or a nest of more than one stage, truncated) and a nest's or record's own `fields`.

Flat rows lose all of it: a date is a string, a bigint past 2^53 is a string, a revenue is a bare number, and a timestamp is UTC text with nothing saying which zone it reads in. The facts were already in `_meta.schema`, but as Malloy's schema and raw tag strings an agent had to decode. `_columns` is read from the result, adds no query, and `_meta` is unchanged. A column whose schema cannot be read is listed by name with only its bare schema kind as `type` (`type: "unknown"` when even that is unreadable) rather than failing the answer. `_columns` never costs an answer a row: an answer over the result size budget drops `_columns` first, then rows. Credible's `execute_query` does not carry `_columns` yet; everything else in the envelope keeps Credible's shape.
