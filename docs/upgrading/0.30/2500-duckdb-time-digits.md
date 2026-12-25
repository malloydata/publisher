---
section: authors
breaking: yes
situation: A DuckDB source over a Parquet file with nanosecond UTC timestamps or times
before: DuckDB 1.5.5 cuts a value to the microsecond as it reads it
after: The source answers, in a version published before the upgrade too (but one that reads a nanosecond time through a view or a table of a connection answers 409 `SOURCE_REFUSED` until you publish a new version), and `.day` and `.hour` are the same. DuckDB 2.0.1 keeps the digits past the microsecond, though a timestamp in a result does not show them. So where a file has such digits, a `where:` or an access rule can let more rows through: `t > @2024-03-05 01:02:03.456789` and `t != @2024-03-05 01:02:03.456789` are now true of `01:02:03.456789123`, and so are `t::string != '2024-03-05 01:02:03.456789+00'`, as the text has all the digits, and `clock != '03:04:05'` of a time with such digits. Two values that were equal can differ, so `count(t)`, a `group_by: t`, a join on `t` or `t = @2024-03-05 01:02:03.456789` can answer something else, and so can the day of a value within a microsecond of midnight before 1970
action: Files written by pandas or Arrow from millisecond or microsecond data have no such digits, and need nothing. For any other file, check first each `where:` and access rule that compares such a column with `>`, `!=` or as text, before you upgrade. Then write the file in microseconds (pyarrow `coerce_timestamps='us'`, pandas `t.dt.floor('us')`), or use `t.second` or a coarser unit to filter, group and compare
---
