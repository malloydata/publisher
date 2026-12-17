---
"@malloy-publisher/server": patch
---

An incremental source's number watermark keeps every digit, and a source whose SQL ends in a comment refreshes

**[fix] A number watermark past 2^53 or with more digits than a double holds bounds the exact rows.** An incremental source's watermark range was read, compared and written through a JS `Number`, so a BIGINT past 9007199254740991, or a DECIMAL with more significant digits than a double holds, moved by a value: `9007199254740995` became `…996`. A delta could then skip a row at its lower bound or take one past the boundary it recorded. The boundary is now read both as the driver's value and as the warehouse's text, and whichever is exact for the column is kept (the text for an integer or decimal, the double for a float), then compared and rendered exactly. On BigQuery a bound a bare literal cannot carry (an integer past INT64, or a decimal with more digits than a FLOAT64 holds) is spelled `NUMERIC '…'` or `BIGNUMERIC '…'`.

**[fix] A source whose SQL ends in a `--` comment refreshes with a delta.** The delta and the watermark probe wrapped the source's SQL in parentheses by hand, so a trailing comment swallowed the closing one and the refresh failed. They now use the wrapper the other build statements use.

**What to do:** if an incremental source has a number watermark whose values pass 2^53 or carry many digits, rebuild it once in full (`reseed`) so its table holds every row.
