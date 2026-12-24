---
"@malloy-publisher/server": patch
---

Raw SQL on a DuckDB connection can no longer change DuckDB's parser

**[breaking] A package whose model calls `enable_peg_parser` or `disable_peg_parser` in raw SQL no longer loads.** Before you upgrade a server, run `--check --config <file>` with the new version: it names each package, file and function. The load error names the file and the function too.

These two DuckDB functions change the parser for every query on the connection's DuckDB instance. Raw SQL you send (`sqlQuery`, `/compile`) that names one answers with an error too.

**What to do:** remove the call. Queries run with DuckDB's default parser, as before.
