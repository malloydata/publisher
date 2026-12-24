---
"@malloy-publisher/server": patch
---

Raw SQL on a DuckDB connection can no longer change DuckDB's parser

**[breaking] A package with a source whose raw SQL calls `enable_peg_parser` or `disable_peg_parser` no longer loads.** The load error names the file and the function. Before you upgrade a server, search your models for the two names, and run `--check --config <file>` with the new version: it lists each package that does not load.

These two DuckDB functions change the parser for every query on the connection's DuckDB instance. Any other raw SQL that names one, in a model or in SQL you send, answers with an error when it runs.

**What to do:** remove the call. Queries run with DuckDB's default parser, as before.

0.27.5 is a one-time release for users who cannot leave 0.27 yet. This line gets no other fix, and the current release is the one to use.
