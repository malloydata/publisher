---
"@malloy-publisher/server": patch
---

Two copies of a package can open its DuckDB sandbox at the same moment

When two loaded copies of one package version opened its DuckDB sandbox within a few milliseconds of each other (two copies of one version, from a bind or an input re-check beside a first query), one of them could fail with `Cannot change configuration option "lock_configuration" - the configuration has been locked`, and a copy already serving could keep failing its `duckdb` queries until it was reloaded. A no-file sandbox now opens once per share key: the second copy waits for the first to finish opening and joins it, as a copy of a file-backed package already did. A sandbox is also checked after its setup, and a connection whose setup is incomplete is refused. The same wait covers a DuckLake or MotherDuck connection.
