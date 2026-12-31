---
"@malloy-publisher/server": patch
---

A new version of a package no longer reads every `#(index)` dimension again

The values that `get_context` searches are stored, and reused until they are due. They were found by a key that held the folder of the package's version, so that a version with other data files never got the values of the one before. But each publish then read all of them again, also when only a doc had changed.

The key now holds what the folder stood for. A source over a database is found by its definition alone. A source that reads the package's own `duckdb` connection is found by its definition and a digest of the version's files that are not model text, so a changed data file is still read again. The folder stays in the key where that digest is not known (a watched package, a version whose files are too many or were not listed at its publish), and for a source that may read a file the digest leaves out: one that names its files with a wildcard, or reads a file under a dot name, `publisher.json` or a model file as data.

A publish therefore no longer refreshes the values of a source over a database. They are read again when they are due: by the `freshness.window` of the `#(index)` or of the package, by its schedule, or after 24 hours. For newer values sooner, set a shorter `freshness.window`.

Upgrade cost: the first build of a package's search index after the upgrade reads its `#(index)` dimensions once more.
