---
section: operators
breaking: yes
situation: A package that is served with no version, as in watch mode, and a connection whose settings now send one of its table names to another table
before: a reload of the package reads the table that the name leads to now
after: what reads the table answers 409 `SOURCE_REFUSED` with `load-table-resolves-elsewhere`, and `/status` lists the package under `loadErrors` with `stale: true`. A build of it fails in the same way. The rest of the package answers
action: set the connection back, and the package answers again with no reload. Or reload the package, which then reads the table that the name leads to now. See [When a connection no longer fits a version](../../inputs.md#when-a-connection-no-longer-fits-a-version)
---
