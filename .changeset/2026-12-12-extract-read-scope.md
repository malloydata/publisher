---
"@malloy-publisher/server": minor
---

Model text reads only its own extracts, and those of a package it lists in reads

**[breaking] A model no longer reads another package's extract, a stored table in a storage destination's schema, or any table at a version its package does not bind.** Such a read, by physical name in a `.table()` path, a `.sql()` source or a `sql_*` expression, applied none of the owning package's gates, so a package author could serve another package's gated rows to their own callers. It is now refused with `extract-read-out-of-scope`: a `.table()` fails the load, a `.sql()` its compile, and a `sql_*` expression each statement, so a caller of such a source gets the 400, never the rows. On a managed connection the package declares no extract into, any read of a destination's schema fails the load. Raw SQL routes are unchanged: who may call them is the gateway's to decide.

**[feature] publisher.json `reads`.** `"reads": ["orders"]` names packages in the same environment whose extracts this package's model text may read by physical name, on a connection it extracts into: the generation that package's binding serves, at its bound snapshot, as that package's own readers read it. A listed read still warns `physical-table-read-by-name`. Anything but a list of package names fails the load.

**What to do:** read another package's data through that package's model, or list the package in `reads` when your callers may see every row of its extracts. See [docs/extracts.md](docs/extracts.md#reading-another-packages-extract) and [docs/upgrading-to-0.26.md](docs/upgrading-to-0.26.md).
