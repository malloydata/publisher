---
"@malloy-publisher/server": patch
---

Watch mode keeps extracts serving across a reload and an edit to a data file

For a package you serve in watch mode (`--watch-env`):

- **A reload no longer takes extracts offline.** Before, a package reload (`?reload=true`,
  `reload_package`, or a save that recompiles the package) made every extract answer
  `409 EXTRACT_AWAITING_BUILD` until the next build, and sent every stored source back to its
  warehouse. The reloaded package now keeps the extract generations and stored tables the copy it
  replaced served. A table whose definition the edit changed is still left unbound until a build.
- **An edit to an in-package data file no longer takes extracts offline after every build.** An
  extract that reads a file in the package, such as `duckdb.table('data/orders.csv')`, names its
  table by the file's content. Before, editing the file in a package that also stores a source
  left the extract answering `409 EXTRACT_AWAITING_BUILD` after every build, until a manual reload.
  The file is now read once per package load, so builds and serving always agree on the table. In
  the environment watch mode reloads, saving the file reloads the package: its extracts wait for
  the next build, which reads the new content. In the other environments `--watch-env` mounts in
  place, the edit takes effect at the next package reload.
