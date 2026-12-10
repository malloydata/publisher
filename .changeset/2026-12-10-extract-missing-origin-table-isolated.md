---
"@malloy-publisher/server": patch
---

An extract whose origin table is missing no longer fails the whole package

**Who was affected:** a package with any `#(extract)` whose query reads a table its origin does not hold, or cannot read (a missing table, a missing column), with no generation bound at its address. Its query cannot compile against the origin, so there are no columns to stand in for its copy, and every file that reads its target failed to compile. One such file failed the whole publish or load: the publish answered 424 with `Error(s) compiling model … extract-origin-incompatible …`, no version was created, and every other extract and file in the package went unpublished with it.

**What changes:** the package publishes and loads, and only the files that read that target are unservable until the origin answers: the declaring file, a file that reads `<connection>.table('<name>')`, and every file that imports one of them. A query on such a file answers 424 with the file's compile error, which names the target, the finding and the read that failed (`credible.orders: extract-origin-incompatible: pg could not describe orders: …`). `/status` reports the package in `loadErrors` with `stale: true` and a line per file, `<file> is not served: …`, and the extract's own status reports it `refused` with its finding. Every other file serves, and every other extract builds and serves. An origin-state finding on an extract whose query does compile still refuses that extract alone, as before. See [docs/extracts.md](docs/extracts.md#findings).

**What to do:** nothing. Create the missing table, or fix the extract's query, and reload the package (a published version loads again when the server restarts).
