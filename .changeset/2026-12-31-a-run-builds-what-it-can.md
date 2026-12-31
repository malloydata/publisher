---
"@malloy-publisher/server": minor
---

A run builds what it can, without the files that it cannot use

**[breaking] A model file that cannot be used no longer fails the whole run.** When a file did not compile, or read a table or a connection that was away, a materialization run could settle `FAILED` and build nothing. It now goes without that file, builds the others and settles `MANIFEST_FILE_READY`. The tables that the file already had stay in the manifest while its text is the same, so they answer again as soon as the file compiles. Before, a run dropped them.

**A run that left out every file with a stored table now settles `FAILED`** where it could settle `MANIFEST_FILE_READY` with an empty manifest. The manifest before it stays in force.

**What to do:** do not read `MANIFEST_FILE_READY` alone as "everything was built". Read the run's `failures` for sources, and the build plan's `omittedFiles`, `/status` or the server's log (`Not built: files that a run goes without`) for whole files. A client that waited for `FAILED` to notice a missing table must look there instead. See [Build a materialization](https://github.com/malloydata/publisher/blob/main/docs/materialization.md#build-a-materialization).
