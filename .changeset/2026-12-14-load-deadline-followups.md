---
"@malloy-publisher/server": patch
---

Package-load deadline follow-ups: four edge cases, and an exact 504

Four edge cases of the package-load deadline are fixed. None changes what a request answers.

- **A failed object no longer waits for its siblings.** A GCS or S3 prefix fetch answers one object's failure at once. Its sibling downloads are aborted, or stop being waited on, and their file writes still settle before the staging tree is removed. Before, the failure waited out the slowest transfer, and so did every later location of a configured mount.
- **A rebind that compiles nothing has a deadline.** A manifest rebind over the tables the models already compile over is now bounded by `packageLoad.timeoutMs`, counted from its own start. Before, it took no worker, so nothing started its clock.
- **A cancelled reload keeps the old extract binding.** An in-place reload adopts its compile's extract binding only when it installs the models compiled under it. A manifest rebind cancelled after its compile keeps the binding the served models were compiled under.
- **A cancelled reload keeps the old copy's retry.** A reload's replacement copy changes the package's manifest-bind retry record only once it is accepted. A cancelled reload no longer leaves the old copy serving `bind_failed` with no retry.

**A cold version's `504 PACKAGE_LOAD_TIMEOUT` is now exact.** A published version's first load can store its captured input contract and then be refused by the deadline. Its message now says that contract stays, where it used to say nothing was committed.
