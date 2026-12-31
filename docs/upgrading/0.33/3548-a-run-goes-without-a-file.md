---
section: clients
breaking: yes
situation: A host, script or alert that reads a materialization run's status, or only its `failures`, over a package with a model file that cannot be used
before: where a file read a table or a connection that was away, the whole run could end `FAILED`. Where a file did not compile, it was left out with no word in the run
after: the run builds the other files and ends `MANIFEST_FILE_READY`. Its `metadata.omittedFiles` lists each file it went without, with `retryable`. It ends `FAILED` only when nothing else is built or kept. `malloy-pub materialize --wait` exits 1 and names the files
action: read `metadata.omittedFiles` beside `failures` before you take a run as complete. Run it again for an entry with `retryable` `true` once what it reads is back
check: Search hosts and scripts for code that takes `MANIFEST_FILE_READY`, or an empty `failures`, as "everything was built".
rollback: 0.32.x answers one more key in the `metadata` of a run that 0.33.0 wrote, `tableOwners`: which file declares each table. It reads nothing from it, and it is safe to ignore.
---
