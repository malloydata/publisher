---
section: operators
breaking: yes
situation: The first start on 0.31.0 of a server that holds many package versions
before: the server is ready before its versions are compiled, and each compiles at its first request
after: the server is ready once every version is compiled and saved to disk, `packageLoad.workers` at a time, which is 1 by default. For a version that has no input contract yet, it first reads the columns of its tables. With many versions or large packages this takes minutes: 60 medium packages with stored tables, one at a time, took about 80 seconds on a fast laptop; a small server takes several times as long. A database that opens and then answers no read is waited for once, for half of `packageLoad.jobTimeoutMs`, 1 minute by default; the other versions that read it are tried after the server is ready. While it answers other reads, a slow table keeps only its own version waiting. A start that is stopped before it is ready keeps every version that it had finished, and the next one goes on from there. Archived versions are not compiled. A later start on the same disk reads what was saved; a start on an empty disk, or after an upgrade that changes the form of what is saved, compiles all of them again
action: raise the time your platform allows for a start: the startup probe of a host must allow for these minutes, or it restarts the server again and again. To shorten the first one, raise `packageLoad.workers` for it, up to the number of cores; with large packages, allow about 1,050 MiB of memory for each further worker
check: Count the versions that each server holds, and look at the start limit of your platform.
---
