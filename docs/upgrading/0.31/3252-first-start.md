---
section: operators
breaking: yes
situation: The first start on 0.31.0 of a server that holds many package versions
before: the server is ready before its versions are compiled, and each compiles at its first request
after: the server is ready once every version is compiled and saved to disk, `packageLoad.workers` at a time, which is 1 by default. Archived versions are not compiled. A later start on the same disk reads what was saved; a start on an empty disk, or after an upgrade that changes the form of what is saved, compiles all of them again
action: raise the time your platform allows for a start. To shorten the first one, raise `packageLoad.workers` for it, up to the number of cores; with large packages, allow about 1,050 MiB of memory for each further worker
check: Count the versions that each server holds, and look at the start limit of your platform.
---
