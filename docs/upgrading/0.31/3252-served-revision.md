---
section: clients
breaking: yes
situation: `servedRevision`, on `GET …/packages/{pkg}/status`, in a `?reload=true` answer and in the answer of `reload_package`
before: a new random value at each load
after: worked out from what the package serves. It changes with its files, the schemas it was compiled against, its bound tables, and an upgrade that compiles it again; it is equal after a restart, and after a reload that changed nothing. It is absent before a version's first compile
action: compare it for equality only, and do not wait for a new value to learn that a reload ended; the reload's own answer says so, and `status.loading` while it runs
check: Find clients that poll `servedRevision` until it changes.
---
