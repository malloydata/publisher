---
"@malloy-publisher/server": patch
---

A database that refuses every session stops a load after four reads, not four per table

When a database refused a load's schema read at once for want of sessions (Postgres "too many clients", a pooler's session limit), each of a model file's tables was still read, and each read again three more times, before the load stopped with its `database_busy` 503: a file with 40 tables made 160 connection attempts against a database already out of sessions. A read refused at once now stops that pass at the refused table, and the retries go on from it, so a database that keeps refusing is asked four times in all. A table still gets its own four reads when the database comes back between them.
