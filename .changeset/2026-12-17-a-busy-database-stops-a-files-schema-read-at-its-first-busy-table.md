---
"@malloy-publisher/server": patch
---

A busy database stops a model file's schema read at its first busy table

When a load's database had no free session, a model file's tables on that connection were each still read, one session wait apiece, before the load stopped with its `database_busy` 503, so a file with 40 tables could hold a load worker for 20 minutes. A file's tables are now read one at a time, and the read stops at the first table the database answers busy: the load stops with the same 503 after one wait. A table read before then keeps its schema, and a table the database refused at once is still read again, up to three times, before the load is called busy.
