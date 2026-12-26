---
"@malloy-publisher/server": patch
---

A check of a published version's inputs reads a `.sql()` source over a managed database's own tables

In a package with an `#(extract)` into a managed database, on a server whose storage destination has another name than the managed connection, the check of such a source never finished: it kept the warning `load-check-incomplete`, and a dropped or retyped column went unseen until a query met it. The check now reads the source to its end ([#3295](https://github.com/malloydata/publisher/issues/3295)). There is nothing to do.
