---
"@malloy-publisher/server": patch
---

`GET /status` no longer takes long on a server with many packages

Since 0.31.0, each poll compared the columns of every table that a published version reads with the version's contract again, several times. They are now compared once, and again only when something they depend on changes: a check of the table, an edit of its connection or a new version. This also makes `get_status` and `/metrics` faster, and lightens the check before a query. What they answer is unchanged.

Also in 0.32.9.
