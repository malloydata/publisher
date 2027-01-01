---
"@malloy-publisher/server": patch
---

The admin API's table reads answer the ownership mark of the build that wrote a table

`get-table`, `list-tables` and `list-catalog-tables` of the admin API have a new optional field, `ownedBy`: the mark a materialization build left on the table, whole, such as `malloy-publisher:table owner=prod%2Forders table=sales.stage.orders_daily`. It names the environment and the package that built the table. It is absent when the table carries no mark. The rule is the comment's start: any comment that starts as a mark does, with `malloy-publisher:table`, is answered whole, whoever wrote it, and no other comment is; one longer than 4096 bytes is left out, never cut. The answer of a table PUT, which reads the table after the write, can carry it too. A list costs the same with it. Keep the value as one text and do not take it apart, since a later release may add fields. See [DuckLake](https://github.com/malloydata/publisher/blob/main/docs/ducklake.md#managing-ducklake-catalogs-the-admin-api).
