---
"@malloy-publisher/server": patch
---

A joined query-shaped source's own stages are judged before a stored table answers

A query answered from a stored table that joins a query-shaped source that is not stored runs that source's query when the table is read. The check of what a result orders and groups by now judges that query's stages (its `group_by:`, its ordering and its conditions) as it judges any other stage; before, it judged none of them. Answers do not change: such a query whose joined stages group, order or compare a string is now answered live, which costs more warehouse compute, unless the joined source's base is itself stored and its table compares those strings as the base does. See [docs/upgrading-to-0.26.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.26.md).
