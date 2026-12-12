---
"@malloy-publisher/server": patch
---

An extract answers a `timezone:` query in the zone it was built in

A query that sets `timezone:` and reads a truncation an extract's copy holds was refused whatever the zone. A query whose every `timezone:` is the copy's build zone (the extract query's own, `'UTC'` when it sets none, spelled the same way) is now answered from the copy, since every truncation it reads was computed there. Any other zone is still refused with `EXTRACT_TIMEZONE_REFUSED`. See [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md#the-extract_-errors).
