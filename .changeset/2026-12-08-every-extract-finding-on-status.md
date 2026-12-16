---
"@malloy-publisher/server": patch
---

`/status` lists every finding of a refused extract

An extract's `/status` entry carried one `finding`, so an extract with several columns it cannot copy exactly showed only the first, and its author fixed one per publish. Each entry with a `finding` now also carries `findings`: every finding of that kind, `finding` first, one per column, each with its own `fix`. See [docs/extracts.md](docs/extracts.md).
