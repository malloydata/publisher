---
"@malloy-publisher/server": patch
---

The `publisher_packages` description says what each state counts

**[change]** `serving` counts each unversioned package copy plus each loaded published version; `failed` counts
packages whose load failed; `stale` counts packages serving an older model than their files, which also count as
serving. Only the description text changes; [docs/configuration.md](docs/configuration.md) quotes it (#2752).
