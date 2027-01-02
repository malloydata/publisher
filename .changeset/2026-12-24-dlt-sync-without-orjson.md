---
"@malloy-publisher/skills": patch
---

The `dlt-sync` skill runs on dlt 1.34.0, which writes rows with `meteorjson` in place of `orjson`; `orjson` can overrun its buffer on nested arrays from a source (CVE-2026-120506)

`uv run` picks the new version up from the script's lock. If you run the script under your own Python, install `dlt==1.34.0` there: `check`, `run` and `sync` now refuse a dlt older than 1.34, which still uses `orjson`.
