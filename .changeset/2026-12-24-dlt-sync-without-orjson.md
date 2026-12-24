---
"@malloy-publisher/skills": patch
---

The `dlt-sync` skill runs dlt on `meteorjson` in place of `orjson`, which can overrun its buffer on nested arrays from a source (CVE-2026-120506)

No fixed `orjson` is released. `meteorjson` is its patched fork, and `meteorjson-orjson` makes dlt's `import orjson` load it, so rows are written as before. `uv run` picks both up from the script's lock. If you run the script under your own Python, install `meteorjson[orjson]==3.13.0` there: `check` and `run` now refuse to start without it.
