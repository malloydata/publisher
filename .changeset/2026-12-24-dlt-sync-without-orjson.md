---
"@malloy-publisher/skills": patch
---

The `dlt-sync` skill no longer installs or uses `orjson`, which can overrun its memory on nested arrays from a source (CVE-2026-120506)

No fixed `orjson` is released, so dlt now writes rows with `simplejson`, also where `orjson` is already installed. Loaded values are the same, with two exceptions: a small float inside a nested value may be written `1e-07` where it was `1e-7`, and an integer over 64 bits inside a nested value now loads where it failed. Staging many rows with nested values takes longer.

If you install `requirements.lock.txt` yourself, add `--no-deps`: `uv pip install --require-hashes --no-deps -r requirements.lock.txt`.
