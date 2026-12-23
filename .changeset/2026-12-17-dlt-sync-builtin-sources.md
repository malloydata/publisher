---
"@malloy-publisher/skills": patch
---

The `dlt-sync` skill ships two built-in sources and a `manifest` command

`url` reads one file over `https` and `rest_api` reads one JSON API request. They run under `sync`, the child a Publisher host will start, which speaks protocol 3 and runs only `builtin:<name>`, no longer a file source. Nothing in Publisher starts it yet. `check` and `run` still take your own `<file.py>:<source>`, and `dlt_sync.py manifest` prints what each built-in takes.

In `check` and `run`, a 403 or 404 from a source is `source-inaccessible` rather than `source-error` (a rate limit stays `source-error`), an address the network guard refuses is `source-address-refused` rather than `source-error`, more forms of a secret are masked in the output, a pandas `NaT` fails `type-mismatch`, and dlt plugins are not loaded. `uv run` installs `requests`, `openpyxl` and `defusedxml` too.
