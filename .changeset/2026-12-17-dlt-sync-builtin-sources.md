---
"@malloy-publisher/skills": patch
---

The `dlt-sync` skill ships two built-in sources and a `manifest` command

`url` reads one file over `https` and `rest_api` reads one JSON API request. They run under `sync`, the child a Publisher host will start, which speaks protocol 3 and runs only `builtin:<name>`, no longer a file source. Nothing in Publisher starts it yet. `check` and `run` still take your own `<file.py>:<source>`, and `dlt_sync.py manifest` prints what each built-in takes.

In `check` and `run`, a 403 or 404 from a source is `source-inaccessible` rather than `source-error` (a rate limit stays `source-error`), an address the network guard refuses is `source-address-refused` rather than `source-error`, more forms of a secret are masked in the output, a pandas `NaT` fails `type-mismatch`, and dlt plugins are not loaded. In a column declared `string`, a boolean is `true` or `false` (it was `True` or `False`) and a decimal is plain digits, `1000` and not `1E+3`. Rows already loaded keep the old text, so a table can hold both until you `reset` the sync and `run` it again. `check` refuses a field name with a double underscore, such as `user__id`, which it showed as NULL. Both refuse a `--type` for a column whose name holds `__` or ends in `_`, and `run` refuses one for the cursor that is not the type the table already has (`number` is ignored there). `uv run` installs `requests`, `openpyxl` and `defusedxml` too.
