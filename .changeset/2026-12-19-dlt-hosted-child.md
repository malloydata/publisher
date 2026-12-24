---
"@malloy-publisher/server": patch
---

Publisher has the pieces to run a dlt source in a child process, and nothing uses them yet

Two new settings, each a variable and a flag only and never read from the config file (startup refuses a key there): `dlt.command`, the argv of the child (unset, a run would fail) and `dlt.workDir`, where a run keeps its files (default `<root>/publisher_data/.dlt`). A sync's `source` stays `builtin:<name>`, a source the child ships. Earlier docs said a file source (`<name>.py:<function>`) "arrives with the hosted dlt child"; it does not, and a write of one stays a 400.

The transport starts the child with its secrets as environment variables, over the contract in `docs/dlt-child-protocol.yaml`, refuses an event that holds a secret value, and masks one in the detail it writes to its debug log. Inside a pod, `dist/dlt_relay.mjs` is the child Publisher starts: it forwards the request and the cancel to the `-dlt` image's supervisor over a shared socket.

The Dockerfile's `dlt` target builds the image that child runs in: Python, the pinned `dlt` and `pyarrow`, and the `dlt-sync` skill's `dlt_sync.py`, described under "The dlt child image" in `docs/deployment.md`. CI builds, scans and smoke-tests it. No release publishes it yet, since nothing uses it.
