---
"@malloy-publisher/server": patch
---

Publisher has the pieces to run a sync's dlt source in a child process, and nothing uses them yet

Four new settings, each a variable and a flag only and never read from the config file (startup refuses a key there): `sync.command`, the argv of the child (unset, a run would fail); `sync.workDir`, where a run keeps its files (default `<root>/publisher_data/.sync`); `sync.sourcesDir`, the operator-installed directory a sync's `<name>.py:<function>` source is read from; and `sync.stagingMaxBytes`, the most a run may stage (default 20 GiB). A sync's `source` may now be `<name>.py:<function>` as well as `builtin:<name>`; a write is judged by that shape alone, so a server with no `sync.sourcesDir` accepts one, and a run of a file source whose file is missing, or with no `sync.sourcesDir`, would fail `ingest-source-unavailable` with a message that says which.

The transport starts the child with a sync's secrets as environment variables, over the contract in `docs/dlt-child-protocol.yaml`, and redacts every secret value from what the child reports. Inside a pod, `dist/dlt_relay.mjs` is the child Publisher starts: it forwards the request and the cancel to the `-dlt` image's supervisor over a shared socket. Nothing builds a stream through the child yet, so no run starts one.

`POST` and `PATCH /environments` (and the v1 spec's environment writes) take `?dryRun=true`: the request runs the checks the write runs, in the code the write runs them in, and writes nothing (no package is downloaded or installed), and answers 200 with the environment as the write would leave it, secrets withheld. A refused sync answers 400 `SYNC_INVALID`, with `sync: {name, field}` naming the sync and the field at fault (`field` is `source` or `settings.<key>`, say); it never carries a secret, its key or a settings value.

The Dockerfile's `dlt` target builds the image that child runs in: Python, the pinned `dlt` and `pyarrow`, and the `dlt-sync` skill's `dlt_sync.py`, described under "The dlt child image" in `docs/deployment.md`. CI builds, scans and smoke-tests it, but no release publishes it yet.
