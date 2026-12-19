---
"@malloy-publisher/server": patch
---

Publisher can run a sync's dlt source in a child process, and a release ships the `-dlt` image that child runs in

Four new launch settings (variable and flag only; `sync.sourcesDir` is never read from the config file): `sync.command`, the argv of the child (unset, a run fails); `sync.workDir`, where a run keeps its files (default `<root>/publisher_data/.sync`); `sync.sourcesDir`, the operator-installed directory a sync's `<name>.py:<function>` source is read from; and `sync.stagingMaxBytes`, the most a run may stage (default 20 GiB). A sync's `source` may now be `<name>.py:<function>` as well as `builtin:<name>`; a write is judged by that shape alone, so a server with no `sync.sourcesDir` accepts one, and a run whose file is missing, or with no `sync.sourcesDir`, fails `ingest-source-unavailable` with a message that says which.

A run starts the child with its secrets as environment variables, over the contract in `docs/dlt-child-protocol.yaml`, and redacts every secret value from what the child reports. Inside a pod, `dist/dlt_relay.mjs` is the child Publisher starts: it forwards the request and the cancel to the `-dlt` image's supervisor over a shared socket. Nothing builds a stream through the child yet.

`ms2data/malloy-publisher:<version>-dlt` is published beside the plain image, signed like it. It holds Python, the pinned `dlt` and `pyarrow`, and the `dlt-sync` skill's `dlt_sync.py`, described under "The dlt child image" in `docs/deployment.md`.

A process with `sync.command` set may hold `PUBLISHER_ADMIN_CATALOG_DATABASE` as a `role: build` runner, or with `adminApiEnabled: false`, since a sync's commit goes through it; without `sync.command` both are still refused. That credential reaches every catalog in its database (`docs/security-posture.md`, known gap 10).
