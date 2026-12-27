# load

## Purpose

Runs the CPU-bound bulk of a package load in `worker_threads` workers, so a
large compile never holds the main event loop long enough to fail the
liveness probe. The worker reads the package manifest, compiles every
`.malloy` and `.malloynb`, derives the build plan, and returns a
structured-clonable result the main thread hydrates into a live `Package`.
It also compiles a served copy's re-rooted files when a worker is idle.

The pool is required: there is no in-process fallback, and
`packageLoad.workers` must be at least 1. A pool failure rejects the load,
which `Package.loadViaWorker` rewraps as a 503.

What it does not do: hold any native connection. Connections, schema fetches
and non-file URL reads are proxied back to the main thread, because DuckDB
cannot be loaded into a second isolate of one process. Turning the result
into a `Package` is [`../package.ts`](../package.ts). Nor does a load or its
schema cache decide whether a stored table still serves a source
([`docs/design/bindings.md`](../../../../../../docs/design/bindings.md)).

## Interface

**Public files:** `package_load_pool.ts` and `package_load_worker.ts`.

[`package_load_pool.ts`](./package_load_pool.ts) (`MODULE_PUBLIC`, lint R21):

- `getPackageLoadPool()` → `PackageLoadPool`, with `loadPackage(job)`,
  `compileServedCopy(...)`, `makeSaves(...)`, `oneJobAtATime()` (for when the server
  is ready: whatever `packageLoad.workers` says, one job runs from then on, and the
  other workers stop), `stopIdleWorkers()` (the memory governor's release
  pass, through `currentPackageLoadPool()`) and `shutdown()`. Called by `../package.ts`,
  `service/compile/compile_source.ts`, `service/server_root/health.ts`
  (a lazy import), `boot/main_server.ts` and `boot/load_and_exit.ts`.
  `service/environment/environment.ts` reads only
  `getPackageLoadWorkerCount()`.
- `getPackageLoadWorkerCount()`, `getPackageLoadSchemaCacheBytes()`: the
  configured pool size and schema cache bound.

Inside `service/package/`, `model.ts`, `package.ts` and
`package_load_gates.ts` also read [`protocol.ts`](./protocol.ts),
[`protocol_decode.ts`](./protocol_decode.ts),
[`served_copy_compile.ts`](./served_copy_compile.ts) and
[`job_files.ts`](./job_files.ts). `service/model/model_runtime.ts` reads
[`notebook_cell_wire.ts`](./notebook_cell_wire.ts), a leaf kept apart so it
need not import the whole protocol.

[`package_metadata.ts`](./package_metadata.ts) reads the package manifest, for the
worker and for `Package.listVersion`.

[`package_load_worker.ts`](./package_load_worker.ts) exports
`startPackageLoadWorker(runSavesJob)`. Only the entry of a worker thread,
[`boot/package_load_worker.ts`](../../../boot/package_load_worker.ts), calls it:
the job that makes saves ([`compile/saves/`](../../compile/saves/README.md)) is
handed in there, since it reads the modules a load is made of. `build.ts` bundles
that entry as `dist/package_load_worker.mjs`, beside `server.mjs`.

## Domain model

- **Protocol** ([`protocol.ts`](./protocol.ts)). `PACKAGE_LOAD_PROTOCOL_VERSION`,
  and the messages each way: `LoadPackageRequest` / `LoadPackageResult` or
  `LoadPackageError`, `CompileServedCopyRequest` / `CompileServedCopyResult`,
  `MakeSavesRequest` / `MakeSavesResult` and `ReadInputsRequest` (what they hold is the maker's own),
  the proxy requests (connection metadata, schema fetches, URL reads), and
  worker log, plan-findings and unhandled-rejection messages. A
  `SerializedModel` carries one model's `modelDef` and any per-model
  compile error in-band. Messages are structured-cloned, which keeps
  internal aliasing; `#(authorize)` enforcement depends on it.
- **Jobs** ([`package_load_pool.ts`](./package_load_pool.ts)). A
  `LoadPackageJob` or `CompileServedCopyJob`, its cutoff, and the
  `LoadPackageOutcome` the main thread gets back.
- **Load refusal** ([`load_refusal.ts`](./load_refusal.ts)). A load the
  package's invalid annotations refuse, decided in the worker so the main
  thread never hydrates a package only to refuse it. Its text matches the
  main thread's load gate.
- **Binding check** ([`run_binding_check.ts`](./run_binding_check.ts)). The
  job that holds a version's inputs to its contract. A load returns what each
  input is bound to (`reads`); the job reads those on the main thread and
  compiles no model, so it holds no worker.
- **Binding check reads** ([`check_reads.ts`](./check_reads.ts),
  [`answered_elsewhere.ts`](./answered_elsewhere.ts)). The read bounds of the
  input binding check: what a read cut short by the deadline leaves unknown,
  and tables a connection answered at another path. See
  [`docs/inputs.md`](../../../../../../docs/inputs.md).
- **Served content sha** ([`served_content_sha.ts`](./served_content_sha.ts)).
  The sha of what a package serves, from the texts the load read.

## Architecture

- **Pool** ([`package_load_pool.ts`](./package_load_pool.ts), main thread).
  Spawns workers lazily up to `packageLoad.workers` and gives each one job
  at a time, after its `ready` handshake; extra jobs queue. A worker's proxy
  RPCs are routed by `jobId` to that job's live `MalloyConfig`. A worker
  that fails to spawn or exits mid-job fails its jobs and is pruned. A job
  past its limit terminates its worker. A served copy's compile takes only a
  ready, idle worker with nothing queued, and otherwise compiles inline. On
  a refreshing load, [`schema_refetch.ts`](./schema_refetch.ts) drops and
  refetches each cached schema, sharing refetches between overlapping loads.
- **Worker** ([`package_load_worker.ts`](./package_load_worker.ts)). Runs
  only the Malloy compiler. [`job_files.ts`](./job_files.ts) shares one store
  of translations across a load's models, so a file another imports is
  translated once, and orders compiles by imports.
  [`schema_cache.ts`](./schema_cache.ts) is a byte-bounded LRU of the schemas
  fetched through the main thread. [`rpc_wait_accountant.ts`](./rpc_wait_accountant.ts)
  measures schema-fetch wait per job, so compile time can be reported net of
  it. [`worker_log.ts`](./worker_log.ts) turns a log entry into plain data
  for the main thread.
- **Boundary checks.** [`error_wire.ts`](./error_wire.ts) flattens an error
  for `postMessage` both ways, keeping its class as flags.
  [`protocol_decode.ts`](./protocol_decode.ts) checks a result's envelope on
  arrival (never the IR inside it) and throws `PackageLoadProtocolError` on
  a version mismatch or malformed payload.
- **Served copy** ([`served_copy_compile.ts`](./served_copy_compile.ts)).
  Writes the re-rooted files, has a worker compile them, and hydrates the
  `modelDef` over the copy's own connections.
- **Persistence.** None. Locks: none; the caller holds whatever package or
  version lock the load needs.

## Where to start reading

1. [`protocol.ts`](./protocol.ts): the header and the message types.
2. [`package_load_pool.ts`](./package_load_pool.ts): the header, then
   `PackageLoadPool.loadPackage`.
3. [`package_load_worker.ts`](./package_load_worker.ts).
4. [`job_files.ts`](./job_files.ts).
