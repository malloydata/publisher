# inputs

## Purpose

A published version's **inputs**: every table, `virtual()` handle and
`.sql()` source it reads. Each is held to an **input contract** stored with
the version, checked against the live database by the **binding check**,
and, when the check fails, bound to the **refusal provider**. Only the
sources that read a broken input then answer `409 SOURCE_REFUSED`; the rest
of the version keeps serving. The contract is
[`docs/inputs.md`](../../../../../docs/inputs.md) (§2 contracts, §3
resolution and the binding record, §4 the binding check, §5 refusal). In
the server's domain model the inputs are part of a version slot's state
([server-domain.md §1.5](../../../../../docs/design/server-domain.md#15-the-versionslots-runtime-state-and-the-binding)).

In code, "binding" here means a handle's verdict, not a materialization
binding. The rule both follow is
[`docs/design/bindings.md`](../../../../../docs/design/bindings.md).

What it does not do:

- Hold the per-version state. Verdicts, applied binding records and
  re-checks live on the version slot (`VersionSlot.inputs`,
  `environment/version_slot.ts`), written by `environment/environment.ts`.
- Persist contracts or checks. The store keeps them in `version_contracts`
  and `version_input_checks` through `storage/`'s `VersionContractStore`; a host may instead keep one at a
  `contractLocation` that this directory only reads.
- Run the check. `package/load/run_binding_check.ts` does, as a job that
  compiles no model, and `environment/environment.ts` starts it; this
  directory supplies the comparisons.
- Decide who owns a version's verdicts. That is the version owner's
  `inputAuthority` (`versions/version_owner.ts`).

## Interface

**Public files:** `binding_check.ts`, `capture.ts`, `capture_requests.ts`, `check_file.ts`, `check_state.ts`,
`contract.ts`, `contract_config.ts`, `duckdb_contract_types.ts`,
`duckdb_release_reads.ts`, `read_inputs.ts`, `release.ts`, `schema_reader.ts`, `schema_source.ts`, `uncached_schema_read.ts`
and `untyped_reads.ts`.

The other outside imports below are ratchet entries in
`MODULE_PUBLIC_ALLOWLIST`.

- [`contract.ts`](./contract.ts): `VersionContract`, `InputContract`,
  `buildContract`, `decodeContract`, `contractForms`, `contractsMalloyText`.
  Used by `environment/`, `package/` (including `load/`) and
  `controller/version.controller.ts`.
- [`binding_check.ts`](./binding_check.ts): `checkInferred`,
  `checkReadInput`, the `LoadFinding` constructors, `inputCheckMode`. Used by
  `package/` (including `load/`), `environment/`, `query/model_serving.ts`,
  `extracts/extract_binding.ts`, `controller/package.controller.ts` and
  `errors.ts` (the `LoadFinding` type).
- [`refusal.ts`](./refusal.ts): `verdictsOf`, `refusalOf`,
  `refusedSourcesOf`. `refusalOf` is the hook `query/model_serving.ts`
  calls before a query runs; `package/package.ts` computes verdicts.
- [`verdict.ts`](./verdict.ts): `InputVerdict`, `BindingReason`,
  `InputCheckState`, `coverVerdict`, `refusesAnyNew`. Used by
  `environment/` (including `version_slot.ts`), `package/` and
  `extracts/extract_binding.ts`.
- [`check_state.ts`](./check_state.ts): `encodeCheckState`,
  `decodeCheckState`, a version's last check as the store keeps it. Used by
  `environment/` and `package/package.ts`.
- [`binding_record.ts`](./binding_record.ts): `parseBindingRecord`,
  `recordVerdicts`. Used by `controller/` (package and version),
  `environment/`, and `versions/version_service.ts` (the type).
- [`contract_location.ts`](./contract_location.ts): allowed locations and
  `readContractLocation`. Used by `controller/`, `routes/` and
  `environment/`.
- [`contract_schemas.ts`](./contract_schemas.ts), [`release.ts`](./release.ts):
  used by `package/load/package_load_worker.ts`.
- [`check_file.ts`](./check_file.ts): `checkFileOf`, used by
  `package/load/run_binding_check.ts`.
- [`contract_config.ts`](./contract_config.ts): `contractConfig`, a package's
  Malloy config whose compiles read their schemas from the version's contract. Used by `package/` for the main thread's compiles
  (a served copy's, a run's plan). `contractAnswers`, one connection's
  answers, for the extract binder's own.
- [`duckdb_contract_types.ts`](./duckdb_contract_types.ts):
  `alignDuckdbTypes`, a contract and a live schema with DuckDB's type names
  read one way. Used by `package/load/`.
- [`duckdb_release_reads.ts`](./duckdb_release_reads.ts):
  `heldForFirstCheck`, `withHeld`, the inputs this DuckDB may type otherwise
  than the one the contract was captured on, held until a check reads them;
  and `refusedToBuilds`, the refusals no build reads past. Used by
  `package/package.ts`.
- [`capture.ts`](./capture.ts): `Capture`, what a version's compiles read,
  recorded as they read it: every compile is answered from the stored form, and
  `finish` gives the inputs with their watched columns
  ([`watched_columns.ts`](./watched_columns.ts)) and what is missing.
  `extracts/` supplies its types of a `.sql()` output, and reads through it the
  tables that extracts copy. `compile/saves/version_capture.ts` captures with it.
- [`read_inputs.ts`](./read_inputs.ts): the reads of a check. A capture reads
  types with `nativeTypes` of it, and those of a version published before 0.31.0
  with `typesBefore031`, as 0.30.x did, so no stored address moves.
- [`capture_requests.ts`](./capture_requests.ts): what a version's row keeps
  beside the contract. `asPublished` gives a version with no contract the rule of
  its publish at each later load.
- [`schema_source.ts`](./schema_source.ts): `SchemaSource`, what a compiler
  is given: it answers schemas and cannot run SQL. Its maker says what a read
  it does not hold gets (`OnMiss`): an error, or a read that is recorded.
  Used by `package/load/run_binding_check.ts`. The other compiles still take
  a package's connections; those over a contract name
  `READ_LIVE_UNRECORDED`, which goes with the last of them.
- [`schema_reader.ts`](./schema_reader.ts): the one way to ask a connection for
  a schema, and `withSchemaReads` to answer for one. Used by `controller/`,
  `connections/`, `extracts/`, `materialization/` and `package/load/`. The
  drivers' own methods and catalog SQL are listed in
  [`schema_read_sites.spec.ts`](./schema_read_sites.spec.ts).
- [`uncached_schema_read.ts`](./uncached_schema_read.ts): used by
  `package/load/package_load_pool.ts`, `extracts/extract_binding.ts` and
  `materialization/run/live_upstream_types.ts`.
- [`untyped_reads.ts`](./untyped_reads.ts): the table columns whose type no
  database gives, over which nothing is stored. Pure. Used by `package/`,
  `extracts/` and `materialization/`.
- [`judge.ts`](./judge.ts): `judge`, a pure function: an input's contract, the
  last observation of its table and its connection's settings in; bound,
  waiting or broken out. Nothing calls it yet.
- [`observations.ts`](./observations.ts): `InputObservations`, what checks found of
  each input, read from memory and kept over a restart. Nothing calls it yet.
- [`read_inputs.ts`](./read_inputs.ts): `readInputs`, what many inputs hold now,
  read outside any compile: their columns, or gone, or not finished; and
  `nativeTypes`, the read of the types themselves. Nothing calls them yet.
- [`explanation.ts`](./explanation.ts): what is said of an input the judge finds
  broken, in two parts: `operatorFinding`, with the connection, table and
  columns; `callerFinding`, with the source's fields that the caller may list,
  or only the source, and a column's type only where the caller may list that
  column. Pure. Nothing calls it yet.
- [`affected_fields.ts`](./affected_fields.ts): which of those fields read a
  column.
- [`native_relation.ts`](./native_relation.ts): how two native types of one
  column relate, for `binding_check.ts` and `judge.ts`.
- [`inputs_metrics.ts`](./inputs_metrics.ts): used by `environment/`,
  `package/`, `query/` and `server_root/environment_store.ts`.

## Domain model

- **Handle.** The name a read is bound by, per connection: `h` in
  `conn.virtual('h')`, or the path `t` in `conn.table('t')`. A verdict is
  keyed by `{connection, handle}`.
- **Input contract** ([`contract.ts`](./contract.ts), `VersionContract`).
  For each input, the columns the version depends on (Malloy type, number
  kind, native type) and, for a table or `.sql()` read, the serialized
  schema Malloy compiled against. **Inferred** at publish unless the author
  **declared** one (`::T`). One capture, two forms: the machine form (plain
  data that crosses the package-load worker) and the readable
  `contracts.malloy`. It records the release that captured it
  ([`release.ts`](./release.ts)). Publisher never writes either into the
  package. [`schema_shape.ts`](./schema_shape.ts) allowlists what a stored
  schema may hold, since a host stores it.
- **Finding** (`LoadFinding`, [`binding_check.ts`](./binding_check.ts)): a
  check's result per input, codes in inputs.md Appendix A. The mode is
  `enforce` (an error finding refuses the input) or `observe` (only
  reported), from the `refuseOnDrift` setting.
- **Verdict** ([`verdict.ts`](./verdict.ts), `InputVerdict`): `bound` or
  `refused`, with a `BindingReason` (`fixture`, `provider`, `environment`,
  `runtime-default`, `refused`, `healed`) and the findings that refused it.
  A check that could not finish never heals a refusal and never refuses a
  bound handle. A host's verdict covers, but keeps beneath it, a refusal
  this server's own check reached (`coverVerdict`, `ownRefusalOf`).
- **Binding record** ([`binding_record.ts`](./binding_record.ts),
  `BindingRecord`): what a host pushes to a published version,
  `{generation, handles}`. The generation is monotonic per version; a push
  no newer than the applied one applies nothing. A verdict change is a flag,
  applied with no reload or recompile; a change of target is refused with 400.

**Lifecycle.** Captured at publish (strict by default, from the
`strictPublish` setting or a request's `strict`: an error finding rejects
the version). A load of a published version starts from what its last check
found, and is checked in the background once it serves; so is each version
that reads a connection an edit changed, and a reload checks before it
answers. Re-checked on a timer while a check has not finished or a refusal
a missing table made stands, and when a query's warehouse rejection
suggests drift (`refusesAnyNew` decides whether a re-check found anything
new). Healed when a check passes or a host's record says so.

## Architecture

- **Capture and storage:** [`contract.ts`](./contract.ts) builds and
  decodes contracts; [`contract_location.ts`](./contract_location.ts) reads
  a host's `contractLocation` (local path, HTTPS or Azure Blob) with retries
  on transient failures; [`contract_schemas.ts`](./contract_schemas.ts)
  (`ContractSchemas`) answers a compile's schema fetches from the stored
  contract, only for exactly the read asked for, so a served version
  compiles as it did at capture.
- **Check:** [`binding_check.ts`](./binding_check.ts) compares an inferred
  contract column by column with the live schema, read past the schema
  cache without writing it
  ([`uncached_schema_read.ts`](./uncached_schema_read.ts)), after
  [`duckdb_contract_types.ts`](./duckdb_contract_types.ts) reads a type that
  DuckDB 2.0 names otherwise than 1.x as one type on both sides. A declared
  contract is checked by compiling one check file
  ([`check_file.ts`](./check_file.ts)).
- **Verdicts and refusal:** [`refusal.ts`](./refusal.ts) turns findings
  into verdicts and refuses a query whole-source: when anything it reads
  (its source, every source it extends or joins, a nest's or named query's
  sources) reaches a refused handle. One walk over the compiled query
  (`sourceIDsReached`, `relationsReached`) and one hook before the query
  runs (`refusalOf`).
- **Metrics:** [`inputs_metrics.ts`](./inputs_metrics.ts).

**Concurrency and state.** No locks here. The per-version state lives on
the version slot, which also carries the slot's locks (server-domain.md
§1.5 says which guards what). This directory
holds no state beyond `verdict.ts`'s `WeakMap` of verdicts set by a binding
record, and test seams. What a version's last check found is stored per
version and content (`version_input_checks`); a host's refusals are not.

**Layering rules.** `verdict.ts` imports nothing of this directory, so the
slot can import it. `schema_shape.ts` and `uncached_schema_read.ts` import
nothing. `contract.ts`, `binding_record.ts`, `refusal.ts`,
`schema_shape.ts` and `contract_schemas.ts` read only what they are handed.

**Dependencies in:** `model/ir/column_reads.ts` (which columns a source
reads); `materialization/domain/` (column contract, column diff, lossless
widening, native synonyms) and `materialization/index.ts`;
`core/malloy_text.ts`; `address/digest.ts`;
`versions/package_content_hash.ts`; `package_sources/azure_blob` and
`package_sources/https_fetch` (contract locations); `settings`, `api`
types, `telemetry`.

**Dependencies out:** `environment/`, `package/` (including `load/`),
`query/model_serving.ts`, `extracts/extract_binding.ts`, `versions/`,
`server_root/environment_store.ts`, `controller/`, `routes/`, `errors.ts`.

`testdata/release_skew/` holds contracts captured by an earlier release,
for the release-skew specs.

## Where to start reading

1. [`contract.ts`](./contract.ts): `VersionContract` and `buildContract`.
2. [`binding_check.ts`](./binding_check.ts): `checkInferred` and the
   finding constructors.
3. [`verdict.ts`](./verdict.ts), then [`refusal.ts`](./refusal.ts): how
   findings become verdicts and a refused query.
4. [`binding_record.ts`](./binding_record.ts): a host's pushed record.
