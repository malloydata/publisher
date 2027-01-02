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
- Know which versions there are to check. `service/start/live_checks.ts` joins
  the [`live_checks.ts`](./live_checks.ts) here to the versions that the server
  holds.
- Decide who owns a version's verdicts. That is the version owner's
  `inputAuthority` (`versions/version_owner.ts`).

## Interface

**Public files:** `asked_names.ts`, `binding_check.ts`, `capture.ts`,
`capture_requests.ts`, `capture_tries.ts`, `check_state.ts`,
`connection_fit.ts`, `contract.ts`, `contract_at_settings.ts`,
`contract_config.ts`, `duckdb_contract_types.ts`, `duckdb_release_reads.ts`,
`embedded_texts.ts`, `input_state.ts`, `input_type_changes.ts`,
`kept_contract.ts`, `live_checks.ts`, `missing_inputs.ts`, `model_reads.ts`,
`named_contract.ts`, `package_data.ts`, `package_fit.ts`, `permit.ts`,
`permit_proof.ts`, `read_inputs.ts`, `release.ts`, `schema_reader.ts`,
`schema_source.ts`, `uncached_schema_read.ts`, `untyped_reads.ts` and
`version_permits.ts`.

The other outside imports below are ratchet entries in
`MODULE_PUBLIC_ALLOWLIST`.

- [`contract.ts`](./contract.ts): `VersionContract`, `InputContract`,
  `buildContract`, `decodeContract`, `contractForms`, `contractsMalloyText`.
  Used by `environment/`, `package/` (including `load/`) and
  `controller/version.controller.ts`.
- [`kept_contract.ts`](./kept_contract.ts) and
  [`missing_inputs.ts`](./missing_inputs.ts): what `GET …/contract` answers,
  the file that the store keeps or what the version still waits for. Used by
  `environment/` and `controller/version.controller.ts`.
- [`model_reads.ts`](./model_reads.ts): `modelReadsOf`, what one compiled model
  file reads. The load worker answers it with the file's save; the capture and
  the listing of a version read it. Used by `compile/saves/` and `package/`.
- [`named_contract.ts`](./named_contract.ts): reads the contract that a host
  names by location and hash. [`policy.ts`](./policy.ts): what `inputs.policy`
  makes of a verdict.
- [`binding_check.ts`](./binding_check.ts): `checkInferred`,
  the `LoadFinding` constructors, `inputCheckMode`. Used by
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
- [`build_checks.ts`](./build_checks.ts): the checker as a step of a build asks
  it, with a check that begins at the step.
- [`permit.ts`](./permit.ts): `askPermit`, leave to run SQL that reads live
  inputs, or why there is none. [`query_reads.ts`](./query_reads.ts) says what
  a compiled query reads, and [`forbidden_schemas.ts`](./forbidden_schemas.ts)
  whether it reaches SQL that its connection's settings do not allow.
  `query/model_serving.ts` asks through its host.
- [`version_permits.ts`](./version_permits.ts): the permits of one version, and
  what a query's caller or a run's report hears without one. `package/package.ts`
  asks through it.
- [`live_checks.ts`](./live_checks.ts): the server's one checker, over every
  environment's connections and the contracts of the versions it holds
  ([`held_inputs.ts`](./held_inputs.ts)). It answers permits, checks a version
  on request, and says how its inputs stand.
- [`connection_fit.ts`](./connection_fit.ts): whether the connections still fit what was
  compiled, for a version (`live_checks.ts`) and for a package with none
  ([`package_fit.ts`](./package_fit.ts), which `package/package.ts` asks through). It opens a
  connection where only that tells its dialect, once for all that ask.
- [`where_read.ts`](./where_read.ts): where a connection reads a table that a model asks
  for, by its settings alone. [`asked_names.ts`](./asked_names.ts) compares that with where
  a version read it (`readAt` and `dialects` of its version file): which tables a name no
  longer leads to, which connections have another dialect, and what the settings cannot say.
  Both are pure.
- [`input_state.ts`](./input_state.ts): what an operator is told of an input, from
  the checker's state: its row in `GET …/inputs`, and its findings. Pure.
- [`contract_location.ts`](./contract_location.ts): allowed locations and
  `readContractLocation`. Used by `controller/`, `routes/` and
  `environment/`.
- [`contract_schemas.ts`](./contract_schemas.ts), [`release.ts`](./release.ts):
  used by `package/load/package_load_worker.ts`.
- [`contract_config.ts`](./contract_config.ts): `contractConfig`, a package's
  Malloy config whose compiles read their schemas from the version's contract. Used by `package/` for the main thread's compiles
  (a served copy's, a run's plan). `contractAnswers`, one connection's
  answers, for the extract binder's own.
- [`duckdb_contract_types.ts`](./duckdb_contract_types.ts):
  `alignDuckdbTypes`, a contract and a live schema with DuckDB's type names
  read one way. Used by `package/load/`.
- [`duckdb_release_reads.ts`](./duckdb_release_reads.ts):
  `refusedToBuilds`, the refusals no build reads past. Used by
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
  The other compiles still take
  a package's connections; those over a contract name
  `READ_LIVE_UNRECORDED`, which goes with the last of them.
- [`embedded_texts.ts`](./embedded_texts.ts): the columns of an SQL text whose
  `%{ … }` reads a stored table. Used by `materialization/written_compile.ts`.
- [`schema_reader.ts`](./schema_reader.ts): the one way to ask a connection for
  a schema, and `withSchemaReads` to answer for one. Used by `controller/`,
  `connections/`, `extracts/`, `materialization/` and `package/load/`. The
  drivers' own methods and catalog SQL are listed in
  [`schema_read_sites.spec.ts`](./schema_read_sites.spec.ts).
- [`uncached_schema_read.ts`](./uncached_schema_read.ts): used by
  `package/load/package_load_pool.ts`, `extracts/extract_binding.ts` and
  `materialization/run/live_upstream_types.ts`.
- [`input_type_changes.ts`](./input_type_changes.ts): `inputTypeChanges`, what a publish
  says of the columns whose type is another than in the version before. Pure.
  Used by `environment/`.
- [`untyped_reads.ts`](./untyped_reads.ts): the table columns whose type no
  database gives, over which nothing is stored. Pure. Used by `package/`,
  `extracts/` and `materialization/`.
- [`judge.ts`](./judge.ts): `judge`, a pure function: an input's contract, the
  last observation of its table and its connection's settings in; bound,
  waiting or broken out. Called by `checker.ts` and `input_state.ts`.
- [`kept_verdicts.ts`](./kept_verdicts.ts): the last verdict on each input, under
  all that it was worked out from, so that a poll compares no columns again.
- [`observations.ts`](./observations.ts): `InputObservations`, what checks found of
  each input, read from memory and kept over a restart. Read and written by
  `checker.ts`; `start/live_checks.ts` opens it.
- [`read_inputs.ts`](./read_inputs.ts): `readInputs`, what many inputs hold now,
  by one read outside any compile: their columns, or gone, or not finished; and
  `nativeTypes`, the read of the types themselves. Called for `checker.ts`.
- [`checker.ts`](./checker.ts): `InputChecker`, how a version's inputs stand
  for a query, a build or a request, after the check that it needs.
  `recordReadings` takes what a capture read as a check of its own. Nothing
  calls it yet; the files below are its parts.
- [`own_files.ts`](./own_files.ts): the one check of a version's own files, where
  a contract holds the types that DuckDB 1.x read.
- [`check_ages.ts`](./check_ages.ts): `checkAges`, how old a connection's checks
  may be, and `checkNeed`, whether a read of an input goes on, starts a check
  beside it or waits for one; pure, with the time given.
- [`connection_checks.ts`](./connection_checks.ts): `ConnectionChecks`, the
  checks of one connection, one at a time and shared by their callers, over
  the inputs [`check_round.ts`](./check_round.ts) puts in order, each with the
  columns that all who read it need, with the
  second read of one that newly lacks something; `endedInTime`, the one wait of a read.
- [`second_read.ts`](./second_read.ts): `lacksMore`, whether a reading is the
  first that misses the table or a column, so has to be made again before it
  is recorded; pure.
- [`text_schema_reads.ts`](./text_schema_reads.ts): on which databases Malloy's
  read of a `.sql()` text's schema runs nothing, each with what it sends, and
  what a describe alone tells on the others; pure.
- [`check_statements.ts`](./check_statements.ts): `toldNativeTypes`, the read of
  types with a log line for each statement, by connection and with no name.
- [`check_failures.ts`](./check_failures.ts): `logUnread`, the log line that says
  why a check could not read some inputs.
- [`explanation.ts`](./explanation.ts): what is said of an input the judge finds
  broken, in two parts: `operatorFinding`, with the connection, table and
  columns; `callerFinding`, with the source's fields that the caller may list,
  or only the source, and a column's type only where the caller may list that
  column. Pure.
- [`affected_fields.ts`](./affected_fields.ts): which of those fields read a
  column.
- [`native_relation.ts`](./native_relation.ts): how two native types of one
  column relate, for `binding_check.ts` and `judge.ts`.
- [`inputs_metrics.ts`](./inputs_metrics.ts): used by `environment/`,
  `package/`, `query/` and `server_root/environment_store.ts`.

**A check never runs a `.sql()` text.** Every describe only analyzes it. Where
Malloy's own read of its schema would run it (MySQL, and Snowflake for a
`VARIANT`, an `OBJECT` or an `ARRAY`), that read is not made: the described
types decide, and a column that they do not tell stands as it did.

**What refuses, and what lifts it.** A table's catalog that answers and no
longer lists the table, or a column that the contract has the database's type
of, refuses the input, though the login may still query it. A catalog that does
not answer the login changes nothing. What was found refused stays so until a
check has read the input again, also over an edit of its connection.

**When a check may start a warehouse.** Where the catalog does not tell how a
column stands, only Malloy's own read does, and on Snowflake that read can start a
warehouse. These may:

- a build, or a request to check;
- a query on an input that no finished check vouches for yet;
- a query that waits for an overdue check (an hour, or twice the interval
  where that is longer) and will itself run SQL on that connection
  (`runsSqlOn`, which the caller of `beforeQuery` gives);
- a query on a refused input, once an hour, to see it repaired.

A check that runs beside a query never may. So where an extract or a stored
table in another database answers, a changed type of a hidden column is found
at the next build, or at the next query that runs on the input's connection
once the check is overdue. The columns that the catalog lists are compared in
each check, and a change of one refuses the input though the rest was not read.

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
  reported, but for a source with an access rule, and for a connection that
  became another kind of database), from the `refuseOnDrift` setting.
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
the version). Checked while queries and builds use it
([`live_checks.ts`](./live_checks.ts)): on the first query after a load or an
edit of a connection, by age, beside a query the database rejects, before each
step of a build, and on request. No timer starts a check. Healed when a check
passes or a host's record says so.

## Architecture

- **Capture and storage:** [`contract.ts`](./contract.ts) builds and
  decodes contracts; [`contract_location.ts`](./contract_location.ts) reads
  a host's `contractLocation` (local path, HTTPS or Azure Blob) with retries
  on transient failures; [`contract_schemas.ts`](./contract_schemas.ts)
  (`ContractSchemas`) answers a compile's schema fetches from the stored
  contract, only for exactly the read asked for, so a served version
  compiles as it did at capture. It finds a table by the name asked for, at the
  place that the version file records, or else that the settings say
  (`where_read.ts`), or else one that the contract has. It trusts the
  contract there, so no lookup may go without the check of `asked_names.ts`,
  which every query and build asks.
- **Check:** [`binding_check.ts`](./binding_check.ts) compares an inferred
  contract column by column with the live schema, read past the schema
  cache without writing it
  ([`uncached_schema_read.ts`](./uncached_schema_read.ts)), after
  [`duckdb_contract_types.ts`](./duckdb_contract_types.ts) reads a type that
  DuckDB 2.0 names otherwise than 1.x as one type on both sides. A declared
  contract is judged by its declared types ([`judge.ts`](./judge.ts)).
- **Verdicts and refusal:** [`refusal.ts`](./refusal.ts) turns findings
  into verdicts and refuses a query whole-source: when anything it reads
  (its source, every source it extends or joins, a nest's or named query's
  sources) reaches a refused handle. One walk over the compiled query
  (`walkStructs`, [`reached_sources.ts`](../model/ir/reached_sources.ts))
  and one hook before the query runs (`refusalOf`).
- **Metrics:** [`inputs_metrics.ts`](./inputs_metrics.ts).

**Concurrency and state.** No locks here. The per-version state lives on
the version slot, which also carries the slot's locks (server-domain.md
§1.5 says which guards what). This directory
holds no state beyond `verdict.ts`'s `WeakMap` of verdicts set by a binding
record, a `ConnectionChecks`'s running check and inputs in use, and test seams. What a version's last check found is stored per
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
