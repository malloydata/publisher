# core

## Purpose

Small shared building blocks for the rest of `service/`:

- reading and writing Malloy text;
- quoting for SQL dialects;
- the identifiers a request names things by;
- reading `publisher.json`;
- the package-load deadline;
- bounded internal SQL reads;
- a few process-wide helpers.

Its subdirectory [`annotations/`](./annotations/README.md) reads the
annotation routes Publisher owns.

It holds no aggregate and no request flow. Environments and packages live in
`service/environment/` and `service/package/`, authorization in
`service/governance/`, and materialization in `service/materialization/`.
They all import from here. The layering is in
[`docs/design/server-structure.md`](../../../../../docs/design/server-structure.md)
and [`docs/design/server-domain.md`](../../../../../docs/design/server-domain.md).

## Interface

**Public files:** every file (an open library).

The main entry points, by group:

- **Malloy text**
   - [`malloy_text.ts`](./malloy_text.ts): the emitters every generated model
     and query goes through (`identifier`, `quotedPath`, `stringLiteral`,
     `annotationValue`, `MALLOY_BARE_KEYWORDS`, …). Mostly used by
     `materialization/`, also `extracts/`, `query/`, `inputs/`, `governance/`,
     `retrieval/`.
   - [`malloy_lexer_core.ts`](./malloy_lexer_core.ts): the one Malloy lexer
     core (`lexAll`, `StringScan`, `stripMalloyCommentsAndLiterals`). Used by
     `query_text.ts`, `entities/`, `extracts/` and
     `materialization/{text,plan,reads,serve}/`.
   - [`query_text.ts`](./query_text.ts): pure readers of caller query text
     before it compiles (`extractRunTargets`, `extractRunViewCall`,
     `buildDerivationBaseMap`, …), for the authorize gate, filter inheritance
     and the query boundary. Used by `governance/`, `materialization/`,
     `compile/`, `query/`, `extracts/` and controllers.
   - [`view_call.ts`](./view_call.ts): the exact-view-call predicate and the
     spans a re-root rewrites. Used by `extracts/` and `materialization/`.
   - [`text_span.ts`](./text_span.ts): the one reader of a compiled location
     as a place in its text (`textSpan`, `textOffset`, `problemInText`), and
     the converter of a compile problem's columns. Used by
     `materialization/`, `entities/`, `compile/`, `model/`, `package/` and
     `retrieval/`.
   - [`source_identity.ts`](./source_identity.ts): the one reader and writer
     of a `sourceID` (`parseSourceID`, `mkSourceID`, `sourceIDNamed`).
   - [`overlay_key.ts`](./overlay_key.ts): the key a `files` overlay holds a
     file under.
   - [`compile_root.ts`](./compile_root.ts): the one folder every package
     compiles under, and the way from its names to the package's own folder
     and back.
   - [`variant_copy.ts`](./variant_copy.ts): suffixes of a declaring-file
     variant's copy.
- **SQL**
   - [`quoting.ts`](./quoting.ts): `quoteIdentifier`, `sqlString`, `TablePath`
     and per-dialect literal helpers. Used by `materialization/`,
     `extracts/`, `connections/`, `duckdb/` and others.
   - [`native_type_names.ts`](./native_type_names.ts): holds the native type
     name of a cast to one SQL type. A file that makes a Malloy `Runtime`
     imports it for its effect.
   - [`bounded_sql.ts`](./bounded_sql.ts): `runSQLBounded` and `boundedRows`
     for reads Publisher runs for itself. A read past its row limit is
     refused, never returned in part. An ESLint rule refuses a `runSQL` whose
     rows are used without a limit.
   - [`reserved_catalog_names.ts`](./reserved_catalog_names.ts): DuckDB
     catalog names that are never attached.
- **Identifiers**
   - [`identity.ts`](./identity.ts): branded `EnvironmentName`, `PackageName`,
     `ModelPath`, `VersionRef`, `PackageRef`, made by their `parse*`
     functions. Used by controllers, MCP tools, routes, `usecases/`,
     `materialization/` and others.
   - [`registry_keys.ts`](./registry_keys.ts): `EnvironmentKey` and
     `PackageKey` (a package name folded to lower case), the registry keys.
     Used by `environment/`, `server_root/` and boot.
   - [`api_resource.ts`](./api_resource.ts): `environmentResource` and
     `packageResource` REST paths.
- **Packages**
   - [`package_manifest.ts`](./package_manifest.ts): `readPackageManifest`,
     the one reader of `publisher.json`, and pure parsing of its
     `materialization` block, its materialization scope and `explores`.
   - [`package_revision.ts`](./package_revision.ts):
     `computeSourceContentSha` and the served-revision helpers.
- **Process helpers**
   - [`background_work.ts`](./background_work.ts): counts package work that
     holds no query slot, for the memory governor.
   - [`event_loop_yield.ts`](./event_loop_yield.ts): cooperative yielding for
     long main-thread loops.
   - [`deadline.ts`](./deadline.ts): `within`, the one timer race.
   - [`durable_file.ts`](./durable_file.ts): `writeFileDurably`,
     `syncDirectory`, `flushDirectory`, `flushTree`, `makeDirectoryDurably`.
   - [`bounded_file_copy.ts`](./bounded_file_copy.ts): `copyBoundedFile`, a
     copy that stops at the size measured and at the file measured. Used by
     `versions/` and `ingest/`.
   - [`pid_owner.ts`](./pid_owner.ts): `ownerAlive`, whether a directory
     named for a pid is still that process's. Used by `materialization/run/`
     and `ingest/`.
   - [`last_compile.ts`](./last_compile.ts): what an error says of the
     package that failed to compile (`compileFailureOf`), and `lastCompile` and
     `lastReadFailure` as a package list answers them.
   - [`simulation.ts`](./simulation.ts): the simulated-materialization guard
     (`materialize.simulate`), `refuseUnderSimulation`. See
     [`docs/materialization.md`](../../../../../docs/materialization.md).

[`lexer_corpus.ts`](./lexer_corpus.ts) is shared test input for the lexer
specs only.

## Domain model

`core/` owns value types, not records:

- branded identifiers (`EnvironmentName`, `PackageName`, `ModelPath`,
  `EnvironmentKey`, `PackageKey`) and `VersionRef`;
- the `sourceID` format, `<name>@<file URL>`;
- `PackageManifestRead` (a manifest, or `unreadable`, `not_json`,
  `not_object`), `PackageScope` (the materialization scope: `version` or
  `package`) and
  `PackageMaterializationConfig`;
- lexer `Token`s and `TablePath` readings;
- a package load's deadline, which runs until the load commits or aborts.

`annotations/` owns the route registry and annotation findings; see its
README.

## Architecture

- Mostly pure functions. The exceptions:
   - `package_manifest.ts` reads `publisher.json`;
   - `durable_file.ts` writes files atomically and flushes them;
   - `bounded_sql.ts` runs SQL on a connection its caller passes in;
   - `background_work.ts` and `event_loop_yield.ts` keep module state.
- Concurrency:
   - `background_work.ts` starts deferred work with `locks.detach`.
- Dependencies in: lint rule R15 in
  [`eslint.config.mjs`](../../../eslint.config.mjs) lets `service/core/**`
  import only itself, `service/materialization/domain/`, `settings/`,
  `service/locks/` ([README](../locks/README.md)), `deprecations/`, the hash
  primitives (`service/address/digest.ts`, [README](../address/README.md))
  and root leaf files. Two imports are allowlisted until they are cut:
   - `identity.ts` → `service/versions/version_service`;
   - `simulation.ts` → `service/connections/types/publisher`.
- Dependencies out: nearly every directory under `service/`, plus
  `controller/`, `mcp/`, `routes/`, `usecases/`, `retrieval/` and `boot/`.
- Guards: `malloy_text_ratchet.spec.ts`, the `quoting*.spec.ts` specs, and
  the `query_text_*.golden.json` goldens.

## Where to start reading

1. [`identity.ts`](./identity.ts)
2. [`malloy_text.ts`](./malloy_text.ts), then
   [`query_text.ts`](./query_text.ts)
3. [`annotations/README.md`](./annotations/README.md)
