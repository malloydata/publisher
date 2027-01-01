# text

## Purpose

Reads and writes Malloy source text without knowing what materialization
means: a statement-level lexer, readers that place a declaration or a
definition in a file, the edits that blank or rewrite one, the companion files
a build or a read declares a source with, and the source map of a compiled
model. Every reader that cannot place what it is asked for returns
`undefined`, never a guess. Generated text is written through
`service/core/malloy_text.ts`'s emitters.

It decides nothing about what to build or serve: planning is
[`../plan/`](../plan/README.md), building [`../run/`](../run/README.md),
serving [`../serve/`](../serve/README.md). It never runs SQL.

## Interface

**Public files:** none; outside code enters through the parent module's public
files.

Inside `materialization/`, `plan/`, `run/`, `serve/` and the facade import
these files directly. Outside, rule R10 allows only `index.ts` and `domain/`;
the one exception is `SourceMap` and `sourceChain` from
[`source_map.ts`](./source_map.ts), read by `service/package/model.ts` and
`service/query/query_serving.ts` under entries in
`packages/server/materialization_allowlists.mjs` that are meant to go away.

| File                   | Main exports                                                                                                  | Read by                                                                                                                |
| ---------------------- | ------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `source_map.ts`        | `SourceMap`, `SourceNode`, `sourceChain`, `reachableSourceIDs`, `reachPersisted`                              | plan, run, serve, the facade; `package/model.ts`, `query/query_serving.ts`                                             |
| `generated_files.ts`   | `GeneratedFiles`, `companionFailure`, `companionOmissions`, `declaredInModel`                                 | `index.ts`, the companion compilers in `plan/`, `serve/declaring_file_variant.ts`, `package_files.ts`                  |
| `package_files.ts`     | `packageFiles`, `servedPackageFiles`                                                                          | `plan/build_plan_compile.ts`; `serve/` (`declaring_file_variant.ts`, `rollup_variants.ts`, `served_copy_serve.ts`)     |
| `read_text.ts`         | persisted-view and rollup companion files and URLs, `rollupBuildCopyText`, `emitMeasureExpr`, `viewNoteTexts` | plan, run, serve, the facade                                                                                           |
| `declaration_text.ts`  | `declarationSpans`, `TextEdit`, `applyEdits`, the dimension, rename and `except:` rewrites                    | `plan/` (materialize build copy, compile, read time, stored base copy); `serve/` (served copy, declaring-file variant) |
| `malloy_lexer.ts`      | `isName`, over `core/malloy_lexer_core.ts`                                                                    | every text reader here; the served copy in `serve/`                                                                    |
| `key_check_text.ts`    | `keyCheckPipeline`, `keyTypeProbePipeline`                                                                    | `plan/build_file_generator.ts`, `plan/rollup_plan.ts`, `plan/rollup_compile.ts`                                        |
| `inlined_join_text.ts` | the text that stands an inlined join_one's stored columns in for the join                                     | `plan/materialize_build_copy.ts`, `serve/served_copy.ts`, `serve/rollup_variant_text.ts`                               |
| `kept_ancestors.ts`    | `keptAncestorChain`, `confirmedAncestors`: the bases whose trailing `extend` runs a re-root keeps             | `serve/served_copy_serve.ts`                                                                                           |
| `refined_sources.ts`   | `sourcesBuiltOn`: every source that what a query reads is built on                                            | `serve/served_copy_serve.ts`                                                                                           |
| `pair_reroot.ts`       | `pairRerootJoins`, `pairRerootBase`: a pair's source re-rooted over its stored table                          | `plan/materialize_build_copy.ts`                                                                                       |
| `field_notes.ts`       | `fieldNotes`, `noteSource`: a compiled field's annotations, written again on a generated field                | `plan/rollup_plan.ts`; serve's served copy, rollup and view variants                                                   |
| `persist_blanking.ts`  | the author's files with every source-level `#@` note blanked                                                  | `generated_files.ts`, `plan/materialize_compile.ts`                                                                    |
| `persist_build_ids.ts` | `buildIdOf`, `persistentStructs`, `scanStruct`                                                                | `plan/index_upstreams.ts`, `serve/admission_lookup.ts`                                                                 |
| `author_model.ts`      | a compiled author model read for its text: sources by name, declaration and file text                         | `run/source_build.ts`, `serve/bindings.ts`, `serve/served_copy_serve.ts`                                               |
| `definition_cut.ts`    | `definitionCutAt`: where one definition lies in a file, with its annotations                                  | `inlined_join_text.ts`                                                                                                 |
| `conditions_query.ts`  | `queryUnderConditions`: the query that conditions are compiled with, never run                                | `plan/access_reads.ts`                                                                                                 |
| `string_probes.ts`     | `probeQueries`: the queries that select a source's string fields, to be described and never run               | `plan/string_reads.ts`, `serve/source_capability.ts`                                                                   |

## Domain model

This directory owns no records. Its working types:

- **`SourceMap` / `SourceNode`** ([`source_map.ts`](./source_map.ts)): a
  model's declarations by `sourceID`, with a per-model name index. It is
  built once per compiled model and memoized on the `ModelDef`'s identity.
  `sourceChain` is the one walk of a source's extend chain.
- **`GeneratedFiles`** ([`generated_files.ts`](./generated_files.ts)): the
  Compiler port, described below. `CompanionFailure` names what a failed
  companion compile leaves out.
- **`TextEdit`** ([`declaration_text.ts`](./declaration_text.ts)): a span
  and its replacement; rewrites return a list of these and `applyEdits`
  applies them.

The materialization concepts the text expresses (stored tables, rollups,
persisted views) are defined in [`../README.md`](../README.md#domain-model)
and [`docs/materialization.md`](../../../../../../docs/materialization.md).

## Architecture

### The Compiler port

`GeneratedFiles` is how plan, run and serve compile text they generate. A
caller writes its files into an overlay, keyed as the compiler asks for
them, and compiles an entry file over the author's package. A generated
file's `import` of the author's model resolves because it is served at a URL
beside it, while it never appears among the package's models. A companion
that fails reports what it leaves out through `companionOmissions`.
`GeneratedFiles.over` takes a runtime factory: a host's (the load worker's)
or the package's files on disk (`package_files.ts`). `package_files.ts` is
kept apart so the load worker never loads it.

`generated_files.ts` and `package_files.ts` are the only files in
`materialization/` that make a Malloy runtime (`../layer_rules.spec.ts`
checks it). Every other file here is handed its text or its file reader.

### Readers and rewriters

`malloy_lexer.ts` is the statement lexer every text reader uses, so two
readers never disagree about which text a statement holds. A new reader of a
declaration's shape goes beside `declaration_text.ts`, on the lexer.

### State and dependencies

The only state is `SourceMap`'s per-model memo (a `WeakMap`). No locks, no
persistence, no settings (rule H6), no logging (rule H5).

Imports (rule R6): itself, `domain/`, `model/ir`, `core/malloy_text.ts`,
`core/overlay_key.ts`, `core/compile_root.ts`,
`core/annotations/annotation_reader.ts`,
`core/annotations/annotations.ts`, `model/model_runtime.ts`,
`core/malloy_lexer_core.ts`, `core/source_identity.ts` and
`model/compile_facts.ts`. It reads the compiled IR only through `model/ir`.

## Where to start reading

1. [`source_map.ts`](./source_map.ts)
2. [`generated_files.ts`](./generated_files.ts)
3. [`declaration_text.ts`](./declaration_text.ts)
4. [`read_text.ts`](./read_text.ts)
