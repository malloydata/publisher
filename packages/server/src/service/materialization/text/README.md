# `materialization/text/`

Reads and writes Malloy source text without knowing what materialization
means: a statement-level lexer, readers that place a declaration or a
definition in a file, the edits that blank or rewrite one, and the source map
of a compiled model. Every reader that cannot place what it is asked for
returns `undefined`, never a guess, and generated text is written through
`service/malloy_text.ts`'s emitters.

## Modules

| Module                 | Responsibility                                                                                                                                                                                                                                                                                                           | Read by                                                                                                                                     |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `key_check_text.ts`    | The text of every key check: one Malloy writer for the four model checks, and a stored table's SQL, each writing its kind's NULL rule                                                                                                                                                                                    | the build file generator, the rollup planner, the run's stored key check                                                                    |
| `malloy_lexer.ts`      | The statement lexer the rewriters read the author's files with: a thin layer over the one Malloy lexer core (`service/malloy_lexer_core.ts`, shared with the caller-text reader) that adds brackets and their depth; its token API is internal to the text readers                                                       | every module here; `plan/` (the build file generator, the rollup measure grammar); `serve/` (the served copy and its containment)           |
| `declaration_text.ts`  | Where a top-level source declaration's name ends and its trailing `extend { … }` run begins                                                                                                                                                                                                                              | the build file generator, the re-root rewriter, `kept_ancestors.ts`                                                                         |
| `definition_cut.ts`    | Where one definition lies in a file, with its annotations, so a rewrite can leave it out                                                                                                                                                                                                                                 | `inlined_join_text.ts`                                                                                                                      |
| `pair_reroot.ts`       | A pair table's source re-rooted as a join over its one stored table, for a downstream built over it: a view, query or extension table                                                                                                                                                                                    | `materialize_build_copy.ts`, the served copy's chained-build text                                                                           |
| `inlined_join_text.ts` | The text that stands an inlined join_one's stored columns in for the join                                                                                                                                                                                                                                                | the re-root rewriter, a `storage=` extension table's chain text                                                                             |
| `declared_parent.ts`   | The source a declaration names as its parent (`is base`, with any `extend` or `include`), read from Malloy's parse tree (`malloy_adapter/declared_parents.ts`, which the load worker runs and ships with each model) and resolved in the declaring file's own compile; the grammar rules it reads are pinned by its spec | `kept_ancestors.ts` (the chain across files), the served copy                                                                               |
| `kept_ancestors.ts`    | The bases whose trailing `extend` runs a re-root keeps                                                                                                                                                                                                                                                                   | the build file generator, the served copy                                                                                                   |
| `field_notes.ts`       | A compiled field's annotation lines, written again on a field Publisher generates                                                                                                                                                                                                                                        | the rollup synthesis, the served copy, the rollup and view legs                                                                             |
| `persist_blanking.ts`  | The author's files with every source-level `#@` note blanked, by the compiler's spans                                                                                                                                                                                                                                    | `generated_files.ts`                                                                                                                        |
| `generated_files.ts`   | The Compiler port: compiles generated text over a package's author files and an overlay, never running it; reads an author file as the compile reads it; maps a failed companion to the sources it leaves out                                                                                                            | every companion compiler in `plan/` and the build plan, the chained build (`run/`), the served copy and the rollup and view legs (`serve/`) |
| `package_files.ts`     | The Compiler port over a package's files on disk, through the server's model runtime; kept apart so the load worker never loads it                                                                                                                                                                                       | the build plan on the main thread, the served copy, the rollup and view legs                                                                |
| `source_map.ts`        | One read-only description of a model's sources, and the one walk of a source's chain                                                                                                                                                                                                                                     | plan, run and serve; `model.ts` and `query_serving.ts`                                                                                      |
| `persist_build_ids.ts` | The build ID Malloy files a persistent struct's table under, the walk that finds every struct marked persistent beneath a compiled struct, and whether a composite source is among them                                                                                                                                  | read admission (`serve/`), the index reach in `plan/`                                                                                       |
| `author_model.ts`      | One view of a compiled author model for code that reads its text: sources by name, a sourceID index, declaration and file text                                                                                                                                                                                           | the build (`run/source_build.ts`), the served copy, extract bindings                                                                        |
| `persist_companion.ts` | The `#@ persist` companion's text: the declaring file itself, flagged, with one build source per persisted source appended in its scope, each under its source's full `#@` chain and forwarding its parameters                                                                                                           | the persist leg in `plan/`                                                                                                                  |
| `read_text.ts`         | The Malloy that declares a source over a stored table: the persisted-view and rollup build companions, a rollup's merged measures, the companion URLs, and the notes a variant carries onto a view                                                                                                                       | the companion compilers in `plan/`, the rollup and view legs (`serve/`)                                                                     |

## Dependency rule

May import: itself, `domain/`, `governance/ir`, `service/malloy_text.ts`,
`service/overlay_key.ts`, `service/annotation_reader.ts`,
`service/annotations.ts`, `service/model_runtime.ts`, the Malloy lexer core
(`service/malloy_lexer_core.ts`) and Malloy's parse tree
(`service/malloy_adapter/parse_tree.ts`) (rule R6). It reads the compiled IR only through
`governance/ir`. Only `generated_files.ts` and `package_files.ts` compile: they are the
module's only makers of a Malloy runtime (`layer_rules.spec.ts` checks it), over the
package's files or a runtime factory a host hands it, and it never runs SQL.
Every other module here is handed its text or its file reader.

## The Compiler port

`GeneratedFiles` is how plan, run and serve compile text they generate. A
caller writes its files into an overlay, keyed as the compiler asks for them,
and compiles an entry file over the author's package; a generated file's
`import` of the author's model resolves because it is served at a URL beside
it, while it never appears among the package's models. A companion that fails
reports what it leaves out through `companionOmissions`, one reason per
companion kind.

## Where things are added

A new rewrite is a text edit here, written through `malloy_text.ts`; a new
reader of a declaration's shape goes beside `declaration_text.ts`, on the
lexer, so two writers never disagree about which text a statement holds.
