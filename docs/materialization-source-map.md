# The source map

The source map (`packages/server/src/service/materialization/text/source_map.ts`) is one read-only
description of a compiled model's sources. Materialization reads a source's chain, joins and reach
through it rather than walking the compiled IR on its own. It records structure only: it computes no
content address (the build plan does), writes no Malloy text (the generators and the served copy do),
and edits nothing in the IR.

It reads the IR through the governance hop readers in `governance/ir/source_graph.ts`
(`sourceBaseEdge`, `nextSourceInChain`, `resolveDeclaredSource`, `resolveExtendedSource`,
`resolveQuerySourceBase`, `resolveCompositeResolvedBase`, `sourceJoins` and the join-usage readers),
so governance and materialization share one reader of a source's base and joins. Two walks are still
the map's own: the pipeline-reference walk behind `reachableSourceIDs`, and the build-side reach,
`reachPersisted`.

## The keying rule

| Identity          | Key                                                                                                                                                                                      | Used for                                                     |
| ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------ |
| A declaration     | `sourceID` (`name@<model URL>`)                                                                                                                                                          | Every map, gate and lookup about a source                    |
| A stored table    | its content address (`sourceEntityId`, computed once per plan in `plan/addressing.ts` and held in the package plan's `addresses`) and its place, the source's own connection | Bindings, the catalog, verdicts and the path report          |
| An extract        | its address, `<target>__x<16 hex>`, also its `sourceEntityId`; each build is a generation, `<address>__g<N>` ([extracts](extracts.md#the-tables-name))                                  | Its plan entry, manifest entry, binding and `/status` row    |
| A physical table  | a name in a place, compared by the keys in `domain/physical_table.ts`                                                                                                                   | Builds, claims, uniqueness and the reclaim; never a binding |
| A name            | the name in one model's namespace                                                                                                                                                        | Display and logs only                                        |

A name is never a map key or a gate: names are neither package-unique (two models may declare
`orders`) nor stable across import (a re-export can rename). `keying_rule.spec.ts` fails on a new use
of a source's `.name` as a key. A `sourceID` survives import and re-export, so a source an
`index.malloy` re-exports is one node, with one chain and one set of tables, in every model that can
see it.

The two address kinds read a connection differently. A stored address folds the connection's digest,
the compiled SQL, the upstream schemas the build reads, and a table fold when sources of one SQL are
placed apart by different `name=` values (`foldDistinctTableNames`, `plan/addressing.ts`). It is the
same in every package that compiles the same SQL on the same connection with the same fold and
upstream schemas. An extract address folds the extract query's Malloy text
and every definition it reads, `into=`, the environment and package, and each read connection's
dataset identity (`service/extracts/extract_connection_identity.ts`), so it never moves on a Malloy
upgrade alone.

## What a node records

`SourceMap.of(modelDef)` builds one map per compiled model, memoized on the `ModelDef`, from its
`contents` and its source registry, so an imported declaration is its declaring model's node. Each
`SourceNode` holds:

- `sourceID`, and `name`, the name it has in this model's namespace (display only; the map's name
  index runs from name to `sourceID`, never back);
- `kind`: `table` (a table or SQL source), `extend`, `rename`, `query` (a query-shaped source,
  `x is y -> { … }`) or `composite`;
- `base`: the source it is built from, as a hop (`extends`, `rename` or `query`), the base's
  `sourceID`, and its definition when it resolves in this model. A table, SQL source or composite has
  none. A rename is read first, since Malloy copies the referent's `extends` onto a rename. An
  extension of a table-backed source, which Malloy records no `extends` for, takes the base
  `source_graph.ts` infers from the compiled structure;
- `members`: a composite's members, in order;
- `def`: the compiled definition, which the join readers below read.

`detachedNode(def)` reads one definition another model compiled, without that model: only the hop its
own definition records.

## What it answers

| Method or function                                                       | Answers                                                                                                                                                                     |
| ------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `node(sourceID)`, `sourceIDOf(name)`, `nodes()`                          | A declaration, the declaration a name refers to in this model, every node                                                                                                   |
| `chainOf(struct)`, `sourceChain(struct, modelDef)`                       | The `sourceID`s a source derives from, itself first, through `extends`, renames and query bases; a hop that does not resolve still names its id. The path report reads it |
| `refinementChain(sourceID)`                                              | The sources a declaration refines, nearest first, stopping at a query-shaped hop                                                                                            |
| `joinsOf`, `fieldJoinsOf`, `filterJoinsOf`, `columnComputedThroughJoin`, `joinedReadsOf` | A declaration's joins, what each field and its `where:` read through them, and whether a column holds a value computed through a join upstream                           |
| `reachableSourceIDs(roots, modelDef)`                                    | Every `sourceID` a set of published sources reads, through bases, composites, pipelines and joins. A pipeline too deep to read is scanned whole, so it errs toward reached |
| `reachPersisted(…)`                                                      | From one source, the persisted sources and the raw leaves a chained build reaches, stopping at each persisted source the build plan names                                 |

## Rules the readers rely on

- **Persistence follows `extend` and renames, never a query-shaped hop.** An extension or rename of a
  persisted source shares its table; a query-shaped source is where a stored table stands for
  everything below it. A pipeline reference reads another source's table but inherits none of its
  annotations.
- **The plan decides what is persisted, not the annotation.** `reachPersisted` asks the build plan,
  since nothing on an inherited definition says which name declared the table.
- **An extension's own joins are not in its base's table.** `reachPersisted` follows the joins a
  persisted extension adds, and nothing else.
- **Unknown is never "nothing".** A pipeline nested too deep, a base the registry cannot resolve, or a
  reference with no identity counts as reaching an unidentified source.
- **A rollup is keyed by its own `sourceID`**, `<rollup>@<declaring model>.preaggregate.malloy`, and is
  planned only in the model that declares its base, so the build plan lists it once.
- **Cross-connection joins never reach the map.** Malloy refuses a join to another origin connection
  in the author's file (`join-connection-mismatch`), and a re-root keeps each source on its own
  connection or its extract's catalog.
