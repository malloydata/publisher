# reads

## Purpose

Says what a compiled expression reads: the fields an entry point's gates and
row scope read and the columns they are computed from, and the strings a
query's result orders, groups or compares by. Each walk reads the compiled IR
(through `model/ir`) and returns a value. None runs SQL, reads a setting, logs
or counts.

It does not decide anything from those facts. Whether a stored table may
answer, and under which collation, is decided in [`../serve/`](../serve/README.md).

## Interface

**Public files:** none; outside code enters through the parent module's public
files.

Nothing outside `materialization/` imports this directory (rule R10). Inside:

| Module                 | Exports used outside this directory                                                                                                         | Called by                                                                                                                                                                |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `gate_reads.ts`        | `gateReadsOfQuery`, `queryFilterReadsOfQuery`, `gateReadsOfSource`, `entryGates`, `entryPointGateExprs`, `gateReadNames`, `gateIdentifiers` | `serve/read_admission.ts`, `serve/scope_facts.ts` (at bind), `serve/admission_lookup.ts`, `serve/rollup_gates.ts`, `serve/rollup_zone.ts`, `serve/served_copy_checks.ts` |
| `result_reads.ts`      | `resultReadsOfQuery`, `ResultReads`                                                                                                         | `serve/read_admission.ts`                                                                                                                                                |
| `gate_reads_types.ts`  | `GateReads`, `ColumnOrigin`                                                                                                                 | `serve/admission_lookup.ts`, `serve/read_admission.ts`, `serve/scope_facts.ts`                                                                                           |
| `string_paths.ts`      | `stringPaths`, `holdColumn`                                                                                                                 | `serve/admission_lookup.ts`                                                                                                                                              |
| `gate_paths.ts`        | `fieldPathsIn`                                                                                                                              | `serve/admission_lookup.ts`, `serve/rollup_zone.ts`; `read_walk.ts`, `string_paths.ts`                                                                                   |
| `stored_upstream.ts`   | `IdMembership` (a type)                                                                                                                     | `serve/scope_facts.ts`                                                                                                                                                   |
| `read_walk.ts`         | `bareFieldPath`                                                                                                                             | `plan/materialize_plan.ts`                                                                                                                                               |
| `string_uses.ts`       | none; internal to the two walks                                                                                                             | `read_walk.ts`, `gate_reads.ts`                                                                                                                                          |
| `access_terms.ts`      | `accessTermsOf`, `computedBesideGivens`, `columnsCarried`, `sourceAlone`, `sourceConditions`                                                | `plan/access_reads.ts`, `serve/access_terms_stored.ts`, `service/environment`                                                                                            |
| `record_reads.ts`      | `inexactMemberReads`, `InexactReads`, `StoredMembers`                                                                                       | `serve/inexact_members.ts`                                                                                                                                               |
| `redeclared_builds.ts` | `redeclaredInBuild`                                                                                                                         | `plan/build_plan.ts`                                                                                                                                                     |
| `join_grain.ts`        | `sumsStoredByJoin`, `storedSumByJoin`                                                                                                       | `serve/inexact_members.ts`; `plan/build_plan.ts`                                                                                                                         |
| `redeclared_fields.ts` | `RedeclaredFields`, `AnsweredSource`, `isSameField`                                                                                         | `serve/inexact_members.ts`                                                                                                                                               |
| `string_leaves.ts`     | `stringLeaves`, `StringLeaf`                                                                                                                | `plan/string_reads.ts`, `serve/source_capability.ts`                                                                                                                     |

## Domain model

- **`GateReads`** ([`gate_reads_types.ts`](./gate_reads_types.ts)): what a set
  of expressions reads. `names` is every name read, over-collected on
  purpose. `columns` lists each stored column read, as the names it goes by
  from the expression to the column. Parallel arrays carry, per column, its
  warehouse origin (`columnOrigins`), the stored upstream that holds it
  (`columnUpstreams`) and the names its table may hold it under
  (`columnHeld`). `unresolved` marks a read the walk could not follow; every
  caller fails closed on it.
- **`ResultReads`** ([`result_reads.ts`](./result_reads.ts)): a query's
  string reads split into `ordered` (needs a binary collation) and `grouped`
  (equality only), plus the dialect's `stringCollation` capability.
- **`WalkPolicy`** ([`read_walk.ts`](./read_walk.ts)): what differs between
  the two walks (`GATE_POLICY`, `RESULT_POLICY`): how malformed IR is read,
  the step budget, and how an extension of a stored query-shaped source
  counts.

Gates and row-level access are explained in
[`docs/authorize.md`](../../../../../../docs/authorize.md) and
[`docs/row-level-access.md`](../../../../../../docs/row-level-access.md).

## Architecture

- [`read_walk.ts`](./read_walk.ts) is the one traversal engine. A `ReadWalk`
  follows a name through renames, computed fields, joins and query stages to
  a column, within a step budget, and records facts in a `Reads`.
- [`gate_reads.ts`](./gate_reads.ts) and [`result_reads.ts`](./result_reads.ts)
  are the two entry points over it, under the gate and the result policy.
- [`string_uses.ts`](./string_uses.ts) is the one fail-closed rule both walks
  use to judge how a condition compares a string.
- [`stored_upstream.ts`](./stored_upstream.ts) maps a reached column to the
  stored upstream (by `sourceID`) whose table holds it.
- [`gate_paths.ts`](./gate_paths.ts) and [`string_paths.ts`](./string_paths.ts)
  extract field paths from expressions and say which compared paths are
  strings, for the collation lookups.
- [`gate_reads_types.ts`](./gate_reads_types.ts) holds the shared shapes, so
  no module imports another just for a type.

No state, locks or persistence. The async entry points only await
`readPreparedQuery` on a compiled query.

Imports (rule R11): `domain/`, `model/ir`, `address/digest.ts`,
`governance/authorize_routes.ts`, `governance/gate_classification.ts`,
`core/query_text.ts`, `core/malloy_lexer_core.ts` and `core/malloy_text.ts`.
Imported by `serve/` and by `plan/materialize_plan.ts` (`bareFieldPath`).

## Where to start reading

1. [`gate_reads_types.ts`](./gate_reads_types.ts)
2. [`read_walk.ts`](./read_walk.ts)
3. [`gate_reads.ts`](./gate_reads.ts)
4. [`result_reads.ts`](./result_reads.ts)
