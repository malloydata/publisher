<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Bindings: what a source reads, and who decides

Status: decided. [What is built](#what-is-built) says which parts are on `main`. This page states the
rule and links to the pages that hold the detail. It describes published versions: an unversioned or
watched package stores no contract, and which parts of the rule it follows is not decided.

## The rule

1. **A model depends on contracts, not tables.** Every table a version reads is an **input**, held to
   a contract stored with the version.
2. **The runtime binds every input explicitly.** A stored table or an extract is one more thing an
   input or a source can be bound to.
3. **Materialization owns the bindings of stored tables and extracts.** When a table can no longer
   serve a source, materialization unbinds the source. The source then answers live where its
   `freshness.fallback` allows that and its own inputs are healthy, or answers the refusal's own error.
4. **Nothing else decides whether a table still matches.** A query, a load or a cache reads the
   binding. It does not work the answer out from the build plan, an address, a column list or an age.
5. **A compiled source is immutable and names handles, not tables.** Only a version's bindings change.

This is the target. [What is built](#what-is-built) lists where the code departs from it.

Which source a table serves is a fact about a version, not about the table: several sources can
share one table, and several versions can serve from it.

```mermaid
flowchart LR
  B["A build commits,<br/>or a host names a manifest"] --> C{"Bind: does the table<br/>hold its column contract?"}
  C -->|yes| BOUND["Bound"]
  C -->|"no, or it cannot be read"| UN["Unbound"]
  BOUND -->|"past its freshness bound, or<br/>found changed by a bind, a read or a build"| UN
  UN -->|"a later bind passes"| BOUND
  BOUND --> T["The query reads the table"]
  UN -->|"fallback is live, and<br/>its inputs are healthy"| L["The query answers live"]
  UN -->|"fallback is refuse, an input<br/>is broken, or an extract"| R["409 SOURCE_REFUSED,<br/>with the finding's code"]
```

A host's manifest bind that meets a transient database error on a table served now is held instead: it
applies nothing, and the tables bound before keep serving.

A query resolves its bindings once, when it is pinned, so every statement it runs sees the same ones.
The exception today is a stored read that fails, below.

## Who owns what

| What                                                                    | Owner                                                                                 | Detail                                                                                                                                    | Code, under `packages/server/src/service/`                                                                              |
| ----------------------------------------------------------------------- | ------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| An input's contract                                                     | Publisher captures it at publish; the version keeps it (behind a host, the host does) | [inputs §2](../inputs.md#2-contracts)                                                                                                     | `inputs/`                                                                                                               |
| Which provider supplies an input                                        | the resolution order                                                                  | [inputs §3](../inputs.md#3-resolution-and-binding)                                                                                        | `inputs/`                                                                                                               |
| Whether an input is bound or refused                                    | the runtime, from the binding check or from the record a host sends                   | [inputs §4](../inputs.md#4-the-binding-check)                                                                                             | `inputs/`; a query reads the loaded copy's verdicts, and the version's slot keeps the last ones for the next load       |
| Whether a stored table or an extract serves a source                    | materialization                                                                       | [materialization](../materialization.md#the-column-contract-and-what-a-bind-checks), [extracts](../extracts.md#readers-are-bound-at-load) | `materialization/binding_lifecycle.ts`; the match itself in `materialization/serve/bind.ts`; `extracts/` for an extract |
| When a loaded copy's bindings change, by a manifest, a run or the store | the binding coordinator, the one writer of these                                      | [server domain §1.5](server-domain.md#15-the-versionslots-runtime-state-and-the-binding)                                                  | `environment/binding/`                                                                                                  |
| When a table found changed is unbound, and bound again                  | materialization                                                                       | [materialization](../materialization.md#the-column-contract-and-what-a-bind-checks)                                                       | `BindingLifecycle` in `materialization/binding_lifecycle.ts`                                                            |
| What one query reads                                                    | the pin, which resolves each handle once                                              | [binding unification](../binding-unification-design.md)                                                                                   | `pin` in `materialization/domain/binding.ts`                                                                            |
| What an unbound source answers                                          | its declared fallback                                                                 | [inputs §5](../inputs.md#5-serving-and-refusal)                                                                                           | `materialization/domain/resolver.ts`                                                                                    |
| Which rows a caller sees                                                | governance, after the binding and never through it                                    | [rule K-1](../materialization-architecture.md#policy-over-data-rule-k-1)                                                                  | `governance/`                                                                                                           |

## Which page holds what

- This page: the rule, its owners and what is built. Other pages link here and do not restate it.
- [Inputs](../inputs.md): contracts, providers, the binding check, and what a refused or unbound source
  answers.
- [Binding unification](../binding-unification-design.md): the design and pull requests that take stored
  tables and extracts to one binding store, resolved at the pin, and one way to deliver the result.
- [The materialization README](../../packages/server/src/service/materialization/README.md): how the
  code does it today, and the module map.

## When you write code

- To learn whether a table serves a source, read the pinned resolution or the serve verdict.
- When a read finds that a table changed, report it to materialization, which unbinds the table and
  reads it again. Do not keep a second record of it.
- Code that departs from the rule today is not a precedent.

## What is built

| Part                                                                                                                         | State                                                                                                                                                                                                                                                                    |
| ---------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Contracts are stored with the version, and by default (`refuseOnDrift`) a broken input refuses only the sources that read it | built, 0.25.0                                                                                                                                                                                                                                                            |
| An input is refused, and healed, without a recompile                                                                         | built, 0.25.0, for a record a host pushes. **Not built** for Publisher's own re-check, which loads a new copy ([inputs §4](../inputs.md#4-the-binding-check))                                                                                                            |
| A query resolves each stored table and extract once, at its pin                                                              | built, 0.26.0                                                                                                                                                                                                                                                            |
| One writer changes a loaded copy's bindings for a manifest, a run or the store                                               | built, 0.27.0. Materialization itself unbinds a table found changed                                                                                                                                                                                                      |
| Binding a new generation of an extract recompiles nothing                                                                    | built                                                                                                                                                                                                                                                                    |
| No query or load reads the build plan to match a table to its source                                                         | **not built.** Read there today by `binding_lifecycle.ts`, `serve_verdicts.ts` and `package_materialization.ts` in `materialization/`, `package/package.ts` and `query/model_serving.ts`                                                                                 |
| A table past its freshness bound is unbound                                                                                  | **not built that way.** It stays in the snapshot, each pin judges its age, and a timer compiles the served copies again when it lapses                                                                                                                                   |
| A query whose stored read fails leaves the next step to materialization                                                      | **not built.** The query reports a missing table, then decides itself whether to answer live                                                                                                                                                                             |
| Binding a stored table recompiles nothing                                                                                    | **not built; planned for 0.31.0** ([#2745](https://github.com/malloydata/publisher/issues/2745)). Today a bind recompiles every model of the loaded copy (`Package.reloadAllModels`), unless its caller allows a skip and nothing the copy was compiled over has changed |
| A version has one binding, however many copies of it are loaded                                                              | **not built.** Each loaded copy holds its own. Decided as SD-K-D3 in [server domain §1.5](server-domain.md#15-the-versionslots-runtime-state-and-the-binding)                                                                                                            |
| An input can be bound to a different table                                                                                   | **not built.** A push that names another target answers 400 ([inputs §3](../inputs.md#the-binding-record))                                                                                                                                                               |

## Two kinds of binding

- An **input's binding** is the choice made for one handle of a version. It is kept in the
  [binding record](../inputs.md#the-binding-record), `bindingRecord` on the wire. As built, the
  record holds only the inputs a model reads: a handle under `stored:`, the prefix reserved for built
  tables, is refused with 400.
- A **stored table's or extract's binding** is that table as serving sees it. It comes from the
  manifest entries bound to the version, not from the binding record, and each loaded copy holds it
  (`Binding` and `Snapshot` in the code).

The two are held apart today: a query reads input verdicts from the loaded copy (the slot keeps the last
ones for the next load), and tables from the copy's `Snapshot`. It checks both.

Several pages say a table is _withdrawn_ or _loses its binding_ where this page says it is unbound.

## Open

- **Does moving an input to a different table recompile the version?** Rule 5 says only bindings change;
  [inputs §3](../inputs.md#refusal-is-a-flag-a-rebind-is-treated-like-a-republish) says it recompiles.
- **Does the binding record hold stored tables?** [Inputs §3](../inputs.md#the-binding-record) says expiry
  marks a stored table's record `refused`; as built, the record holds none.
