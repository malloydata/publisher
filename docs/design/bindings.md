<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Bindings: what a source reads, and who decides

Status: decided. [What is built](#what-is-built) says which parts are on `main`. This page states the
rule and links to the pages that hold the detail.

## The rule

1. **A model depends on contracts, not tables.** Every table a version reads is an **input**, held to
   a contract stored with the version.
2. **The runtime binds every input explicitly.** A stored table or an extract is one more thing an
   input or a source can be bound to.
3. **Materialization owns the bindings of stored tables and extracts.** When a table can no longer
   serve a source, materialization unbinds the source. The source then answers live where its
   `freshness.fallback` allows that, or answers the refusal's own error.
4. **Nothing else decides whether a table still matches.** A query, a load or a cache reads the
   binding. It does not work the answer out from the build plan, an address, a column list or an age.
5. **A compiled source is immutable and names handles, not tables.** Only a version's bindings change.

Which source a table serves is a fact about a version, not about the table: several sources can
share one table, and several versions can serve from it.

```mermaid
flowchart LR
  B["A build commits,<br/>or a host names a manifest"] --> C{"Bind: does the table<br/>hold its column contract?"}
  C -->|yes| BOUND["Bound"]
  C -->|"no, or it cannot be read"| UN["Unbound"]
  BOUND -->|"past its freshness bound, or<br/>found changed by a bind or a read"| UN
  UN -->|"a later bind passes"| BOUND
  BOUND --> T["The query reads the table"]
  UN -->|"fallback is live, and<br/>its inputs are healthy"| L["The query answers live"]
  UN -->|"fallback is refuse,<br/>or an extract"| R["409 SOURCE_REFUSED,<br/>with the finding's code"]
```

A query resolves its bindings once, when it is pinned, so every statement it runs sees the same ones.

## Who owns what

| What                                                 | Owner                                                                                 | Detail                                                                                                                                    | Code, under `packages/server/src/service/`                        |
| ---------------------------------------------------- | ------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------- |
| An input's contract                                  | Publisher captures it at publish; the version keeps it (behind a host, the host does) | [inputs §2](../inputs.md#2-contracts)                                                                                                     | `inputs/`                                                         |
| Which provider supplies an input                     | the resolution order                                                                  | [inputs §3](../inputs.md#3-resolution-and-binding)                                                                                        | `inputs/`                                                         |
| Whether an input is bound or refused                 | the runtime, from the binding check or from the record a host sends                   | [inputs §4](../inputs.md#4-the-binding-check)                                                                                             | `inputs/`, held on the version's slot                             |
| Whether a stored table or an extract serves a source | materialization                                                                       | [materialization](../materialization.md#the-column-contract-and-what-a-bind-checks), [extracts](../extracts.md#readers-are-bound-at-load) | `materialization/binding_lifecycle.ts`, `materialization/domain/` |
| When a loaded copy's bindings change                 | the binding coordinator, the one writer                                               | [server domain §1.5](server-domain.md#15-the-versionslots-runtime-state-and-the-binding)                                                  | `environment/binding/`                                            |
| What one query reads                                 | the pin, which resolves each handle once                                              | [binding unification](../binding-unification-design.md)                                                                                   | `pin` in `materialization/domain/binding.ts`                      |
| What an unbound source answers                       | its declared fallback                                                                 | [inputs §5](../inputs.md#5-serving-and-refusal)                                                                                           | `materialization/domain/resolver.ts`                              |
| Which rows a caller sees                             | governance, after the binding and never through it                                    | [rule K-1](../materialization-architecture.md#policy-over-data-rule-k-1)                                                                  | `governance/`                                                     |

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

| Part                                                                                            | State                                                                                                                                                                                                                                                                               |
| ----------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Contracts are stored with the version, and a broken input refuses only the sources that read it | built, 0.25.0                                                                                                                                                                                                                                                                       |
| An input is refused, and healed, without a recompile                                            | built, 0.25.0                                                                                                                                                                                                                                                                       |
| A query resolves each stored table and extract once, at its pin                                 | built, 0.26.0                                                                                                                                                                                                                                                                       |
| One writer changes a loaded copy's bindings                                                     | built, 0.27.0                                                                                                                                                                                                                                                                       |
| Binding a new generation of an extract recompiles nothing                                       | built                                                                                                                                                                                                                                                                               |
| No query or load reads the build plan to match a table to its source                            | **not built.** Some still do, inside materialization and outside it                                                                                                                                                                                                                 |
| Binding a stored table recompiles nothing                                                       | **not built.** A bind that changes a table's name recompiles every model of the loaded copy (`Package.reloadAllModels`). Planned in [publisher-v1](../publisher-v1.md#compiled-models), "Bindings leave the compile" ([#2745](https://github.com/malloydata/publisher/issues/2745)) |
| A version has one binding, however many copies of it are loaded                                 | **not built.** Each loaded copy holds its own. Decided as SD-K-D3 in [server domain §1.5](server-domain.md#15-the-versionslots-runtime-state-and-the-binding)                                                                                                                       |
| An input can be bound to a different table                                                      | **not built.** A push that names another target answers 400 ([inputs §3](../inputs.md#the-binding-record))                                                                                                                                                                          |

## Two kinds of binding

- An **input's binding** is the choice made for one handle of a version. It is kept in the
  [binding record](../inputs.md#the-binding-record), `bindingRecord` on the wire. As built, the
  record holds only the inputs a model reads: a handle under `stored:`, the prefix reserved for built
  tables, is refused with 400.
- A **stored table's or extract's binding** is that table as serving sees it. It comes from the
  manifest entries bound to the version, not from the binding record, and each loaded copy holds it
  (`Binding` and `Snapshot` in the code).

The two are held apart today: input verdicts on the loaded copy, tables in its `Snapshot`. A query checks
both.

Several pages say a table is _withdrawn_ or _loses its binding_ where this page says it is unbound.
