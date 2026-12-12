# Materialization architecture: the shared runtime contracts

> **Status: proposed skeleton; nothing here ships.** This page names the runtime contracts every
> table Publisher builds goes through, and points at where each is defined today. It records one
> principle the maintainers hold, and lists where today's code departs from it as open findings. It
> invents no design: what is not cited is open.
>
> Here a **contract** is an API shape between Publisher and a host or a client (a plan entry, an
> instruction, a run, a manifest, a status, a serve verdict), not a table's input, output or column
> contract ([inputs §1](inputs.md#1-the-rule-and-its-terms)).

## The principle

Every built table uses the same plan entry, instruction, run, manifest, status, scheduler, and
ownership and reclaim. That holds for a `#(materialize)` source, view or named query, a `#(rollup)`,
an `#(extract)` generation, an `#(index)`, the v1 `#@ persist`, and ingest (proposed) once it lands.
Anything kind-specific in one of those runtime contracts is a finding, to be removed or justified.

A review of this page is invited from the author of the [ingest](ingest-design.md) design, whose tables would be
the next kind to go through these contracts.

## The contracts

### Plan

What a version would build, and what it refuses. Defined today by:

- v0 `BuildPlan` and `PersistSourcePlan`, v1 `BuildPlan` and `BuildPlanEntry`
  ([api-doc.yaml](../api-doc.yaml), [api-doc.v1.yaml](../api-doc.v1.yaml));
- [materialization](materialization.md#retiring-tables-the-plan-no-longer-lists): `sources`,
  `refusedSources`, `omittedSources`, `omittedFiles`, and when a plan is complete;
- [extracts](extracts.md#the-build-plan): an extract's entry, `ExtractPlan`, `neverLive`, its
  freshness window and max;
- [inputs](inputs.md#appendix-b-where-bindings-and-contracts-must-reach): build plans under
  bindings, where different bindings give different build ids.

### Instruction

What a host asks one run to build. Defined today by:

- v0 and v1 `BuildInstructions` and `BuildInstruction`, and `ExtractInstruction`;
- [materialization](materialization.md#every-build-is-strict): an instructed source ends in
  `entries` or `failures`; [driving it from a control plane](materialization.md#driving-it-from-a-control-plane):
  `reseed`, `forceRefresh` and stable names for incremental sources;
- [extracts](extracts.md#building-a-generation): the generation and table name on an extract's
  instruction;
- [build runner](build-runner.md): a Publisher started for one instructed build (proposed).

### Run

One build: its states, trigger, cancellation, and the slot it holds. Defined today by:

- v0 `Materialization` and `MaterializationStatus`, v1 `Run` and `RunStatus`;
- [build a materialization](materialization.md#build-a-materialization): states, the auto-load,
  cancellation, one active run per slot;
- [package versions](package-versions.md#materializations): per-version slots;
- [publisher-v1](publisher-v1.md#concurrency-and-leases): run leases (proposed).

### Manifest

What a run built, bound by the replicas that serve it. Defined today by:

- v0 `BuildManifest` and `ManifestEntry`, v1 `RunManifest` and `ManifestEntry`;
- [freshness](materialization.md#freshness-a-window-and-a-fallback): `freshnessWindowSeconds`,
  `freshnessFallback` and `dataAsOf`, and who stamps them;
- [extracts](extracts.md#manifest-entries): an extract's entry, `snapshot`, `upstreams`;
- [supplying the ledger yourself](materialization.md#supplying-the-ledger-yourself): `ledger`;
- [package versions](package-versions.md#bind-a-version-to-a-build-manifest): binding a manifest.

### Status

What one replica reports about what it serves. Defined today by:

- v0 `PackageStatus` (`serveVerdicts`, `extracts`), v1 `VersionStatus`;
- [the serve verdict](materialization.md#will-it-serve-the-serve-verdict) and
  [extracts per version](extracts.md#status-extracts-per-version);
- [inputs §7](inputs.md#7-the-read): the proposed `…/inputs` read, of which the `extracts[]` rows
  would be one filter.

### Serving verdict

Whether a query is answered from a built table, and why not. Defined today by:

- [the serve verdict](materialization.md#will-it-serve-the-serve-verdict) (`serves`,
  `awaiting_build`, `live`, and each reason), and
  [the path report](materialization.md#which-table-answered-a-query-the-path-report);
- [extracts](extracts.md#the-extract_-errors): the `EXTRACT_*` answers;
- [inputs §5](inputs.md#5-serving-and-refusal): the proposed rule that a source answers from its
  stored table within its bound, stale past its window, and, with no stored table satisfying its
  contract, live (a warehouse-backed source under `live`, with a healthy upstream) or refused (a
  warehouse-backed source under `refuse` or with a broken upstream, and an extract or ingest
  source);
- [freshness](freshness.md): the open freshness decisions.

The v1 spec carries no serve verdict today; where it lives in v1 is open.

## Known divergences

Each is verified on main at the commit this page was written against (`be8cd4e43`), and each is an
open finding: to be removed, or kept with a stated reason. Paths are under
`packages/server/src/service/`.

1. **Plan: extracts are planned by a separate pipeline.** Every other kind is planned in
   `materialization/plan/build_plan.ts`; an extract's entries are joined onto that plan when it is
   served (`materialization/plan_lifecycle.ts:303-304`, `materialization/plan/extract_plan.ts:33`),
   and `build_plan.ts:2600-2601` says extracts are "bound at load, not yet planned".
2. **Plan: `neverLive` is set only on extracts** (`materialization/plan/extract_plan.ts:66,90`;
   false at `materialization/plan/build_plan.ts:2602` and
   `materialization/plan/eligibility_collect.ts:675`). It follows from an extract never being live;
   the open question is whether it should be a property of the freshness rule instead of the kind
   ([freshness](freshness.md), Decision 6).
3. **Instruction: only an extract carries a generation, a fixed table name, or a destination.**
   An extract's instruction requires `extract.generation` and the name `<address>__g<n>`; other
   kinds take the table name the host chooses
   (`materialization/domain/extract_instructions.ts:147-150,179-181,193-197`). Only an extract's
   instruction may carry a `destination`: on a stored table it is retired, and refused
   (`materialization/run/run_instructions.ts:1409-1419`).
4. **Run: extracts build in a pass of their own** after the stored tables
   (`materialization/run/materialization_service.ts:1468,2084,2100`), and in auto mode only an
   extract chooses its generation (`materialization/run/extract_auto_orders.ts:4-8`).
5. **Manifest: freshness is stamped on every entry but an extract's**
   (`materialization/run/freshness_stamp.ts:192-198`), so an extract's entry has `dataAsOf` and no
   window, fallback or max ([extracts](extracts.md#manifest-entries)).
6. **Binding: extract entries are bound into a map of their own**
   (`materialization/binding_lifecycle.ts:1225-1226`).
7. **Status: extracts report in `extracts[]`, not in `serveVerdicts`**
   (`environment.ts:7404`, `package.ts:2526`).
8. **Ownership and reclaim: extract generations follow their own retention.** The reclaimer keeps
   them except when their version is archived or deleted, and expires their snapshots when it drops
   them (`materialization/domain/table_ledger.ts:138-145`, `materialization/run/reclaimer.ts:357`).
9. **Index: `#(index)` has no plan entry, instruction or manifest entry.** The plan lists indexes
   in `indexes[]`, and re-embedding after a run is a step the host follows
   ([re-embedding dimensional indexes](materialization.md#re-embedding-dimensional-indexes-after-a-run)).
10. **Index over extracts, possibly a bug.** `planStoresNothing`
    (`materialization/plan/index_upstreams.ts:105-123`) counts the persist plan, build connections
    and rollup bases, and not extracts; its own comment (`:100-103`) says an index reading an extract
    would then list no upstreams and never be re-embedded. Not yet confirmed by a test.
11. **Serving verdict: a rollup answers live on any store failure, whatever its fallback.** A
    stored table answers live on a run-time read failure only under `freshness.fallback="live"`,
    and returns the error otherwise; a rollup always degrades to its base, "since a rollup only
    accelerates" (`materialization/serve/leg.ts:259-266`;
    [materialization](materialization.md#freshness-a-window-and-a-fallback)).

Checked and not a divergence: the standalone scheduler fires whole-package runs with no
kind-specific logic (`materialization/run/materialization_scheduler.ts:469-484`).

## Open decisions

**Decision 1 (open, for the maintainers): which divergences above are removed, and which are kept
with a reason.**

**Decision 2 (open, for the maintainers): where ingest enters these contracts.** Whether an ingest
is a plan entry of its own package's run, as
[dbt roadmap S6](dbt-roadmap.md#the-open-source-primitives) describes, with its instruction,
manifest entry and status in the same shapes as the others.

*Proposed (by the ingest design's authors; see [ingest §11](ingest-design.md#11-open-questions-and-proposals)):* yes; an ingest is an extract entry
with `origin: ingest` in its package's run, in the extract's shapes.

**Decision 3 (open, for the maintainers): the serve verdict in v1.** Whether v1 status carries one
verdict per built table of every kind, extracts included.
