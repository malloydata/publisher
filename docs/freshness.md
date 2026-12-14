# Freshness and scheduling

> **Status: proposed skeleton; nothing here ships.** This page is the home of the annotation pass
> on freshness and schedules that [inputs](inputs.md#9-decided-and-open), the
> [dbt roadmap](dbt-roadmap.md#the-open-source-primitives) and [extracts](extracts.md) defer to. It
> records what is decided elsewhere, points at today's rules, and lists every open decision with
> neutral options. It invents no design: anything not cited to a doc on main is marked proposed or
> open, for the maintainers to settle.

## 1. Scope

Every annotation that carries a freshness or a schedule:

| Annotation | Carries today | Where it is documented |
| --- | --- | --- |
| `#(materialize)` on a source, a view or a named query, and the v1 `#@ persist` | `freshness.window`, `freshness.max` (the bound), `freshness.fallback` | [materialization](materialization.md#freshness-a-window-and-a-fallback) |
| `#(rollup)` | `freshness.window`, `freshness.max`, `freshness.fallback` | [preaggregation](preaggregation.md#freshness) |
| `#(extract)` | `freshness.window` (a signal that a refresh is due), `freshness.max` (the bound; twice the window when it declares none) | [extracts](extracts.md#the-build-plan) |
| `#(index)` | `freshness.window`, `freshness.fallback` in its index policy | [API overview](api-overview.md#key-endpoints) (`indexPolicy`) |
| `publisher.json` `materialization` | `freshness.window`, `freshness.fallback` as the package default; `schedule` (a cron) and `scope` | [materialization](materialization.md#the-persistence-policy-the-publish-gate) |
| A model file's `##` notes | nothing since 0.27.0: `## freshness` is no longer read, and warns `freshness-key-unknown` | [below](#freshness-v1-resolution-and-checks) |
| `#(pipeline) dlt=` (proposed) | `freshness.window`, as the ingest design sketches it | [dbt roadmap](dbt-roadmap.md#who-fills-a-shape) |
| `#(pipeline) dbt=` (proposed) | the cadence key Decision 3 picks for a `#(pipeline) dlt=` source (Decision 2); dependents refresh on dbt runs through S6, whether Publisher's [dbt child](dbt.md) ran it or it ran elsewhere | [dbt](dbt.md#8-freshness-and-scheduling), [dbt roadmap](dbt-roadmap.md#the-open-source-primitives) |

For each, this pass settles the key names, what each key means to a reader (tolerance), what makes a
rebuild happen (trigger) and how a rebuild is done (mode).

## 2. Decided

**Freshness is part of the binding contract.** A binding's contract is its type plus the source's
freshness constraints, and a source with a stored table serves from it under
[inputs §5](inputs.md#5-serving-and-refusal)'s rule ([inputs §9](inputs.md#9-decided-and-open),
items 8 and 13; [dbt roadmap S7](dbt-roadmap.md#the-open-source-primitives) during a dbt run). A
bound stored table or extract generation past its bound is a contract break: on the clock, at
`dataAsOf + freshness.max`, Publisher removes the stored table's binding (`load-table-expired`)
until a new build lands and passes the check. A warehouse-backed source (`#(materialize)`, a
rollup, `#@ persist`) then answers live if `live` applies and its upstream is healthy; an extract
or ingest source, whose data lives only in its copy, is refused with `409 SOURCE_REFUSED`. Every
replica computes the same instant from the same binding record. For extracts this replaces `EXTRACT_EXPIRED` and its
retry on another replica, in 0.25.0. Stale stays separate: past the window and within the bound,
the table serves, marked stale ([inputs §5](inputs.md#5-serving-and-refusal), "Expiry is a contract
break"; [Appendix A](inputs.md#appendix-a-codes-and-warnings)).

**The declaration owns the bound** (decided 2026-12-12, built in 0.25.0): `freshness.max` on each
annotation's own declaration, never inherited, for every kind. A host may tighten it, never loosen
it. With no `freshness.max`, the bound is twice the declared window (Decision 12), which a host's own window, wider or absent, never loosens. The fallback follows the same
tighten-only rule: a declared `freshness.fallback="refuse"` can never be loosened by a host's
manifest entry, which may still tighten a declared `live` to `refuse`; an extract resolves to
`refuse`, fixed (decided 2026-12-12).

## 3. Today

Read the cited sections for the rules. In brief:

- **A window and a fallback** ([materialization](materialization.md#freshness-a-window-and-a-fallback)).
  `freshness.window` is a whole number and one unit (`s`, `m`, `h`, `d`, `w`), aged from the start of
  the run that built the table. `freshness.max` is the bound, from the declaration only.
  `freshness.fallback` is `live` (the default) or `refuse`; `stale_ok` is retired in 0.25.0 (read
  as `refuse`, with the load warning `freshness-stale-ok-retired`) and `fail` before it. A table's
  freshness is its own declaration, else the package default; nothing folds the declarations of
  sources sharing a table ([below](#freshness-v1-resolution-and-checks)). One grammar is checked
  at load on every mechanism.
- **Schedule beside freshness** ([the publish gate](materialization.md#the-persistence-policy-the-publish-gate),
  rules 2 to 4). A `schedule` cron is package-level, requires `scope: version`, is UTC, and is
  mutually exclusive with a freshness window (a fallback beside it is allowed since 0.27.0).
- **What refreshes a table** ([materialization](materialization.md#freshness-a-window-and-a-fallback),
  "A standalone run rebuilds a table past its window"; [the standalone scheduler](materialization.md#the-standalone-scheduler)).
  Standalone, nothing rebuilds a table the moment its window passes: a run does, started on demand
  or by the opt-in cron scheduler. Under a host, the host's manifest decides the freshness fields.
- **Extracts** ([extracts](extracts.md#the-build-plan)). `freshness.window` is only a signal that a
  refresh is due. `freshness.max` is the bound, read from the tag only (twice the window when it
  declares none); past it readers answer `409 SOURCE_REFUSED` with `load-table-expired` (§2's rule;
  `EXTRACT_EXPIRED` before 0.25.0). An extract only has to be fresh enough when the query
  began: its expiry is evaluated once, at the query's pin, and holds for every statement of it. There is no fallback, since an extract is never live.
- **dbt** ([dbt roadmap S6 and S7](dbt-roadmap.md#the-open-source-primitives)). A finished dbt run
  is the "new data arrived" event, and its dependents rebuild. S7's run-started call, which holds
  dependents' builds while a run is in progress, is open for an external run and needless for a
  run of Publisher's [dbt child](dbt.md) (proposed); the run's start time used as `dataAsOf` is
  Decision 10.
  A `#(pipeline) dlt=` source's `freshness.window` is the ingest design's author cadence, pending this pass
  ([who fills a shape](dbt-roadmap.md#who-fills-a-shape)).

**The host's half.** When a host drives builds, how it fires a refresh, retries and backs off is
documented by the host, not here. This page covers what Publisher reads, plans, reports and serves.

## Freshness v1: resolution and checks

Built in 0.27.0, the declaration half of the approved freshness design v1. Its run half (schedule
semantics, skipping a table whose inputs have no new data, refreshing an index, and status) is a
separate change.

**Resolution.** A table's freshness is its own declaration, else the package default
(`materialization.freshness` in `publisher.json`), else none. Nothing else is consulted. Each key
resolves on its own; `freshness.max` is read from the table's own declaration only.

| Table | Over a source with a stored table | Over a live source |
| --- | --- | --- |
| Rollup | follows that table: each key it does not write is the table's | its own `window`, `max` and `fallback`, else the package default |
| Index | follows that table's builds | its own window, else the package default window, else the package schedule |
| Extension with no table of its own | follows that table; its own keys are not read | does not apply |

In 0.27.0 a rollup's own keys over a stored base are still read, and warned; from 0.28.0 they fail
the load. Nothing folds the declarations of sources that share one table: each keeps its own on
the build plan, and a standalone run stamps the table with the declaration of the source whose
`sourceID` sorts first.

**Checks.** Each is a package warning in 0.27.0 and fails the load from 0.28.0.

| # | Code | Fires on |
| --- | --- | --- |
| 1 | `freshness-schedule-with-window` | `materialization.schedule` together with any window: the package default, or one on a source, rollup or index |
| 2 | `freshness-reader-fresher-than-input` | a stored table with a shorter window than the stored table it is built from, or a window when that table has none |
| 3 | `freshness-key-on-follower` | a freshness key on a rollup, index or extension whose source has a stored table |
| 4 | `freshness-shared-table-mismatch` | sources sharing one table with different resolved freshness (`24h` equals `1d`) |
| 5 | `freshness-max-below-window` | `freshness.max` shorter than the window the table takes from the package default or the table it follows |
| 6 | `freshness-fallback-not-allowed` | `freshness.fallback` on `#(index)` |
| 7 | `materialization-key-unknown` | a key under `materialization` other than `scope`, `schedule`, `freshness` and the deprecated `queryMetadata`; `freshness.max` there has its own message, pointing to the table's annotation |
| 8 | `freshness-key-unknown` | a key in `materialization.freshness` other than `window` and `fallback` (`check` included), `refresh=` on `#(index)`, and a model file's `## freshness` |
| 9 | `freshness-max-below-schedule-gap` | under a schedule, `freshness.max` shorter than the longest gap between firings |

Some cases already fail the load with an older code, which is unchanged: `freshness.max` shorter
than the window the same declaration gives (the route's `-invalid` code, and `extract-invalid` for
an extract against its resolved window); any unknown key in the `freshness` group of an
annotation (the route's unknown-key code); and `freshness.fallback` on `#(extract)`
(`extract-unknown-key`).

**The chain rule (check 2).** A link is read from the build plan's edges:

- **Certain:** a source built directly on a stored source, through `extend` or a rename. It fails
  the load from 0.28.0.
- **Structural:** a link through a persisted view, a named query or a rollup's join. It stays a
  warning, with the same message.
- **None:** a reference join reads the joined source at query time, and an inlined join inlines
  the joined source's warehouse SQL, so neither builds the reader from the joined stored table, and
  neither is checked. A `#(materialize)` source over a query on a stored source builds from the
  warehouse, so it has no link either.

A source the plan omits or refuses is not checked, and nor is a package whose plan fails.

## 4. Proposed: refresh keys

This section brings in a refresh draft the maintainers hold. Every key and rule in it is
**proposed**, and each is open until the maintainers decide it, except rule 7, which the testing
design decides. It separates three questions that
today's keys blur:

| Question | Keys |
| --- | --- |
| **Tolerance:** how stale may an answer be? | `freshness.window`, `freshness.fallback`, and `freshness.max` |
| **Trigger:** when is a rebuild started? | `refresh.cron`, `refresh.on`, `refresh.check`, `refresh.paused` |
| **Mode:** how is it rebuilt? | `refresh.mode` |

### Keys (proposed)

| Key | Proposed meaning |
| --- | --- |
| *(no trigger key)* | keep the table inside its `freshness.window`: the scheduler starts a rebuild early enough that it lands before the window passes |
| `refresh.cron="0 6 * * *"` | rebuild at these times: 5-field, UTC, the grammar `schedule` has today. A package default, or per source |
| `refresh.on="change"` | rebuild when an input reports new data, the [inputs §6](inputs.md#6-drift-and-recovery) "new data arrived" event |
| `refresh.check="<sql>"` | a cheap query whose answer changes when the data does. When the table comes due, the check runs first, and an unchanged answer skips the rebuild and counts the table as verified fresh as of the check |
| `refresh.paused=true` | no rebuilds; readers still get the freshness rules |
| `refresh.mode="incremental"` | today's `refresh="incremental"`, with `watermark=`, `merge_key=` and `lookback=` as [today](materialization.md#incremental-refresh); `refresh="incremental"` kept as a synonym for a deprecation window |
| `freshness.max` on a stored table | past it the table loses its binding, and the source answers as [Decision 6](#5-open-decisions) says: live for a warehouse-backed source under `live` with a healthy upstream; refused under `refuse`, with a broken upstream, or for an extract or ingest source. Optional; with none, the bound is twice the window (Decision 12). **Adopted and built in 0.25.0**, on every kind's own declaration ([materialization](materialization.md#freshness-a-window-and-a-fallback)) |

Triggers compose as a union: any of them may start a rebuild, and none changes what readers are
promised. `freshness.window` still says when data is late, and the bound still says when the stored
table stops answering; what answers then is Decision 6's rule.

### Rules (proposed)

The draft's rules, numbered as it numbers them. Three are left out of this list: rule 4 (a failing
refresh backs off and never disarms) concerns the host's firing and backoff, which the host
documents; rule 5 (a missed occurrence) is Decision 8; and rule 9 (one duration grammar) is
already Publisher's [one grammar](materialization.md#freshness-a-window-and-a-fallback).

1. **Intermediates inherit.** A table with no window of its own takes the tightest window of
   everything that reads it, and status shows the resolved window.
2. **A reader cannot be fresher than its input.** A `1h` table over a `24h` table is a load finding
   with a fix: tighten the input, or loosen the reader. See Decision 7.
3. **One table, several binders.** Windows fold to the narrowest, as today. Crons fold to the union:
   every binder's occurrences fire. This would remove the stated reason for "`schedule` requires
   `scope: version`". See Decision 9.
6. **A rebuild replaces only what is due.** A cron or an event rebuilds the tables it names and what
   depends on them, and reuses the rest.
7. **A rebuilt table swaps in only if its tests pass** (decided: the
   [testing design](testing-design.md#decided)'s D8). When an error-severity `#(test)` fails on the
   new build, the last good table keeps serving and status says why.
8. **A build that cannot fit its window is a finding**, at build time, with the measured duration.
10. **Standalone parity.** With the standalone scheduler on, the no-trigger default keeps tables
    inside their windows, as a host does.
11. **Status answers "why".** Per table: the resolved window and where it came from, its age, when
    it is next due, the last trigger, and why a rebuild was skipped (`no_new_data`, `paused`,
    `upstream_late`, `inside_window`, `test_failed`; names pending).

## 5. Open decisions

Each is open, for the maintainers, except Decisions 2, 6, 10 and 12, which are decided. Options are listed without a recommendation.

**Decision 1 (open, for the maintainers): one name for the window and the bound across annotations.**
Today a stored table has a window and a fallback, and an extract has a window and a max; inputs
speaks of a "window" and a "bound". Options:
(a) `freshness.window` and `freshness.max` everywhere, `freshness.fallback` only where a live answer
is possible (Decision 6);
(b) keep each annotation's keys as today, and define "bound" per annotation in this page;
(c) other names, chosen once and applied to every annotation in §1.

**Decision 2 (decided): a dbt schedule key, or the host's refresh stream.**
A `#(pipeline) dbt=` provider's tables are rebuilt by dbt, wherever it runs. Options:
(a) no Publisher key: dependents rebuild on S6's "new data arrived", and any cadence belongs to
whoever runs dbt;
(b) a Publisher key (`refresh.cron`, say) on the `#(pipeline) dbt=` injection point that Publisher or the host
reads;
(c) leave it to each host's refresh stream, with nothing in the package.
Decided: (b), as one cadence rule for dbt and ingest: the cadence key is whatever Decision 3 picks
for `#(pipeline) dlt=`, written on the `#(pipeline) dbt=` injection point. It is read by Publisher's standalone
scheduler when Publisher runs dbt in its [dbt child](dbt.md#8-freshness-and-scheduling), and by the
host under a control plane. There is no `dbt.schedule` key. If Decision 3 picks a cron trigger,
Decision 5 (schedule beside freshness) applies to `#(pipeline) dbt=` as it does to `#(pipeline) dlt=`. On an
external run, the cadence is the external scheduler's, and the `freshness.*` keys still set the
dependents' tolerance.

**Decision 3 (open, for the maintainers): ingest cadence.** The ingest (dlt) design proposes
a `#(pipeline) dlt=` source's `freshness.window` as the author's cadence
([dbt roadmap](dbt-roadmap.md#who-fills-a-shape)). Options:
(a) `freshness.window` is both tolerance and cadence, as the ingest design proposes;
(b) `freshness.window` is tolerance only, and cadence is a trigger key (`refresh.cron`) or the
no-trigger default of §4;
(c) an ingest-specific cadence key.

**Decision 4 (open, for the maintainers): who computes the next fire time.**
One host fires a refresh at `dataAsOf + window − min(build estimate, window / 2)`. Options:
(a) Publisher computes the next due time and reports it (rule 11's "next due"), and a host may use
it or not;
(b) only the host computes it, and Publisher reports age and window only;
(c) Publisher computes it for its standalone scheduler only (rule 10), and a host computes its own.

**Decision 5 (open, for the maintainers): schedule beside freshness.**
[The publish gate](materialization.md#the-persistence-policy-the-publish-gate), rule 3, makes
`schedule` and `freshness` mutually exclusive. The refresh draft lets a cron sit beside a window.
Options:
(a) keep them mutually exclusive;
(b) allow both: the cron is the trigger, and the window and bound are the tolerance;
(c) allow both only with a bound (`freshness.max`), so a cron that stops firing is noticed.

**Decision 6 (decided): `freshness.fallback="live"` survives for warehouse-backed stored
tables, and `refuse` opts out.** Within the window a source answers from its table; past the
window and within the bound, from its table marked stale. When no stored table satisfies the
contract (none built, past its bound, or failing its check), a warehouse-backed source
(`#(materialize)`, a rollup, `#@ persist`) under `live` answers live on the warehouse if its
upstream is healthy, and is refused if the upstream is broken; an extract or ingest source is
refused, since it has no warehouse to fall back to. A rollup falls to its base source, which
follows the same rule. During a dbt run, past the bound, a warehouse-backed source under `live`
answers live, marked `upstream_rebuilding`, since the answer may mix old and new relations; an
extract or ingest source is refused ([inputs §5](inputs.md#5-serving-and-refusal),
[S6 and S7](dbt-roadmap.md#the-open-source-primitives)). The default stays `live`. A
warehouse-backed source opts out with `freshness.fallback="refuse"`, for an author whose live query
is too costly: when no stored table satisfies its contract it answers `409 SOURCE_REFUSED` instead
of running live. `refuse` changes only that case; within the bound the table still answers, marked
stale past the window. `refuse` is a new value, its name signed off; the retired `fail` stays
retired. `stale_ok` is retired in 0.25.0: it is read as `refuse` past the bound, with the load
warning `freshness-stale-ok-retired` telling the author to write `refuse`; within the bound the table serves
stale anyway, so nothing else it said is lost.

**Decision 7 (open, for the maintainers): a reader fresher than its input** (rule 2). Today
[materialization](materialization.md#freshness-a-window-and-a-fallback), "A table is never fresher
than what it read", anchors such a table at its input's `dataAsOf` and rebuilds a carried input of
unknown or expired age in the same run, with no finding. Options:
(a) keep today's anchoring and rebuild, with no finding;
(b) add rule 2's load finding, and keep the anchoring as the runtime rule;
(c) replace the anchoring with the finding, refusing the pair until the author changes a window.

**Decision 8 (open, for the maintainers): a missed occurrence.** The refresh draft's rule 5 says a
cron fire that meets an in-flight run fires once when that run ends. Today the standalone scheduler
[coalesces](materialization.md#the-standalone-scheduler) such a fire ("the in-flight build covers
the occurrence"), and recovers exactly one occurrence missed across a restart. Options:
(a) keep coalescing: the in-flight run covers it;
(b) fire once when the in-flight run ends, as rule 5 says;
(c) fire once when it ends only if the in-flight run started before the occurrence's data cut-off.

**Decision 9 (open, for the maintainers): crons on one shared table** (rule 3). Options:
(a) keep "`schedule` requires `scope: version`";
(b) fold every binder's cron into a union and drop that rule;
(c) allow one cron per table and refuse a second binder's.

**Decision 10 (decided): is S6's `asOf` normative for hosts?**
[S6](dbt-roadmap.md#the-open-source-primitives) took `asOf` from `run_results.json`'s
`generated_at`. One host keeps `dataAsOf` at the run's start, because a host that rounds data age
down takes the earlier time. Options:
(a) the run's start;
(b) `generated_at`;
(c) host-defined, with Publisher accepting either.
Decided: (a), `dataAsOf` is the run's start, never a later time. A run of the
[dbt child](dbt.md#4-plan-run-and-manifest) uses the time Publisher started the child process. The
external route uses `metadata.invocation_started_at` from `run_results.json`
([schema v6](https://schemas.getdbt.com/dbt/run-results/v6.json)), or a run start the caller sends (`runStartedAt`);
with neither (dbt-core 1.9's artifact has no `invocation_started_at`, and its `elapsed_time` starts
after dbt initializes, so `generated_at` less `elapsed_time` is later than the start), the route
refuses the call rather than take a later time. S6 is updated to match.
In the dbt child's generations mode, a relation carried forward by `dbt clone` keeps the
`dataAsOf` of the relation it was cloned from ([dbt §4](dbt.md#4-plan-run-and-manifest)).

**Decision 11 (open, for the maintainers): adopt the refresh keys.** Whether §4's `refresh.*` keys,
`freshness.max` on stored tables, and rules 1 to 3, 6 to 8, 10 and 11 are adopted, in whole or in
part, and under which names.

**Decision 12 (decided): a stored table with no bound gets a default bound.** A stored table that
declares a `freshness.window` and no `freshness.max` gets a default bound of twice its declared window,
unless the author sets one. Past that default bound it is treated exactly as past an explicit
bound, by Decision 6's rule: a warehouse-backed source under `live` answers live with a healthy
upstream, and otherwise it is refused. (Options considered: a default derived from the window,
chosen; no end; a package-level default.) The default bound applies to dbt-provided sources too;
what such a source answers past it is Decision 13.

**Decision 13 (open, for the maintainers): a dbt-provided source past its bound.** Raised with
dbt as a pipeline origin ([dbt](dbt.md#3-where-the-data-lands); relayed, to confirm with Kyle).
A dbt-provided source's bound comes from the `freshness.*` keys on its `#(pipeline) dbt=` injection point
(Decision 2), with Decision 12's default when it sets a window and no bound. In place there is no
past-bound question: a plain source over an in-place dbt relation reads that relation live while
its contract check passes, and is refused when the check fails
([inputs §5](inputs.md#5-serving-and-refusal)); a stored table over it follows Decision 6. In the opt-in generations mode, a source over a dbt relation reads
only a bound generation, so the question is what "live" means there. Decision 6 stands either
way: a warehouse-backed stored table over a bound generation can still answer live, on that
generation, under `live`. Options for a plain source over a generation, past its bound:
(a) it keeps answering from the bound generation, marked stale, since the generation is the data
itself, not a copy of it;
(b) it is refused, as an extract or ingest source is;
(c) it answers from the bound generation under `live` and is refused under `refuse`, as
Decision 6 reads for a stored table.

## 6. Pending names

The cadence key on `#(pipeline) dbt=` (Decision 2) is pending with the [dbt](dbt.md#12-the-names) names. Every
name in §4 is pending: `refresh.cron`, `refresh.on`, `refresh.check`, `refresh.paused`,
`refresh.mode`, `freshness.max` on stored tables, and the skip reasons `no_new_data`, `paused`,
`upstream_late`, `inside_window` and `test_failed`. `freshness.max` on stored tables is adopted
(2026-12-12), and the load warning for a retired `stale_ok` is `freshness-stale-ok-retired`.
`refuse` itself is signed off.
