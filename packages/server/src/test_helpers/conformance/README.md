# test_helpers/conformance

## Purpose

Runners and comparison tables that check materialization against live
answers and against an older Publisher. A package goes through the real
production path (an `Environment`, `Package.create`, the package's own
build plan and bind), every query runs live and then served, and the two
answers are compared. The same machinery plans a package with two
Publisher checkouts and classes every difference between the plans.

It holds no production code and no specs of the serving path itself: the
specs that use it are the R4 component tests
(`packages/server/tests/component/r4/`), the materialization goldens, the
extract integration tests, and the per-dialect describe and origin-read
specs in `service/extracts/` and `service/materialization/run/`. General
test helpers are in the [parent directory](../README.md).

## Interface

- [`package_runner.ts`](package_runner.ts): the package-case runner
  (`runPackageCase`, `answerOf`, `withSwitch`, `freshLoadPool`). Used by
  most component tests under `tests/component/` and by the runners below.
- [`answer_difference.ts`](answer_difference.ts): the one comparison
  module. `rowDifference` (R4's: rows as a multiset, a float tolerance,
  held to the query's stated ordering) and `strictRowDifference` /
  `strictFieldDifference` (the cutover's: strings exact, result metadata
  field by field). A difference is reported by its place, never by a value.
- [`extract_runner.ts`](extract_runner.ts): `openExtractEnvironment`, the
  same path for extracts over a managed DuckLake catalog in Postgres.
  Opt-in: needs `PUBLISHER_TEST_POSTGRES_URL`.
- [`v1_cutover_runner.ts`](v1_cutover_runner.ts):
  `runV1CutoverConformance`, one row per query, classified live against
  cutover. A supported entry point for Credible's private CI, run through
  `packages/server/scripts/v1-cutover-conformance.ts`.
- [`plan_snapshot.ts`](plan_snapshot.ts): `planSnapshot`, one package's
  build plan as data keyed by `sourceID` (a load refusal is a snapshot too).
- [`plan_diff.ts`](plan_diff.ts): `diffPlans`, which classes each
  difference between two snapshots into `DIFF_CLASSES` (the expected
  changes, or `unexpected`).
- [`plan_diff_runner.ts`](plan_diff_runner.ts): `runPlanDiff`, which runs
  each side's snapshot in its own checkout and process over one staged copy.
  Exit codes 0 (only expected classes), 1 (an `unexpected` one), 2 (could
  not run). Run through the same script's `--plan-diff` and
  `--plan-snapshot` modes.
- [`plan_diff_twins.ts`](plan_diff_twins.ts): writes a package twin with
  failing incremental keys removed, so the rest of the plan is still
  compared.
- [`strict_origin.ts`](strict_origin.ts): `PUBLISHER_TEST_STRICT_ORIGIN=1`
  makes the origin compare strings case-insensitively and capture no stored
  schema, so DuckDB-based tests take the paths a stricter warehouse takes.
  Read by `package_runner.ts` and `tests/component/r4/harness.ts`.
- [`dialect_describe.ts`](dialect_describe.ts) and
  [`dialect_origin_read.ts`](dialect_origin_read.ts): table-driven
  harnesses each dialect's extract-describe and exact-read specs state their
  answers in.

Specs here (`answer_difference.spec.ts`, `plan_diff.spec.ts`,
`plan_diff_twins.spec.ts`, `plan_snapshot.spec.ts`) test the comparison and
diff logic and run with `bun run test:unit`. The component tests that use
the runners run with `bun run test:component`.

## Domain model

Test-side records only:

- `Answer` and `Outcome` (`package_runner.ts`): what one query returned,
  live or served, or its error.
- `PlanSnapshot`, `SnapshotSource`, `SnapshotRefusal`, `SnapshotFinding`
  (`plan_snapshot.ts`): a build plan as comparable facts.
- `DiffRow` and `DiffClass` (`plan_diff.ts`); `AcceptedRow` for
  differences an allow-list accepts.
- `CutoverQuery`, `CutoverRow` and `Classification`
  (`v1_cutover_runner.ts`).

## Architecture

`package_runner.ts` is the core; three reporters read what it produces,
all comparing through `answer_difference.ts`: the R4 conformance fixture,
the v1 cutover runner, and the golden capture
(`tests/component/materialization_goldens/package_case.ts`).
`extract_runner.ts` reuses its `answerOf`.

The plan-diff runs two Publisher checkouts, one after the other, each in its
own process, over the same staged directory, so path-derived digests and
content addresses are comparable.

Imports in: production `service/` code (environment, package,
materialization, extracts, connections). Imported by: the specs and tests
listed above and `scripts/v1-cutover-conformance.ts`.

## Where to start reading

1. [`package_runner.ts`](package_runner.ts): the header, then `runPackageCase`.
2. [`answer_difference.ts`](answer_difference.ts): what "the same answer" means.
3. [`plan_diff.ts`](plan_diff.ts): the difference classes.
4. [`v1_cutover_runner.ts`](v1_cutover_runner.ts): the entry point CI calls.
