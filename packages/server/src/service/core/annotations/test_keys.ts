// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `#(test)` route's closed key set (docs/testing.md, D3), typed by
 * placement. The registry (`PUBLISHER_ROUTES.test`) holds these tables as
 * its `keyTypes` and `keyTypesByPlacement`, and takes their union as its
 * keys, so a key no placement reads is `test-unknown-key`; the reader
 * (test_note.ts) reads a placement's own keys and types from the registry,
 * so a key written where it does not belong is `test-invalid` and the
 * message names where it does.
 */

import type { KeySpec } from "./key_spec";

/** The placements a `#(test)` note attaches to (D2). */
export const TEST_PLACEMENTS = [
   "source",
   "query",
   "dimension",
   "measure",
] as const;

export type TestPlacement = (typeof TEST_PLACEMENTS)[number];

/** The access outcomes `expect.refused=` names, as the access record does. */
export const REFUSAL_OUTCOMES: ReadonlySet<string> = new Set([
   "denied_lock",
   "denied_filter",
   "refused_surface",
]);

/** Keys every test may write, whatever it is on, by dotted path. */
export const TEST_KEY_TYPES: Readonly<Record<string, KeySpec>> = {
   on: {
      value: ["fixtures", "data", "both"],
      note: "where it runs: `fixtures` by default on a named query, `both` elsewhere",
   },
   severity: { value: ["error", "warn"], note: "`error` by default" },
   max_failures: {
      value: "integer",
      note: "at least 0, the failing rows a test allows; 0 by default",
   },
   tags: { value: "strings" },
   now: { value: "string", note: "an ISO timestamp with its zone" },
   timezone: { value: "string", note: 'an IANA zone such as "Europe/Berlin"' },
   skip: {
      value: "string",
      note: "the reason; a bare `skip` is `test-invalid`",
   },
   xfail: { value: "string", note: "the reason" },
   name: {
      value: "string",
      note: "one test's name, in place of the derived one",
   },
   description: { value: "string" },
   audience: {
      value: ["readers", "maintainers"],
      note: "`readers` by default for an error, `maintainers` for a warning",
   },
   run_as: {
      value: ["system", "caller"],
      note: "`caller` by default for an expected refusal, `system` otherwise",
   },
   givens: { value: "named-values" },
   fixtures: {
      value: "string",
      note: "a fixture set under `tests/fixtures/`",
   },
   fixture_rows: { value: "fixture-rows" },
   use: {
      value: "string",
      note: "a view of the source, or a named query, that returns the failing rows",
   },
   limit: {
      value: "integer",
      note: "at least 1, the failing rows a run shows its caller; 10 by default",
   },
};

/** A dimension's own keys: dbt's generic tests, and a range. */
const DIMENSION_KEY_TYPES: Readonly<Record<string, KeySpec>> = {
   unique: { value: "flag" },
   not_null: { value: "flag" },
   accepted_values: { value: "values" },
   relationships: {
      value: "string",
      note: 'one field of another source, `"<source>.<field>"`',
   },
   "range.min": { value: "number" },
   "range.max": { value: "number" },
   where: { value: "string", note: "a filter on the rows checked" },
};

/**
 * Each placement's own keys, by dotted path. A measure is one value per
 * query, so the row checks (`unique`, `accepted_values`, `relationships`)
 * are a dimension's alone. A source's `unique=[…]` and `not_null=[…]` name
 * its columns, so a stored table's output columns, which no field declares,
 * can be tested.
 */
export const TEST_KEY_TYPES_BY_PLACEMENT: Readonly<
   Record<TestPlacement, Readonly<Record<string, KeySpec>>>
> = {
   query: {
      "expect.rows": { value: "rows" },
      "expect.file": { value: "string", note: "a CSV in the package" },
      "expect.empty": { value: "flag" },
      "expect.refused": { value: [...REFUSAL_OUTCOMES] },
      "expect.error": { value: "string", note: "an error code" },
      "tolerance.abs": { value: "number", note: "at least 0" },
      "tolerance.rel": { value: "number", note: "at least 0" },
      cases: { value: "cases" },
   },
   dimension: DIMENSION_KEY_TYPES,
   measure: {
      not_null: DIMENSION_KEY_TYPES.not_null,
      "range.min": DIMENSION_KEY_TYPES["range.min"],
      "range.max": DIMENSION_KEY_TYPES["range.max"],
      where: DIMENSION_KEY_TYPES.where,
   },
   source: {
      unique: { value: "columns", note: "the source's key" },
      not_null: { value: "columns" },
      "relationships.fields": {
         value: "fields",
         needs: { "relationships.to": '["<source>.<field>"]' },
      },
      "relationships.to": {
         value: "fields",
         note: "each `<source>.<field>`, all of one source, paired with `relationships.fields`",
         needs: { "relationships.fields": '["<field>"]' },
      },
      "rows.min": { value: "integer", note: "at least 0" },
      "rows.max": { value: "integer", note: "at least 0" },
      "recency.field": {
         value: "column",
         needs: { "recency.max_age": '"<duration>"' },
      },
      "recency.max_age": {
         value: "duration",
         needs: { "recency.field": '"<column>"' },
      },
      where: { value: "string", note: "a filter on the rows checked" },
   },
};

/** The top-level keys of a table of typed paths. */
function topKeys(types: Readonly<Record<string, KeySpec>>): string[] {
   return Object.keys(types).map((p) => p.split(".")[0]);
}

/** Every top-level key the route reads, on some placement. */
export const TEST_KEYS: ReadonlySet<string> = new Set([
   ...topKeys(TEST_KEY_TYPES),
   ...Object.values(TEST_KEY_TYPES_BY_PLACEMENT).flatMap(topKeys),
]);

/**
 * The groups among {@link TEST_KEYS}, each a closed set, from the typed
 * paths (`expect.rows`). `givens` is open.
 */
export const TEST_KEY_GROUPS: Readonly<Record<string, ReadonlySet<string>>> =
   (() => {
      const groups: Record<string, Set<string>> = {};
      for (const types of [
         TEST_KEY_TYPES,
         ...Object.values(TEST_KEY_TYPES_BY_PLACEMENT),
      ]) {
         for (const path of Object.keys(types)) {
            const [group, key] = path.split(".");
            if (key === undefined) continue;
            (groups[group] ??= new Set()).add(key);
         }
      }
      return groups;
   })();

/** What a case of `cases=[…]` may set, beside its required `id`. */
export const CASE_KEYS: ReadonlySet<string> = new Set([
   "id",
   "description",
   "givens",
   "expect",
   "tolerance",
   "fixtures",
   "fixture_rows",
   "now",
   "timezone",
   "skip",
   "xfail",
]);

// The codes the route writes. A load finding fails the load (D2); a run
// result never does (D1).
export const TEST_INVALID_CODE = "test-invalid";
export const TEST_UNPARSEABLE_CODE = "test-unparseable";
export const TEST_UNKNOWN_KEY_CODE = "test-unknown-key";
export const TEST_NEAR_MISS_CODE = "test-near-miss";
export const TEST_FAILED_CODE = "test-failed";
export const TEST_NOT_RUN_CODE = "test-not-run";
export const TEST_SKIPPED_CODE = "test-skipped";
export const TEST_XFAILED_CODE = "test-xfailed";
export const TEST_XPASSED_CODE = "test-xpassed";
export const TEST_NOT_APPLICABLE_CODE = "test-not-applicable";

// A test run's setup problems: fixture files and sets it cannot use. Only a
// run writes them, and they fail the run, never the load.
export const TEST_FIXTURE_NAME_INVALID_CODE = "test-fixture-name-invalid";
export const TEST_FIXTURE_SET_INVALID_CODE = "test-fixture-set-invalid";
export const TEST_FIXTURE_DEFAULT_INVALID_CODE = "test-fixture-default-invalid";
export const TEST_FIXTURE_UNKNOWN_COLUMN_CODE = "test-fixture-unknown-column";
export const TEST_FIXTURE_UNREADABLE_CODE = "test-fixture-unreadable";
export const TEST_FIXTURE_SET_INCOMPLETE_CODE = "test-fixture-set-incomplete";
