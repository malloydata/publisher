// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `#(test)` route's closed key set (docs/testing.md, D3), by placement.
 * The registry (`PUBLISHER_ROUTES.test`) takes the union, so a key no
 * placement reads is `test-unknown-key`; the reader (test_note.ts) takes the
 * placement's own set, so a key written where it does not belong is
 * `test-invalid` and the message names where it does.
 */

/** The placements a `#(test)` note attaches to (D2). */
export const TEST_PLACEMENTS = [
   "source",
   "query",
   "dimension",
   "measure",
] as const;

export type TestPlacement = (typeof TEST_PLACEMENTS)[number];

/** Keys every test may write, whatever it is on. */
export const COMMON_TEST_KEYS: ReadonlySet<string> = new Set([
   "on",
   "severity",
   "max_failures",
   "tags",
   "now",
   "timezone",
   "skip",
   "xfail",
   "name",
   "description",
   "audience",
   "run_as",
   "givens",
   "fixtures",
   "fixture_rows",
   "use",
   "limit",
]);

/** A named query's own keys: an expectation, a tolerance, cases. */
export const QUERY_TEST_KEYS: ReadonlySet<string> = new Set([
   "expect",
   "tolerance",
   "cases",
]);

/** A dimension's or a measure's own keys: dbt's generic tests, and a range. */
export const FIELD_TEST_KEYS: ReadonlySet<string> = new Set([
   "unique",
   "not_null",
   "accepted_values",
   "relationships",
   "range",
   "where",
]);

/**
 * A source's own keys: composite keys, columns that are never null, row
 * counts and recency. `unique=[…]` and `not_null=[…]` name the source's
 * columns, so a stored table's output columns, which no field declares, can
 * be tested.
 */
export const SOURCE_TEST_KEYS: ReadonlySet<string> = new Set([
   "unique",
   "not_null",
   "relationships",
   "rows",
   "recency",
   "where",
]);

/** Every top-level key the route reads, on some placement. */
export const TEST_KEYS: ReadonlySet<string> = new Set([
   ...COMMON_TEST_KEYS,
   ...QUERY_TEST_KEYS,
   ...FIELD_TEST_KEYS,
   ...SOURCE_TEST_KEYS,
]);

/** The groups among {@link TEST_KEYS}, each a closed set. `givens` is open. */
export const TEST_KEY_GROUPS: Readonly<Record<string, ReadonlySet<string>>> = {
   expect: new Set(["rows", "file", "empty", "refused", "error"]),
   tolerance: new Set(["abs", "rel"]),
   range: new Set(["min", "max"]),
   rows: new Set(["min", "max"]),
   recency: new Set(["field", "max_age"]),
   relationships: new Set(["fields", "to"]),
};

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

/** The keys a placement reads. */
export function testKeysAt(placement: TestPlacement): ReadonlySet<string> {
   switch (placement) {
      case "query":
         return new Set([...COMMON_TEST_KEYS, ...QUERY_TEST_KEYS]);
      case "source":
         return new Set([...COMMON_TEST_KEYS, ...SOURCE_TEST_KEYS]);
      default:
         return new Set([...COMMON_TEST_KEYS, ...FIELD_TEST_KEYS]);
   }
}

/** Where a key belongs, for a `test-invalid` message: `a dimension or measure`. */
export function whereKeyBelongs(key: string): string {
   const at: string[] = [];
   if (QUERY_TEST_KEYS.has(key)) at.push("a named query");
   if (FIELD_TEST_KEYS.has(key)) at.push("a dimension or measure");
   if (SOURCE_TEST_KEYS.has(key)) at.push("a source");
   return at.join(" or ");
}

/** The access outcomes `expect.refused=` names, as the access record does. */
export const REFUSAL_OUTCOMES: ReadonlySet<string> = new Set([
   "denied_lock",
   "denied_filter",
   "refused_surface",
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
