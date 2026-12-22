// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, test } from "@playwright/test";

/**
 * API-level deprecation-header contract (PR #775).
 *
 * These hit the publisher directly via Playwright's request fixture
 * — no browser. The unit tests in
 * packages/server/src/deprecations/filter_deprecation.spec.ts cover the helper
 * in isolation; this proves the server actually wires the helper
 * into the live POST /…/query route with the right inputs.
 *
 * Uses faa-givens-demo because it's the only package on the live
 * test environment that compiles successfully under both surfaces.
 * The model doesn't declare any `#(filter)` annotations — but that
 * doesn't matter for the header contract, which keys off the
 * *request*, not the model.
 */
const QUERY_URL =
  "http://localhost:4000/api/v0/environments/malloy-samples/packages/faa-givens-demo/models/carriers_with_parameters.malloy/query";
const DEPRECATION_LINK_RE =
  /docs\/givens\.md.*rel="deprecation".*type="text\/markdown"/;

// DEPRECATED FEATURE COVERAGE — delete together with `filterParams` /
// `bypassFilters` (see RELEASE_NOTES deprecations).
test.describe("deprecated: filterParams/bypassFilters — Deprecation headers on POST /query", () => {
  test("fires Deprecation+Link when filterParams is present", async ({
    request,
  }) => {
    const res = await request.post(QUERY_URL, {
      data: {
        query: "run: spotlight_flights -> carrier_overview",
        filterParams: { unused: "value" },
      },
    });
    expect(res.status()).toBe(200);
    expect(res.headers()["deprecation"]).toBe("true");
    expect(res.headers()["link"]).toMatch(DEPRECATION_LINK_RE);
  });

  test("fires Deprecation+Link when bypassFilters is true", async ({
    request,
  }) => {
    const res = await request.post(QUERY_URL, {
      data: {
        query: "run: spotlight_flights -> carrier_overview",
        bypassFilters: true,
      },
    });
    expect(res.status()).toBe(200);
    expect(res.headers()["deprecation"]).toBe("true");
    expect(res.headers()["link"]).toMatch(DEPRECATION_LINK_RE);
  });

  test("does NOT fire on a givens-only call", async ({ request }) => {
    const res = await request.post(QUERY_URL, {
      data: {
        query: "run: spotlight_flights -> carrier_overview",
        givens: { carrier: "AA" },
      },
    });
    expect(res.status()).toBe(200);
    expect(res.headers()["deprecation"]).toBeUndefined();
    expect(res.headers()["link"]).toBeUndefined();
  });

  test("does NOT fire on a vanilla call with no legacy fields", async ({
    request,
  }) => {
    const res = await request.post(QUERY_URL, {
      data: { query: "run: spotlight_flights -> carrier_overview" },
    });
    expect(res.status()).toBe(200);
    expect(res.headers()["deprecation"]).toBeUndefined();
    expect(res.headers()["link"]).toBeUndefined();
  });
});
