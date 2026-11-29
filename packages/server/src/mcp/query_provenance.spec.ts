// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { components } from "../api";
import { buildQueryEnvelope } from "./query_envelope";
import { compactQueryPath, MAX_SKIP_MESSAGE } from "./query_provenance";

type ApiQueryPath = components["schemas"]["QueryPath"];

const shape = {
   sourceName: "orders",
   groupedBy: ["region"],
   filteredBy: [],
   measures: ["total"],
};

function report(overrides: Partial<ApiQueryPath>): ApiQueryPath {
   return {
      query: shape,
      servedBy: { kind: "live" },
      considered: [],
      notConsidered: [],
      warnings: [],
      ...overrides,
   };
}

describe("compactQueryPath", () => {
   it("keeps what answered, and only that, for a stored answer", () => {
      const compact = compactQueryPath(
         report({
            servedBy: {
               kind: "materialized",
               origin: "materialize",
               tier: "storage",
               tableId: "t_used",
               via: "served_copy",
               dataAsOf: "2026-11-01T00:00:00Z",
            },
            considered: [
               {
                  tableId: "t_skip",
                  kind: "rollup",
                  outcome: "skipped",
                  reason: "STALE",
               },
               { tableId: "t_used", kind: "materialized", outcome: "used" },
            ],
            notConsidered: [
               {
                  tableId: "t_near",
                  kind: "materialized",
                  sourceName: "sibling",
                  relationship: "sibling",
                  built: true,
               },
            ],
         }),
         "simulated",
      );
      expect(compact).toEqual({
         servedBy: {
            kind: "materialized",
            via: "served_copy",
            tier: "storage",
            tableId: "t_used",
            mode: "simulated",
         },
      });
   });

   it("names only the first skip of a live answer, with its own detail", () => {
      const compact = compactQueryPath(
         report({
            considered: [
               {
                  tableId: "t1",
                  kind: "rollup",
                  outcome: "skipped",
                  reason: "GRAIN_TOO_COARSE",
                  detail:
                     "The query groups by `city`, which the rollup does not keep.",
               },
               {
                  tableId: "t2",
                  kind: "materialized",
                  outcome: "skipped",
                  reason: "NOT_BUILT",
               },
            ],
         }),
         "local",
      );
      expect(compact).toEqual({
         servedBy: { kind: "live", mode: "local" },
         firstSkip: {
            reason: "GRAIN_TOO_COARSE",
            message:
               "The query groups by `city`, which the rollup does not keep.",
         },
      });
   });

   it("reads a NOT_SERVED skip's message off REST's warning for that table, with its code", () => {
      const compact = compactQueryPath(
         report({
            considered: [
               {
                  tableId: "t1",
                  kind: "materialized",
                  outcome: "skipped",
                  reason: "NOT_SERVED",
                  code: "destination_missing",
               },
            ],
            warnings: [
               {
                  code: "destination_missing",
                  tableId: "t1",
                  message: "Its storage= destination is not configured here.",
               },
            ],
         }),
      );
      expect(compact.firstSkip).toEqual({
         reason: "NOT_SERVED",
         code: "destination_missing",
         message: "Its storage= destination is not configured here.",
      });
   });

   it("falls back to the reason's own sentence, cuts a long detail, and drops a code that is not coded", () => {
      const plain = compactQueryPath(
         report({
            considered: [
               {
                  tableId: "t1",
                  kind: "materialized",
                  outcome: "skipped",
                  reason: "NOT_BUILT",
               },
            ],
         }),
      );
      expect(plain.firstSkip?.message).toBe(
         "Its table is not built for this package yet.",
      );

      const long = compactQueryPath(
         report({
            considered: [
               {
                  tableId: "t1",
                  kind: "materialized",
                  outcome: "skipped",
                  reason: "MISSING_FIELD",
                  code: "Not A Code: s3://bucket/x",
                  detail: "x".repeat(1000),
               },
            ],
         }),
      );
      expect(long.firstSkip?.code).toBeUndefined();
      expect(long.firstSkip?.message.length).toBe(MAX_SKIP_MESSAGE);
   });

   it("gives a live answer with nothing to try no skip", () => {
      expect(compactQueryPath(report({}), "published")).toEqual({
         servedBy: { kind: "live", mode: "published" },
      });
   });
});

describe("buildQueryEnvelope with provenance", () => {
   const result = { schema: { fields: [] }, connection_name: "c" } as never;

   it("carries servedFrom and path, and counts them against the payload cap", () => {
      const provenance = {
         servedFrom: null,
         path: { servedBy: { kind: "live", mode: "local" as const } },
      };
      const rows = Array.from({ length: 50 }, (_, i) => ({ i }));
      // A cap the envelope without provenance fits exactly.
      const limit = JSON.stringify(
         buildQueryEnvelope(rows, 1000, result),
         null,
         2,
      ).length;
      const without = buildQueryEnvelope(rows, 1000, result, [], limit);
      const withIt = buildQueryEnvelope(
         rows,
         1000,
         result,
         [],
         limit,
         "server_default",
         null,
         provenance,
      );
      expect(without._rows_truncated).toBeUndefined();
      expect(withIt.servedFrom).toBeNull();
      expect(withIt.path).toEqual(provenance.path);
      expect(withIt._rows_truncated).toBe(true);
      expect(JSON.stringify(withIt, null, 2).length).toBeLessThanOrEqual(limit);
   });

   it("adds neither when there is no provenance", () => {
      const envelope = buildQueryEnvelope([], 1000, result);
      expect("servedFrom" in envelope).toBe(false);
      expect("path" in envelope).toBe(false);
   });
});
