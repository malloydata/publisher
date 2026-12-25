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
   it("gives an extract answer the oldest dataAsOf of the extracts it read", () => {
      const extract = (target: string, dataAsOf: string) => ({
         target,
         physicalTableName: `${target}__x0123456789abcdef__g1`,
         generation: 1,
         snapshot: 3,
         dataAsOf,
      });
      const compact = compactQueryPath(
         report({
            servedBy: {
               kind: "extract",
               extracts: [
                  extract("lake.orders", "2026-11-03T00:00:00Z"),
                  extract("lake.items", "2026-11-01T06:00:00+02:00"),
                  extract("lake.users", "2026-11-02T00:00:00Z"),
               ],
            },
         }),
      );
      expect(compact.servedBy).toEqual({
         kind: "extract",
         dataAsOf: "2026-11-01T06:00:00+02:00",
      });
   });

   it("adds no dataAsOf to an answer that read no extract", () => {
      const compact = compactQueryPath(
         report({
            servedBy: {
               kind: "materialized",
               origin: "materialize",
               tier: "database",
               tableId: "t",
               dataAsOf: "2026-11-01T00:00:00Z",
            },
         }),
      );
      expect(compact.servedBy.dataAsOf).toBeUndefined();
   });

   it("keeps what answered, and only that, for a stored answer", () => {
      const compact = compactQueryPath(
         report({
            servedBy: {
               kind: "materialized",
               origin: "materialize",
               tier: "database",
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
            tier: "database",
            tableId: "t_used",
            mode: "simulated",
         },
      });
   });

   it("prefers the queried source's own unbuilt table over a rollup REST lists first", () => {
      // REST appends NOT_BUILT tables after the rollups, so the first skip it
      // lists is the rollup's; the source's own table says what to do.
      const grain = {
         tableId: "t1",
         kind: "rollup" as const,
         outcome: "skipped" as const,
         reason: "GRAIN_TOO_COARSE" as const,
         detail: "The query groups by `city`, which the rollup does not keep.",
      };
      const compact = compactQueryPath(
         report({
            considered: [
               grain,
               {
                  tableId: "t2",
                  kind: "materialized",
                  outcome: "skipped",
                  reason: "NOT_BUILT",
               },
               {
                  tableId: "t3",
                  kind: "materialized",
                  outcome: "skipped",
                  reason: "STALE",
               },
            ],
         }),
         "local",
      );
      expect(compact).toEqual({
         servedBy: { kind: "live", mode: "local" },
         firstSkip: {
            reason: "NOT_BUILT",
            message: "Its table is not built for this package yet.",
         },
      });

      // With only rollups skipped, the first one, with its own detail.
      expect(
         compactQueryPath(report({ considered: [grain] })).firstSkip,
      ).toEqual({ reason: "GRAIN_TOO_COARSE", message: grain.detail });
   });

   it("names a rollup missing a measure before one not built or stale, which say nothing of its grain", () => {
      const rollup = (
         tableId: string,
         reason: "NOT_BUILT" | "STALE" | "MISSING_FIELD" | "GRAIN_TOO_COARSE",
      ) => ({
         tableId,
         kind: "rollup" as const,
         outcome: "skipped" as const,
         reason,
         detail: `${reason} detail`,
      });
      expect(
         compactQueryPath(
            report({
               considered: [
                  rollup("r0", "GRAIN_TOO_COARSE"),
                  rollup("r1", "NOT_BUILT"),
                  rollup("r2", "STALE"),
                  rollup("r3", "MISSING_FIELD"),
               ],
            }),
         ).firstSkip,
      ).toEqual({ reason: "MISSING_FIELD", message: "MISSING_FIELD detail" });
      // With no MISSING_FIELD, the first other skip, before GRAIN_TOO_COARSE.
      expect(
         compactQueryPath(
            report({
               considered: [
                  rollup("r0", "GRAIN_TOO_COARSE"),
                  rollup("r1", "STALE"),
                  rollup("r2", "NOT_BUILT"),
               ],
            }),
         ).firstSkip?.reason,
      ).toBe("STALE");
   });

   it("names a rollup whose grain covers the query before rollups too coarse for it", () => {
      // Four rollups of one source: three too coarse, the one at the
      // query's grain skipped for the measure it lacks, listed last.
      const coarse = (tableId: string) => ({
         tableId,
         kind: "rollup" as const,
         outcome: "skipped" as const,
         reason: "GRAIN_TOO_COARSE" as const,
         detail:
            "the query reads `rider_type`, which the rollup's grain does not keep",
      });
      const missing = {
         tableId: "r4",
         kind: "rollup" as const,
         outcome: "skipped" as const,
         reason: "MISSING_FIELD" as const,
         detail:
            "the query aggregates `avg_ride_minutes`, which the rollup does not store",
      };
      expect(
         compactQueryPath(
            report({
               considered: [coarse("r1"), coarse("r2"), coarse("r3"), missing],
            }),
         ).firstSkip,
      ).toEqual({ reason: "MISSING_FIELD", message: missing.detail });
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
                  code: "connection_cannot_hold_table",
               },
            ],
            warnings: [
               {
                  code: "connection_cannot_hold_table",
                  tableId: "t1",
                  message: "This table's connection cannot hold a table.",
               },
            ],
         }),
      );
      expect(compact.firstSkip).toEqual({
         reason: "NOT_SERVED",
         code: "connection_cannot_hold_table",
         message: "This table's connection cannot hold a table.",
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

   it("carries servedFrom and path, and counts them against the payload cap", async () => {
      const provenance = {
         servedFrom: null,
         path: { servedBy: { kind: "live", mode: "local" as const } },
      };
      const rows = Array.from({ length: 50 }, (_, i) => ({ i }));
      // A cap the envelope without provenance fits exactly.
      const limit = JSON.stringify(
         await buildQueryEnvelope(rows, 1000, result),
         null,
         2,
      ).length;
      const without = await buildQueryEnvelope(rows, 1000, result, [], limit);
      const withIt = await buildQueryEnvelope(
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

   it("adds neither when there is no provenance", async () => {
      const envelope = await buildQueryEnvelope([], 1000, result);
      expect("servedFrom" in envelope).toBe(false);
      expect("path" in envelope).toBe(false);
   });
});
