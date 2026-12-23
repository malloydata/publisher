// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A rollback below 0.28.0 must not append onto a table a 0.28.0 run rebuilt
 * in full: a 0.27.x server reads a rebuild only from a run's
 * `reseededTables`, so a run that swaps a rebuild in writes it there too, in
 * the shape 0.27.x reads, before its swap, whatever then happens to the run.
 */

import { describe, expect, it } from "bun:test";
import type { Materialization } from "../../../storage/DatabaseInterface";
import {
   rebuiltSince,
   withRebuiltRecord,
   writeRecordsIn,
   type RunRecord,
} from "../domain/serving_line";
import { TableClaims } from "./table_claims";
import type { RunStore } from "../host";

/**
 * 0.27.x's reader, copied as a fixture from v0.27.3
 * packages/server/src/service/materialization/domain/serving_line.ts:123-178
 * (`RESEEDED_TABLES_KEY`, `reseedsIn`, `reseededAfter`), the table compare
 * reduced to the leaf name, lower-cased, as its `tableIdentity` reads an
 * unquoted name. A record this release writes must pass its well-formedness
 * filter and order after a boundary built before the rebuild.
 */
const V0273_RESEEDED_TABLES_KEY = "reseededTables";
function v0273ReseedsIn(
   metadata: Record<string, unknown> | null,
): { table: string; at: string }[] {
   const records = metadata?.[V0273_RESEEDED_TABLES_KEY];
   return Array.isArray(records)
      ? records.filter(
           (r): r is { table: string; at: string } =>
              typeof r === "object" &&
              r !== null &&
              typeof (r as { table: unknown }).table === "string" &&
              typeof (r as { at: unknown }).at === "string",
        )
      : [];
}
function v0273ReseededAfter(
   runs: readonly { id: string; metadata: Record<string, unknown> | null }[],
): (physicalTableName: string, builtAt: string | undefined) => boolean {
   const identity = (t: string) => t.split(".").pop()!.toLowerCase();
   const newest = new Map<string, number>();
   for (const m of runs) {
      for (const r of v0273ReseedsIn(m.metadata)) {
         const at = Date.parse(r.at);
         if (Number.isNaN(at)) continue;
         const key = identity(r.table);
         newest.set(key, Math.max(newest.get(key) ?? at, at));
      }
   }
   return (physicalTableName, builtAt) => {
      const at = newest.get(identity(physicalTableName));
      if (at === undefined) return false;
      const built = builtAt === undefined ? NaN : Date.parse(builtAt);
      return Number.isNaN(built) || at > built;
   };
}

const RECORD = {
   sourceEntityId: "a2".repeat(32),
   physicalTableName: "analytics.daily",
   connectionName: "duckdb",
   generation: 1,
};

/** A run store over one row. */
function storeOf(row: Materialization) {
   const rows = new Map([[row.id, structuredClone(row)]]);
   const store = {
      getMaterializationById: async (id: string) =>
         rows.has(id) ? structuredClone(rows.get(id)!) : null,
      updateMaterialization: async (
         id: string,
         updates: Partial<Materialization>,
      ) => {
         Object.assign(rows.get(id)!, structuredClone(updates));
         return structuredClone(rows.get(id)!);
      },
   } as unknown as RunStore;
   return { rows, store };
}

describe("a rebuild 0.28.0 swaps in, read by 0.27.x after a rollback", () => {
   it("is on the run's record in the shape 0.27.x reads, before the run fails", async () => {
      const { rows, store } = storeOf({
         id: "f028",
         status: "RUNNING",
         metadata: { mode: "auto" },
         mode: "auto",
         createdAt: new Date("2026-12-20T00:00:00Z"),
      } as unknown as Materialization);
      const before = Date.now();
      await new TableClaims(() => store).recordReseed("f028", RECORD);
      // The run then fails before its manifest commits.
      Object.assign(rows.get("f028")!, { status: "FAILED" });

      const failed = rows.get("f028")!;
      const metadata = failed.metadata ?? null;
      expect(writeRecordsIn(metadata)).toEqual([{ ...RECORD, rebuilt: true }]);
      const reseeds = metadata?.[V0273_RESEEDED_TABLES_KEY] as unknown[];
      expect(reseeds).toHaveLength(1);
      expect(Object.keys(reseeds[0] as object).sort()).toEqual(["at", "table"]);
      expect(v0273ReseedsIn(metadata)).toEqual([
         {
            table: "analytics.daily",
            at: expect.stringMatching(/^\d{4}-\d\d-\d\dT.*Z$/),
         },
      ]);
      const at = Date.parse(v0273ReseedsIn(metadata)[0].at);
      expect(at).toBeGreaterThanOrEqual(before);

      // 0.27.x reseeds rather than appending onto the boundary it built
      // before the upgrade.
      const reseeded = v0273ReseededAfter([failed]);
      expect(reseeded("analytics.daily", "2026-12-01T00:00:00Z")).toBe(true);
      expect(reseeded("other", "2026-12-01T00:00:00Z")).toBe(false);
   });

   it("keeps a run's earlier reseeds, so a second rebuild adds to them", () => {
      const once = withRebuiltRecord(
         { mode: "auto" },
         RECORD,
         new Date("2026-12-20T00:00:00Z"),
      );
      const twice = withRebuiltRecord(
         once,
         { ...RECORD, physicalTableName: "analytics.weekly" },
         new Date("2026-12-20T01:00:00Z"),
      );
      expect(twice[V0273_RESEEDED_TABLES_KEY]).toEqual([
         { table: "analytics.daily", at: "2026-12-20T00:00:00.000Z" },
         { table: "analytics.weekly", at: "2026-12-20T01:00:00.000Z" },
      ]);
      expect(writeRecordsIn(twice)).toHaveLength(2);
   });

   it("is not read by this release, which orders rebuilds by generation", () => {
      const run = {
         id: "r028",
         version: null,
         status: "MANIFEST_FILE_READY",
         createdAt: new Date("2026-12-20T00:00:00Z"),
         completedAt: new Date("2026-12-20T00:00:00Z"),
         manifest: null,
         metadata: withRebuiltRecord(
            null,
            RECORD,
            new Date("2026-12-20T00:00:00Z"),
         ),
      } as unknown as RunRecord;
      // The entry the rebuild committed, its clock behind the record's: by
      // generation it is the rebuild's own, so nothing was rebuilt since.
      const entry = {
         physicalTableName: "analytics.daily",
         address: RECORD.sourceEntityId,
         generation: 1,
         builtAt: "2026-12-19T00:00:00Z",
      };
      expect(rebuiltSince([run])(entry)).toBe(false);
      expect(rebuiltSince([run])({ ...entry, generation: 0 })).toBe(true);
   });
});
