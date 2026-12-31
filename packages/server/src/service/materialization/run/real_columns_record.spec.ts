// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { parseContract } from "../domain/column_contract";
import type { ManifestEntry } from "../domain/types";
import { recordingRealColumns } from "./real_columns_record";
import type { DatabaseBuildRequest } from "./tier";

/** What a build that `refresh` names records, with the reads of `t` before and after it. */
async function recorded(
   reads: [before: string[], after: string[]],
   refresh: ManifestEntry["refresh"],
   prior?: Record<string, string[]>,
) {
   const contract = { v: 1, dialect: "duckdb", columns: [] };
   const answers = [...reads];
   const request = {
      persistSource: {
         connectionName: "w",
         sourceID: "s",
         _sourceDef: {
            type: "table",
            connection: "w",
            tablePath: "t",
            fields: [],
         },
      },
      connection: {
         dialectName: "duckdb",
         runSQL: async () => ({
            rows: answers.shift()!.map((col) => ({ col })),
         }),
      },
      runOptions: {},
      incrementalRefresh: {
         lineage: { sourceEntityId: "entity" },
         context: {
            referenceEntries: new Map([
               ["entity", { contract: { ...contract, realColumns: prior } }],
            ]),
         },
      },
   } as unknown as DatabaseBuildRequest;
   const entry = await recordingRealColumns(
      request,
      async () => ({ contract, refresh }) as unknown as ManifestEntry,
   );
   return parseContract(entry.contract)?.realColumns;
}

/** Each statement that a BigQuery build asks, and what it records of `p.d.t`. */
async function onBigQuery(collation: string | null) {
   const asked: string[] = [];
   const contract = {
      v: 1,
      dialect: "standardsql",
      columns: [
         {
            name: "org",
            nativeType: "STRING",
            collation,
            compare: collation === null ? "none" : "exact",
         },
      ],
   };
   const request = {
      persistSource: {
         connectionName: "w",
         sourceID: "s",
         _sourceDef: {
            type: "table",
            connection: "w",
            tablePath: "p.d.t",
            fields: [],
         },
      },
      connection: {
         dialectName: "standardsql",
         runSQL: async (sql: string) => {
            asked.push(sql);
            return { rows: [] };
         },
      },
      runOptions: {},
   } as unknown as DatabaseBuildRequest;
   await recordingRealColumns(
      request,
      async () =>
         ({ contract, physicalTableName: "p.d.b" }) as unknown as ManifestEntry,
   );
   return asked.map((sql) => sql.includes("STRING"));
}

describe("what a build records of the columns it read", () => {
   it("is what both reads found, before it and after it", async () => {
      const both = await recorded([["org", "id"], ["org"]], "full");
      expect(both).toEqual({ t: ["org"] });
      expect(await recorded([[], ["org"]], "full")).toEqual({ t: [] });
   });

   it("records no text once the table built from it may compare it in another way", async () => {
      expect(await onBigQuery("binary")).toEqual([true, true]);
      expect(await onBigQuery("und:ci")).toEqual([true, false]);
      expect(await onBigQuery(null)).toEqual([true, false]);
   });

   it("keeps what an earlier build found, when it left rows of that one alone", async () => {
      const now: [string[], string[]] = [["org"], ["org"]];
      const view = { t: [] };
      expect(await recorded(now, "delta", view)).toEqual(view);
      expect(await recorded(now, "full", view)).toEqual({ t: ["org"] });
      expect(await recorded(now, "delta")).toEqual({ t: ["org"] });
   });
});
