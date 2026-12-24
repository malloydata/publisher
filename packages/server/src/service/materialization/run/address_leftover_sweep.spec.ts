// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The address flip's leftover sweep: once a run commits a table at its new
 * address, the staging and backup copies a crashed build left under
 * another key of the same table are dropped, and nothing anything holds.
 */

import { describe, expect, it } from "bun:test";
import type { Materialization } from "../../../storage/DatabaseInterface";
import { runColumnsOf } from "../../../test_helpers/materialization_test_fixtures";
import type { ManifestEntry } from "../domain/types";
import { backupNameOf, stagingNameOf } from "./build_table_names";
import { addressLeftovers, Reclaimer } from "./reclaimer";

const A1 = "a".repeat(64);
const A2 = "b".repeat(64);
const T = "orders_summary";

const entry = (
   sourceEntityId: string,
   extra: Partial<ManifestEntry> = {},
): ManifestEntry =>
   ({
      sourceEntityId,
      physicalTableName: T,
      connectionName: "warehouse",
      ...extra,
   }) as ManifestEntry;

let clock = 0;
function run(
   id: string,
   entries: Record<string, ManifestEntry>,
   options: {
      status?: Materialization["status"];
      metadata?: Record<string, unknown>;
   } = {},
): Materialization {
   clock += 1000;
   const metadata = options.metadata ?? { mode: "auto" };
   return {
      ...runColumnsOf(metadata),
      id,
      status: options.status ?? "MANIFEST_FILE_READY",
      version: null,
      metadata,
      manifest: { entries } as never,
      createdAt: new Date(clock),
      completedAt: new Date(clock),
   } as unknown as Materialization;
}

const OLD_COPIES = [stagingNameOf(T, A1), backupNameOf(T, A1)].sort();

describe("addressLeftovers", () => {
   it("names the copies under every other key a run recorded the table at", () => {
      const before = run("old", { [A1]: entry(A1) });
      const now = run("now", { [A2]: entry(A2) });
      expect(addressLeftovers([before, now], "now")).toEqual([
         {
            connectionName: "warehouse",
            physicalTableName: T,
            names: OLD_COPIES,
         },
      ]);
   });

   it("reads a crashed run's recorded write targets, which no manifest names", () => {
      const crashed = run(
         "crashed",
         {},
         {
            status: "FAILED",
            metadata: {
               mode: "auto",
               writesTargets: [
                  {
                     sourceEntityId: A1,
                     physicalTableName: T,
                     connectionName: "warehouse",
                  },
               ],
            },
         },
      );
      const now = run("now", { [A2]: entry(A2) });
      expect(addressLeftovers([crashed, now], "now")).toEqual([
         {
            connectionName: "warehouse",
            physicalTableName: T,
            names: OLD_COPIES,
         },
      ]);
   });

   it("names nothing before the run commits", () => {
      const before = run("old", { [A1]: entry(A1) });
      const now = run("now", { [A2]: entry(A2) }, { status: "PENDING" });
      expect(addressLeftovers([before, now], "now")).toEqual([]);
   });

   it("names nothing for a table another run is writing now", () => {
      const before = run("old", { [A1]: entry(A1) });
      const now = run("now", { [A2]: entry(A2) });
      const writing = run(
         "writing",
         {},
         { status: "PENDING", metadata: { mode: "auto", writesTables: [T] } },
      );
      expect(addressLeftovers([before, now, writing], "now")).toEqual([]);
   });

   it("names nothing for the table's own key, another table, or a destination's table", () => {
      const same = run("same", { [A2]: entry(A2) });
      const other = run("other", {
         [A1]: entry(A1, { physicalTableName: "x" }),
      });
      const elsewhere = run("elsewhere", {
         [A1]: entry(A1, { storageDestinationName: "lake" }),
      });
      const now = run("now", { [A2]: entry(A2) });
      expect(addressLeftovers([same, other, elsewhere, now], "now")).toEqual(
         [],
      );
   });
});

/** Sweep as run `runId` over `runs`; the statements it ran. */
async function sweep(
   runs: Materialization[],
   runId: string,
   options: { boundTo?: string[] } = {},
): Promise<{ dropped: string[]; statements: string[] }> {
   const statements: string[] = [];
   const connection = {
      dialectName: "duckdb",
      runSQL: async (sql: string) => {
         statements.push(sql);
         return { rows: [] };
      },
   };
   const repository = {
      getEnvironmentByName: async () => ({ id: "env-1" }),
      listMaterializations: async () => runs,
   };
   const reclaimer = new Reclaimer({
      repository: () => repository as never,
      host: {
         getEnvironment: async () =>
            ({
               getLoadedPackages: () => [
                  {
                     getPackageName: () => "other",
                     boundTableNames: () => options.boundTo ?? [],
                     boundStorageTableNames: () => [],
                  },
               ],
               getVersionService: () => null,
               getApiConnection: (name: string) => ({ name, type: "duckdb" }),
               getPackage: async () => ({
                  getMalloyConnection: async () => connection,
               }),
            }) as never,
      } as never,
      lifecycle: {} as never,
      dropManifestEntries: async () => [],
   });
   const dropped = await reclaimer.reclaimAddressLeftovers(
      "e1",
      "pa",
      runId,
      {},
   );
   return { dropped, statements };
}

describe("Reclaimer.reclaimAddressLeftovers", () => {
   it("drops each copy once the run at the new address commits", async () => {
      const before = run("old", { [A1]: entry(A1) });
      const now = run("now", { [A2]: entry(A2) });
      const { dropped, statements } = await sweep([before, now], "now");
      expect(dropped.sort()).toEqual(OLD_COPIES);
      expect(statements.sort()).toEqual(
         OLD_COPIES.map((n) => `DROP TABLE IF EXISTS "${n}"`),
      );
   });

   it("keeps a copy a loaded copy is bound to", async () => {
      const before = run("old", { [A1]: entry(A1) });
      const now = run("now", { [A2]: entry(A2) });
      const bound = backupNameOf(T, A1);
      const { dropped } = await sweep([before, now], "now", {
         boundTo: [bound],
      });
      expect(dropped).toEqual([stagingNameOf(T, A1)]);
   });

   it("drops nothing while a newer run serves", async () => {
      const before = run("old", { [A1]: entry(A1) });
      const now = run("now", { [A2]: entry(A2) });
      const newer = run("newer", { [A2]: entry(A2) });
      const { dropped, statements } = await sweep([before, now, newer], "now");
      expect(dropped).toEqual([]);
      expect(statements).toEqual([]);
   });
});
