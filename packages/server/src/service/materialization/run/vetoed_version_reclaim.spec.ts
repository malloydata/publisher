// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version's reclaim that a loaded copy's binding vetoes, over a DuckLake
 * destination on local files (test_helpers/extract_lake.ts). The table a
 * copy is bound to is kept, and its run stays, naming only that table, so
 * the reclaim is retried; once nothing binds the table, the retry drops it
 * and deletes the run. The other tables go on the first pass, as before.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { Materialization } from "../../../storage/DatabaseInterface";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import type { ManifestEntry } from "../domain/types";
import { Reclaimer } from "./reclaimer";

const BOUND = "orders__x0123456789abcdef";
const FREE = "events__x0123456789abcdef";

let lake: FileLake;

beforeEach(async () => {
   lake = await fileLake();
});

afterEach(() => lake.restore());

function entry(address: string): ManifestEntry {
   return {
      sourceEntityId: address,
      physicalTableName: `${address}__g1`,
      connectionName: "pg",
      storageDestinationName: "lake",
      extract: { target: `credible.${address}`, address, generation: 1 },
   } as ManifestEntry;
}

function run(id: string, entries: ManifestEntry[]): Materialization {
   return {
      id,
      environmentId: "env-1",
      packageName: "pkg",
      version: "1.0.0",
      status: "MANIFEST_FILE_READY",
      manifest: {
         entries: Object.fromEntries(entries.map((e) => [e.sourceEntityId, e])),
      },
      metadata: { mode: "auto", scope: "version" },
      error: null,
      createdAt: new Date(),
      completedAt: new Date(),
   } as unknown as Materialization;
}

const tables = async (): Promise<string[]> => {
   const [row] = await lake.query(
      "SELECT list(table_name ORDER BY table_name) AS l FROM duckdb_tables() WHERE database_name = 'lake'",
   );
   // An empty list reads back as NULL.
   return ((row.l as unknown[] | null) ?? []).map(String);
};

describe("a version reclaim a binding vetoes", () => {
   it("keeps the bound table and its run, and drops it on a retry once nothing binds it", async () => {
      await lake.query(
         `CREATE TABLE lake.main.${BOUND}__g1 AS SELECT 1::BIGINT AS id`,
         `CREATE TABLE lake.main.${FREE}__g1 AS SELECT 1::BIGINT AS id`,
      );
      const runs = new Map([["r1", run("r1", [entry(BOUND), entry(FREE)])]]);
      // Another package's loaded copy, bound to one generation.
      let bound = [`${BOUND}__g1`];
      const copy = {
         getPackageName: () => "other",
         boundTableNames: () => [],
         boundStorageTableNames: () => bound,
      };
      const environment = {
         getEnvironmentName: () => "e1",
         getLoadedPackages: () => [copy],
         getVersionService: () => ({
            withVersionLock: (_p: string, _v: string, fn: () => unknown) =>
               fn(),
         }),
         versionBuildsSettled: async () => {},
         peekVersion: () => undefined,
         getMalloyConnection: async () => undefined,
         getStorageDestination: () => lake.destination,
         getEnvironmentPath: () => lake.environmentPath,
         getApiConnection: () => ({ name: "pg", type: "postgres" }),
      };
      const reclaimer: Reclaimer = new Reclaimer({
         repository: () =>
            ({
               getEnvironmentByName: async () => ({ id: "env-1" }),
               listMaterializations: async () => [...runs.values()],
               updateMaterialization: async (
                  id: string,
                  patch: Partial<Materialization>,
               ) => {
                  runs.set(id, { ...runs.get(id)!, ...patch });
               },
               deleteMaterialization: async (id: string) => {
                  runs.delete(id);
               },
               // Version 1.0.0 is archived.
               listVersionsByEnvironment: async () => [
                  {
                     packageName: "pkg",
                     versionId: "1.0.0",
                     archived: true,
                     archivedAt: new Date(),
                  },
               ],
               getVersion: async () => ({ archived: true }),
            }) as never,
         host: {
            getEnvironment: async () => environment,
         } as never,
         lifecycle: {} as never,
         dropManifestEntries: (...args) =>
            reclaimer.dropManifestEntries(...args),
      });

      // The archive's reclaim: the free generation goes; the bound one is
      // kept, and its run stays, naming only it.
      await reclaimer.reclaimVersionTables("e1", "pkg", "1.0.0");
      expect(await tables()).toEqual([`${BOUND}__g1`]);
      expect(Object.keys(runs.get("r1")?.manifest?.entries ?? {})).toEqual([
         BOUND,
      ]);

      // Still bound: the retry keeps it.
      await reclaimer.retryVetoedReclaims("e1", "pkg");
      expect(await tables()).toEqual([`${BOUND}__g1`]);
      expect(runs.has("r1")).toBe(true);

      // Unbound: the retry drops it, and the run goes.
      bound = [];
      await reclaimer.retryVetoedReclaims("e1", "pkg");
      expect(await tables()).toEqual([]);
      expect(runs.has("r1")).toBe(false);
   });
});
