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
import { newestServingEntries } from "../domain/serving_line";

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
      generation: 1,
      extract: { target: `credible.${address}`, address },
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
      mode: "auto",
      scope: "version",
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

/**
 * A reclaimer over `runs` of archived version 1.0.0, with another
 * package's loaded copy bound to `state.bound`, and the locks it takes
 * logged in `state.locks`. `onPackageLock` runs as the package lock is
 * taken.
 */
function harness(
   runs: Map<string, Materialization>,
   state: { bound: string[]; locks: string[]; onPackageLock?: () => void },
): Reclaimer {
   const copy = {
      getPackageName: () => "other",
      boundTableNames: () => [],
      boundStorageTableNames: () => state.bound,
   };
   const environment = {
      getEnvironmentName: () => "e1",
      getLoadedPackages: () => [copy],
      getVersionService: () => ({
         withVersionLock: (_p: string, _v: string, fn: () => unknown) => {
            state.locks.push("version");
            return fn();
         },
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
      dropManifestEntries: (...args) => reclaimer.dropManifestEntries(...args),
      // As the service's: the package's lock for no version, else the
      // version's and then the table lock.
      withRunLock: async (_e, _i, _p, versionId, fn) => {
         if (versionId === undefined) {
            state.locks.push("package");
            state.onPackageLock?.();
            return fn();
         }
         state.locks.push("version", "table");
         return fn();
      },
      withTableLock: async (_i, _p, fn) => {
         state.locks.push("table");
         return fn();
      },
   });
   return reclaimer;
}

async function twoGenerations(): Promise<Map<string, Materialization>> {
   await lake.query(
      `CREATE TABLE lake.main.${BOUND}__g1 AS SELECT 1::BIGINT AS id`,
      `CREATE TABLE lake.main.${FREE}__g1 AS SELECT 1::BIGINT AS id`,
   );
   return new Map([["r1", run("r1", [entry(BOUND), entry(FREE)])]]);
}

describe("a version reclaim a binding vetoes", () => {
   it("keeps the bound table and its run, and drops it on a retry once nothing binds it", async () => {
      const runs = await twoGenerations();
      const state = { bound: [`${BOUND}__g1`], locks: [] as string[] };
      const reclaimer = harness(runs, state);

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
      state.bound = [];
      await reclaimer.retryVetoedReclaims("e1", "pkg");
      expect(await tables()).toEqual([]);
      expect(runs.has("r1")).toBe(false);
   });

   it("leaves the tables a later release's ingest filled, bound or not, and keeps no run for them", async () => {
      await lake.query(
         "CREATE SCHEMA lake.shop",
         "CREATE TABLE lake.shop.orders AS SELECT 1::BIGINT AS id",
         "CREATE TABLE lake.shop.items AS SELECT 1::BIGINT AS id",
         `CREATE TABLE lake.main.${FREE}__g1 AS SELECT 1::BIGINT AS id`,
      );
      const landed = (table: string) =>
         ({
            sourceEntityId: table,
            physicalTableName: `shop.${table}`,
            connectionName: "lake",
            destination: "lake",
            dlt: { digest: "sha256:0" },
         }) as ManifestEntry;
      const runs = new Map([
         ["r1", run("r1", [landed("orders"), landed("items"), entry(FREE)])],
      ]);
      const state = { bound: ["shop.orders"], locks: [] as string[] };
      await harness(runs, state).reclaimVersionTables("e1", "pkg", "1.0.0");
      expect(await tables()).toEqual(["items", "orders"]);
      expect(runs.has("r1")).toBe(false);
   });

   it("marks a kept table superseded, so an unarchived version does not bind it", async () => {
      const runs = await twoGenerations();
      const state = { bound: [`${BOUND}__g1`], locks: [] as string[] };
      const reclaimer = harness(runs, state);
      await reclaimer.reclaimVersionTables("e1", "pkg", "1.0.0");
      expect(runs.has("r1")).toBe(true);

      // Unarchived: the kept run is a cleanup record only, and the version
      // binds nothing from it.
      expect(
         newestServingEntries([...runs.values()], {
            versionId: "1.0.0",
            owned: "1.0.0",
         }),
      ).toEqual({});

      // The retry still drops the table once nothing binds it.
      state.bound = [];
      await reclaimer.retryVetoedReclaims("e1", "pkg");
      expect(await tables()).toEqual([]);
      expect(runs.has("r1")).toBe(false);
   });

   it("reads the bindings a retry drops past under the package's lock, then the version's and the table lock", async () => {
      const runs = await twoGenerations();
      const state: {
         bound: string[];
         locks: string[];
         onPackageLock?: () => void;
      } = { bound: [`${BOUND}__g1`], locks: [] };
      const reclaimer = harness(runs, state);
      await reclaimer.reclaimVersionTables("e1", "pkg", "1.0.0");

      // Unbound when the retry starts; bound again by the time the
      // package's lock is taken, as a copy rebinding before the drop.
      state.bound = [];
      state.onPackageLock = () => {
         state.bound = [`${BOUND}__g1`];
      };
      state.locks = [];
      await reclaimer.retryVetoedReclaims("e1", "pkg");
      expect(state.locks).toEqual(["package", "version", "table"]);
      expect(await tables()).toEqual([`${BOUND}__g1`]);
      expect(runs.has("r1")).toBe(true);
   });

   it("deletes the run before a publish of the freed id, a vetoed table's too", async () => {
      const runs = await twoGenerations();
      const state = { bound: [`${BOUND}__g1`], locks: [] as string[] };
      const reclaimer = harness(runs, state);
      await reclaimer.reclaimOwedNow(
         {
            getEnvironmentName: () => "e1",
            getLoadedPackages: () => [
               {
                  getPackageName: () => "other",
                  boundTableNames: () => [],
                  boundStorageTableNames: () => state.bound,
               },
            ],
            getVersionService: () => null,
            peekVersion: () => undefined,
            getMalloyConnection: async () => undefined,
            getStorageDestination: () => lake.destination,
            getEnvironmentPath: () => lake.environmentPath,
            getApiConnection: () => ({ name: "pg", type: "postgres" }),
         } as never,
         "pkg",
         "1.0.0",
      );
      // The bound table stays, but no record of it does: the new version
      // never binds the old version's tables.
      expect(await tables()).toEqual([`${BOUND}__g1`]);
      expect(runs.has("r1")).toBe(false);
   });
});
