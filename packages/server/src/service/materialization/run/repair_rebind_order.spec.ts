// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A swept run whose repair put a table back under its served name (a swap
// killed between its two renames, as on Snowflake) is marked repaired only
// once the package's loaded copies are bound again: a caller who sees the
// mark is answered from the table, never live. A rebind that fails leaves
// the run unmarked.

import { describe, expect, it } from "bun:test";
import type { Connection as MalloyConnection } from "@malloydata/malloy";
import {
   INTERRUPTED_RUN_ERROR,
   type Materialization,
   type MaterializationTarget,
} from "../../../storage/DatabaseInterface";
import { runBackupNameOf } from "./build_table_names";
import { Reclaimer } from "./reclaimer";
import { TARGETS_REPAIRED_KEY } from "./target_repair";

const ADDRESS = "7e489f685eb7638f1e68b1dedb919b61";
const PHYSICAL = "orders";
const STAGING = "orders_7e489f68g002";
const BACKUP = runBackupNameOf(PHYSICAL, "run-1");
const OWN_STAGING = `malloy-publisher:table owner=e%2Fp build=${ADDRESS.slice(0, 12)}:2@run-1`;

/** A Snowflake warehouse cut between the renames: the name is empty. */
function cutWarehouse(): MalloyConnection {
   const tables: Record<string, string> = {
      [BACKUP]: "previous",
      [STAGING]: "new",
   };
   const unquote = (name: string) => name.replace(/["`]/g, "");
   const notFound = (name: string) =>
      new Error(`Object '${name}' does not exist or not authorized.`);
   return {
      dialectName: "snowflake",
      runSQL: async (sql: string) => {
         if (/INFORMATION_SCHEMA\.TABLES/.test(sql)) {
            const named = Object.keys(tables).find((t) =>
               sql.includes(`${t}'`),
            );
            if (named === undefined) return { rows: [] };
            return {
               rows: [
                  {
                     kind: "BASE TABLE",
                     comment: named === STAGING ? OWN_STAGING : null,
                  },
               ],
            };
         }
         let m = /^SELECT 1 FROM (\S+) WHERE 1 = 0$/.exec(sql);
         if (m) {
            if (!(unquote(m[1]) in tables)) throw notFound(m[1]);
            return { rows: [] };
         }
         m = /^DROP TABLE IF EXISTS (\S+)$/.exec(sql);
         if (m) {
            delete tables[unquote(m[1])];
            return { rows: [] };
         }
         m = /^ALTER TABLE (\S+) RENAME TO (\S+)$/.exec(sql);
         if (m) {
            const [from, to] = [unquote(m[1]), unquote(m[2])];
            if (!(from in tables)) throw notFound(m[1]);
            tables[to] = tables[from];
            delete tables[from];
            return { rows: [] };
         }
         return { rows: [] };
      },
   } as unknown as MalloyConnection;
}

function swappingTarget(): MaterializationTarget {
   return {
      materializationId: "run-1",
      sourceEntityId: ADDRESS,
      environmentId: "env",
      kind: "stored",
      address: ADDRESS,
      generation: 2,
      physicalTableName: PHYSICAL,
      stagingTableName: STAGING,
      phase: "swapping",
      statementHandles: { connectionName: "wh", publisherRun: "run-1" },
      entry: null,
      deltaRange: null,
      owes: null,
      updatedAt: new Date(0),
      startedAt: null,
   };
}

function harness(
   rebind: () => Promise<unknown>,
   extraTargets: MaterializationTarget[] = [],
) {
   const run = {
      id: "run-1",
      status: "FAILED",
      error: INTERRUPTED_RUN_ERROR,
      version: "1.0.0",
      metadata: {},
   } as unknown as Materialization;
   let targets = [swappingTarget(), ...extraTargets];
   const repository = {
      listMaterializations: async () => [run],
      listMaterializationTargets: async () => targets,
      writeMaterializationTarget: async (w: {
         sourceEntityId: string;
         phase: string;
      }) => {
         targets = targets.map((t) =>
            t.sourceEntityId === w.sourceEntityId
               ? { ...t, phase: w.phase as MaterializationTarget["phase"] }
               : t,
         );
      },
      getMaterializationById: async () => run,
      updateMaterialization: async (
         _id: string,
         patch: { metadata: Record<string, unknown> },
      ) => {
         run.metadata = patch.metadata;
      },
   };
   const reclaimer = new Reclaimer({
      repository: () => repository as never,
      host: {
         getEnvironment: async () => ({
            getApiConnection: () => ({ type: "snowflake" }),
         }),
      } as never,
      lifecycle: {} as never,
      dropManifestEntries: async () => [],
      rebindLoadedVersions: rebind,
   });
   const connection = cutWarehouse();
   Object.assign(reclaimer, {
      connectionResolverFor: async () => async (name: string) =>
         name === "wh" ? connection : undefined,
   });
   const repair = () =>
      (
         reclaimer as unknown as {
            repairSweptRuns: (
               environmentName: string,
               environmentId: string,
               packageName: string,
               request: object,
            ) => Promise<void>;
         }
      ).repairSweptRuns("env", "env-id", "pkg", {});
   const marked = () => run.metadata?.[TARGETS_REPAIRED_KEY] === true;
   return { repair, marked };
}

describe("a repair that puts a table back under its served name", () => {
   it("marks the run repaired only after the package is bound again", async () => {
      let release!: () => void;
      let rebound = false;
      let started!: () => void;
      const rebindStarted = new Promise<void>((r) => (started = r));
      const h = harness(async () => {
         started();
         await new Promise<void>((r) => (release = r));
         rebound = true;
      });
      const repairing = h.repair();
      await rebindStarted;
      // The table is back, the rebind still running: not yet repaired.
      expect(h.marked()).toBe(false);
      release();
      await repairing;
      expect(rebound).toBe(true);
      expect(h.marked()).toBe(true);
   });

   it("leaves the run unmarked when the rebind fails", async () => {
      const h = harness(async () => {
         throw new Error("rebind failed");
      });
      await h.repair();
      expect(h.marked()).toBe(false);
   });

   it("rebinds even when another target of the run stays owed, and leaves it unmarked", async () => {
      let rebinds = 0;
      // A target on a connection that cannot be reached stays owed.
      const unreachable = {
         ...swappingTarget(),
         sourceEntityId: "other",
         physicalTableName: "items",
         stagingTableName: "items_staging",
         statementHandles: { connectionName: "gone", publisherRun: "run-1" },
      };
      const h = harness(async () => {
         rebinds += 1;
      }, [unreachable]);
      await h.repair();
      expect(rebinds).toBe(1);
      expect(h.marked()).toBe(false);
   });
});
