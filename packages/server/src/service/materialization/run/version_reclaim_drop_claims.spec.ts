// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version reclaim decides under the package's table lock and holds no
 * lock across its DROPs (F5, 0.26.0): it re-reads the runs under the lock,
 * so a host run of another version that claimed one of its tables since its
 * first read keeps it, and it claims each table it drops, so a run that
 * names one while the drop runs is refused (409 MATERIALIZATION_CONFLICT)
 * until the drop settles.
 */

import { describe, expect, it } from "bun:test";
import { MaterializationConflictError } from "../../../errors";
import type { Materialization } from "../../../storage/DatabaseInterface";
import { WRITES_TABLES_KEY } from "../domain/serving_line";
import { leafKey } from "../domain/physical_table";
import type { BuildInstruction, ManifestEntry } from "../domain/types";
import { Reclaimer } from "./reclaimer";
import { TableClaims } from "./table_claims";

const ENV_ID = "env-1";
const PKG = "pkg";
const TABLE = "analytics.orders_v1";

function entry(physicalTableName: string): ManifestEntry {
   return {
      sourceEntityId: `src-${physicalTableName}`,
      sourceName: "orders",
      physicalTableName,
      connectionName: "warehouse",
   } as ManifestEntry;
}

/** Version 1.0.0's own committed auto-run, naming `TABLE`. */
function v1Run(): Materialization {
   return {
      id: "r1",
      environmentId: ENV_ID,
      packageName: PKG,
      version: "1.0.0",
      status: "MANIFEST_FILE_READY",
      manifest: { entries: { [`src-${TABLE}`]: entry(TABLE) } },
      metadata: { mode: "auto", scope: "version" },
      mode: "auto",
      scope: "version",
      error: null,
      createdAt: new Date("2026-12-01T00:00:00Z"),
      completedAt: new Date("2026-12-01T00:01:00Z"),
   } as unknown as Materialization;
}

/** A host's run of version 2.0.0, started, its tables not yet claimed. */
function v2HostRun(): Materialization {
   return {
      id: "r2",
      environmentId: ENV_ID,
      packageName: PKG,
      version: "2.0.0",
      status: "PENDING",
      manifest: null,
      metadata: { mode: "orchestrated" },
      mode: "orchestrated",
      error: null,
      createdAt: new Date("2026-12-02T00:00:00Z"),
      completedAt: null,
   } as unknown as Materialization;
}

const instruction = { physicalTableName: TABLE } as BuildInstruction;

/**
 * A reclaimer of archived version 1.0.0 over a real TableClaims, as the
 * service wires them. `onFirstRead` runs while the reclaim reads the
 * bindings, after its first read of the runs; `drops` records the tables
 * each drop was handed and did not keep; `dropGate`, when set, holds the
 * drops until it resolves.
 */
function harness(
   options: {
      onFirstRead?: () => Promise<void>;
      dropGate?: Promise<void>;
      onDropStart?: () => void;
   } = {},
) {
   const runs = new Map<string, Materialization>([
      ["r1", v1Run()],
      ["r2", v2HostRun()],
   ]);
   const repository = {
      getEnvironmentByName: async () => ({ id: ENV_ID }),
      listMaterializations: async () => [...runs.values()],
      getMaterializationById: async (id: string) => runs.get(id) ?? null,
      updateMaterialization: async (
         id: string,
         patch: Partial<Materialization>,
      ) => {
         const run = runs.get(id);
         if (run) runs.set(id, { ...run, ...patch });
      },
      deleteMaterialization: async (id: string) => {
         runs.delete(id);
      },
      listVersionsByEnvironment: async () => [
         { packageName: PKG, versionId: "1.0.0", archived: true },
         { packageName: PKG, versionId: "2.0.0", archived: false },
      ],
      getVersion: async () => ({ archived: true }),
   };
   const claims = new TableClaims(() => repository as never);
   let firstRead = true;
   const environment = {
      getEnvironmentName: () => "e1",
      getLoadedPackages: () => {
         if (firstRead) {
            firstRead = false;
            // The bindings are read after the first read of the runs.
            void options.onFirstRead?.();
         }
         return [];
      },
      getVersionService: () => ({
         withVersionLock: (_p: string, _v: string, fn: () => unknown) => fn(),
      }),
      versionBuildsSettled: async () => {},
      peekVersion: () => undefined,
      getMalloyConnection: async () => undefined,
      getApiConnection: () => ({ name: "warehouse", type: "postgres" }),
      registeredManifests: async () => [],
   };
   const dropped: string[] = [];
   const reclaimer = new Reclaimer({
      repository: () => repository as never,
      host: { getEnvironment: async () => environment } as never,
      lifecycle: {} as never,
      dropManifestEntries: async (
         _environment,
         _environmentName,
         _packageName,
         _runId,
         _occasion,
         entries,
         stillReferenced,
      ) => {
         options.onDropStart?.();
         await options.dropGate;
         for (const e of entries) {
            if (
               !stillReferenced.has(
                  `\u0000leaf:${leafKey(e.physicalTableName)}`,
               )
            ) {
               dropped.push(e.physicalTableName);
            }
         }
         return [];
      },
      withTableLock: (environmentId, packageName, fn) =>
         claims.withTableLock(environmentId, packageName, fn),
      withDropClaims: (environmentId, packageName, decide, drop) =>
         claims.withDropClaims(environmentId, packageName, decide, drop),
   });
   /** The host run of 2.0.0 claims `TABLE`, as its start's claim does. */
   const claim = () =>
      claims.claimTables(ENV_ID, PKG, "r2", [instruction], {
         supersede: false,
      });
   return { reclaimer, claims, runs, dropped, claim };
}

/** Whether `promise` has settled by the time pending callbacks have run. */
async function settled(promise: Promise<unknown>): Promise<boolean> {
   let done = false;
   void promise.then(
      () => (done = true),
      () => (done = true),
   );
   await new Promise((resolve) => setTimeout(resolve, 0));
   return done;
}

describe("a version reclaim racing a host run's claim (0.26.0)", () => {
   it("keeps a table another version's run claimed after the reclaim's first read", async () => {
      let claimed: Promise<void> | undefined;
      const h = harness({
         onFirstRead: async () => {
            claimed = h.claim();
            await claimed;
         },
      });
      await h.reclaimer.reclaimVersionTables("e1", PKG, "1.0.0");
      await claimed;
      expect(
         h.runs.get("r2")?.metadata?.[WRITES_TABLES_KEY] as string[],
      ).toEqual([TABLE]);
      // Decided from the runs as they stood under the lock: kept.
      expect(h.dropped).toEqual([]);
   });

   it("refuses a run's claim of a table while its drop runs, holds no table lock across the drop, and lets the claim through once the drop settles", async () => {
      let open!: () => void;
      const dropGate = new Promise<void>((resolve) => (open = resolve));
      let started!: () => void;
      const dropStarted = new Promise<void>((resolve) => (started = resolve));
      const h = harness({ dropGate, onDropStart: () => started() });
      const reclaim = h.reclaimer.reclaimVersionTables("e1", PKG, "1.0.0");
      await dropStarted;

      // No table lock is held across the DROPs: another taker gets it at once.
      const locked = h.claims.withTableLock(ENV_ID, PKG, async () => "free");
      expect(await settled(locked)).toBe(true);

      const refused = await h.claim().then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(refused).toBeInstanceOf(MaterializationConflictError);
      expect((refused as Error).message).toContain("being dropped");

      open();
      await reclaim;
      expect(h.dropped).toEqual([TABLE]);
      // The drop settled: its claim is gone, and the run may write the name.
      await h.claim();
      expect(
         h.runs.get("r2")?.metadata?.[WRITES_TABLES_KEY] as string[],
      ).toEqual([TABLE]);
   });

   it("clears its drop claims when a drop fails", async () => {
      const h = harness({
         onDropStart: () => {
            throw new Error("warehouse unreachable");
         },
      });
      // Best-effort: the reclaim logs and returns.
      await h.reclaimer.reclaimVersionTables("e1", PKG, "1.0.0");
      await h.claim();
      expect(
         h.runs.get("r2")?.metadata?.[WRITES_TABLES_KEY] as string[],
      ).toEqual([TABLE]);
   });
});
