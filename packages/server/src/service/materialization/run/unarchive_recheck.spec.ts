// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Reclaimer.recheckUnarchivedVersion over a DuckLake destination on local
 * files (test_helpers/extract_lake.ts). A destination drop does not count an
 * archived version's runs as holders, so a host may drop a generation while
 * the version is archived. Before an unarchive puts the version back, each
 * destination table its kept runs name is probed. A table that is gone is
 * marked superseded on the runs naming it, so what the version's load binds
 * (runStoreBindingResolverFor) no longer names it: an extract answers
 * `load-table-unbuilt`, and a stored table follows its fallback.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import * as connection from "../../connections/connection";
import { storageDestinationFile } from "../../connections/connection_config";
import * as buildSession from "./materialization_build_session";
import * as tableOwnership from "./table_ownership";
import type { Materialization } from "../../../storage/DatabaseInterface";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import { SUPERSEDED_TABLES_KEY } from "../domain/serving_line";
import { runStoreBindingResolverFor } from "./run_history";
import type { ManifestEntry } from "../domain/types";
import { logger } from "../../../logger";
import { Reclaimer } from "./reclaimer";

const KEPT = "orders__x0123456789abcdef";
const GONE = "events__x0123456789abcdef";
const STORED = "summary__x0123456789abcdef";

let lake: FileLake;

beforeEach(async () => {
   lake = await fileLake();
});

afterEach(() => lake.restore());

function generation(address: string): ManifestEntry {
   return {
      sourceEntityId: address,
      sourceName: address.split("__")[0],
      physicalTableName: `${address}__g1`,
      connectionName: "pg",
      storageDestinationName: "lake",
      generation: 1,
      extract: { target: `credible.${address}`, address },
   } as ManifestEntry;
}

/** A table on the source connection, which a destination drop never reaches. */
function databaseTable(address: string): ManifestEntry {
   return {
      sourceEntityId: address,
      sourceName: address.split("__")[0],
      physicalTableName: `${address}_table`,
      connectionName: "pg",
   } as ManifestEntry;
}

function run(
   id: string,
   version: string,
   entries: ManifestEntry[],
   status = "MANIFEST_FILE_READY",
): Materialization {
   return {
      id,
      environmentId: "env-1",
      packageName: "pkg",
      version,
      status,
      manifest: {
         entries: Object.fromEntries(entries.map((e) => [e.sourceEntityId, e])),
      },
      metadata: { mode: "auto", scope: "version" },
      mode: "auto",
      scope: "version",
      error: null,
      createdAt: new Date(Date.parse("2026-12-01T00:00:00Z") + Number(id)),
      completedAt: new Date(Date.parse("2026-12-01T00:00:00Z") + Number(id)),
   } as unknown as Materialization;
}

/** Re-check version 1.0.0 over `runs`; the runs as the store then holds them. */
async function recheck(
   runs: Materialization[],
   {
      destination = true,
      config,
      environmentPath,
      timeoutMs,
      row,
   }: {
      destination?: boolean;
      /** Another destination than the lake, at `environmentPath`. */
      config?: Record<string, unknown>;
      environmentPath?: string;
      timeoutMs?: number;
      /** The version's row, as the store holds it. */
      row?: { hostOwned: boolean; manifestPath: string | null };
   } = {},
): Promise<{
   runs: Materialization[];
   repository: Record<string, unknown>;
}> {
   const stored = new Map(runs.map((m) => [m.id, structuredClone(m)]));
   const repository = {
      getEnvironmentByName: async () => ({ id: "env-1" }),
      getVersion: async () => ({
         archived: true,
         ...(row ?? { hostOwned: false, manifestPath: null }),
      }),
      listMaterializations: async () => [...stored.values()],
      updateMaterialization: async (
         id: string,
         patch: Partial<Materialization>,
      ) => {
         const current = stored.get(id)!;
         stored.set(id, { ...current, ...patch });
      },
   };
   const environment = {
      getEnvironmentName: () => "e1",
      getStorageDestination: () => {
         if (!destination) throw new Error("no such destination");
         return config ?? lake.destination;
      },
      getEnvironmentPath: () => environmentPath ?? lake.environmentPath,
   };
   const reclaimer = new Reclaimer({
      repository: () => repository as never,
      host: {} as never,
      lifecycle: {} as never,
      dropManifestEntries: async () => [],
      ...(timeoutMs !== undefined
         ? { destinationProbeTimeoutMs: timeoutMs }
         : {}),
   });
   await reclaimer.recheckUnarchivedVersion(
      environment as never,
      "pkg",
      "1.0.0",
   );
   return { runs: [...stored.values()], repository };
}

const superseded = (m: Materialization | undefined) =>
   (m?.metadata?.[SUPERSEDED_TABLES_KEY] as string[] | undefined) ?? [];

describe("re-checking an unarchived version's destination tables", () => {
   it("marks a generation that is gone superseded, so the version no longer binds it", async () => {
      await lake.query(
         `CREATE TABLE lake.main.${KEPT}__g1 AS SELECT 1::BIGINT AS id`,
      );
      const after = await recheck([
         run("1", "1.0.0", [
            generation(KEPT),
            generation(GONE),
            databaseTable(STORED),
         ]),
         // Another version's run naming the same table is its own to check.
         run("2", "2.0.0", [generation(GONE)]),
      ]);
      const byId = new Map(after.runs.map((m) => [m.id, m]));
      expect(superseded(byId.get("1"))).toEqual([`${GONE}__g1`]);
      expect(superseded(byId.get("2"))).toEqual([]);
      // What the version's load binds: the present generation and the
      // database table, and nothing for the one that is gone.
      const bound = await runStoreBindingResolverFor(
         after.repository as never,
         "env-1",
      )("pkg", { versionId: "1.0.0", owned: "1.0.0" });
      expect(Object.keys(bound).sort()).toEqual([KEPT, STORED]);
   });

   it("leaves every record as it was when each generation is there", async () => {
      await lake.query(
         `CREATE TABLE lake.main.${KEPT}__g1 AS SELECT 1::BIGINT AS id`,
         `CREATE TABLE lake.main.${GONE}__g1 AS SELECT 1::BIGINT AS id`,
      );
      const after = await recheck([
         run("1", "1.0.0", [generation(KEPT), generation(GONE)]),
      ]);
      expect(superseded(after.runs[0])).toEqual([]);
   });

   it("leaves a table recorded when the destination cannot be reached, and says so", async () => {
      const warn = spyOn(logger, "warn");
      try {
         const after = await recheck([run("1", "1.0.0", [generation(GONE)])], {
            destination: false,
         });
         expect(superseded(after.runs[0])).toEqual([]);
         const messages = warn.mock.calls.map((c) => String(c[0]));
         expect(messages).toContain(
            "An unarchived version's storage destination is not configured: its tables are left as recorded",
         );
         const summary = warn.mock.calls.find((c) =>
            String(c[0]).startsWith("Some of an unarchived version's"),
         );
         expect((summary as unknown[] | undefined)?.[1]).toMatchObject({
            unchecked: 1,
         });
      } finally {
         warn.mockRestore();
      }
   });

   it("leaves a host-driven version's runs alone: host-owned, or bound to a host manifest", async () => {
      for (const row of [
         { hostOwned: true, manifestPath: null },
         { hostOwned: false, manifestPath: "gs://host/m.json" },
      ]) {
         const after = await recheck([run("1", "1.0.0", [generation(GONE)])], {
            row,
         });
         expect(superseded(after.runs[0])).toEqual([]);
      }
      // The same run on a standalone version is marked.
      const standalone = await recheck([run("1", "1.0.0", [generation(GONE)])]);
      expect(superseded(standalone.runs[0])).toEqual([`${GONE}__g1`]);
   });

   it("reads a plain DuckDB destination read-only: a missing file is unknown, and is not created", async () => {
      const environmentPath = mkdtempSync(join(tmpdir(), "unarchive-recheck-"));
      try {
         const after = await recheck([run("1", "1.0.0", [generation(GONE)])], {
            config: { name: "lake", type: "duckdb" },
            environmentPath,
         });
         expect(superseded(after.runs[0])).toEqual([]);
         expect(
            existsSync(storageDestinationFile(environmentPath, "lake")),
         ).toBe(false);
      } finally {
         rmSync(environmentPath, { recursive: true, force: true });
      }
   });

   it("attaches a DuckLake destination read-only: a catalog that is not there is unknown", async () => {
      const absent = spyOn(
         connection,
         "attachDuckLakeReadOnlyIfPresent",
      ).mockImplementation(async () => false);
      try {
         const after = await recheck([run("1", "1.0.0", [generation(GONE)])]);
         expect(superseded(after.runs[0])).toEqual([]);
      } finally {
         absent.mockRestore();
      }
   });

   it("leaves a table recorded when its probe throws, and says which destination", async () => {
      const warn = spyOn(logger, "warn");
      const probe = spyOn(tableOwnership, "tableExistsAt").mockImplementation(
         async () => {
            throw new Error("probe failed");
         },
      );
      try {
         const after = await recheck([run("1", "1.0.0", [generation(GONE)])]);
         expect(probe).toHaveBeenCalled();
         expect(superseded(after.runs[0])).toEqual([]);
         const probeWarning = warn.mock.calls.find(
            (c) =>
               String(c[0]) ===
               "Could not probe an unarchived version's destination table: it is left as recorded",
         );
         expect((probeWarning as unknown[] | undefined)?.[1]).toMatchObject({
            packageName: "pkg",
            versionId: "1.0.0",
            storageDestinationName: "lake",
         });
         const summary = warn.mock.calls.find((c) =>
            String(c[0]).startsWith("Some of an unarchived version's"),
         );
         expect((summary as unknown[] | undefined)?.[1]).toMatchObject({
            unchecked: 1,
         });
      } finally {
         probe.mockRestore();
         warn.mockRestore();
      }
   });

   it("marks nothing when the probe outlasts its deadline, and goes on", async () => {
      const hung = spyOn(
         buildSession,
         "withDestinationSession",
      ).mockImplementation(() => new Promise(() => {}));
      try {
         const started = Date.now();
         const after = await recheck([run("1", "1.0.0", [generation(GONE)])], {
            timeoutMs: 50,
         });
         expect(Date.now() - started).toBeLessThan(5_000);
         expect(superseded(after.runs[0])).toEqual([]);
      } finally {
         hung.mockRestore();
      }
   });
});
