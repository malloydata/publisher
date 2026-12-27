// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The host's fence (`buildInstructions.fence`), through a real Environment
 * and MaterializationService on DuckDB:
 *
 * - no fence: the run is as before, nothing recorded, nothing echoed;
 * - a fenced run echoes its epoch in `metadata.fence`, records it on the
 *   run, and raises the table's row in the schema's `publisher_fences`;
 * - a create whose epoch is older than one this server recorded is refused
 *   (422 FENCE_STALE), before anything is recorded;
 * - another worker's stale epoch (a runner with no record of the newer run)
 *   is refused at the in-place write, the swap of a full refresh and a delta
 *   alike: the source fails `fence_stale`, nothing written;
 * - under a fence, an instruction older than the table's build is refused;
 * - an unfenced run after a fenced one is not checked.
 */

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { FenceStaleError, internalErrorToHttpError } from "../../src/errors";
import { __setPackageLoadPoolForTests } from "../../src/service/package/load/package_load_pool";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";

setDefaultTimeout(120_000);

const ENV = "e1";
const PKG = "pkg";

const MODEL = `##! experimental.persistence
#(materialize)
source: drawn is duckdb.sql("""SELECT random() AS r""")

source: ev is duckdb.table('ev')

#(materialize) refresh="incremental" watermark="loaded_at" merge_key="id"
source: events is ev -> { select: id, loaded_at, amt }
`;

type Row = Record<string, unknown>;
type Failure = { code?: string; retryable?: boolean; reason?: string };

describe("a host's fence", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let restore: () => void;

   async function sql(text: string): Promise<Row[]> {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const connection = await pkg.getMalloyConnection("duckdb");
      return (await connection.runSQL(text, { rowLimit: 1000 })).rows as Row[];
   }

   beforeEach(async () => {
      restore = installSettings({ env: {} }).restore;
      await __setPackageLoadPoolForTests(null);
      ({ root, envPath, db, repo } = await openTempStorage("mz-fence-", {
         id: "env-1",
         name: ENV,
      }));
      writePackageFiles(
         path.join(envPath, PKG),
         { "m.malloy": `source: none is duckdb.sql("SELECT 1 AS a")\n` },
         { manifest: { name: PKG, description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, []);
      await env.addPackage(PKG);
      await sql(`CREATE TABLE ev AS SELECT * FROM (VALUES
        (1, date_trunc('second', LOCALTIMESTAMP - INTERVAL 3 HOUR)::TIMESTAMP, 10.0::DOUBLE),
        (2, date_trunc('second', LOCALTIMESTAMP - INTERVAL 2 HOUR)::TIMESTAMP, 20.0)
      ) AS t(id, loaded_at, amt)`);
      fs.writeFileSync(path.join(envPath, PKG, "m.malloy"), MODEL);
      await env.getPackage(parsePackageName(PKG), true);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restore?.();
      await __setPackageLoadPoolForTests(null);
   });

   /** One run of source `name` into `host_<name>` at `generation`, fenced at `fence` when given; settled. */
   async function instruct(
      name: string,
      generation: number,
      fence?: number,
      ledger?: unknown[],
   ): Promise<Materialization> {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const source = Object.values(pkg.getBuildPlan()!.sources).find(
         (s) => s.name === name,
      )!;
      const created = await service.createMaterialization(ENV, PKG, {
         buildInstructions: [
            {
               sourceEntityId: source.sourceEntityId,
               sourceID: source.sourceID,
               materializedTableId: `mt-${name}`,
               generation,
               physicalTableName: `host_${name}`,
               realization: "COPY",
            },
         ],
         ...(ledger ? { ledger } : {}),
         ...(fence !== undefined ? { fence } : {}),
      } as never);
      const deadline = Date.now() + 60_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (m && ["MANIFEST_FILE_READY", "FAILED"].includes(m.status)) {
            return m;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   const ok = (m: Materialization) => {
      expect([m.status, m.error]).toEqual(["MANIFEST_FILE_READY", null]);
      return m;
   };

   const failureOf = (m: Materialization, name: string): Failure =>
      Object.values(
         ((
            m.manifest as {
               failures?: Record<string, Failure & { sourceName: string }>;
            } | null
         )?.failures ?? {}) as Record<string, Failure & { sourceName: string }>,
      ).find((f) => f.sourceName === name) ??
      // A run whose every source failed records them on its metadata.
      (Object.values(
         ((m.metadata as { failures?: Record<string, unknown> } | null)
            ?.failures ?? {}) as Record<
            string,
            Failure & { sourceName: string }
         >,
      ).find((f) => f.sourceName === name) as Failure);

   const ledgerOf = (m: Materialization, name: string) =>
      Object.values(
         (m.manifest as { entries: Record<string, Row> }).entries,
      ).find((e) => e.sourceName === name)!.ledger;

   const drawn = async () =>
      (await sql("SELECT r FROM host_drawn"))[0]?.r as number;

   const fenceRows = async () =>
      (
         await sql(
            "SELECT table_name, fence FROM publisher_fences ORDER BY table_name",
         )
      ).map((r) => [r.table_name, Number(r.fence)]);

   const fenceTableExists = async () =>
      (
         await sql(
            "SELECT 1 FROM duckdb_tables() WHERE table_name = 'publisher_fences'",
         )
      ).length > 0;

   const hostFenceColumn = async (id: string) =>
      (
         await db.all<{ host_fence: unknown }>(
            "SELECT host_fence FROM materializations WHERE id = ?",
            [id],
         )
      )[0]?.host_fence;

   /** Another worker: its run store holds no record of this one's runs. */
   const anotherWorker = async () => {
      await db.run("DELETE FROM materialization_targets", []);
      await db.run("DELETE FROM materializations", []);
   };

   it("changes nothing for a run that sends none: no echo, no column, no fence table", async () => {
      const m = ok(await instruct("drawn", 1));
      expect(m.metadata).not.toHaveProperty("fence");
      expect(await hostFenceColumn(m.id)).toBeNull();
      expect(await fenceTableExists()).toBe(false);
   });

   it("echoes a fenced run's epoch, records it, and raises the table's row", async () => {
      const m = ok(await instruct("drawn", 1, 5));
      expect(m.metadata).toMatchObject({ fence: 5 });
      expect(Number(await hostFenceColumn(m.id))).toBe(5);
      expect(await fenceRows()).toEqual([["host_drawn", 5]]);
      ok(await instruct("drawn", 2, 5));
      ok(await instruct("drawn", 3, 7));
      expect(await fenceRows()).toEqual([["host_drawn", 7]]);
   });

   it("refuses a create older than an epoch this server recorded: 422 FENCE_STALE, nothing recorded", async () => {
      ok(await instruct("drawn", 1, 5));
      const before = (await repo.listMaterializations("env-1", PKG)).length;
      const refused = instruct("drawn", 2, 4);
      await expect(refused).rejects.toBeInstanceOf(FenceStaleError);
      const response = internalErrorToHttpError(
         (await refused.catch((e: Error) => e)) as Error,
         { log: false },
      );
      expect(response.status).toBe(422);
      expect(response.json).toMatchObject({ reason: "FENCE_STALE" });
      expect((await repo.listMaterializations("env-1", PKG)).length).toBe(
         before,
      );
   });

   it("refuses another worker's stale epoch at the swap: fence_stale, the table as the newer owner left it", async () => {
      ok(await instruct("drawn", 1, 5));
      const before = await drawn();
      await anotherWorker();
      const stale = await instruct("drawn", 2, 4);
      expect(stale.status).toBe("FAILED");
      expect(failureOf(stale, "drawn")).toMatchObject({
         code: "fence_stale",
         retryable: false,
      });
      expect(await drawn()).toBe(before);
      expect(await fenceRows()).toEqual([["host_drawn", 5]]);
   });

   it("refuses another worker's stale epoch at a delta, writing no row", async () => {
      const seeded = ok(await instruct("events", 1, 5));
      ok(await instruct("events", 2, 5, [ledgerOf(seeded, "events")]));
      await sql(
         "INSERT INTO ev VALUES (3, date_trunc('second', LOCALTIMESTAMP - INTERVAL 1 HOUR)::TIMESTAMP, 30.0)",
      );
      await anotherWorker();
      const stale = await instruct("events", 3, 4, [
         ledgerOf(seeded, "events"),
      ]);
      expect(failureOf(stale, "events")).toMatchObject({
         code: "fence_stale",
      });
      expect(
         (await sql("SELECT id FROM host_events ORDER BY id")).map((r) => r.id),
      ).toEqual([1, 2]);
   });

   it("refuses, under a fence, an instruction older than the build its table holds", async () => {
      ok(await instruct("drawn", 3, 5));
      await anotherWorker();
      const older = await instruct("drawn", 2, 6);
      expect(failureOf(older, "drawn")).toMatchObject({ code: "fence_stale" });
      expect(failureOf(older, "drawn").reason).toContain(
         "generation 2 is older than generation 3",
      );
   });

   it("does not check an unfenced run after a fenced one", async () => {
      ok(await instruct("drawn", 1, 5));
      ok(await instruct("drawn", 2));
      expect(await fenceRows()).toEqual([["host_drawn", 5]]);
   });
});
