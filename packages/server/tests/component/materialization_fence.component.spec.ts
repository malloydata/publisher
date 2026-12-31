// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The host's fence (`buildInstructions.fence`), through a real Environment
 * and MaterializationService, on DuckDB and, when PUBLISHER_TEST_POSTGRES_URL
 * names a server the spec may create databases on, on Postgres:
 *
 * - no fence: the run is as before, nothing recorded, nothing echoed;
 * - a fenced run echoes its epoch in `metadata.fence`, records it on the
 *   run, and raises the table's row in the schema's `publisher_fences`;
 * - a create whose epoch is older than one this server recorded is refused
 *   (422 FENCE_STALE), before anything is recorded;
 * - another worker's stale epoch (a runner with no record of the newer run)
 *   is refused at the in-place write, the swap of a full refresh and a delta
 *   alike: the source fails `fence_stale`, nothing written;
 * - with a fence or without, an instruction older than the table's build is
 *   refused; a repeat of the build, and a table whose stamp does not name
 *   one, are not;
 * - an unfenced run after a fenced one has no epoch check.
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
import { Client } from "pg";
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

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

const model = (wh: string) => `##! experimental.persistence
#(materialize)
source: drawn is ${wh}.sql("""SELECT random() AS r""")

source: ev is ${wh}.table('${wh === "pg" ? "public.ev" : "ev"}')

#(materialize) refresh="incremental" watermark="loaded_at" merge_key="id"
source: events is ev -> { select: id, loaded_at, amt }
`;

/** Run one statement on the Postgres server the spec was given. */
async function onServer(statement: string): Promise<void> {
   const client = new Client({ connectionString: POSTGRES_URL });
   await client.connect();
   try {
      await client.query(statement);
   } finally {
      await client.end();
   }
}

type Row = Record<string, unknown>;
type Failure = { code?: string; retryable?: boolean; reason?: string };

/** The connection each run of the spec stores its tables on. */
const WAREHOUSES = ["duckdb", ...(POSTGRES_URL ? ["pg"] : [])];

describe.each(WAREHOUSES)("a host's fence on %s", (wh) => {
   const onPostgres = wh === "pg";
   let database: string | undefined;
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let restore: () => void;

   async function sql(text: string): Promise<Row[]> {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const connection = await pkg.getMalloyConnection(wh);
      // Malloy's Postgres runSQL returns each row's one `row` column.
      const wrapped =
         onPostgres && text.startsWith("SELECT")
            ? `SELECT row_to_json(q) AS "row" FROM (${text}) q`
            : text;
      return (await connection.runSQL(wrapped, { rowLimit: 1000 }))
         .rows as Row[];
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
         { "m.malloy": `source: none is ${wh}.sql("SELECT 1 AS a")\n` },
         { manifest: { name: PKG, description: "fixture" } },
      );
      const connections: unknown[] = [];
      if (onPostgres) {
         database = `fence_${process.pid}_${Math.random().toString(36).slice(2, 8)}`;
         await onServer(`CREATE DATABASE ${database}`);
         const url = new URL(POSTGRES_URL!);
         url.pathname = `/${database}`;
         connections.push({
            name: wh,
            type: "postgres",
            postgresConnection: { connectionString: url.toString() },
         });
      }
      env = await Environment.create(ENV, envPath, connections as never);
      await env.addPackage(PKG);
      await sql(`CREATE TABLE ev AS SELECT * FROM (VALUES
        (1, date_trunc('second', LOCALTIMESTAMP - INTERVAL '3' HOUR)::TIMESTAMP, 10.0::DOUBLE PRECISION),
        (2, date_trunc('second', LOCALTIMESTAMP - INTERVAL '2' HOUR)::TIMESTAMP, 20.0)
      ) AS t(id, loaded_at, amt)`);
      fs.writeFileSync(path.join(envPath, PKG, "m.malloy"), model(wh));
      await env.getPackage(parsePackageName(PKG), true);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      if (database) {
         await onServer(`DROP DATABASE IF EXISTS ${database} WITH (FORCE)`);
         database = undefined;
      }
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
            "SELECT 1 AS n FROM information_schema.tables WHERE table_name = 'publisher_fences'",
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
         "INSERT INTO ev VALUES (3, date_trunc('second', LOCALTIMESTAMP - INTERVAL '1' HOUR)::TIMESTAMP, 30.0)",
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

   it.each([
      ["a newer fence", 5, 6],
      ["no fence", undefined, undefined],
      ["no fence, over a fenced build", 5, undefined],
   ])(
      "refuses an instruction older than the build its table holds: %s",
      async (_, first, second) => {
         ok(await instruct("drawn", 3, first));
         const before = await drawn();
         await anotherWorker();
         const older = await instruct("drawn", 2, second);
         expect(older.status).toBe("FAILED");
         const failure = failureOf(older, "drawn");
         expect(failure).toMatchObject({
            code: "fence_stale",
            retryable: false,
         });
         expect(failure.reason).toContain(
            "generation 2 is older than generation 3",
         );
         expect(failure).not.toHaveProperty("fence");
         expect(await drawn()).toBe(before);
      },
   );

   it("refuses an older delta with no fence, writing no row", async () => {
      const seeded = ok(await instruct("events", 3));
      await sql(
         "INSERT INTO ev VALUES (3, date_trunc('second', LOCALTIMESTAMP - INTERVAL '1' HOUR)::TIMESTAMP, 30.0)",
      );
      await anotherWorker();
      const older = await instruct("events", 2, undefined, [
         ledgerOf(seeded, "events"),
      ]);
      expect(failureOf(older, "events")).toMatchObject({
         code: "fence_stale",
      });
      expect(
         (await sql("SELECT id FROM host_events ORDER BY id")).map((r) => r.id),
      ).toEqual([1, 2]);
   });

   it("with no fence, takes the same generation as a repeat, and a newer one as a build", async () => {
      ok(await instruct("drawn", 3));
      const before = await drawn();
      await anotherWorker();
      ok(await instruct("drawn", 3));
      expect(await drawn()).toBe(before);
      ok(await instruct("drawn", 4));
      expect(await drawn()).not.toBe(before);
   });

   it("refuses nothing over a table whose stamp does not say which build wrote it", async () => {
      ok(await instruct("drawn", 3));
      const before = await drawn();
      await sql("COMMENT ON TABLE host_drawn IS 'not a stamp'");
      await anotherWorker();
      ok(await instruct("drawn", 2));
      expect(await drawn()).not.toBe(before);
   });

   it("does not check the epoch of an unfenced run after a fenced one", async () => {
      ok(await instruct("drawn", 1, 5));
      ok(await instruct("drawn", 2));
      expect(await fenceRows()).toEqual([["host_drawn", 5]]);
   });
});
