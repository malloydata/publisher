// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An incremental `#(materialize)` source on a DuckDB connection is built and
 * served in that connection, as on any warehouse that derives a bounded
 * range: a full build first, then deltas that start at the newest watermark
 * the table holds, a `merge_key=` that replaces a restated row, a row stamped
 * below that boundary counted and warned of, and `reseed` back to a full
 * build. Every answer is read from the stored table and equals live's.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import { __setPackageLoadPoolForTests } from "../../src/service/package/load/package_load_pool";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { heldModel } from "../../src/test_helpers/spec_environment";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";

const MODEL = `##! experimental.persistence
source: ev is duckdb.table('ev')

#(materialize) name="events" refresh="incremental" watermark="loaded_at" merge_key="id"
source: events is ev -> { select: id, loaded_at, amt }
`;

type Row = Record<string, unknown>;
type Entry = {
   sourceName: string;
   physicalTableName: string;
   refresh?: string;
   lateRows?: { count: number };
   schema?: { name: string; type: string }[];
   dataAsOf?: string;
};

describe("an incremental #(materialize) source on a DuckDB connection", () => {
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
      return (await connection.runSQL(text)).rows as Row[];
   }

   async function build(
      options: { reseed?: boolean } = {},
   ): Promise<Materialization> {
      const created = await service.createMaterialization(
         ENV,
         PKG,
         options as never,
      );
      const deadline = Date.now() + 60_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
         ) {
            const running = (
               service as unknown as {
                  runningAbortControllers: Map<string, unknown>;
               }
            ).runningAbortControllers;
            while (running.has(created.id)) {
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
            const settled = (await repo.getMaterializationById(created.id))!;
            expect([settled.status, settled.error]).toEqual([
               "MANIFEST_FILE_READY",
               null,
            ]);
            return settled;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   const entryOf = (m: Materialization): Entry =>
      Object.values(
         (m.manifest as { entries: Record<string, Entry> }).entries,
      ).find((e) => e.sourceName === "events")!;

   /** The served answer and live's, from the source table itself. */
   async function servedAndLive(): Promise<{
      served: { n: number; total: number; servedFrom?: string };
      live: { n: number; total: number };
   }> {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const result = await (await heldModel(pkg, "m.malloy"))!.runQuery(
         unrecordedAudit(),
         {
            query: "run: events -> { aggregate: n is count(), total is amt.sum() }",
         } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      const row = (result.compactResult as unknown as Row[])[0];
      const [live] = await sql(
         `SELECT count(*)::INT AS n, sum(amt)::DOUBLE AS total FROM ev`,
      );
      return {
         served: {
            n: Number(row.n),
            total: Number(row.total),
            servedFrom: result.servedFrom ?? undefined,
         },
         live: { n: Number(live.n), total: Number(live.total) },
      };
   }

   async function lateRowWarnings(): Promise<string[]> {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      return (pkg.getPackageMetadata().warnings ?? [])
         .filter((w) => w.code === "incremental-late-rows")
         .map((w) => w.message);
   }

   /** Let the next run's clock pass a whole-second boundary. */
   const tick = () => new Promise((resolve) => setTimeout(resolve, 1100));

   beforeEach(async () => {
      restore = installSettings({ env: {} }).restore;
      await __setPackageLoadPoolForTests(null);
      ({ root, envPath, db, repo } = await openTempStorage("incr-duckdb-", {
         id: ENV_ID,
         name: ENV,
      }));
      // The package's own DuckDB holds the source table, so the package
      // loads first with a model that reads none, then with the real one.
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
      restore();
      await __setPackageLoadPoolForTests(null);
   });

   it("is planned, with no refusal", async () => {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      expect(
         (pkg.getPackageMetadata().warnings ?? []).filter(
            (w) => w.code === "persist-not-built",
         ),
      ).toEqual([]);
      expect(
         Object.values(pkg.getBuildPlan()?.sources ?? {}).map((s) => s.name),
      ).toEqual(["events"]);
   });

   it("builds in full, then advances by a delta, served from its table", async () => {
      const seed = await build();
      expect(entryOf(seed).refresh).toBe("full");
      const first = await servedAndLive();
      expect(first.served.servedFrom).toBe("database");
      expect({ n: first.served.n, total: first.served.total }).toEqual({
         n: 2,
         total: 30,
      });

      await sql(
         `INSERT INTO ev VALUES (3, date_trunc('second', LOCALTIMESTAMP - INTERVAL 1 HOUR)::TIMESTAMP, 300.0)`,
      );
      await tick();
      const delta = await build();
      expect(entryOf(delta).refresh).toBe("delta");
      const { served, live } = await servedAndLive();
      expect(served.servedFrom).toBe("database");
      expect({ n: served.n, total: served.total }).toEqual(live);
      expect(live).toEqual({ n: 3, total: 330 });
      expect(entryOf(delta).lateRows).toBeUndefined();
      expect(await lateRowWarnings()).toEqual([]);
   });

   it("writes schema and dataAsOf on a delta's entry and a skip's, as on a full build's", async () => {
      const columns = (e: Entry) => e.schema?.map((c) => c.name);
      const seed = await build();
      expect(columns(entryOf(seed))).toEqual(["id", "loaded_at", "amt"]);
      await sql(
         `INSERT INTO ev VALUES (3, date_trunc('second', LOCALTIMESTAMP - INTERVAL 1 HOUR)::TIMESTAMP, 300.0)`,
      );
      await tick();
      const delta = await build();
      expect(entryOf(delta).refresh).toBe("delta");
      expect(columns(entryOf(delta))).toEqual(["id", "loaded_at", "amt"]);
      expect(entryOf(delta).dataAsOf).toBeDefined();
      // A source with no rows past the stored watermark: the build skips.
      await sql(`DELETE FROM ev`);
      await tick();
      const skip = await build();
      expect(entryOf(skip).refresh).toBe("none");
      expect(columns(entryOf(skip))).toEqual(["id", "loaded_at", "amt"]);
      expect(entryOf(skip).dataAsOf).toBeDefined();
   });

   it("replaces a restated row by its merge key", async () => {
      await build();
      await sql(
         `UPDATE ev SET amt = 25.0, loaded_at = date_trunc('second', LOCALTIMESTAMP - INTERVAL 30 MINUTE)::TIMESTAMP WHERE id = 2`,
      );
      await tick();
      const delta = await build();
      expect(entryOf(delta).refresh).toBe("delta");
      const { served, live } = await servedAndLive();
      expect(served.servedFrom).toBe("database");
      expect({ n: served.n, total: served.total }).toEqual(live);
      expect(live).toEqual({ n: 2, total: 35 });
   });

   it("counts and warns of a row stamped below the newest stored row, and a reseed writes it", async () => {
      await build();
      // Row 4 is stamped below where the delta starts (the recorded mark of
      // a zone-less watermark is capped twelve hours back); row 6, newer,
      // moves the mark on, so a delta runs and its late-row check finds row 4.
      await sql(
         `INSERT INTO ev VALUES (4, date_trunc('second', LOCALTIMESTAMP - INTERVAL 13 HOUR)::TIMESTAMP, 400.0), (6, date_trunc('second', LOCALTIMESTAMP - INTERVAL 30 MINUTE)::TIMESTAMP, 0.0)`,
      );
      await tick();
      const delta = await build();
      expect(entryOf(delta).refresh).toBe("delta");
      expect(entryOf(delta).lateRows?.count).toBe(1);
      const warned = await lateRowWarnings();
      expect(warned).toHaveLength(1);
      expect(warned[0]).toContain("1 row");
      const missed = await servedAndLive();
      expect(missed.served).toMatchObject({ n: 3, servedFrom: "database" });

      const reseeded = await build({ reseed: true });
      expect(entryOf(reseeded).refresh).toBe("full");
      const { served, live } = await servedAndLive();
      expect({ n: served.n, total: served.total }).toEqual(live);
      expect(live).toEqual({ n: 4, total: 430 });
      expect(await lateRowWarnings()).toEqual([]);
   });
});
