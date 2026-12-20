// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A delta from a ledger the table has outgrown, through a real Environment
 * and MaterializationService on DuckDB: when the table's build stamp names
 * a newer build than the one the echoed ledger describes (a reseed landed
 * on another runner, and its manifest never reached the host), the table is
 * rebuilt in full rather than advanced from that boundary, so a delta never
 * writes a key twice.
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
source: ev is duckdb.table('ev')

#(materialize) refresh="incremental" watermark="loaded_at" merge_key="id"
source: events is ev -> { select: id, loaded_at, amt }
`;

type Row = Record<string, unknown>;
type Entry = Record<string, unknown> & {
   sourceName: string;
   physicalTableName: string;
   generation?: number;
   refresh?: string;
   reused?: string;
   buildDurationMs?: number | null;
   ledger?: Record<string, unknown>;
};

describe("a delta from a ledger the table has outgrown", () => {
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

   beforeEach(async () => {
      restore = installSettings({ env: {} }).restore;
      await __setPackageLoadPoolForTests(null);
      ({ root, envPath, db, repo } = await openTempStorage("mz-resend-", {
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

   /** A host's instruction of source `name` into `host_<name>` at `generation`, with `ledger` echoed. */
   async function instruct(
      name: string,
      generation: number,
      ledger: unknown[] = [],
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
         ...(ledger.length > 0 ? { ledger } : {}),
      } as never);
      const deadline = Date.now() + 60_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (m && ["MANIFEST_FILE_READY", "FAILED"].includes(m.status)) {
            expect([m.status, m.error]).toEqual(["MANIFEST_FILE_READY", null]);
            return m;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   const entryOf = (m: Materialization, name: string): Entry =>
      Object.values(
         (m.manifest as { entries: Record<string, Entry> }).entries,
      ).find((e) => e.sourceName === name)!;

   const comment = async (table: string) =>
      (
         await sql(
            `SELECT comment FROM duckdb_tables() WHERE table_name = '${table}'`,
         )
      )[0]?.comment as string;

   it("rebuilds in full, rather than applying a delta, when the table's stamp names a newer build than the echoed ledger", async () => {
      const first = entryOf(await instruct("events", 1), "events");
      expect(first.ledger?.builtGeneration).toBe(1);
      // The control: the same echo against a table its ledger describes.
      const control = entryOf(
         await instruct("events", 2, [first.ledger]),
         "events",
      );
      expect(control.refresh).not.toBe("full");
      // A reseed of generation 5 landed (on another runner) and its
      // manifest never reached the host, which still echoes generation 2's.
      const stamped = (await comment("host_events")).replace(
         /build=([0-9a-z]+):\d+(:r)?/,
         "build=$1:5:r",
      );
      await sql(`COMMENT ON TABLE host_events IS '${stamped}'`);
      const guarded = entryOf(
         await instruct("events", 6, [control.ledger]),
         "events",
      );
      expect(guarded.refresh).toBe("full");
      const [{ n }] = await sql(
         "SELECT count(*)::INT AS n, count(DISTINCT id)::INT AS d FROM host_events",
      );
      expect(n).toBe(2);
   });
});
