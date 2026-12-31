// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A host's instruction re-sent, through a real Environment and
 * MaterializationService on DuckDB:
 *
 * - every build stamps its table with the build (the ownership mark's
 *   `build=` field), carried onto the served name by the swap;
 * - a re-sent instruction for the same generation of the same address
 *   builds nothing and commits the build's entry, marked
 *   `reused: "already_built"`: from this server's record, or, on a runner
 *   with no record, from the table's stamp; one whose table a newer
 *   generation rebuilt since is refused;
 * - an incremental table only its stamp proves is rebuilt in full.
 */

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import { DuckDBConnection as DuckDBMalloyConnection } from "@malloydata/db-duckdb";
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
import { SWAP_RENAMES_ASIDE } from "../../src/service/materialization/run/database_build_strategy";
import { __setPackageLoadPoolForTests } from "../../src/service/package/load/package_load_pool";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import {
   backupNameOf,
   runBackupNameOf,
} from "../../src/service/materialization/run/build_table_names";

setDefaultTimeout(120_000);

const ENV = "e1";
const PKG = "pkg";

const MODEL = `##! experimental.persistence
#(materialize)
source: drawn is duckdb.sql("""SELECT random() AS r""")

#(materialize)
source: down is drawn -> { select: r }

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

describe("a re-sent instruction", () => {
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
      tableId?: string,
   ): Promise<Materialization> {
      return instructAll([[name, generation]], ledger, tableId);
   }

   /** One run of the host's instructions, each source `name` into `host_<name>` at its generation. */
   async function instructAll(
      builds: [name: string, generation: number][],
      ledger: unknown[] = [],
      tableId?: string,
   ): Promise<Materialization> {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const sources = Object.values(pkg.getBuildPlan()!.sources);
      const created = await service.createMaterialization(ENV, PKG, {
         buildInstructions: builds.map(([name, generation]) => {
            const source = sources.find((s) => s.name === name)!;
            return {
               sourceEntityId: source.sourceEntityId,
               sourceID: source.sourceID,
               materializedTableId: tableId ?? `mt-${name}`,
               generation,
               physicalTableName: `host_${name}`,
               realization: "COPY",
            };
         }),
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

   const drawn = async () =>
      (await sql("SELECT r FROM host_drawn"))[0]?.r as number;

   const comment = async (table: string) =>
      (
         await sql(
            `SELECT comment FROM duckdb_tables() WHERE table_name = '${table}'`,
         )
      )[0]?.comment as string;

   /** The instruction's source entity of source `name` (what its backup name derives from). */
   async function addressOf(name: string): Promise<string> {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      return Object.values(pkg.getBuildPlan()!.sources).find(
         (s) => s.name === name,
      )!.sourceEntityId;
   }

   /** A runner with no record of the builds: its run store forgot them. */
   const forgetRecords = () =>
      db.run("DELETE FROM materialization_targets", []);

   it("stamps the served table with the build, through the swap", async () => {
      const first = await instruct("drawn", 3);
      const address = (entryOf(first, "drawn").builtAddress as string)
         .replace(/-/g, "")
         .slice(0, 12);
      expect(await comment("host_drawn")).toMatch(
         new RegExp(`build=${address}:3:h:t[0-9a-z]+`),
      );
   });

   it("commits the recorded build's entry for a re-sent instruction, building nothing", async () => {
      const first = await instruct("drawn", 3);
      const before = await drawn();
      const again = await instruct("drawn", 3);
      const entry = entryOf(again, "drawn");
      expect(entry.reused).toBe("already_built");
      expect(entry.generation).toBe(3);
      expect(entry.builtAt).toBe(entryOf(first, "drawn").builtAt);
      expect(await drawn()).toBe(before);
   });

   it("echoes the re-sent instruction's table id on the recorded build's entry", async () => {
      await instruct("drawn", 3);
      const entry = entryOf(
         await instruct("drawn", 3, [], "mt-again"),
         "drawn",
      );
      expect(entry.reused).toBe("already_built");
      expect(entry.materializedTableId).toBe("mt-again");
   });

   it("builds again when the recorded build's table was dropped since", async () => {
      await instruct("drawn", 3);
      await sql("DROP TABLE host_drawn");
      const entry = entryOf(await instruct("drawn", 3), "drawn");
      expect(entry.reused).toBeUndefined();
      expect(typeof (await drawn())).toBe("number");
   });

   /**
    * DuckDB's swap is one transaction and never leaves a backup, so its
    * swaps rename aside here, as a warehouse's whose DDL is not
    * transactional do.
    */
   async function renamingAside(body: () => Promise<unknown>): Promise<void> {
      const proto = DuckDBMalloyConnection.prototype as unknown as Record<
         symbol,
         unknown
      >;
      proto[SWAP_RENAMES_ASIDE] = true;
      try {
         await body();
      } finally {
         delete proto[SWAP_RENAMES_ASIDE];
      }
   }

   it("builds, never adopts, a committed build a cut-short swap left its backup beside: the older backup is dropped first", async () => {
      await renamingAside(() => cutShortResend(3));
   });

   it("builds, never adopts, an uncommitted build a cut-short swap left: the backup is put back over it first", async () => {
      await renamingAside(() => cutShortResend(4));
   });

   it("adopts the table where the swap is one transaction: a stray table under the backup name is no cut-short swap's", async () => {
      await instruct("drawn", 3);
      const swappedIn = await drawn();
      await forgetRecords();
      const backup = backupNameOf("host_drawn", await addressOf("drawn"));
      await sql(`CREATE TABLE "${backup}" AS SELECT -1.0::DOUBLE AS r`);
      const entry = entryOf(await instruct("drawn", 3), "drawn");
      expect(entry.reused).toBe("already_built");
      expect(await drawn()).toBe(swappedIn);
   });

   /**
    * A swap of generation `generation` by run `runId` cut after its second
    * rename: the run's build at the name, still carrying its staging
    * stamp's run, and the previous table under the run's own backup name.
    * Then the host re-sends generation `generation`, and it builds.
    */
   async function cutShortResend(generation: number): Promise<string> {
      const first = await instruct("drawn", 3);
      const runId = generation === 3 ? first.id : "run-cut";
      const address = (entryOf(first, "drawn").builtAddress as string)
         .replace(/-/g, "")
         .slice(0, 12);
      const stamped = (await comment("host_drawn")).replace(
         new RegExp(`build=${address}:3((?::h)?(?::t[0-9a-z]+)?)`),
         `build=${address}:${generation}$1@${runId}`,
      );
      await sql(`COMMENT ON TABLE host_drawn IS '${stamped}'`);
      const swappedIn = await drawn();
      await forgetRecords();
      const backup = runBackupNameOf("host_drawn", runId);
      await sql(`CREATE TABLE "${backup}" AS SELECT -1.0::DOUBLE AS r`);
      const entry = entryOf(await instruct("drawn", generation), "drawn");
      expect(entry.reused).toBeUndefined();
      expect(await drawn()).not.toBe(swappedIn);
      // Nothing is left under the backup or this run's scratch name.
      expect(
         await sql(
            `SELECT table_name FROM duckdb_tables() WHERE table_name LIKE 'host_drawn%' ORDER BY 1`,
         ),
      ).toEqual([{ table_name: "host_drawn" }]);
      return backup;
   }

   it("on a runner with no record, takes the build from the table's stamp and reads its entry back", async () => {
      const first = entryOf(await instruct("drawn", 3), "drawn");
      const before = await drawn();
      await forgetRecords();
      const entry = entryOf(await instruct("drawn", 3), "drawn");
      expect(entry.reused).toBe("already_built");
      expect(entry.generation).toBe(3);
      expect(entry.buildDurationMs).toBeNull();
      expect(entry.schema).toEqual([{ name: "r", type: "DOUBLE" }]);
      expect(await drawn()).toBe(before);
      // When the stamp was written: never after the build finished, so the
      // entry never reads fresher than its build.
      const builtAt = Date.parse(entry.builtAt as string);
      const firstBuiltAt = Date.parse(first.builtAt as string);
      expect(builtAt).toBeLessThanOrEqual(firstBuiltAt);
      expect(firstBuiltAt - builtAt).toBeLessThan(60_000);
   });

   it("a downstream re-sent beside its already-built upstream reads that upstream's table", async () => {
      await instruct("drawn", 3);
      const before = await drawn();
      const m = await instructAll([
         ["drawn", 3],
         ["down", 1],
      ]);
      expect(entryOf(m, "drawn").reused).toBe("already_built");
      expect(entryOf(m, "down").reused).toBeUndefined();
      expect((await sql("SELECT r FROM host_down"))[0]?.r).toBe(before);
   });

   it("a downstream whose upstream the re-send built again builds again, never answered already built", async () => {
      await instructAll([
         ["drawn", 3],
         ["down", 1],
      ]);
      await sql("DROP TABLE host_drawn");
      const m = await instructAll([
         ["drawn", 3],
         ["down", 1],
      ]);
      expect(entryOf(m, "drawn").reused).toBeUndefined();
      expect(entryOf(m, "down").reused).toBeUndefined();
      expect((await sql("SELECT r FROM host_down"))[0]?.r).toBe(await drawn());
   });

   it("a standalone run's record never proves a re-send", async () => {
      const first = await instruct("drawn", 3);
      const before = await drawn();
      // As a standalone run would have left its record. Its stamp loses its
      // host mark too, so only the record could prove the build.
      await db.run("UPDATE materializations SET mode = 'auto' WHERE id = ?", [
         first.id,
      ]);
      const unhosted = (await comment("host_drawn")).replace(
         /:h(?=[:@'\s]|$)/,
         "",
      );
      await sql(`COMMENT ON TABLE host_drawn IS '${unhosted}'`);
      const entry = entryOf(await instruct("drawn", 3), "drawn");
      expect(entry.reused).toBeUndefined();
      expect(await drawn()).not.toBe(before);
   });

   it("a host-instructed run's record proves a re-send alone, its stamp naming the build without a host mark", async () => {
      await instruct("drawn", 3);
      const before = await drawn();
      const unhosted = (await comment("host_drawn")).replace(
         /:h(?=[:@'\s]|$)/,
         "",
      );
      expect(unhosted).not.toMatch(/:h(?=[:@'\s]|$)/);
      await sql(`COMMENT ON TABLE host_drawn IS '${unhosted}'`);
      const entry = entryOf(await instruct("drawn", 3), "drawn");
      expect(entry.reused).toBe("already_built");
      expect(await drawn()).toBe(before);
   });

   it("with no record, a stamp with no host mark proves nothing", async () => {
      await instruct("drawn", 3);
      const before = await drawn();
      await forgetRecords();
      const unhosted = (await comment("host_drawn")).replace(
         /:h(?=[:@'\s]|$)/,
         "",
      );
      expect(unhosted).not.toMatch(/:h(?=[:@'\s]|$)/);
      await sql(`COMMENT ON TABLE host_drawn IS '${unhosted}'`);
      const entry = entryOf(await instruct("drawn", 3), "drawn");
      expect(entry.reused).toBeUndefined();
      expect(await drawn()).not.toBe(before);
   });

   it("with no record, a host stamp that says no time proves nothing", async () => {
      await instruct("drawn", 3);
      const before = await drawn();
      await forgetRecords();
      const untimed = (await comment("host_drawn")).replace(
         /(build=[0-9a-z]+:\d+(?::r)?(?::h)?):t[0-9a-z]+/,
         "$1",
      );
      expect(untimed).toMatch(/:3:h(?=[@'\s]|$)/);
      await sql(`COMMENT ON TABLE host_drawn IS '${untimed}'`);
      const entry = entryOf(await instruct("drawn", 3), "drawn");
      expect(entry.reused).toBeUndefined();
      expect(await drawn()).not.toBe(before);
   });

   it("refuses a re-send whose table a newer generation rebuilt since", async () => {
      await instruct("drawn", 3);
      await instruct("drawn", 4);
      const after4 = await drawn();
      await expect(instruct("drawn", 3)).rejects.toThrow(
         "generation 3 is older than generation 4",
      );
      expect(await drawn()).toBe(after4);
   });

   it("rebuilds an incremental table in full when only its stamp proves the build", async () => {
      await instruct("events", 1);
      await forgetRecords();
      const entry = entryOf(await instruct("events", 1), "events");
      expect(entry.reused).toBeUndefined();
      expect(entry.refresh).toBe("full");
   });
});
