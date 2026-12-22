// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An incremental table of a published version whose upstream column is
 * retyped. The version's address comes from its input contract, so it does
 * not move; the refresh compares the live upstream types with those the
 * table's last full build recorded on its ledger entry
 * (`LedgerEntry.upstreamTypes`), and rebuilds the table in full once when
 * they differ. End to end through a real Environment and
 * MaterializationService on DuckDB, with drift reported and not refused.
 */

import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
   setDefaultTimeout,
   spyOn,
} from "bun:test";
import { DuckDBConnection as MalloyDuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import * as fs from "fs";
import * as path from "path";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName, VersionRef } from "../../src/service/core/identity";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { runStoreBindingResolverFor } from "../../src/service/materialization/run/run_history";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";

setDefaultTimeout(300_000);

/** The prototype that defines `runSQL`. */
const duckdbProto = Object.getPrototypeOf(
   MalloyDuckDBConnection.prototype,
) as MalloyDuckDBConnection;

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";
const VERSION = "1.0.0";

// `by_table` and `by_sql` store `amt` as text, so the stored column holds
// whatever type the upstream has: only the recorded types show a change.
const MODEL = `##! experimental.persistence
source: ev is warehouse.table('ev')
source: ev_sql is warehouse.sql("SELECT id, loaded_at, amt FROM ev")

#(materialize) name="by_table" refresh="incremental" watermark="loaded_at"
source: by_table is ev -> { select: id, loaded_at, amt_text is amt::string }

#(materialize) name="by_sql" refresh="incremental" watermark="loaded_at"
source: by_sql is ev_sql -> { select: id, loaded_at, amt_text is amt::string }
`;

type Row = Record<string, unknown>;
type Entry = {
   sourceName: string;
   sourceEntityId: string;
   refresh?: string;
   upstreamSchemas?: unknown;
   ledger?: Row;
};
type Manifest = {
   entries: Record<string, Entry>;
   failures?: Record<string, { message?: string }>;
};

const manifestOf = (m: Materialization) => m.manifest as unknown as Manifest;
const entryOf = (m: Materialization, name: string) =>
   Object.values(manifestOf(m).entries).find((e) => e.sourceName === name);
/** What each table's refresh did. */
const refreshes = (m: Materialization) => ({
   by_table: entryOf(m, "by_table")?.refresh,
   by_sql: entryOf(m, "by_sql")?.refresh,
});

describe("an incremental table whose upstream is retyped after the version was published", () => {
   let root: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let warehouse: Connection;
   let restore: () => void;

   beforeAll(async () => {
      restore = installSettings({
         env: {
            PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
            // The rebuild is not the drift check's: nothing is refused here.
            PUBLISHER_REFUSE_ON_DRIFT: "false",
         },
      }).restore;
      await freshLoadPool();
   });

   afterAll(async () => {
      restore();
      await freshLoadPool();
   });

   const sql = async (text: string) =>
      (await warehouse.runSQL(text)).rows as Row[];

   /** A row stamped `ago` minutes back; then the clock passes a second. */
   async function insert(id: number, ago: number, amt: string): Promise<void> {
      await sql(
         `INSERT INTO ev (id, loaded_at, amt) VALUES (${id}, date_trunc('second', LOCALTIMESTAMP - INTERVAL ${ago} MINUTE)::TIMESTAMP, ${amt})`,
      );
      await new Promise((resolve) => setTimeout(resolve, 1100));
   }

   async function build(options: Row = {}): Promise<Materialization> {
      const created = await service.createMaterialization(ENV, PKG, {
         version: VERSION,
         ...options,
      } as never);
      const running = (
         service as unknown as { runningAbortControllers: Map<string, unknown> }
      ).runningAbortControllers;
      const deadline = Date.now() + 60_000;
      while (running.has(created.id)) {
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      return (await repo.getMaterializationById(created.id))!;
   }

   /** Rewrite the ledger entries `m` recorded, as another release would have. */
   async function rewriteLedgers(
      m: Materialization,
      change: (entry: Entry) => void,
   ): Promise<void> {
      const manifest = structuredClone(manifestOf(m));
      for (const entry of Object.values(manifest.entries)) change(entry);
      await repo.updateMaterialization(m.id, { manifest } as never);
   }

   const addresses = async () => {
      const pkg = await env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse(VERSION),
      });
      return Object.fromEntries(
         Object.values(pkg.getBuildPlan()!.sources).map((s) => [
            s.name,
            s.sourceEntityId,
         ]),
      );
   };

   /** The stored text of every `amt`, by id. */
   const stored = async (table: string) =>
      (await sql(`SELECT amt_text FROM ${table} ORDER BY id`)).map(
         (r) => r.amt_text,
      );

   beforeEach(async () => {
      let envPath: string;
      ({ root, envPath, db, repo } = await openTempStorage("incr-types-", {
         id: ENV_ID,
         name: ENV,
      }));
      const source = path.join(root, "source");
      writePackageFiles(
         source,
         { "m.malloy": MODEL },
         {
            manifest: { name: PKG, description: "fixture", version: VERSION },
         },
      );
      env = await Environment.create(ENV, envPath, [
         {
            name: "warehouse",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         } as never,
      ]);
      warehouse = await env.getMalloyConnection("warehouse");
      await sql(
         "CREATE TABLE ev (id INTEGER, loaded_at TIMESTAMP, amt INTEGER, note INTEGER)",
      );
      await insert(1, 180, "5");
      const copy = async (stagingPath: string) => {
         await fs.promises.cp(source, stagingPath, { recursive: true });
      };
      env.bindVersions(repo, ENV_ID, { downloaderFor: () => copy });
      env.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, ENV_ID));
      await env.getVersionService()!.publish(PKG, copy, {
         sourceLocation: source,
         promotion: "on-publish",
      });
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
   });

   it("rebuilds in full once, over a table and over .sql(), then deltas again", async () => {
      const seed = await build();
      expect(refreshes(seed)).toEqual({ by_table: "full", by_sql: "full" });
      const recorded = entryOf(seed, "by_table")!.ledger!.upstreamTypes;
      expect(recorded).toBeDefined();
      const before = await addresses();

      await insert(2, 120, "6");
      const delta = await build();
      expect(refreshes(delta)).toEqual({ by_table: "delta", by_sql: "delta" });
      expect(entryOf(delta, "by_table")!.ledger!.upstreamTypes).toEqual(
         recorded,
      );

      await sql("ALTER TABLE ev ALTER COLUMN amt TYPE DOUBLE");
      await insert(3, 60, "7.5");
      const widened = await build();
      expect(refreshes(widened)).toEqual({ by_table: "full", by_sql: "full" });
      // Every row as the new type spells it, never a table of both.
      expect(await stored("by_table")).toEqual(["5.0", "6.0", "7.5"]);
      expect(await stored("by_sql")).toEqual(["5.0", "6.0", "7.5"]);
      expect(entryOf(widened, "by_table")!.ledger!.upstreamTypes).not.toEqual(
         recorded,
      );

      await insert(4, 30, "8.5");
      expect(refreshes(await build())).toEqual({
         by_table: "delta",
         by_sql: "delta",
      });
      expect(await addresses()).toEqual(before);
   });

   for (const [from, to] of [
      ["DECIMAL(10,2)", "DECIMAL(12,4)"],
      ["FLOAT", "DOUBLE"],
   ]) {
      it(`rebuilds in full when a column is retyped from ${from} to ${to}, which Malloy types alike`, async () => {
         await sql(`ALTER TABLE ev ALTER COLUMN amt TYPE ${from}`);
         await build();
         await insert(2, 120, "6");
         expect(refreshes(await build())).toEqual({
            by_table: "delta",
            by_sql: "delta",
         });
         const before = await addresses();
         await sql(`ALTER TABLE ev ALTER COLUMN amt TYPE ${to}`);
         await insert(3, 60, "7.1234");
         expect(refreshes(await build())).toEqual({
            by_table: "full",
            by_sql: "full",
         });
         expect(await stored("by_sql")).toEqual(await stored("by_table"));
         await insert(4, 30, "8");
         expect(refreshes(await build())).toEqual({
            by_table: "delta",
            by_sql: "delta",
         });
         expect(await addresses()).toEqual(before);
      });
   }

   it("stays incremental when a column the source does not read is retyped or added", async () => {
      await build();
      await sql("ALTER TABLE ev ALTER COLUMN note TYPE VARCHAR");
      await sql("ALTER TABLE ev ADD COLUMN extra INTEGER");
      await insert(2, 120, "6");
      expect(refreshes(await build())).toEqual({
         by_table: "delta",
         by_sql: "delta",
      });
   });

   it("fails the refresh when the types cannot be read, its rows and its record kept, and the next run tries again", async () => {
      const seed = await build();
      await insert(2, 120, "6");
      const run = duckdbProto.runSQL;
      const refuse = spyOn(duckdbProto, "runSQL").mockImplementation(function (
         this: MalloyDuckDBConnection,
         ...args: Parameters<typeof run>
      ) {
         if (/^DESCRIBE SELECT \* FROM .*\bev\b/i.test(args[0])) {
            return Promise.reject(new Error("IO Error: Connection reset"));
         }
         return run.apply(this, args);
      });
      let failed: Materialization;
      try {
         failed = await build();
      } finally {
         refuse.mockRestore();
      }
      const table = entryOf(seed, "by_table")!;
      expect(
         JSON.stringify([manifestOf(failed)?.failures, failed.error]),
      ).toContain("column types of");
      expect(await stored("by_table")).toEqual(["5"]);
      const next = await build();
      expect(refreshes(next).by_table).toBe("delta");
      expect(entryOf(next, "by_table")!.ledger!.upstreamTypes).toEqual(
         table.ledger!.upstreamTypes,
      );
   });

   it("keeps a table an earlier release built over tables incremental, and rebuilds one over .sql() once", async () => {
      await rewriteLedgers(await build(), (entry) => {
         delete entry.ledger!.upstreamTypes;
      });
      await insert(2, 120, "6");
      const first = await build();
      expect(refreshes(first)).toEqual({ by_table: "delta", by_sql: "full" });
      expect(entryOf(first, "by_table")!.ledger!.upstreamTypes).toBeDefined();
      await insert(3, 60, "7");
      expect(refreshes(await build())).toEqual({
         by_table: "delta",
         by_sql: "delta",
      });
   });

   it("sees a column retyped since an earlier release's last build", async () => {
      await rewriteLedgers(await build(), (entry) => {
         delete entry.ledger!.upstreamTypes;
      });
      await sql("ALTER TABLE ev ALTER COLUMN amt TYPE DOUBLE");
      await insert(2, 120, "6.5");
      expect(refreshes(await build())).toEqual({
         by_table: "full",
         by_sql: "full",
      });
   });

   it("compares a host's echoed entry: with the record incremental, without it one full rebuild", async () => {
      const plan = await addresses();
      const instructions = (generation: number) =>
         ["by_table", "by_sql"].map((name) => ({
            sourceEntityId: plan[name],
            materializedTableId: `mt-${name}`,
            physicalTableName: name,
            realization: "COPY",
            generation,
         }));
      const ledgersOf = (m: Materialization) =>
         Object.values(manifestOf(m).entries).map((e) => e.ledger!);
      const seed = await build({
         buildInstructions: instructions(1),
         ledger: [],
      });
      expect(refreshes(seed)).toEqual({ by_table: "full", by_sql: "full" });

      await insert(2, 120, "6");
      const echoed = await build({
         buildInstructions: instructions(2),
         ledger: ledgersOf(seed),
      });
      expect(refreshes(echoed)).toEqual({ by_table: "delta", by_sql: "delta" });

      await insert(3, 60, "7");
      const without = await build({
         buildInstructions: instructions(3),
         ledger: ledgersOf(echoed).map(({ upstreamTypes: _, ...rest }) => rest),
      });
      expect(refreshes(without)).toEqual({ by_table: "full", by_sql: "full" });
      expect(entryOf(without, "by_sql")!.ledger!.upstreamTypes).toEqual(
         entryOf(seed, "by_sql")!.ledger!.upstreamTypes,
      );
   });
});
