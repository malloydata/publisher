// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The 0.28.0 address flip, end to end on DuckDB: a package whose stored
 * tables a 0.27 server built, keyed by the 0.27 address (the compiler's
 * `buildId`, which for a source with no folds is what 0.27 recorded as its
 * `sourceEntityId`), loads, runs and runs again on this server.
 *
 * The 0.27 state is seeded from a real run, rewritten to the shape 0.27
 * wrote: every run-store entry rekeyed to the source's compiler key, its
 * `sourceEntityId`, `builtAddress` and ledger re-addressed to that key, and
 * `addressScheme` taken off the entry and its ledger. A staging and a
 * backup copy a crashed 0.27 build left under the old key
 * (`<table>_<A1>`, `<table>_o<A1>`) sit beside the table. The server then
 * restarts over that store (a new Environment reading it, a new service;
 * the earlier one is left open so the process's shared in-memory DuckDB
 * keeps the tables, as a warehouse would). A control restart over the store
 * as this server wrote it, before the rewrite, binds the table, so what the
 * restart after it declines, it declines for the entries' shape alone. Then:
 *
 *  1. binds nothing from the old entries: a plain stored source answers live,
 *     with the rows live holds, not the 0.27 table's;
 *  2. a source declared `freshness.fallback="refuse"` refuses until built;
 *  3. the first run builds each stored table exactly once, at its text
 *     address (`publisher-stored/1`), and serves it; the second builds
 *     nothing new and reseeds nothing;
 *  4. the incremental source reseeds in full on the first run, counted under
 *     `address_scheme_changed`;
 *  5. the leftover sweep drops the old staging and backup names once the
 *     first run commits.
 *
 * The tests share one server and run in order: each is one step of the
 * upgrade (docs/addressing-design.md §4).
 */

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { SourceRefusedError } from "../../src/errors";
import { logger } from "../../src/logger";
import { resetMaterializationTelemetryForTesting } from "../../src/materialization_metrics";
import { __setPackageLoadPoolForTests } from "../../src/service/package/load/package_load_pool";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { STORED_ADDRESS_SCHEME } from "../../src/service/address/stored_address";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import type { ManifestEntry } from "../../src/service/materialization/domain/types";
import {
   backupNameOf,
   stagingNameOf,
} from "../../src/service/materialization/run/build_table_names";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { runStoreBindingResolverFor } from "../../src/service/materialization/run/run_history";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type { Package } from "../../src/service/package/package";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import {
   runToSettled,
   serviceOverEnvironment,
} from "../../src/test_helpers/materialization_service_harness";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../src/test_helpers/metrics_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";
const STORED = ["plain", "strict", "events"] as const;
type Stored = (typeof STORED)[number];

const MODEL = `##! experimental { persistence }
source: ev is duckdb.table('ev')

#(materialize)
source: plain is ev -> { group_by: id; aggregate: total is amt.sum() }

#(materialize) freshness.window="1d" freshness.fallback="refuse"
source: strict is ev -> { group_by: id; aggregate: n is count() }

#(materialize) refresh="incremental" watermark="loaded_at" merge_key="id"
source: events is ev -> { select: id, loaded_at, amt }
`;

/** The rows a 0.27 build read, and a row that arrived after it. */
const SEED_ROWS = `(1, TIMESTAMP '2026-01-01 00:00:00', 10.0::DOUBLE),
   (2, TIMESTAMP '2026-01-02 00:00:00', 20.0)`;
const LATE_ROW = `(3, TIMESTAMP '2026-01-03 00:00:00', 30.0)`;

type Row = Record<string, unknown>;

/** One source's planned address and the key 0.27 recorded it under. */
interface Addresses {
   text: string;
   old: string;
   table: string;
}

describe("a package built by 0.27, upgraded to the text address", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let metrics: MetricsHarness;
   let restore: () => void;
   let info: ReturnType<typeof spyOn>;
   let warn: ReturnType<typeof spyOn>;
   const addresses = {} as Record<Stored, Addresses>;
   let leftovers: string[] = [];
   let firstRun: Materialization;
   const previous: Environment[] = [];

   const pkg = (): Promise<Package> =>
      env.getPackage(parsePackageName(PKG), false);

   async function sql(text: string): Promise<Row[]> {
      const connection = await (await pkg()).getMalloyConnection("duckdb");
      return (await connection.runSQL(text)).rows as Row[];
   }

   async function query(
      malloy: string,
   ): Promise<{ rows: Row[]; servedFrom?: string }> {
      const result = await (await pkg())
         .getModel("m.malloy")!
         .runQuery(
            unrecordedAudit(),
            { query: malloy } as never,
            QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
         );
      return {
         rows: result.compactResult as unknown as Row[],
         servedFrom: result.servedFrom ?? undefined,
      };
   }

   const plainRows = () =>
      query("run: plain -> { select: id, total; order_by: id }");

   async function tablesNamed(names: string[]): Promise<string[]> {
      const rows = await sql(
         `SELECT table_name FROM information_schema.tables WHERE table_name IN (${names
            .map((n) => `'${n}'`)
            .join(", ")})`,
      );
      return rows.map((r) => String(r.table_name)).sort();
   }

   /** The `materialization.build.finished` logs since index `from`. */
   const buildsSince = (
      from: number,
   ): { sourceName: string; sourceEntityId: string; method: string }[] =>
      info.mock.calls
         .slice(from)
         .filter(
            ([message]: unknown[]) =>
               message === "materialization.build.finished",
         )
         .map(
            ([, fields]: unknown[]) =>
               fields as {
                  sourceName: string;
                  sourceEntityId: string;
                  method: string;
               },
         );

   const seeds = (reason?: string) =>
      metrics.collectCounter(
         "publisher_materialization_incremental_step_total",
         reason ? { step: "seed", reason } : { step: "seed" },
      );

   const entriesOf = (m: Materialization) =>
      (m.manifest as { entries: Record<string, ManifestEntry> }).entries;

   /** The 0.28 server: a new Environment and service over the same store. */
   async function startServer(): Promise<void> {
      env = await Environment.create(ENV, envPath, []);
      // As EnvironmentStore wires an environment reloaded from storage at
      // startup: its unversioned packages bind from the run store on load.
      env.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, ENV_ID));
      env.restoreUnversionedBindingsFromLocalStore(true);
      await pkg();
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   }

   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await __setPackageLoadPoolForTests(null);
      ({ root, envPath, db, repo } = await openTempStorage("address-flip-", {
         id: ENV_ID,
         name: ENV,
      }));
      metrics = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      info = spyOn(logger, "info");
      warn = spyOn(logger, "warn");

      // The package's own DuckDB holds the upstream table, so it loads first
      // with a model that reads none.
      writePackageFiles(
         path.join(envPath, PKG),
         { "m.malloy": `source: none is duckdb.sql("SELECT 1 AS a")\n` },
         { manifest: { name: PKG, description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, []);
      await env.addPackage(PKG);
      await sql(
         `CREATE TABLE ev AS SELECT * FROM (VALUES ${SEED_ROWS}) AS t(id, loaded_at, amt)`,
      );
      fs.writeFileSync(path.join(envPath, PKG, "m.malloy"), MODEL);
      const loaded = await env.getPackage(parsePackageName(PKG), true);
      const compilerKeys = (
         loaded.materialization() as unknown as {
            plan: { compilerKeys: Record<string, string> };
         }
      ).plan.compilerKeys;

      // The build 0.27 ran, rewritten below to the shape it recorded.
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
      const built = await runToSettled(service, repo, ENV, PKG, 60_000);
      expect(built.status).toBe("MANIFEST_FILE_READY");
      const rewritten: Record<string, ManifestEntry> = {};
      for (const [text, entry] of Object.entries(entriesOf(built))) {
         const old = compilerKeys[text];
         expect(old).toMatch(/^[0-9a-f]{64}$/);
         expect(old).not.toBe(text);
         addresses[entry.sourceName as Stored] = {
            text,
            old,
            table: entry.physicalTableName,
         };
         const { addressScheme: _scheme, ...rest } = entry;
         void _scheme;
         rewritten[old] = {
            ...rest,
            sourceEntityId: old,
            builtAddress: old,
            ...(entry.ledger
               ? {
                    ledger: (() => {
                       const { addressScheme: _l, ...ledger } = entry.ledger;
                       void _l;
                       return { ...ledger, sourceEntityId: old };
                    })(),
                 }
               : {}),
         } as ManifestEntry;
      }
      expect(Object.keys(addresses).sort()).toEqual([...STORED].sort());
      expect(entriesOf(built)[addresses.events.text].ledger).toBeDefined();

      // What the built tables hold is told apart from live: every total is
      // marked, and a row arrives upstream after the build.
      await sql(`UPDATE ${addresses.plain.table} SET total = 999`);
      await sql(`INSERT INTO ev VALUES ${LATE_ROW}`);

      // The control: a restart over the store as this server wrote it binds
      // the table, so the restart below reads the store, and what it does
      // not bind it declines for the entries' shape alone.
      previous.push(env);
      await startServer();
      const control = await plainRows();
      expect(control.servedFrom).toBe("database");
      expect(control.rows.map((r) => Number(r.total))).toEqual([999, 999]);

      await repo.updateMaterialization(built.id, {
         manifest: {
            ...(built.manifest as object),
            entries: rewritten,
         } as never,
      });
      repo.forgetRunHistory?.();

      // The copies a 0.27 build that crashed mid-swap left under its key.
      leftovers = [];
      for (const name of ["plain", "events"] as const) {
         const { table, old } = addresses[name];
         for (const copy of [
            stagingNameOf(table, old),
            backupNameOf(table, old),
         ]) {
            await sql(`CREATE TABLE ${copy} AS SELECT * FROM ${table}`);
            leftovers.push(copy);
         }
      }
      leftovers.sort();
      expect(await tablesNamed(leftovers)).toEqual(leftovers);

      previous.push(env);
      await startServer();
   }, 120_000);

   afterAll(async () => {
      info?.mockRestore();
      warn?.mockRestore();
      await env?.closeAllConnections().catch(() => undefined);
      for (const old of previous) {
         await old.closeAllConnections().catch(() => undefined);
      }
      await disposeTempStorage({ db, root });
      resetMaterializationTelemetryForTesting();
      await metrics?.shutdown();
      restore?.();
      await __setPackageLoadPoolForTests(null);
   });

   it("plans every stored table at its text address, never its 0.27 key", async () => {
      const plan = (await pkg()).getBuildPlan()!.sources;
      for (const name of STORED) {
         const source = Object.values(plan).find((s) => s.name === name)!;
         expect(source.sourceEntityId).toBe(addresses[name].text);
         expect(source.addressScheme).toBe(STORED_ADDRESS_SCHEME);
      }
   }, 30_000);

   it("binds nothing from the 0.27 entries: a plain source answers live, with live's rows", async () => {
      // The restarted server still holds the old tables, upstream rows
      // and the run store's 0.27 run.
      expect(await tablesNamed([addresses.plain.table])).toEqual([
         addresses.plain.table,
      ]);
      expect(
         (await pkg()).materialization().binding.hasBoundTableNameManifest(),
      ).toBe(false);
      const served = await plainRows();
      expect(served.servedFrom).not.toBe("database");
      expect(served.rows.map((r) => [Number(r.id), Number(r.total)])).toEqual([
         [1, 10],
         [2, 20],
         [3, 30],
      ]);
   }, 30_000);

   it('refuses a source declared freshness.fallback="refuse" until it is built', async () => {
      let error: unknown;
      try {
         await query("run: strict -> { select: id, n }");
      } catch (err) {
         error = err;
      }
      expect(error).toBeInstanceOf(SourceRefusedError);
      expect((error as SourceRefusedError).sourceName).toBe("strict");
      expect((error as Error).message).toContain(
         "Source strict is refused: no stored table of it is built yet.",
      );
   }, 30_000);

   it("builds each stored table once at its text address, reseeding the incremental under address_scheme_changed", async () => {
      const mark = info.mock.calls.length;
      const seedsBefore = await seeds();
      firstRun = await runToSettled(service, repo, ENV, PKG, 60_000);
      expect([firstRun.status, firstRun.error]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);

      // Built exactly once each, at its text address, in full.
      const builds = buildsSince(mark);
      expect(
         builds.map((b) => [b.sourceName, b.sourceEntityId, b.method]).sort(),
      ).toEqual(
         STORED.map((name) => [name, addresses[name].text, "full"]).sort(),
      );

      // The manifest records each at its text address, under the scheme,
      // and at the same table 0.27 built.
      const entries = entriesOf(firstRun);
      expect(Object.keys(entries).sort()).toEqual(
         STORED.map((name) => addresses[name].text).sort(),
      );
      for (const name of STORED) {
         const entry = entries[addresses[name].text];
         expect(entry).toMatchObject({
            sourceName: name,
            sourceEntityId: addresses[name].text,
            addressScheme: STORED_ADDRESS_SCHEME,
            physicalTableName: addresses[name].table,
         });
      }
      const events = entries[addresses.events.text];
      expect(events.refresh).toBe("full");
      expect(events.ledger).toMatchObject({
         sourceEntityId: addresses.events.text,
         addressScheme: STORED_ADDRESS_SCHEME,
         coveredThrough: "2026-01-03 00:00:00",
      });

      // The incremental's one seed, counted as the flip's.
      expect((await seeds()) - seedsBefore).toBe(1);
      expect(await seeds("address_scheme_changed")).toBe(1);
      expect(
         warn.mock.calls.filter(
            ([message, fields]: unknown[]) =>
               message === "Rebuilding an incremental source in full" &&
               (fields as { reasonCode?: string }).reasonCode ===
                  "address_scheme_changed",
         ),
      ).toHaveLength(1);
   }, 90_000);

   it("serves each table it built, the refusing source included", async () => {
      const served = await plainRows();
      expect(served.servedFrom).toBe("database");
      expect(served.rows.map((r) => [Number(r.id), Number(r.total)])).toEqual([
         [1, 10],
         [2, 20],
         [3, 30],
      ]);
      const strict = await query("run: strict -> { aggregate: k is count() }");
      expect(strict.servedFrom).toBe("database");
      expect(Number(strict.rows[0].k)).toBe(3);
      const events = await query(
         "run: events -> { aggregate: n is count(), total is amt.sum() }",
      );
      expect(events.servedFrom).toBe("database");
      expect([Number(events.rows[0].n), Number(events.rows[0].total)]).toEqual([
         3, 60,
      ]);
   }, 30_000);

   it("drops the copies a crashed 0.27 build left under the old key, once the run commits", async () => {
      expect(await tablesNamed(leftovers)).toEqual([]);
      // The tables themselves stay, at the names 0.27 gave them.
      const tables = STORED.map((name) => addresses[name].table).sort();
      expect(await tablesNamed(tables)).toEqual(tables);
   }, 30_000);

   it("builds nothing new and reseeds nothing on the second run", async () => {
      const mark = info.mock.calls.length;
      const seedsBefore = await seeds();
      const second = await runToSettled(service, repo, ENV, PKG, 60_000);
      expect([second.status, second.error]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      // No table is built in full; the incremental takes at most a delta.
      const builds = buildsSince(mark);
      expect(builds.filter((b) => b.method === "full")).toEqual([]);
      expect(
         builds
            .filter((b) => b.sourceName !== "events")
            .map((b) => b.sourceName),
      ).toEqual([]);
      expect((await seeds()) - seedsBefore).toBe(0);
      // Still every table at its text address, at the same table.
      const entries = entriesOf(second);
      expect(Object.keys(entries).sort()).toEqual(
         Object.keys(entriesOf(firstRun)).sort(),
      );
      for (const name of STORED) {
         expect(entries[addresses[name].text]).toMatchObject({
            addressScheme: STORED_ADDRESS_SCHEME,
            physicalTableName: addresses[name].table,
         });
      }
      expect((await plainRows()).servedFrom).toBe("database");
   }, 90_000);
});
