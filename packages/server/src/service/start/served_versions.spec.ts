// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An environment that holds its versions: publishes, binds and reads go through
 * what is held, and no query compiles a model.
 */

import { unloadVersion } from "../../test_helpers/unload_version";
import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   CONTRACT_TABLES,
   type ContractServer,
} from "../../test_helpers/contract_server";
import { answerTo } from "../../test_helpers/every_query";
import { heldServer } from "../../test_helpers/held_server";
import { withNativeSchema } from "../../test_helpers/host_manifest";
import { installSettings } from "../../test_helpers/settings_env";
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { sha256Hex } from "../address/digest";
import {
   duckDBCallsInFlight,
   isDuckDBConnectionClosed,
} from "../duckdb/duckdb_hard_close";
import * as inputKeys from "../address/input_key";
import * as judging from "../inputs/judge";
import { LiveChecks } from "../inputs/live_checks";
import { VersionPermits } from "../inputs/version_permits";
import type { StartingEnvironment } from "../environment/environment";
import { withModel } from "../package/load_package";
import { Package } from "../package/package";
import {
   DuckDBInstanceUnrecoverableError,
   internalErrorToHttpError,
   ManifestBindFailedError,
   ServiceUnavailableError,
} from "../../errors";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import type { HeldVersions } from "./held_versions";

const FILES = {
   "orders.malloy": `source: orders is warehouse.table('orders') extend {
   measure: n is count()
}
#(materialize)
source: kept is orders -> { group_by: region; aggregate: n }`,
};
const KEPT = "run: kept -> { select: *; order_by: region }";
const LIVE = ['{"n":1,"region":"west"}', '{"n":2,"region":"east"}'];
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };
const [, ...KEY] = Object.values(NAME) as [string, string, string];

let directory: string;
let server: ContractServer;
let held: HeldVersions;
let close: () => Promise<void>;
let jobs: number;
let failsToWrite: boolean;
/** Is awaited once, when the next models over tables are saved. */
let duringWrite: (() => Promise<unknown>) | undefined;
let told: Partial<StartingEnvironment>;
beforeEach(async () => {
   jobs = 0;
   failsToWrite = false;
   duringWrite = undefined;
   told = {};
   ({ server, held, directory, close } = await heldServer(
      (makeSaves) => async (request) => {
         jobs++;
         if ("written" in (request.job as object)) {
            if (failsToWrite) throw new Error("No worker answers.");
            const run = duringWrite;
            duringWrite = undefined;
            await run?.();
         }
         return makeSaves(request);
      },
      () => told,
   ));
});
afterEach(() => close());

const versions = () => server.environment.getVersionService()!;
const answer = (pkg: Package, query = KEPT) =>
   withModel(pkg, "orders.malloy", (model) => answerTo(model!, query));
const now = async () => (await versions().getLoaded(...KEY))!.loaded;
const thrownBy = (run: Promise<unknown>) =>
   run.then(
      () => undefined,
      (error: unknown) => error as Error,
   );

/** A manifest that names a table for `kept`, with another count than the live rows. */
async function manifestFor(
   pkg: Package,
   table = "kept_built",
   count = 9,
): Promise<string> {
   await server.warehouse.runSQL(
      `CREATE OR REPLACE TABLE ${table} AS SELECT 'east' AS region, ${count}::BIGINT AS n`,
   );
   const [source] = Object.values(pkg.getBuildPlan()!.sources!);
   const { sourceEntityId } = source!;
   const file = path.join(directory, `${table}.json`);
   fs.writeFileSync(
      file,
      JSON.stringify({
         strict: false,
         entries: {
            [sourceEntityId!]: withNativeSchema(
               {
                  sourceEntityId,
                  sourceName: "kept",
                  physicalTableName: table,
                  connectionName: "warehouse",
               },
               [
                  { name: "region", type: "VARCHAR" },
                  { name: "n", type: "BIGINT" },
               ],
            ),
         },
      }),
   );
   return file;
}

it("answers from what its publish saved, and loads it again with no compile", async () => {
   const pkg = await server.publish(FILES);
   expect(held.get(NAME)).toMatchObject({ state: "loaded", missing: [] });
   const toPublish = jobs;
   expect(await answer(pkg)).toMatchObject({ rows: LIVE });
   unloadVersion(server.environment, ...KEY);
   const again = await now();
   expect(again).not.toBe(pkg);
   expect(await answer(again)).toMatchObject({ rows: LIVE });
   expect(jobs).toBe(toPublish);
});

it("describes itself alike in its publish and when it is loaded again", async () => {
   const pkg = await server.publish({
      ...FILES,
      "index.malloy": `import "orders.malloy"\nimport "asked.malloy"\nexport { orders, asked }`,
      "asked.malloy": `##! experimental.givens
given: ROLE :: string
#(docs) x
#(doc) Who asks
#(authorize) $ROLE = 'admin'
source: asked is warehouse.table('orders') extend {
   measure: n is count()
   # line_chart {bogus=1}
   view: by_region is { group_by: region; aggregate: n }
}`,
      "board.malloy": `## artifact { layout=grid tiles=["orders -> { aggregate: n }", "hidden -> { select: * }"] }
import "orders.malloy"
source: hidden is warehouse.table('orders')`,
   });
   const described = (of: Package) =>
      JSON.parse(
         JSON.stringify({
            metadata: of.getPackageMetadata(),
            plan: of.getBuildPlan(),
            reports: [...of["reports"]],
         }),
      );
   const before = described(pkg);
   expect(before.metadata.warnings.length).toBeGreaterThan(1);
   expect(before.reports).toHaveLength(1);
   for (let again = 0; again < 2; again++) {
      unloadVersion(server.environment, ...KEY);
      const loaded = await now();
      expect(loaded).not.toBe(pkg);
      expect(described(loaded)).toEqual(before);
   }
});

it("answers from the tables of the manifest that is bound, and live once none is", async () => {
   const pkg = await server.publish(FILES);
   const bound = await versions().setManifest(...KEY, await manifestFor(pkg));
   expect(await answer(bound)).toMatchObject({
      rows: ['{"n":9,"region":"east"}'],
   });
   expect(await versions().getVersion(...KEY)).toMatchObject({
      hostOwned: true,
   });
   const missing = path.join(directory, "none.json");
   expect((await thrownBy(versions().setManifest(...KEY, missing)))?.name).toBe(
      "ManifestBindFailedError",
   );
   expect(await now()).toBe(bound);
   const state = held.get(NAME)!;
   if (state.state !== "loaded") throw new Error(state.state);
   expect(state.saves.length).toBeGreaterThan(0);
   const none = await versions().setManifest(...KEY, null);
   expect(await answer(none)).toMatchObject({ rows: LIVE });
});

/** Has the database turn away each read of a table that `tables` matches, while `run` runs. */
async function whileBusy<T>(
   tables: RegExp,
   run: () => Promise<T>,
   answer = () => new Error("sorry, too many clients already"),
): Promise<T> {
   const read = server.warehouse.runSQL;
   server.warehouse.runSQL = function (sql, options) {
      return tables.test(sql)
         ? Promise.reject(answer())
         : read.call(this, sql, options);
   };
   try {
      return await run();
   } finally {
      server.warehouse.runSQL = read;
   }
}

it("goes on with the tables that are bound while the database has no room for a bind to read others", async () => {
   const built = { rows: ['{"n":9,"region":"east"}'], servedFrom: "database" };
   const pkg = await server.publish(FILES);
   const first = await manifestFor(pkg);
   const next = await manifestFor(pkg, "kept_next", 7);
   // Nothing is bound yet, so a bind takes nothing away: it answers live.
   await whileBusy(/kept_built/, () => versions().setManifest(...KEY, first));
   expect(await answer(await now())).toMatchObject({ rows: LIVE });
   await held.rebind(NAME);
   expect(await answer(await now())).toMatchObject(built);

   const refused = await whileBusy(/kept_next/, () =>
      thrownBy(versions().setManifest(...KEY, next)),
   );
   expect(refused).toBeInstanceOf(ManifestBindFailedError);
   const { status, json, headers } = internalErrorToHttpError(refused!, {
      log: false,
   });
   expect({ status, reason: json.reason, headers }).toEqual({
      status: 503,
      reason: "MANIFEST_UNAVAILABLE",
      headers: { "Retry-After": "5" },
   });
   expect((await versions().getVersion(...KEY)).manifestPath).toBe(first);
   expect(await answer(await now())).toMatchObject(built);

   // The one that is bound, named again or bound again: its table is as last read.
   await whileBusy(/kept_built/, async () => {
      await versions().setManifest(...KEY, first);
      expect(await held.rebind(NAME)).toBeUndefined();
   });
   expect(await answer(await now())).toMatchObject(built);

   // Its host writes another table into it.
   fs.copyFileSync(next, first);
   await whileBusy(/kept_next/, () =>
      held.rebind(NAME, { keepsServing: true }),
   );
   expect(await answer(await now())).toMatchObject(built);
   const stop = held.bindEvery(5);
   while (
      held.versionOf(...(Object.values(NAME) as [string, string, string]))!
         .stale
   ) {
      await Bun.sleep(5);
   }
   stop();
   expect(await answer(await now())).toMatchObject({
      rows: ['{"n":7,"region":"east"}'],
      servedFrom: "database",
   });
});

it("binds no table of a DuckDB instance that only a restart opens again, and goes on without it", async () => {
   const lost = () => new DuckDBInstanceUnrecoverableError();
   const pkg = await server.publish(FILES);
   const first = await manifestFor(pkg);
   const next = await manifestFor(pkg, "kept_next", 7);
   await versions().setManifest(...KEY, first);
   await whileBusy(
      /kept_next/,
      () => versions().setManifest(...KEY, next),
      lost,
   );
   expect(await answer(await now())).toMatchObject({ rows: LIVE });
   expect(held.get(NAME)).toMatchObject({ state: "loaded", lacks: {} });
   await held.rebind(NAME);
   expect(await answer(await now())).toMatchObject({
      rows: ['{"n":7,"region":"east"}'],
      servedFrom: "database",
   });
});

it("tries once to read what its runs built where the store is lost, and keeps what answers only if it is told to", async () => {
   await server.publish(FILES);
   let reads = 0;
   told = {
      runTables: async () => {
         reads++;
         throw new DuckDBInstanceUnrecoverableError();
      },
   };
   expect(await held.rebind(NAME, { keepsServing: true })).toBeInstanceOf(
      DuckDBInstanceUnrecoverableError,
   );
   expect(reads).toBe(1);
   expect(await answer(await now())).toMatchObject({ rows: LIVE });
   expect(await held.rebind(NAME)).toBeInstanceOf(
      DuckDBInstanceUnrecoverableError,
   );
   expect(reads).toBe(2);
   expect(await thrownBy(now())).toBeInstanceOf(Error);
   told = {};
   await held.tryNow(NAME);
   expect(await answer(await now())).toMatchObject({ rows: LIVE });
});

it("counts the rows of no data file while it is published, loaded or bound", async () => {
   const read = spyOn(
      Package as unknown as { readDatabases(): Promise<unknown> },
      "readDatabases",
   );
   try {
      const pkg = await server.publish(FILES);
      await versions().setManifest(...KEY, await manifestFor(pkg));
      unloadVersion(server.environment, ...KEY);
      await now();
      expect(read).not.toHaveBeenCalled();
   } finally {
      read.mockRestore();
   }
});

it("answers from the table that a query began with, though a bind drops it meanwhile", async () => {
   const pkg = await server.publish(FILES);
   const manifest = await manifestFor(pkg);
   await versions().setManifest(...KEY, manifest);
   const before = await now();
   const { forQuery } = VersionPermits.prototype;
   const asked = spyOn(
      VersionPermits.prototype,
      "forQuery",
   ).mockImplementationOnce(async function (this: VersionPermits, ...given) {
      fs.writeFileSync(
         manifest,
         JSON.stringify({ strict: false, entries: {} }),
      );
      expect(await held.rebind(NAME)).toBeUndefined();
      return forQuery.apply(this, given);
   });
   try {
      expect(await answer(before)).toMatchObject({
         rows: ['{"n":9,"region":"east"}'],
         servedFrom: "database",
      });
      expect(asked).toHaveBeenCalled();
   } finally {
      asked.mockRestore();
   }
   expect(await answer(before)).toMatchObject({ rows: LIVE });
});

it("answers no number of a stored table whose column became text", async () => {
   const pkg = await server.publish(FILES);
   await versions().setManifest(...KEY, await manifestFor(pkg));
   for (const text of ["x0", ""]) {
      await server.warehouse.runSQL(
         `CREATE OR REPLACE TABLE kept_built AS SELECT 'east' AS region, '${text}' AS n`,
      );
      expect(await answer(await now())).toMatchObject({
         refused: { name: "ResultShapeError" },
      });
   }
}, 60_000);

it("warns of a bound table that is not there, until a bind reads it", async () => {
   const pkg = await server.publish(FILES);
   const manifest = await manifestFor(pkg);
   const { warehouse } = server;
   await warehouse.runSQL("ALTER TABLE kept_built RENAME TO kept_away");
   const unread = async () =>
      ((await now()).getPackageMetadata().warnings ?? []).filter(
         ({ code }) => code === "database-table-unreadable",
      );
   await versions().setManifest(...KEY, manifest);
   expect(await unread()).toEqual([
      expect.objectContaining({
         severity: "warn",
         message: expect.stringMatching(
            /kept_built.*could not be read.*the catalog query failed: .*does not exist.*answered live/,
         ),
      }),
   ]);
   expect(await answer(await now())).toMatchObject({ rows: LIVE });

   await warehouse.runSQL("ALTER TABLE kept_away RENAME TO kept_built");
   await held.rebind(NAME);
   expect(await unread()).toEqual([]);
   expect(await answer(await now())).toMatchObject({ servedFrom: "database" });
});

it("lists a column that is gone on /status, and names no table or source there", async () => {
   await server.publish(FILES);
   await server.warehouse.runSQL("ALTER TABLE orders RENAME region TO area");
   const listed = () => server.environment.problemsForStatus().inputFindings;
   await server.environment.checkVersionInputs("pkg", NAME.versionId);
   const [{ versionId, findings }] = listed() as [
      ReturnType<typeof listed>[number],
   ];
   expect(versionId).toBe(NAME.versionId);
   expect(findings.map(({ code }) => code)).toContain(
      "load-type-field-missing",
   );
   for (const finding of findings) {
      expect(finding.detail).toBeUndefined();
      expect(finding.location).toBeUndefined();
      expect(`${finding.message} ${finding.why}`).not.toMatch(
         /\b(orders|kept)\b/,
      );
   }
   expect(server.environment.problemsForStatus().degraded).toMatchObject([
      { package: "pkg", versionId: NAME.versionId, refusedInputs: 1 },
   ]);
}, 60_000);

it("hashes no input's text and asks once how a version's inputs stand, on a poll of /status", async () => {
   const { environment, warehouse } = server;
   await server.publish({
      "orders.malloy": `source: orders is warehouse.table('orders')
source: texts is warehouse.sql("SELECT region, amount FROM orders")`,
   });
   const poll = () => environment.problemsForStatus();
   poll();
   const hash = spyOn(inputKeys, "inputKey");
   const found = spyOn(LiveChecks.prototype, "findings");
   const standing = spyOn(LiveChecks.prototype, "standing");
   try {
      expect(poll()).toEqual({ inputFindings: [], degraded: [] });
      expect(hash).not.toHaveBeenCalled();
      expect(found).toHaveBeenCalledTimes(1);
      expect(standing).not.toHaveBeenCalled();

      await warehouse.runSQL("ALTER TABLE orders RENAME region TO area");
      await environment.checkVersionInputs("pkg", NAME.versionId);
      for (const spy of [hash, found, standing]) spy.mockClear();
      expect(poll()).toMatchObject({ degraded: [{ refusedInputs: 2 }] });
      expect(hash).not.toHaveBeenCalled();
      expect(found).toHaveBeenCalledTimes(1);
   } finally {
      for (const spy of [hash, found, standing]) spy.mockRestore();
   }
}, 60_000);

it("says on the next poll of /status what an edit, a reload, a new version and a delete changed", async () => {
   const { environment, warehouse } = server;
   const files = (column: string) => ({
      "orders.malloy": `source: texts is warehouse.sql("SELECT ${column} FROM orders")`,
   });
   const poll = () =>
      environment
         .problemsForStatus()
         .degraded.map(({ versionId, refusedInputs }) => [
            versionId,
            refusedInputs,
         ]);
   await server.publish(files("region"));
   expect(poll()).toEqual([]);

   // Another kind of database, and back.
   const [config] = environment.atStart().connections();
   told = {
      connections: () => [
         { ...config!, type: "postgres", postgresConnection: {} } as never,
      ],
   };
   expect(poll()).toEqual([["1.0.0", 1]]);
   told = {};
   expect(poll()).toEqual([]);

   await warehouse.runSQL("ALTER TABLE orders RENAME region TO area");
   await environment.checkVersionInputs("pkg", "1.0.0");
   expect(poll()).toEqual([["1.0.0", 1]]);
   unloadVersion(environment, ...KEY);
   await now();
   expect(poll()).toEqual([["1.0.0", 1]]);

   await server.publish(files("area"), { version: "1.1.0" });
   await versions().getLoaded("pkg", "1.1.0");
   expect(poll()).toEqual([["1.0.0", 1]]);
   await versions().deleteVersion(...KEY);
   expect(poll()).toEqual([]);
   await warehouse.runSQL("ALTER TABLE orders RENAME area TO region");
   await environment.checkVersionInputs("pkg", "1.1.0");
   expect(poll()).toEqual([["1.1.0", 1]]);
}, 60_000);

it("compares no input's columns on a poll of /status, however many a version reads, until a check finds a change", async () => {
   const { environment, warehouse } = server;
   const tables = Array.from({ length: 12 }, (_, i) => `many_${i}`);
   for (const table of tables) {
      await warehouse.runSQL(`CREATE TABLE ${table} AS SELECT * FROM orders`);
   }
   await server.publish({
      "orders.malloy": tables
         .map((table) => `source: ${table} is warehouse.table('${table}')`)
         .join("\n"),
   });
   const poll = () => ({
      ...environment.problemsForStatus(),
      refused: environment.refusedInputCount(),
   });
   poll();
   const judge = spyOn(judging, "judge");
   const states = spyOn(VersionPermits.prototype, "findings");
   try {
      expect(poll()).toEqual({ inputFindings: [], degraded: [], refused: 0 });
      expect(judge).not.toHaveBeenCalled();
      // One read of the version for its findings; the others only ask if one broke.
      expect(states).toHaveBeenCalledTimes(1);

      await warehouse.runSQL("ALTER TABLE many_3 RENAME region TO area");
      await environment.checkVersionInputs("pkg", NAME.versionId);
      judge.mockClear();
      expect(poll()).toMatchObject({
         inputFindings: [
            { findings: [{ code: "load-type-field-missing" }, {}] },
         ],
         degraded: [{ refused: [{ source: "many_3" }], refusedInputs: 1 }],
         refused: 1,
      });
      expect(judge).not.toHaveBeenCalled();
   } finally {
      judge.mockRestore();
      states.mockRestore();
   }
}, 60_000);

it("lists on /status the sources that a changed column refuses, and no other", async () => {
   const { environment, warehouse } = server;
   await server.publish({
      "orders.malloy": `source: whole is warehouse.table('orders') extend { measure: n is count() }
source: narrow is warehouse.table('orders') extend { accept: region; measure: n is count() }
source: joins is warehouse.table('orders') extend { accept: region; join_one: narrow on region = narrow.region }
#(authorize) true
source: ruled is warehouse.table('orders') extend { accept: region }
query: asked is narrow -> { group_by: region }`,
   });
   const refused = () =>
      environment
         .problemsForStatus()
         .degraded.flatMap((one) => one.refused.map(({ source }) => source));
   const names = async () =>
      (await now())
         .getInputFindings()
         .filter(({ severity }) => severity === "error")
         .map(({ location }) => location?.sourceName);
   const other = "amount";
   await warehouse.runSQL(`ALTER TABLE orders RENAME ${other} TO away`);
   await environment.checkVersionInputs("pkg", NAME.versionId);
   expect(refused()).toEqual(["whole", "ruled"]);
   expect(await names()).toEqual(["ruled", "whole"]);
   for (const again of [false, true]) {
      if (again) unloadVersion(environment, ...KEY);
      expect(
         await answer(await now(), "run: narrow -> { aggregate: n }"),
      ).toMatchObject({ rows: ['{"n":3}'] });
      expect(refused()).toEqual(["whole", "ruled"]);
   }
   await warehouse.runSQL(`ALTER TABLE orders RENAME away TO ${other}`);
   await warehouse.runSQL("ALTER TABLE orders RENAME region TO away");
   await environment.checkVersionInputs("pkg", NAME.versionId);
   expect(refused()).toEqual(["whole", "narrow", "joins", "ruled", "asked"]);
   expect(await names()).toContain(undefined);
}, 60_000);

it("goes over to what a later try found", async () => {
   const pkg = await server.publish(FILES);
   const entry = held.get(NAME)!;
   if (entry.state !== "loaded") throw new Error("not loaded");
   held.hold({
      environmentName: "e1",
      row: entry.row,
      state: "failed",
      reason: "It is away.",
      triesAgain: true,
   });
   const waits = await thrownBy(now());
   expect(waits).toBeInstanceOf(ServiceUnavailableError);
   expect(waits!.message).toContain("It is away.");
   await held.tryNow(NAME);
   const again = await now();
   expect(again).not.toBe(pkg);
   expect(await answer(again)).toMatchObject({ rows: LIVE });
});

it("holds nothing of a publish that is refused, a version that is archived or one that is deleted", async () => {
   const broken = { "orders.malloy": "source: orders is nowhere.table('t')" };
   expect(await thrownBy(server.publish(broken))).toBeDefined();
   expect(held.all()).toEqual([]);

   await server.publish(FILES);
   const service = versions();
   await service.publish(
      "pkg",
      async (staging) => {
         await fs.promises.cp(
            await server.environment.atStart().folderOf(held.get(NAME)!.row),
            staging,
            { recursive: true },
         );
         fs.writeFileSync(
            path.join(staging, "publisher.json"),
            '{"name":"pkg","version":"1.1.0"}',
         );
      },
      { sourceLocation: "/none", promotion: "on-publish" },
   );
   await service.setArchived(...KEY, true);
   expect(held.all().map(({ row }) => row.versionId)).toEqual(["1.1.0"]);
   await service.setArchived(...KEY, false);
   expect(await answer(await now())).toMatchObject({ rows: LIVE });
   await service.deleteVersion(...KEY);
   expect(held.all().map(({ row }) => row.versionId)).toEqual(["1.1.0"]);
});

it("saves the models over its tables once, and binds again when they could not be saved", async () => {
   const pkg = await server.publish(FILES);
   const manifest = await manifestFor(pkg);
   failsToWrite = true;
   const live = await versions().setManifest(...KEY, manifest);
   expect(await answer(live)).toMatchObject({ rows: LIVE });
   expect(held.get(NAME)).toMatchObject({ lacks: { models: false } });
   failsToWrite = false;
   const stop = held.bindEvery(5);
   while ((held.get(NAME) as { lacks?: object }).lacks) await Bun.sleep(5);
   stop();
   expect(await answer(await now())).toMatchObject({
      rows: ['{"n":9,"region":"east"}'],
   });
   // Its tables are the same, so nothing is left to compile.
   const before = jobs;
   expect(await held.rebind(NAME)).toBeUndefined();
   expect(jobs).toBe(before);
});

it("refuses a source that never answers live, while the models over its table cannot be saved", async () => {
   await server.publish({
      ...FILES,
      "orders.malloy": FILES["orders.malloy"].replace(
         "#(materialize)",
         "#(materialize) freshness.window=1h freshness.fallback=refuse",
      ),
   });
   failsToWrite = true;
   await server.build();
   expect(held.get(NAME)).toMatchObject({ lacks: { models: false } });
   const answered = await answer(await now());
   expect(answered).toMatchObject({ refused: expect.anything() });
   expect(answered).not.toHaveProperty("rows");
   failsToWrite = false;
   await held.rebind(NAME);
   expect(await answer(await now())).toMatchObject({
      rows: LIVE,
      servedFrom: "database",
   });
});

it("answers from the tables of a run, and from none once their connection leads elsewhere", async () => {
   await server.publish(FILES);
   expect(await server.build()).toMatchObject({
      status: "MANIFEST_FILE_READY",
      failures: [],
   });
   expect(await answer(await now())).toMatchObject({
      rows: LIVE,
      servedFrom: "database",
   });
   const other = path.join(directory, "other.duckdb");
   const orders = CONTRACT_TABLES.orders.replace(/'(east|west)'/g, "'north'");
   const setupSQL = `ATTACH '${other}' AS other;\nUSE other;\n${orders}`;
   const warehouse = { name: "warehouse", type: "duckdb" } as const;
   // Taken away and added again, so it is another database's to read.
   for (const connections of [
      [],
      [{ ...warehouse, duckdbConnection: { setupSQL } }],
   ]) {
      server.environment.updateConnections(
         buildEnvironmentMalloyConfig(connections, directory),
      );
   }
   // At once, before anything is bound again.
   expect(await answer(await now())).toMatchObject({
      rows: ['{"n":3,"region":"north"}'],
      servedFrom: null,
   });
});

/** The version's contract as its host names it: the same, captured at another time. */
async function hostsContract() {
   const kept = await server.store.getWholeVersionContract!("env-1", ...KEY);
   const forms = JSON.parse(kept!.file);
   forms.schema.capturedAt = "2026-01-01T00:00:00.000Z";
   const row = await versions().getVersion(...KEY);
   const location = path.join(
      await versions().folderPath(row),
      "..",
      "hosts-contract.json",
   );
   const text = JSON.stringify(forms);
   fs.writeFileSync(location, text);
   return { row, contract: { location, hash: sha256Hex(text) } };
}

it("keeps the manifest that a host binds while a reload with another contract waits", async () => {
   const pkg = await server.publish(FILES);
   const manifest = await manifestFor(pkg);
   const { row, contract } = await hostsContract();
   const writes = Promise.withResolvers<void>();
   duringWrite = async () => {
      writes.resolve();
      // The reload is at the version's lock by then, which the bind has.
      await Bun.sleep(50);
   };
   const bind = versions().setManifest(...KEY, manifest);
   await writes.promise;
   await server.environment.reloadVersionInputs("pkg", row, { contract });
   await bind;
   expect(await versions().getVersion(...KEY)).toMatchObject({
      manifestPath: manifest,
      hostOwned: true,
   });
   expect(
      await server.store.getWholeVersionContract!("env-1", ...KEY),
   ).toMatchObject({ hash: contract.hash });
   expect(await answer(await now())).toMatchObject({
      rows: ['{"n":9,"region":"east"}'],
   });
});

it("takes another contract while the manifest that is bound does not answer", async () => {
   const pkg = await server.publish(FILES);
   const manifest = await manifestFor(pkg);
   await versions().setManifest(...KEY, manifest);
   const { row, contract } = await hostsContract();
   const fetches = spyOn(
      server.environment as unknown as {
         credentialedOrFetched(): Promise<unknown>;
      },
      "credentialedOrFetched",
   ).mockRejectedValue(new Error("Its storage does not answer."));
   try {
      await server.environment.reloadVersionInputs("pkg", row, { contract });
   } finally {
      fetches.mockRestore();
   }
   expect(await versions().getVersion(...KEY)).toMatchObject({
      manifestPath: manifest,
      hostOwned: true,
   });
   expect(await answer(await now())).toMatchObject({
      rows: ['{"n":9,"region":"east"}'],
   });
});

it("answers from no table of a run when a host takes the version over while it loads", async () => {
   await server.publish(FILES);
   await server.build();
   held.release(NAME);
   unloadVersion(server.environment, ...KEY);
   const own = server.environment.atStart();
   let reads = 0;
   told = {
      runTables: async (...of) => {
         const tables = await own.runTables(...of);
         if (reads++ === 0) await versions().markHostOwned(...KEY);
         return tables;
      },
   };
   expect(await answer(await now())).toMatchObject({
      rows: LIVE,
      servedFrom: null,
   });
   expect(reads).toBeGreaterThan(0);
});

it("answers from no table while materialization is simulated", async () => {
   const pkg = await server.publish(FILES);
   await server.build();
   const manifest = await manifestFor(pkg);
   for (const bound of [undefined, manifest]) {
      if (bound) await versions().setManifest(...KEY, bound);
      const { restore } = installSettings({
         env: { PUBLISHER_MATERIALIZE_SIMULATE: "true" },
      });
      try {
         held.release(NAME);
         unloadVersion(server.environment, ...KEY);
         expect(await answer(await now())).toMatchObject({
            rows: LIVE,
            servedFrom: null,
         });
      } finally {
         restore();
      }
   }
});

it("asks a source's access rule of each caller, before and after it is loaded again, and saves nothing of the answer", async () => {
   const pkg = await server.publish({
      "orders.malloy": `##! experimental.givens
given: ROLE :: string
#(authorize) $ROLE = 'admin'
source: orders is warehouse.table('orders') extend { measure: n is count() }`,
   });
   const saved = () =>
      (fs.readdirSync(directory, { recursive: true }) as string[])
         .filter((each) => fs.statSync(path.join(directory, each)).isFile())
         .sort()
         .map((each) => [
            each,
            sha256Hex(fs.readFileSync(path.join(directory, each))),
         ]);
   const before = saved();
   expect(before.length).toBeGreaterThan(0);
   const asked = (of: Package, ROLE: string) =>
      withModel(of, "orders.malloy", (model) =>
         answerTo(model!, "run: orders -> { aggregate: n }", { ROLE }),
      );
   const compiles = jobs;
   for (const isLoadedAgain of [false, true]) {
      if (isLoadedAgain) {
         held.release(NAME);
         unloadVersion(server.environment, ...KEY);
      }
      const of = isLoadedAgain ? await now() : pkg;
      expect(await asked(of, "admin")).toMatchObject({ rows: ['{"n":3}'] });
      expect(await asked(of, "guest")).toMatchObject({
         refused: { name: "AccessDeniedError" },
      });
   }
   expect(jobs).toBe(compiles);
   expect(saved()).toEqual(before);
});

it("closes the package's own DuckDB once nothing uses it for five minutes, and opens it for the next query", async () => {
   const FIVE_MINUTES = 5 * 60_000;
   const timers = spyOn(globalThis, "setTimeout");
   /** Lets the five minutes since the last use pass. */
   const pass = () =>
      (
         timers.mock.calls.findLast(
            ([then, ms]) =>
               ms === FIVE_MINUTES && String(then).includes("isNeeded"),
         )![0] as () => void
      )();
   try {
      await server.publish({
         "own.malloy": `source: own is duckdb.sql("SELECT 5 AS v")
#(materialize)
source: stored is own -> { select: v }`,
      });
      const pkg = await now();
      const ask = (source: string) =>
         withModel(pkg, "own.malloy", (model) =>
            answerTo(model!, `run: ${source} -> { select: v }`),
         );
      const own = () =>
         pkg.getMalloyConfig().connections.lookupConnection("duckdb");
      expect(await ask("own")).toMatchObject({ rows: ['{"v":5}'] });
      const first = (await own()) as DuckDBConnection;

      // While something runs on it, it stays.
      const long = first.runSQL("SELECT count(*) AS n FROM range(3000000000)");
      while (duckDBCallsInFlight(first) === 0) await Bun.sleep(1);
      pass();
      expect(isDuckDBConnectionClosed(first)).toBe(false);
      await long;
      pass();
      // The test's own deadline is the only one.
      while (!isDuckDBConnectionClosed(first)) await Bun.sleep(1);
      expect(await ask("own")).toMatchObject({ rows: ['{"v":5}'] });
      const second = (await own()) as DuckDBConnection;
      expect(second).not.toBe(first);

      // A table that is in it alone would be lost with it.
      expect(await server.build(KEY[0])).toMatchObject({
         status: "MANIFEST_FILE_READY",
         failures: [],
      });
      expect(await ask("stored")).toMatchObject({ servedFrom: "database" });
      pass();
      expect(isDuckDBConnectionClosed((await own()) as DuckDBConnection)).toBe(
         false,
      );
      expect(await ask("stored")).toMatchObject({
         rows: ['{"v":5}'],
         servedFrom: "database",
      });
   } finally {
      timers.mockRestore();
   }
}, 60_000);
