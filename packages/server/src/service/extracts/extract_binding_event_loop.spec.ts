// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package of many extracts over one large shared source, bound as a load
 * binds it (package_load_pool.ts `compileConnections`, then the package's
 * `refreshExtracts`): every step runs on the main thread. Each extract's own
 * text holds the shared source, and each declaring file imports it, so a
 * binding that translates either again for every use holds the event loop
 * for the whole package: on a package of 45 extracts over a source of a few
 * hundred fields, long enough that the host's health checks timed out.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig, Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import { managedSchemas, recordConnectionType } from "../connection_type";
import { recordManagedScope } from "../dialects/ducklake_catalog";
import { snapshotsChangingTables } from "../materialization/run/extract_catalog";
import { UnconfiguredConnectionError } from "../../errors";
import { setEventLoopYieldBudgetMsForTesting } from "../event_loop_yield";
import { ExtractBinder, type ExtractEnvironment } from "./extract_binding";

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "extract-event-loop-"));
const lake = path.join(tmp, "data") + "/";

function session(name: string): DuckDBConnection {
   return new DuckDBConnection({
      name,
      databasePath: ":memory:",
      workingDirectory: tmp,
   });
}

const catalog = {
   postgresConnection: {
      host: "catalog.test",
      port: 5432,
      databaseName: "lake",
   },
};
const managedConfig = {
   name: "credible",
   type: "ducklake",
   managed: true,
   ducklakeConnection: { catalog, storage: { bucketUrl: lake } },
};
const destinationConfig = {
   name: "credible",
   type: "ducklake",
   ducklakeConnection: {
      catalog,
      storage: { bucketUrl: lake },
      destinationSchema: "extracts",
   },
};

let destination: DuckDBConnection;
let origin: DuckDBConnection;
let managed: DuckDBConnection;

const env: ExtractEnvironment = {
   environmentName: "e",
   snapshotsChangingTables,
   destinations: () => [destinationConfig as never],
   destinationConfig: () => {
      const config = new MalloyConfig({ connections: {} });
      config.wrapConnections(() => ({
         lookupConnection: async () => destination,
      }));
      return config;
   },
};

/** One large source: `fields` dimensions, measures and views, over `joins` joins. */
function spine(fields: number, joins: number): string {
   const lines = [
      "source: dim is pg.table('main.src') extend { primary_key: id }",
      "source: spine is pg.table('main.src') extend {",
   ];
   for (let j = 0; j < joins; j++) {
      lines.push(`  join_one: j${j} is dim on id = j${j}.id`);
   }
   for (let i = 0; i < fields; i++) {
      lines.push(`  dimension: d${i} is concat(name, '${i}')`);
      lines.push(`  measure: m${i} is count() { where: id > ${i} }`);
      lines.push(
         `  view: v${i} is { group_by: d${i}, j${i % joins}.name aggregate: m${i}, total is sum(id) }`,
      );
   }
   lines.push("}");
   return lines.join("\n") + "\n";
}

/** A declaring file of `perFile` extracts, each a tile over one of the spine's views. */
function tiles(file: number, perFile: number): string {
   const lines = ["##! experimental.persistence", 'import "spine.malloy"'];
   for (let k = 0; k < perFile; k++) {
      const i = file * perFile + k;
      lines.push(`#(extract) into="credible.tile_${i}"`);
      lines.push(`source: tile_${i} is spine -> v${i} -> { select: * }`);
   }
   return lines.join("\n") + "\n";
}

const FILES = 4;
const PER_FILE = 3;
const FIELDS = 60;

function binderOver(name: string): { binder: ExtractBinder; dir: string } {
   const dir = path.join(tmp, name);
   fs.mkdirSync(dir, { recursive: true });
   fs.writeFileSync(path.join(dir, "spine.malloy"), spine(FIELDS, 10));
   for (let f = 0; f < FILES; f++) {
      fs.writeFileSync(path.join(dir, `tiles_${f}.malloy`), tiles(f, PER_FILE));
   }
   const binder = new ExtractBinder(
      { packageName: name, packagePath: dir },
      env,
      async (n) => {
         if (n === "credible") return managed;
         if (n === "pg") return origin;
         throw new UnconfiguredConnectionError(n ?? "");
      },
   );
   return { binder, dir };
}

/** Every `Runtime.loadModel` made while `fn` runs, counted by what it loads. */
async function loadsDuring(
   fn: () => Promise<void>,
): Promise<Map<string, number>> {
   const loads = new Map<string, number>();
   const original = Runtime.prototype.loadModel;
   Runtime.prototype.loadModel = function (
      this: Runtime,
      ...args: Parameters<Runtime["loadModel"]>
   ) {
      const key = String(args[0]);
      loads.set(key, (loads.get(key) ?? 0) + 1);
      return original.apply(this, args);
   };
   try {
      await fn();
   } finally {
      Runtime.prototype.loadModel = original;
   }
   return loads;
}

/**
 * Whether `fn` hands the event loop a turn before it settles: an immediate
 * queued before it starts runs first only if `fn` yields a macrotask, since
 * a step that only awaits settled promises never leaves the microtask queue.
 */
async function yieldsDuring(fn: () => Promise<unknown>): Promise<boolean> {
   let turned = false;
   setImmediate(() => {
      turned = true;
   });
   await fn();
   return turned;
}

beforeAll(async () => {
   destination = session("credible_dest");
   await destination.runSQL("INSTALL ducklake");
   await destination.runSQL("LOAD ducklake");
   await destination.runSQL(
      `ATTACH 'ducklake:${path.join(tmp, "meta.ducklake")}' AS credible (DATA_PATH '${lake}')`,
   );
   await destination.runSQL("CREATE SCHEMA credible.extracts");
   origin = session("pg");
   await origin.runSQL(
      "CREATE TABLE src AS SELECT 1::BIGINT AS id, 'a' AS name",
   );
   managed = recordConnectionType(session("credible"), "ducklake", {
      managed: true,
      schemas: managedSchemas(),
      config: managedConfig,
   });
   recordManagedScope(managed, "credible", [`${lake}main/`]);
});

afterAll(async () => {
   await destination?.close();
   await origin?.close();
   await managed?.close();
   fs.rmSync(tmp, { recursive: true, force: true });
});

describe("a package of many extracts over one large source", () => {
   it("translates each extract's own text, and each declaring file, once per load", async () => {
      const { binder, dir } = binderOver("once");
      const loads = await loadsDuring(async () => {
         const scan = await binder.scan();
         await binder.rerootedFiles(scan);
         binder.adopt(scan);
         await binder.lookup("credible");
         await binder.planExtracts();
      });

      // Each extract's own text: its shape, prediction, build query and plan
      // all read one translation of it.
      const ownTexts = [...loads.entries()].filter(([key]) =>
         key.includes("source: spine is"),
      );
      expect(ownTexts.length).toBe(FILES * PER_FILE);
      for (const [, count] of ownTexts) expect(count).toBe(1);

      // Each declaring file, compiled as written for its outputs' notes: once,
      // whatever number of extracts it declares.
      for (let f = 0; f < FILES; f++) {
         const url = pathToFileURL(path.join(dir, `tiles_${f}.malloy`));
         expect(loads.get(url.toString())).toBe(1);
      }
   }, 120_000);

   it("hands the event loop a turn between its extracts, and only by yielding", async () => {
      /** Whether re-root and plan, on a fresh binding, each hand the loop a turn. */
      const turns = async (name: string) => {
         const { binder } = binderOver(name);
         const scan = await binder.scan();
         const reroot = await yieldsDuring(() => binder.rerootedFiles(scan));
         binder.adopt(scan);
         const plan = await yieldsDuring(() => binder.planExtracts());
         return { reroot, plan };
      };
      // At 0, every step past the budget yields: every step does. These ran
      // the whole package as one macrotask.
      const budget = setEventLoopYieldBudgetMsForTesting(0);
      try {
         expect(await turns("turns")).toEqual({ reroot: true, plan: true });
         // Never yielding, the same steps hand it none: no other await in
         // them is what gave the turn above.
         setEventLoopYieldBudgetMsForTesting(Infinity);
         expect(await turns("no_turns")).toEqual({
            reroot: false,
            plan: false,
         });
      } finally {
         setEventLoopYieldBudgetMsForTesting(budget);
      }
   }, 120_000);
});
