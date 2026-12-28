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
import {
   InMemoryModelCache,
   MalloyConfig,
   PersistSource,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   managedSchemas,
   recordConnectionType,
} from "../connections/connection_type";
import { recordManagedScope } from "../connections/types/ducklake_catalog";
import { snapshotsChangingTables } from "../materialization/run/extract_catalog";
import { UnconfiguredConnectionError } from "../../errors";
import { buildSQL, declaredBuild } from "../governance/build_statement";
import { compileURL } from "../core/compile_root";
import { identifier } from "../core/malloy_text";
import { setEventLoopYieldBudgetMsForTesting } from "../core/event_loop_yield";
import {
   ExtractBinder,
   type ExtractBoundConnection,
   type ExtractEnvironment,
} from "./extract_binding";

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

/** A binder over a package of `files`, with the managed and origin sessions above. */
function binderWith(
   name: string,
   files: Record<string, string>,
   environment: ExtractEnvironment = env,
): ExtractBinder {
   const dir = path.join(tmp, name);
   fs.mkdirSync(dir, { recursive: true });
   for (const [file, text] of Object.entries(files)) {
      fs.writeFileSync(path.join(dir, file), text);
   }
   return new ExtractBinder(
      { packageName: name, packagePath: dir },
      environment,
      async (n) => {
         if (n === "credible") return managed;
         if (n === "pg") return origin;
         throw new UnconfiguredConnectionError(n ?? "");
      },
   );
}

/** Whether `work` settles, resolved or rejected, within `ms`. */
async function settlesWithin(
   work: Promise<unknown>,
   ms: number,
): Promise<boolean> {
   let timer: ReturnType<typeof setTimeout> | undefined;
   const late = new Promise<false>((resolve) => {
      timer = setTimeout(() => resolve(false), ms);
   });
   try {
      return await Promise.race([
         work.then(
            () => true,
            () => true,
         ),
         late,
      ]);
   } finally {
      clearTimeout(timer);
   }
}

function binderOver(
   name: string,
   environment: ExtractEnvironment = env,
): { binder: ExtractBinder; dir: string } {
   const dir = path.join(tmp, name);
   fs.mkdirSync(dir, { recursive: true });
   fs.writeFileSync(path.join(dir, "spine.malloy"), spine(FIELDS, 10));
   for (let f = 0; f < FILES; f++) {
      fs.writeFileSync(path.join(dir, `tiles_${f}.malloy`), tiles(f, PER_FILE));
   }
   const binder = new ExtractBinder(
      { packageName: name, packagePath: dir },
      environment,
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
 * The event-loop turns taken before each call of each of `binder`'s methods
 * `names` while `fn` runs, counted by an immediate that queues itself again
 * each turn. Two calls with no turn between them read the same count.
 */
async function turnsAtCalls<N extends string>(
   binder: ExtractBinder,
   names: readonly N[],
   fn: () => Promise<unknown>,
): Promise<Record<N, number[]>> {
   const marks = Object.fromEntries(
      names.map((n) => [n, [] as number[]]),
   ) as Record<N, number[]>;
   let turns = 0;
   let counting = true;
   const tick = () => {
      turns++;
      if (counting) setImmediate(tick);
   };
   setImmediate(tick);
   for (const name of names) {
      const original: unknown = Reflect.get(binder, name);
      if (typeof original !== "function") {
         throw new Error(`ExtractBinder has no method ${name}`);
      }
      Reflect.set(binder, name, function (this: unknown, ...args: unknown[]) {
         marks[name].push(turns);
         return Reflect.apply(original, this, args);
      });
   }
   try {
      await fn();
   } finally {
      counting = false;
      for (const name of names) Reflect.deleteProperty(binder, name);
   }
   return marks;
}

/** Whether every call in `marks` came at least one turn after the one before it. */
function turnBetweenEach(marks: readonly number[]): boolean {
   return marks.every((m, i) => i === 0 || m > marks[i - 1]);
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
   it("translates the shared source once per binder operation, each declaring file once, and keeps none of it after", async () => {
      const { binder } = binderOver("once");
      const sourceTranslations = (of: Map<string, number>) =>
         [...of.entries()]
            .filter(([key]) => key.includes("source: spine is"))
            .reduce((n, [, count]) => n + count, 0);
      // A load's three operations, as the load pool and the package run them.
      let scan: Awaited<ReturnType<ExtractBinder["scan"]>> | undefined;
      const scanned = await loadsDuring(async () => {
         scan = await binder.scan();
      });
      const rerooted = await loadsDuring(async () => {
         await binder.rerootedFiles(scan!);
      });
      binder.adopt(scan!);
      await binder.lookup("credible");
      let planned: Awaited<ReturnType<ExtractBinder["planExtracts"]>> = [];
      const plannedLoads = await loadsDuring(async () => {
         planned = await binder.planExtracts();
      });

      // Every extract is planned, each with the build query its own text
      // compiles to on its own, its build source appended to that text and
      // translated afresh: extending the shared translation builds the same
      // SQL, and one that stopped compiling would drop its extract.
      expect(planned.map((p) => p.table).sort()).toEqual(
         Array.from({ length: FILES * PER_FILE }, (_, i) => `tile_${i}`).sort(),
      );
      for (const d of scan?.declarations ?? []) {
         const fresh = new Runtime({
            urlReader: {
               readURL: async () => {
                  throw new Error(
                     "an extract query compiles from its own text",
                  );
               },
            },
            connections: binder.connectionsFor(scan!),
         });
         const model = await fresh
            .loadModel(
               `${d.compileText}\nsource: build_source is ${identifier(d.compileQueryName)}\n`,
            )
            .getModel();
         const expected = await buildSQL(
            declaredBuild(
               new PersistSource(model.getExploreByName("build_source"), model),
            ),
         );
         expect(planned.find((p) => p.table === d.target)?.sql).toBe(expected);
      }

      // The shared source, in every extract's own text: translated once per
      // operation, for every compile of every extract in it to extend
      // (predictions included), where every compile translated it before.
      expect(sourceTranslations(scanned)).toBe(1);
      expect(sourceTranslations(rerooted)).toBe(1);
      expect(sourceTranslations(plannedLoads)).toBe(1);

      // Each declaring file, compiled as written for its outputs' notes: once,
      // whatever number of extracts it declares.
      for (let f = 0; f < FILES; f++) {
         const url = compileURL(`tiles_${f}.malloy`);
         expect(rerooted.get(url.href)).toBe(1);
      }

      // Nothing outlives an operation: a re-root after the plan (a reload, a
      // served copy) translates again, and so does a second plan.
      const later = await loadsDuring(async () => {
         await binder.rerootedFiles(scan!);
         await binder.planExtracts();
      });
      expect(sourceTranslations(later)).toBe(2);
   }, 120_000);

   it("hands the event loop a turn between one extract and the next", async () => {
      /**
       * The turns before each extract's step, on a fresh binding: its
       * prediction (its query compiled in the scan), its compile beside its
       * live query's, its shape (the re-root's
       * first compile of it), its re-root and its build query.
       */
      const marks = async (name: string) => {
         const { binder } = binderOver(name);
         let scan!: Awaited<ReturnType<ExtractBinder["scan"]>>;
         const scanned = await turnsAtCalls(
            binder,
            ["ownTextModel"],
            async () => {
               scan = await binder.scan();
            },
         );
         const rerooted = await turnsAtCalls(
            binder,
            ["ownTextModel", "copyReroot"],
            () => binder.rerootedFiles(scan),
         );
         binder.adopt(scan);
         const planned = await turnsAtCalls(binder, ["buildSqlOf"], () =>
            binder.planExtracts(),
         );
         return {
            predict: scanned.ownTextModel.slice(0, FILES * PER_FILE),
            compare: scanned.ownTextModel.slice(FILES * PER_FILE),
            // The shapes are read, one compile each, before any re-root.
            shapes: rerooted.ownTextModel.slice(0, FILES * PER_FILE),
            reroot: rerooted.copyReroot,
            plan: planned.buildSqlOf,
         };
      };
      const steps = ["predict", "compare", "shapes", "reroot", "plan"] as const;
      // At 0, every step past the budget yields: every step does.
      const budget = setEventLoopYieldBudgetMsForTesting(0);
      try {
         const yielding = await marks("turns");
         for (const step of steps) {
            expect([step, yielding[step].length]).toEqual([
               step,
               FILES * PER_FILE,
            ]);
            expect([step, turnBetweenEach(yielding[step])]).toEqual([
               step,
               true,
            ]);
         }
         // Never yielding, consecutive extracts run in one turn: no other
         // await in these loops is what gave the turns above.
         setEventLoopYieldBudgetMsForTesting(Infinity);
         const holding = await marks("no_turns");
         for (const step of steps) {
            expect([step, turnBetweenEach(holding[step])]).toEqual([
               step,
               false,
            ]);
         }
      } finally {
         setEventLoopYieldBudgetMsForTesting(budget);
      }
   }, 120_000);
});

describe("a load's describes of many extracts at once", () => {
   /**
    * For each describe, the event-loop turns taken when it starts and when it
    * starts compiling its query, keyed by the extract.
    */
   async function describeTurns(name: string) {
      const { binder } = binderOver(name, {
         ...env,
         describe: async () => ({ columns: [], notices: [], findings: [] }),
      });
      const started = new Map<string, number>();
      const compiled = new Map<string, number>();
      let turns = 0;
      let counting = true;
      const tick = () => {
         turns++;
         if (counting) setImmediate(tick);
      };
      setImmediate(tick);
      const marked = (method: string, into: Map<string, number>) => {
         const original: unknown = Reflect.get(binder, method);
         if (typeof original !== "function") {
            throw new Error(`ExtractBinder has no method ${method}`);
         }
         Reflect.set(
            binder,
            method,
            function (this: unknown, ...args: unknown[]) {
               const d = args[0] as { queryName: string };
               if (!into.has(d.queryName)) into.set(d.queryName, turns);
               return Reflect.apply(original, this, args);
            },
         );
      };
      marked("describeAtOrigin", started);
      marked("compileGenerated", compiled);
      try {
         await binder.scan().catch(() => undefined);
      } finally {
         counting = false;
      }
      return [...started].map(([name, at]) => ({
         at,
         compiledAt: compiled.get(name),
      }));
   }

   it("start each compile at least a turn after their describe began", async () => {
      // Several describe at once, and each compiles its query on this thread
      // first: each takes a turn before its compile, past the budget.
      const budget = setEventLoopYieldBudgetMsForTesting(0);
      try {
         const yielding = await describeTurns("describe_turns");
         expect(yielding.length).toBeGreaterThan(1);
         for (const d of yielding) {
            expect(d.compiledAt).toBeDefined();
            expect(d.compiledAt!).toBeGreaterThan(d.at);
         }
         // Never yielding, a describe compiles in the turn it began.
         setEventLoopYieldBudgetMsForTesting(Infinity);
         const holding = await describeTurns("describe_no_turns");
         expect(holding.some((d) => d.compiledAt === d.at)).toBe(true);
      } finally {
         setEventLoopYieldBudgetMsForTesting(budget);
      }
   }, 120_000);

   it("over different definitions, check the budget before each translation of them starts", async () => {
      /**
       * The turn the describe pass's translations began and the turns each
       * translation of the four sources' definitions started.
       */
      const starts = async (name: string) => {
         // Four extracts, each over a source of its own: four definitions.
         const files: Record<string, string> = {};
         for (let k = 0; k < 4; k++) {
            files[`own_${k}.malloy`] = [
               "##! experimental.persistence",
               `source: base_${k} is pg.table('main.src') extend {`,
               `  dimension: label_${k} is concat(name, '${k}')`,
               "}",
               `#(extract) into="credible.own_${k}"`,
               `source: own_${k} is base_${k} -> { select: id, label_${k} }`,
               "",
            ].join("\n");
         }
         const binder = binderWith(name, files, {
            ...env,
            describe: async () => ({ columns: [], notices: [], findings: [] }),
         });
         const marks: number[] = [];
         let began: number | undefined;
         let turns = 0;
         let counting = true;
         const tick = () => {
            turns++;
            if (counting) setImmediate(tick);
         };
         setImmediate(tick);
         const translate: unknown = Reflect.get(
            binder,
            "translateSharedDefinitions",
         );
         if (typeof translate !== "function") {
            throw new Error(
               "ExtractBinder has no method translateSharedDefinitions",
            );
         }
         Reflect.set(
            binder,
            "translateSharedDefinitions",
            function (this: unknown, ...args: unknown[]) {
               began ??= turns;
               return Reflect.apply(translate, this, args);
            },
         );
         const original = Runtime.prototype.loadModel;
         Runtime.prototype.loadModel = function (
            this: Runtime,
            ...args: Parameters<Runtime["loadModel"]>
         ) {
            if (String(args[0]).includes("source: base_")) marks.push(turns);
            return original.apply(this, args);
         };
         try {
            await binder.scan().catch(() => undefined);
         } finally {
            Runtime.prototype.loadModel = original;
            counting = false;
         }
         return { began: began ?? -1, marks };
      };
      // At 0, every check yields: no translation starts in the turn the
      // describe pass began.
      const budget = setEventLoopYieldBudgetMsForTesting(0);
      try {
         const yielding = await starts("describe_definitions");
         expect(yielding.marks).toHaveLength(4);
         expect(yielding.marks.every((m) => m > yielding.began)).toBe(true);
         // Never yielding, the first starts in that very turn: the turn above
         // came from the check.
         setEventLoopYieldBudgetMsForTesting(Infinity);
         const holding = await starts("describe_definitions_held");
         expect(holding.marks).toHaveLength(4);
         expect(holding.marks[0]).toBe(holding.began);
      } finally {
         setEventLoopYieldBudgetMsForTesting(budget);
      }
   }, 120_000);
});

describe("a load whose describes record a finding", () => {
   const EXTRACTS = 4;
   /** The translations of extracts' texts that `binder`'s scan starts, by text. */
   const scanLoads = (binder: ExtractBinder) =>
      loadsDuring(async () => {
         await binder.scan();
      });

   it("does not translate again the definitions an origin that is down failed", async () => {
      const lines: string[] = [];
      for (let k = 0; k < EXTRACTS; k++) {
         lines.push(
            `source: down_${k} is pg.table('main.src') extend { dimension: tag_${k} is id + ${k} }`,
            `#(extract) into="credible.down_${k}" freshness.window="1h"`,
            `query: down_${k}_extract is down_${k} -> { select: id, tag_${k} }`,
         );
      }
      const dir = path.join(tmp, "origin_down");
      fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(path.join(dir, "m.malloy"), lines.join("\n") + "\n");
      const binder = new ExtractBinder(
         { packageName: "origin_down", packagePath: dir },
         {
            ...env,
            describe: async () => ({ columns: [], notices: [], findings: [] }),
         },
         async (n) => {
            if (n === "credible") return managed;
            throw new Error("connect ECONNREFUSED 127.0.0.1:5432");
         },
      );
      const loads = await scanLoads(binder);
      const definitions = [...loads].filter(
         ([text]) => text.includes("source: down_") && !text.includes("query:"),
      );
      expect(definitions).toHaveLength(EXTRACTS);
      expect(definitions.map(([, count]) => count)).toEqual(
         Array(EXTRACTS).fill(1),
      );
   }, 30_000);

   it("still shares the definitions that translated, when only the describe failed", async () => {
      const lines = [
         "source: shared is pg.table('main.src') extend { dimension: tag is id + 1 }",
      ];
      for (let k = 0; k < EXTRACTS; k++) {
         lines.push(
            `#(extract) into="credible.undescribed_${k}" freshness.window="1h"`,
            `query: undescribed_${k}_extract is shared -> { select: id, tag; where: id > ${k} }`,
         );
      }
      const binder = binderWith(
         "undescribed",
         { "m.malloy": lines.join("\n") + "\n" },
         {
            ...env,
            describe: async () => {
               throw new Error("connect ECONNREFUSED 127.0.0.1:5432");
            },
         },
      );
      const loads = [...(await scanLoads(binder))].filter(([text]) =>
         text.includes("source: shared is"),
      );
      // Once for the describes and once for the scan that records their
      // findings, and no extract's text translated whole.
      expect(loads.map(([, count]) => count)).toEqual([2]);
      expect(loads[0][0]).not.toContain("query:");
   }, 30_000);
});

/** Overwrites what earlier calls left on the stack, which the collector reads as references. */
function overwriteStack(depth: number): number {
   return depth === 0 ? 0 : overwriteStack(depth - 1) + 1;
}

/**
 * Whether `done()` holds after one of many forced collections. One is not
 * enough to show that nothing holds an object: the collector keeps whatever a
 * stale word on the stack happens to name. An object a live one references
 * outlasts them all.
 */
async function collectedUntil(done: () => boolean): Promise<boolean> {
   for (let i = 0; i < 300 && !done(); i++) {
      overwriteStack(2_000);
      Bun.gc(true);
      await new Promise((resolve) => setTimeout(resolve, 5));
   }
   return done();
}

describe("an operation that leaves an async resource running", () => {
   it("keeps none of its translations: the resource keeps its context, which is emptied", async () => {
      // A describe that leaves a timer running, as a connection's keep-alive
      // would: the timer holds the operation's async context for its life.
      let leaked: ReturnType<typeof setInterval> | undefined;
      const { binder } = binderOver("leaked_context", {
         ...env,
         describe: async () => {
            leaked ??= setInterval(() => undefined, 60_000);
            return { columns: [], notices: [], findings: [] };
         },
      });
      // Counted by a registry: reading a WeakRef holds its target again.
      let translations = 0;
      let collected = 0;
      const registry = new FinalizationRegistry<void>(() => collected++);
      const original = Runtime.prototype.loadModel;
      Runtime.prototype.loadModel = function (
         this: Runtime,
         ...args: Parameters<Runtime["loadModel"]>
      ) {
         const model = original.apply(this, args);
         if (String(args[0]).includes("source: spine is")) {
            translations++;
            registry.register(model, undefined);
         }
         return model;
      };
      try {
         binder.adopt(await binder.scan());
         expect(translations).toBeGreaterThan(0);
         await collectedUntil(() => collected === translations);
         expect(collected).toBe(translations);
         // Still running, so its context is still held.
         expect(leaked).toBeDefined();
      } finally {
         Runtime.prototype.loadModel = original;
         clearInterval(leaked);
      }
   }, 120_000);
});

describe("a load's describes of extracts over different origin tables", () => {
   it("overlap their compiles' schema reads, as many as describe at once", async () => {
      // Each compile reads its table's schema from the origin, a round trip:
      // compiles that waited for one another would read them one at a time.
      const TABLES = 6;
      const lines = ["##! experimental.persistence"];
      for (let t = 0; t < TABLES; t++) {
         await origin.runSQL(
            `CREATE OR REPLACE TABLE far_${t} AS SELECT 1::BIGINT AS id`,
         );
         lines.push(`#(extract) into="credible.far_${t}"`);
         lines.push(
            `query: far_${t}_extract is pg.table('main.far_${t}') -> { select: * }`,
         );
      }
      const binder = binderWith(
         "describe_overlap",
         { "m.malloy": lines.join("\n") + "\n" },
         {
            ...env,
            describe: async () => ({ columns: [], notices: [], findings: [] }),
         },
      );
      const read = origin.fetchTableSchema.bind(origin);
      let inFlight = 0;
      let most = 0;
      let overlapped!: () => void;
      const second = new Promise<void>((resolve) => (overlapped = resolve));
      origin.fetchTableSchema = async (...args) => {
         most = Math.max(most, ++inFlight);
         if (inFlight > 1) overlapped();
         try {
            // Held until a second read is in flight, so reads that overlap meet
            // here on any runner; reads made one at a time each wait out the
            // timeout instead.
            await Promise.race([
               second,
               new Promise((resolve) => setTimeout(resolve, 2_000)),
            ]);
            return await read(...args);
         } finally {
            inFlight--;
         }
      };
      try {
         await binder.scan().catch(() => undefined);
      } finally {
         Reflect.deleteProperty(origin, "fetchTableSchema");
      }
      expect(most).toBeGreaterThan(1);
   }, 120_000);

   it("overlap the schema reads of sources named in their definitions, as many as describe at once", async () => {
      // Each extract's definitions name its own source over a table of its
      // own, so the describe pass's translations of them read the tables'
      // schemas: translations made one at a time would read them one at a time.
      const TABLES = 6;
      const lines = ["##! experimental.persistence"];
      for (let t = 0; t < TABLES; t++) {
         await origin.runSQL(
            `CREATE OR REPLACE TABLE near_${t} AS SELECT 1::BIGINT AS id`,
         );
         lines.push(
            `source: near_src_${t} is pg.table('main.near_${t}') extend { dimension: tag_${t} is id + ${t} }`,
         );
         lines.push(`#(extract) into="credible.near_${t}"`);
         lines.push(
            `source: near_${t} is near_src_${t} -> { select: id, tag_${t} }`,
         );
      }
      const binder = binderWith(
         "describe_definitions_overlap",
         { "m.malloy": lines.join("\n") + "\n" },
         {
            ...env,
            describe: async () => ({ columns: [], notices: [], findings: [] }),
         },
      );
      const read = origin.fetchTableSchema.bind(origin);
      let inFlight = 0;
      let most = 0;
      let overlapped!: () => void;
      const second = new Promise<void>((resolve) => (overlapped = resolve));
      origin.fetchTableSchema = async (...args) => {
         most = Math.max(most, ++inFlight);
         if (inFlight > 1) overlapped();
         try {
            await Promise.race([
               second,
               new Promise((resolve) => setTimeout(resolve, 2_000)),
            ]);
            return await read(...args);
         } finally {
            inFlight--;
         }
      };
      try {
         await binder.scan().catch(() => undefined);
      } finally {
         Reflect.deleteProperty(origin, "fetchTableSchema");
      }
      expect(most).toBeGreaterThan(1);
   }, 120_000);
});

describe("an extract query that reads its own target, as a load binds it", () => {
   // Its prediction compiles its query, whose translation asks for the target
   // it predicts: that compile must refuse it, never wait on a translation of
   // the same text that is itself waiting on the prediction.
   const loads = async (binder: ExtractBinder) => {
      const scan = await binder.scan();
      await binder.rerootedFiles(scan);
      return scan;
   };

   /**
    * `text` loaded as a load binds it, with describes and without (a describe
    * pass translates definitions of its own first): each settles, and a read
    * of each of `tables` then reports its query reading its own target.
    */
   const refusesItsCycle = async (
      name: string,
      text: string,
      tables: readonly string[],
   ) => {
      for (const described of [false, true]) {
         const binder = binderWith(
            described ? `${name}_described` : name,
            { "m.malloy": text },
            described
               ? {
                    ...env,
                    describe: async () => ({
                       columns: [],
                       notices: [],
                       findings: [],
                    }),
                 }
               : env,
         );
         const loaded = loads(binder);
         expect([described, await settlesWithin(loaded, 10_000)]).toEqual([
            described,
            true,
         ]);
         const scan = await loaded;
         const bound = (await binder.lookup(
            "credible",
            scan,
         )) as ExtractBoundConnection;
         const { errors } = await bound.fetchSchemaForTables(
            Object.fromEntries(tables.map((t) => [t, t])),
            {},
         );
         for (const t of tables) {
            expect([described, t, String(errors[t])]).toEqual([
               described,
               t,
               expect.stringContaining("reads its own target"),
            ]);
         }
      }
   };

   it("settles and refuses it, directly", async () => {
      await refusesItsCycle(
         "self_read",
         `#(extract) into="credible.loop" freshness.window="1h"
query: loop_extract is credible.table('loop') -> { select: * }
`,
         ["loop"],
      );
   }, 60_000);

   it("settles and refuses it, through another extract that reads it", async () => {
      await refusesItsCycle(
         "mutual_read",
         `#(extract) into="credible.a" freshness.window="1h"
query: a_extract is credible.table('b') -> { select: * }
#(extract) into="credible.b" freshness.window="1h"
query: b_extract is credible.table('a') -> { select: * }
`,
         ["a", "b"],
      );
   }, 60_000);

   it("settles and refuses it, through sources the extracts share their definitions with", async () => {
      // Each target is read in a definition before the query statement, the
      // part extracts share: its prediction must not start that shared
      // translation outside its own set of targets, and the describe pass
      // must leave those definitions to the scan's pass, one set at a time.
      await refusesItsCycle(
         "mutual_read_through_sources",
         `source: sb is credible.table('b')
source: sa is credible.table('a')
#(extract) into="credible.a" freshness.window="1h"
query: a_extract is sb -> { select: * }
#(extract) into="credible.b" freshness.window="1h"
query: b_extract is sa -> { select: * }
`,
         ["a", "b"],
      );
   }, 60_000);
});

describe("an extract whose shared definitions hold the words of a query statement", () => {
   it("is planned with its build query: the text is split only where the query statement was appended", async () => {
      const binder = binderWith("query_words_in_sql", {
         "m.malloy": `source: s is pg.sql("""SELECT 1::BIGINT AS id /*
query: not_a_statement
*/""")
#(extract) into="credible.c" freshness.window="1h"
query: c_extract is s -> { select: * }
`,
      });
      const scan = await binder.scan();
      await binder.rerootedFiles(scan);
      binder.adopt(scan);
      const planned = await binder.planExtracts();
      expect(planned.map((p) => p.table)).toEqual(["c"]);
      expect(planned[0].sql).toContain("SELECT 1::BIGINT AS id");
   }, 30_000);
});

describe("declaring files compiled as written over one shared import", () => {
   /**
    * Extracts on plain sources, each in a file of its own that imports one
    * shared source rooted on a query, which the scan roots each in its file
    * compiled as written and copies as a query.
    */
   function sharedImportBinder(name: string): ExtractBinder {
      const files: Record<string, string> = {
         "shared.malloy": [
            "query: shared_rows is pg.table('main.src') -> { select: id, name }",
            "source: shared_base is shared_rows extend { dimension: tag is concat(name, 'x') }",
            "",
         ].join("\n"),
      };
      for (let k = 0; k < 3; k++) {
         files[`plain_${k}.malloy`] = [
            "##! experimental.persistence",
            'import "shared.malloy"',
            `#(extract) into="credible.plain_${k}"`,
            `source: plain_${k} is shared_base extend { dimension: tag_${k} is concat(tag, '${k}') }`,
            "",
         ].join("\n");
      }
      return binderWith(name, files);
   }

   /** The import's translations kept in, and read from, Malloy's model cache while `fn` runs. */
   async function importCacheUse(fn: () => Promise<unknown>) {
      const use = { kept: 0, reused: 0 };
      const cache = InMemoryModelCache.prototype;
      const { getModel, setModel } = cache;
      cache.setModel = async function (this: InMemoryModelCache, ...args) {
         if (String(args[0]).endsWith("/shared.malloy")) use.kept++;
         return setModel.apply(this, args);
      };
      cache.getModel = async function (this: InMemoryModelCache, ...args) {
         const model = await getModel.apply(this, args);
         if (model && String(args[0]).endsWith("/shared.malloy")) use.reused++;
         return model;
      };
      try {
         await fn();
      } finally {
         cache.setModel = setModel;
         cache.getModel = getModel;
      }
      return use;
   }

   it("translates the import once for the scan's source roots, once for its live queries, and once for the re-root's outputs", async () => {
      const binder = sharedImportBinder("shared_import");
      let scan!: Awaited<ReturnType<ExtractBinder["scan"]>>;
      // The scan roots each plain source in its file compiled as written, and
      // compiles each extract's live query in it.
      const scanned = await importCacheUse(async () => {
         scan = await binder.scan();
      });
      expect(scanned).toEqual({ kept: 2, reused: 4 });
      // The re-root reads each extract's outputs from its file compiled as written.
      const rerooted = await importCacheUse(() => binder.rerootedFiles(scan));
      expect(rerooted).toEqual({ kept: 1, reused: 2 });
   }, 120_000);

   it("checks the budget before compiling each declaring file for its source roots and its live query", async () => {
      /** The turns before each declaring file's compile as written in the scan. */
      const marks = async (name: string) => {
         const binder = sharedImportBinder(name);
         const marked: number[] = [];
         let turns = 0;
         let counting = true;
         const tick = () => {
            turns++;
            if (counting) setImmediate(tick);
         };
         setImmediate(tick);
         const original = Runtime.prototype.loadModel;
         Runtime.prototype.loadModel = function (
            this: Runtime,
            ...args: Parameters<Runtime["loadModel"]>
         ) {
            if (args[0] instanceof URL) marked.push(turns);
            return original.apply(this, args);
         };
         try {
            await binder.scan();
         } finally {
            Runtime.prototype.loadModel = original;
            counting = false;
         }
         return marked;
      };
      const budget = setEventLoopYieldBudgetMsForTesting(0);
      try {
         const yielding = await marks("roots_turns");
         expect(yielding).toHaveLength(6);
         expect(turnBetweenEach(yielding)).toBe(true);
         setEventLoopYieldBudgetMsForTesting(Infinity);
         expect(turnBetweenEach(await marks("roots_no_turns"))).toBe(false);
      } finally {
         setEventLoopYieldBudgetMsForTesting(budget);
      }
   }, 120_000);
});

describe("a declaring file that imports a link leading out of the package", () => {
   it("is not compiled as written through the link: nothing is read from where it leads", async () => {
      // Beside the package, under the spec's own directory, which afterAll removes.
      const outside = fs.mkdtempSync(path.join(tmp, "outside-"));
      fs.writeFileSync(
         path.join(outside, "elsewhere.malloy"),
         "source: elsewhere is pg.table('main.src')\n",
      );
      const name = "linked_out";
      const binder = binderWith(name, {
         "t.malloy": [
            "##! experimental.persistence",
            'import "linked.malloy"',
            "source: base is pg.table('main.src') extend {",
            "  dimension: label is concat(name, 'x')",
            "}",
            '#(extract) into="credible.t"',
            "source: t is base -> { select: id, label }",
            "",
         ].join("\n"),
      });
      // The scan reads no file a link leads out of, so compiling t.malloy as
      // written (for its outputs' notes) is what reaches the link.
      fs.symlinkSync(
         path.join(outside, "elsewhere.malloy"),
         path.join(tmp, name, "linked.malloy"),
      );
      const outputs: unknown[] = [];
      const original: unknown = Reflect.get(binder, "outputsAsWritten");
      if (typeof original !== "function") {
         throw new Error("ExtractBinder has no method outputsAsWritten");
      }
      Reflect.set(
         binder,
         "outputsAsWritten",
         async function (this: unknown, ...args: unknown[]) {
            const result: unknown = await Reflect.apply(original, this, args);
            outputs.push(result);
            return result;
         },
      );
      const scan = await binder.scan();
      await binder.rerootedFiles(scan);
      // Refused like any import that leaves the package: the file is not
      // opened, so the compile as written yields nothing.
      expect(outputs).toEqual([undefined]);
   }, 60_000);
});
