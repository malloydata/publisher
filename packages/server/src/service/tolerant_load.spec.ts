// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A published version's tolerant load (docs/schema-drift.md, sections 4 to
 * 6): text that no longer compiles against its tables refuses the smallest
 * part it can, each refusal a finding, and the rest serves. The tables here
 * are CSV files beside the models, and a model reading a column or a file the
 * CSV does not hold stands in for one whose table changed under it: the
 * compile fails the same way either way.
 */
import { afterEach, describe, expect, it, spyOn } from "bun:test";
import {
   internalErrorToHttpError,
   LoadRefusedError,
   ModelCompilationError,
   RefusedPartError,
} from "../errors";
import {
   duckdbMalloyConfig,
   writeTempPackage,
} from "../test_helpers/temp_package";
import { unrecordedAudit } from "./access_record";
import { QueryPrivileges } from "./model_query_request";
import type { LoadFinding } from "./load_findings";
import type { ColumnRecord } from "./column_record";
import { MODEL_RECOMPILE_FAILED, Package } from "./package";

/** A caller past the gates, who hears a refusal a gate would answer first. */
const PAST_GATES = QueryPrivileges.of({ bypassAuthorize: true });

/**
 * A file refused whole compiled no gate that could be decided, so a caller
 * the gates judge hears the healthy denial's shape (fail closed).
 */
async function deniedWhole(promise: Promise<unknown>, subject: string) {
   const error = await promise.then(
      () => undefined,
      (e: unknown) => e,
   );
   const answer = internalErrorToHttpError(error as Error, { log: false });
   expect([answer.status, answer.json.reason, answer.json.message]).toEqual([
      403,
      "ACCESS_DENIED",
      `Access denied for source "${subject}".`,
   ]);
}
import { PackageLoadPool } from "../package_load/package_load_pool";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";

const cleanups: (() => Promise<void> | void)[] = [];
afterEach(async () => {
   for (const cleanup of cleanups.splice(0)) await cleanup();
});

async function load(
   /** `undefined` leaves a default table out. */
   files: Record<string, string | undefined>,
   options: {
      tolerant?: boolean;
      manifest?: Record<string, unknown>;
      cause?: "origin" | "model_text";
      columnRecord?: ColumnRecord;
   } = {},
): Promise<Package> {
   const { dir, cleanup } = writeTempPackage(
      Object.fromEntries(
         Object.entries({
            "data/t.csv": CSV,
            "data/x.csv": XCSV,
            ...files,
         }).filter((e): e is [string, string] => e[1] !== undefined),
      ),
      {
         name: "pkg",
         ...(options.manifest ? { manifest: options.manifest } : {}),
      },
   );
   const { malloyConfig, duckdb } = duckdbMalloyConfig();
   cleanups.push(async () => {
      await duckdb.close();
      cleanup();
   });
   const pkg = await Package.create("env", "pkg", dir, malloyConfig, false, {
      versionId: "1.0.0",
      ...(options.tolerant === false
         ? {}
         : { tolerant: options.cause ?? ("origin" as const) }),
      ...(options.columnRecord ? { columnRecord: options.columnRecord } : {}),
   });
   cleanups.unshift(() => pkg.releaseConnections());
   return pkg;
}

/**
 * `files` loaded as a published version whose table `data/gone.csv` was lost
 * after `healthy` (the same files over `data/t.csv`) was accepted: its
 * baseline is the healthy load's record, `data/gone.csv` recorded as
 * `data/t.csv` was.
 */
async function loadDrifted(
   files: Record<string, string>,
   healthy: Package,
): Promise<Package> {
   const record = await healthy.getReadColumnRecord();
   const types = { ...record.types };
   for (const [table, columns] of Object.entries(record.types)) {
      if (table.includes("data/t.csv")) {
         types[table.replace("data/t.csv", "data/gone.csv")] = columns;
      }
   }
   // `data/x.csv` drifted too: its `extra` column dropped.
   const pkg = await load(
      { "data/x.csv": CSV, ...files },
      { columnRecord: { types } },
   );
   return pkg;
}

const CSV = "id,name,region\n1,a,x\n2,b,y\n";
/** A table drift tests lose, or drop the `extra` column of. */
const X = "duckdb.table('data/x.csv')";
const XCSV = "id,name,region,extra\n1,a,x,e1\n2,b,y,e2\n";

/**
 * `files` loaded as a version accepted while `data/x.csv` held `extra`,
 * then loaded again after the table drifted: lost (`gone`, the default) or
 * its `extra` column dropped. Its baseline is the accepted load's record.
 */
async function loadLost(
   files: Record<string, string>,
   drift: "gone" | "dropped" = "dropped",
): Promise<Package> {
   const accepted = await load(files);
   const record = await accepted.getReadColumnRecord();
   const drifted = await load(
      { ...files, "data/x.csv": drift === "dropped" ? CSV : undefined },
      { columnRecord: record },
   );
   healthyLoads.set(drifted, accepted);
   return drifted;
}

/** The accepted (undrifted) load behind each {@link loadLost}. */
const healthyLoads = new WeakMap<Package, Package>();

/**
 * `request`'s answer from a drifted load beside the healthy one's: the
 * healthy denial exactly, or 409 where the healthy version answers rows.
 */
async function expectHealthyParity(
   drifted: Package,
   modelPath: string,
   request: Parameters<
      NonNullable<ReturnType<Package["getModel"]>>["runQuery"]
   >[1],
   privileges?: QueryPrivileges,
) {
   const ask = (pkg: Package) =>
      pkg
         .getModel(modelPath)!
         .runQuery(unrecordedAudit(), request, privileges)
         .then(
            () => ({ status: 200 }) as { status: number; json?: unknown },
            (e: unknown) =>
               internalErrorToHttpError(e as Error, { log: false }),
         );
   const expected = await ask(healthyLoads.get(drifted)!);
   const answer = await ask(drifted);
   if (expected.status === 200) expect(answer.status).toBe(409);
   else expect(answer).toEqual(expected);
   return expected.status;
}
const T = "duckdb.table('data/t.csv')";

/** Each finding as `scope code subject`, in order. */
function summary(findings: readonly LoadFinding[]): string[] {
   return findings.map(
      (f) =>
         `${f.scope} ${f.code} ${f.location?.sourceName ?? f.location?.queryName ?? f.location?.file ?? ""}`,
   );
}

async function count(
   pkg: Package,
   modelPath: string,
   source: string,
   privileges?: QueryPrivileges,
) {
   const result = await pkg
      .getModel(modelPath)!
      .runQuery(
         unrecordedAudit(),
         { query: `run: ${source} -> { aggregate: c is count() }` },
         privileges,
      );
   return (result as unknown as { compactResult: { c: number }[] })
      .compactResult[0].c;
}

async function refusal(promise: Promise<unknown>) {
   const error = await promise.then(
      () => undefined,
      (e: unknown) => e,
   );
   expect(error).toBeInstanceOf(RefusedPartError);
   return internalErrorToHttpError(error as Error, { log: false });
}

describe("a tolerant load refuses only what no longer compiles", () => {
   it("refuses the source reading a dropped column and what extends, joins or queries it; the rest serves", async () => {
      const pkg = await loadLost({
         "a.malloy": [
            `source: orders is ${X} extend {`,
            "  dimension: d is extra",
            "}",
            `source: ok is ${T}`,
            "source: dep is orders extend {}",
            `source: joiner is ${T} extend { join_one: o is orders on id = o.id }`,
            "query: q is orders -> { group_by: name }",
            "",
         ].join("\n"),
      });
      // A join to a refused source refuses nothing at load: a query that
      // reads through it is refused when it runs, one that never does
      // answers as the healthy version would.
      expect(summary(pkg.getLoadFindings())).toEqual([
         "source load-compile-failed orders",
         "source load-dependency-refused dep",
         "source load-dependency-refused q",
      ]);
      const [orders, dep, q] = pkg.getLoadFindings();
      expect(orders).toMatchObject({
         cause: "origin",
         severity: "error",
         phase: "load",
         location: {
            file: "a.malloy",
            line: 0,
            character: 8,
            sourceName: "orders",
         },
         detail: {
            connection: "duckdb",
            table: "data/x.csv",
            tableColumn: "extra",
         },
      });
      // Model names only: never the column, its table or the file.
      expect(orders.message).toBe(
         "source orders reads a column its table no longer has",
      );
      expect(dep.detail).toMatchObject({ dependsOn: "orders", via: "extend" });
      expect(await count(pkg, "a.malloy", "joiner")).toBe(2);
      expect(q.detail).toMatchObject({ dependsOn: "orders", via: "query" });
      expect(q.location?.queryName).toBe("q");
      // A dependent's message names only the refused part, never what it reads.
      expect(dep.message).not.toContain("orders");

      expect(await count(pkg, "a.malloy", "ok")).toBe(2);
      const answer = await refusal(count(pkg, "a.malloy", "orders"));
      expect(answer.status).toBe(409);
      expect(answer.json.reason).toBe("SOURCE_REFUSED");
      expect(answer.json.message).toStartWith(
         "SOURCE_REFUSED: source orders in a.malloy cannot answer: it was refused when the package loaded (load-compile-failed, origin): ",
      );
      // The caller's copy carries no operator detail.
      expect(answer.json.loadFinding).toEqual({ ...orders, detail: undefined });
      expect(answer.json.loadFinding).not.toHaveProperty("detail");
      expect((await refusal(count(pkg, "a.malloy", "dep"))).json.reason).toBe(
         "SOURCE_REFUSED",
      );
      // Text that joins a refused source answers as the healthy version
      // would while the plan never reads it, and is refused once it does;
      // never a 400.
      expect(
         await count(
            pkg,
            "a.malloy",
            "ok extend { join_one: o is orders on id = o.id }",
         ),
      ).toBe(2);
      expect(
         (
            await refusal(
               pkg.getModel("a.malloy")!.runQuery(unrecordedAudit(), {
                  query: `run: ok extend { join_one: o is orders on id = o.id } -> { group_by: o.d }`,
               }),
            )
         ).status,
      ).toBe(409);
      expect(
         (
            await refusal(
               pkg.getModel("a.malloy")!.runQuery(unrecordedAudit(), {
                  query: `run: joiner -> { group_by: o.d }`,
               }),
            )
         ).status,
      ).toBe(409);
      // A named query of a refused source is refused by its name.
      expect(
         (
            await refusal(
               pkg.getModel("a.malloy")!.runQuery(unrecordedAudit(), {
                  queryName: "q",
               }),
            )
         ).json.loadFinding?.location?.queryName,
      ).toBe("q");
   });

   it("refuses a source whose table is gone, naming the table only in detail", async () => {
      const pkg = await loadLost(
         {
            "a.malloy": [
               `source: gone is ${X}`,
               `source: ok is ${T}`,
               // Its base named, with nothing of its own a field could place.
               "source: over is gone extend {",
               "  join_one: k is ok on id = k.id",
               "}",
               "",
            ].join("\n"),
         },
         "gone",
      );
      const [gone, over] = pkg.getLoadFindings();
      expect(summary(pkg.getLoadFindings())).toEqual([
         "source load-table-missing gone",
         "source load-dependency-refused over",
      ]);
      expect(over.detail).toMatchObject({ dependsOn: "gone", via: "extend" });
      expect(gone.detail).toMatchObject({
         connection: "duckdb",
         table: "data/x.csv",
      });
      expect(gone.message).not.toContain("x.csv");
      expect((await refusal(count(pkg, "a.malloy", "gone"))).status).toBe(409);
      expect(await count(pkg, "a.malloy", "ok")).toBe(2);
   });

   it("answers a connection gone from the environment from the record: only what reads it is refused", async () => {
      const files = {
         "a.malloy": [
            "source: lost is lake.table('main.x')",
            "source: over_lost is lost extend {}",
            `source: ok is ${T}`,
            "",
         ].join("\n"),
         "data/x.csv": XCSV,
         "data/t.csv": CSV,
      };
      const create = async (withLake: boolean, columnRecord?: ColumnRecord) => {
         const { dir, cleanup } = writeTempPackage(files, { name: "pkg" });
         const duckdb = new DuckDBConnection("duckdb", ":memory:");
         const lake = new DuckDBConnection("lake", ":memory:");
         await lake.runSQL(
            "CREATE OR REPLACE TABLE x AS SELECT 1 AS id, 'a' AS name",
         );
         const connections = new FixedConnectionMap(
            new Map([
               ["duckdb", duckdb],
               ...(withLake ? [["lake", lake] as const] : []),
            ]),
            "duckdb",
         );
         const malloyConfig = new MalloyConfig({ connections: {} });
         malloyConfig.wrapConnections(() => connections);
         cleanups.push(async () => {
            await duckdb.close();
            await lake.close();
            cleanup();
         });
         const pkg = await Package.create(
            "env",
            "pkg",
            dir,
            malloyConfig,
            false,
            {
               versionId: "1.0.0",
               tolerant: "origin",
               ...(columnRecord ? { columnRecord } : {}),
            },
         );
         cleanups.unshift(() => pkg.releaseConnections());
         return pkg;
      };
      const accepted = await create(true);
      const record = await accepted.getReadColumnRecord();
      const pkg = await create(false, record);
      expect(summary(pkg.getLoadFindings())).toEqual([
         "source load-connection-unavailable lost",
         "source load-dependency-refused over_lost",
      ]);
      expect(pkg.getLoadFindings()[0].detail).toMatchObject({
         connection: "lake",
      });
      expect(await count(pkg, "a.malloy", "ok")).toBe(2);
      expect((await refusal(count(pkg, "a.malloy", "lost"))).status).toBe(409);
   });

   it("refuses a source whose connection is lost as load-connection-unavailable; the rest serves", async () => {
      const files = {
         "a.malloy": [`source: lost is ${X}`, `source: ok is ${T}`, ""].join(
            "\n",
         ),
      };
      const accepted = await load(files);
      const record = await accepted.getReadColumnRecord();
      // The warehouse behind `data/x.csv` stops answering.
      const fetch = DuckDBConnection.prototype.fetchSchemaForTables;
      const spy = spyOn(
         DuckDBConnection.prototype,
         "fetchSchemaForTables",
      ).mockImplementation(async function (
         this: DuckDBConnection,
         tables: Record<string, string>,
         options: Parameters<typeof fetch>[1],
      ) {
         const lost = Object.entries(tables).filter(([, t]) =>
            t.includes("x.csv"),
         );
         const rest = Object.fromEntries(
            Object.entries(tables).filter(([, t]) => !t.includes("x.csv")),
         );
         const answered = await fetch.call(this, rest, options);
         return {
            schemas: answered.schemas,
            errors: {
               ...answered.errors,
               ...Object.fromEntries(
                  lost.map(([key]) => [
                     key,
                     "could not connect to server: Connection refused",
                  ]),
               ),
            },
         };
      });
      let pkg: Package;
      try {
         pkg = await load(files, { columnRecord: record });
      } finally {
         spy.mockRestore();
      }
      expect(summary(pkg.getLoadFindings())).toEqual([
         "source load-connection-unavailable lost",
      ]);
      expect(await count(pkg, "a.malloy", "ok")).toBe(2);
      expect((await refusal(count(pkg, "a.malloy", "lost"))).status).toBe(409);
   });

   it("records a table's columns, never a view, and serves a view of a source the drift leaves alone", async () => {
      const pkg = await loadLost({
         "a.malloy": [
            `source: plain is ${X} extend {`,
            "  view: pv is { group_by: name }",
            "}",
            `source: reads is ${X} extend {`,
            "  dimension: d is extra",
            "  view: rv is { group_by: d }",
            "}",
            "",
         ].join("\n"),
      });
      const record = await healthyLoads.get(pkg)!.getReadColumnRecord();
      for (const columns of Object.values(record.types)) {
         expect(Object.values(columns)).not.toContain("turtle");
         expect(Object.keys(columns)).not.toContain("pv");
         expect(Object.keys(columns)).not.toContain("rv");
      }
      expect(summary(pkg.getLoadFindings())).toEqual([
         "source load-compile-failed reads",
      ]);
      const view = (p: Package) =>
         p
            .getModel("a.malloy")!
            .runQuery(unrecordedAudit(), {
               sourceName: "plain",
               queryName: "pv",
            })
            .then(
               (r) =>
                  (r as unknown as { compactResult: unknown[] }).compactResult,
            );
      expect(await view(pkg)).toEqual(await view(healthyLoads.get(pkg)!));
      await expectHealthyParity(pkg, "a.malloy", {
         sourceName: "reads",
         queryName: "rv",
      });
   });

   it("keeps a caller's experimental flag refused as the healthy version does", async () => {
      const pkg = await loadLost({
         "a.malloy": [
            `source: orders is ${X} extend { dimension: d is extra }`,
            `source: ok is ${T}`,
            "",
         ].join("\n"),
      });
      for (const source of ["ok", "orders"]) {
         const status = await expectHealthyParity(pkg, "a.malloy", {
            query: `##! experimental.virtual_source\nrun: ${source} -> { aggregate: c is count() }`,
         });
         expect(status).not.toBe(200);
      }
   });

   it("refuses a plan reading a dropped column no definition reads, directly or through a join; the rest answers as healthy", async () => {
      const pkg = await loadLost({
         "a.malloy": [
            `source: xs is ${X}`,
            `source: ys is ${T} extend { join_one: o is xs on id = o.id }`,
            "",
         ].join("\n"),
      });
      // Nothing the version declares reads `extra`: no definition is refused.
      expect(summary(pkg.getLoadFindings())).toEqual([]);
      for (const query of [
         "run: xs -> { group_by: extra }",
         "run: ys -> { group_by: o.extra }",
         "run: ys -> { group_by: name; where: o.extra = 'e1' }",
      ]) {
         expect(await expectHealthyParity(pkg, "a.malloy", { query })).toBe(
            200,
         );
         const answer = await refusal(
            pkg.getModel("a.malloy")!.runQuery(unrecordedAudit(), { query }),
         );
         expect([answer.status, answer.json.reason]).toEqual([
            409,
            "SOURCE_REFUSED",
         ]);
         expect(answer.json.loadFinding).toMatchObject({
            code: "load-compile-failed",
         });
         expect(answer.json.loadFinding).not.toHaveProperty("detail");
      }
      // A plan that reads none of it answers as healthy.
      for (const query of [
         "run: xs -> { group_by: name }",
         "run: ys -> { aggregate: c is count() }",
         "run: ys -> { group_by: o.name }",
      ]) {
         await pkg.getModel("a.malloy")!.runQuery(unrecordedAudit(), { query });
      }
   });

   it("matches a lost table by its identity, never by a name another table's contains", async () => {
      const pkg = await loadLost(
         {
            "a.malloy": [
               `source: rf is ${X}`,
               "source: n is duckdb.table('data/x.csv.n.csv')",
               `source: plain is ${T} extend { join_one: r is rf on id = r.id }`,
               "",
            ].join("\n"),
            "data/x.csv.n.csv": CSV,
         },
         "gone",
      );
      expect(summary(pkg.getLoadFindings())).toEqual([
         "source load-table-missing rf",
      ]);
      expect(await count(pkg, "a.malloy", "n")).toBe(2);
      expect(await count(pkg, "a.malloy", "plain")).toBe(2);
      const through = await refusal(
         pkg.getModel("a.malloy")!.runQuery(unrecordedAudit(), {
            query: "run: plain -> { group_by: r.name }",
         }),
      );
      expect(through.json.loadFinding?.location?.sourceName).toBe("plain");
   });

   it("keeps every later position true: a refused source's file still points at the text as written", async () => {
      const pkg = await loadLost({
         "a.malloy": [
            "// a comment",
            "#(doc) refused",
            `source: broken is ${X} extend { dimension: d is extra }`,
            "",
            `source: after is ${T} extend {`,
            "  dimension: n is name",
            "}",
            "",
         ].join("\n"),
      });
      expect(summary(pkg.getLoadFindings())).toEqual([
         "source load-compile-failed broken",
      ]);
      // Where the compiler places the definition: its name.
      expect(pkg.getLoadFindings()[0].location).toMatchObject({
         line: 2,
         character: 8,
      });
      const def = pkg.getModel("a.malloy")!.getModelDef()!.contents[
         "after"
      ] as { location?: { range: { start: { line: number } } } };
      expect(def.location?.range.start.line).toBe(4);
   });
});

describe("model-file refusal", () => {
   it("refuses a file whose error is outside any removable statement, and every file that imports it", async () => {
      const pkg = await load({
         "broken.malloy": [
            'import "nowhere.malloy"',
            `source: b is ${T}`,
            "",
         ].join("\n"),
         "reader.malloy": ['import "broken.malloy"', "source: r is b", ""].join(
            "\n",
         ),
         "fine.malloy": `source: f is ${T}\n`,
      });
      expect(summary(pkg.getLoadFindings()).sort()).toEqual([
         "model load-compile-failed broken.malloy",
         "model load-import-refused reader.malloy",
      ]);
      expect(pkg.getLoadFindings()[0].location).toEqual({
         file: "broken.malloy",
      });
      expect(await count(pkg, "fine.malloy", "f")).toBe(2);
      await deniedWhole(count(pkg, "reader.malloy", "r"), "r");
      const answer = await refusal(
         count(pkg, "reader.malloy", "r", PAST_GATES),
      );
      expect(answer.status).toBe(409);
      expect(answer.json.reason).toBe("MODEL_REFUSED");
      expect(answer.json.message).toStartWith(
         "MODEL_REFUSED: reader.malloy in env/pkg cannot answer: it was refused when the package loaded (load-import-refused, origin): ",
      );
   });

   it("keeps a package refused whole for drift loaded, degraded and serving nothing (load-nothing-servable)", async () => {
      const pkg = await load({
         "a.malloy": 'import "nowhere.malloy"\n',
      });
      expect(summary(pkg.getLoadFindings())).toEqual([
         "package load-nothing-servable ",
         "model load-compile-failed a.malloy",
      ]);
      expect(pkg.getLoadFindings()[0].location).toBeUndefined();
      await deniedWhole(count(pkg, "a.malloy", "x"), "x");
      expect(
         (await refusal(count(pkg, "a.malloy", "x", PAST_GATES))).json.reason,
      ).toBe("MODEL_REFUSED");
   });
});

describe("imports and curation", () => {
   it("drops a refused name from a selective import and refuses what reads it", async () => {
      const pkg = await loadLost({
         "base.malloy": [
            `source: orders is ${X} extend { dimension: d is extra }`,
            `source: users is ${T}`,
            "",
         ].join("\n"),
         "reader.malloy": [
            'import { orders, users } from "base.malloy"',
            "source: o2 is orders extend {}",
            "source: u2 is users extend {}",
            "",
         ].join("\n"),
      });
      expect(summary(pkg.getLoadFindings())).toEqual([
         "source load-compile-failed orders",
         "source load-import-refused o2",
      ]);
      expect(pkg.getLoadFindings()[1].detail?.dependsOn).toBe("orders");
      expect(await count(pkg, "reader.malloy", "u2")).toBe(2);
   });

   it("refuses only what reads a refused name an import renames; the importer serves the rest", async () => {
      const pkg = await loadLost({
         "base.malloy": [
            `source: orders is ${X} extend { dimension: d is extra }`,
            `source: users is ${T}`,
            "",
         ].join("\n"),
         "reader.malloy": [
            'import { o is orders, users } from "base.malloy"',
            "source: o2 is o extend {}",
            "source: u2 is users extend {}",
            "",
         ].join("\n"),
      });
      expect(summary(pkg.getLoadFindings())).toEqual([
         "source load-compile-failed orders",
         "source load-import-refused o2",
      ]);
      expect(await count(pkg, "reader.malloy", "u2")).toBe(2);
      expect(await count(pkg, "reader.malloy", "users")).toBe(2);
      for (const source of ["o", "o2"]) {
         expect(
            (await refusal(count(pkg, "reader.malloy", source))).status,
         ).toBe(409);
      }
   });

   it("refuses an export of a refused source: a caller curation lets see it hears 409, not 404", async () => {
      const pkg = await loadLost({
         "orders.malloy": [
            `source: orders is ${X} extend { dimension: d is extra }`,
            `source: users is ${T}`,
            "",
         ].join("\n"),
         "index.malloy": [
            'import "orders.malloy"',
            "export { orders, users }",
            "",
         ].join("\n"),
      });
      expect(summary(pkg.getLoadFindings()).sort()).toEqual([
         "source load-compile-failed orders",
         "source load-import-refused orders",
      ]);
      expect(await count(pkg, "index.malloy", "users")).toBe(2);
      expect(
         (await refusal(count(pkg, "index.malloy", "orders"))).json.reason,
      ).toBe("SOURCE_REFUSED");
      // A file off the surface still answers 404, refused or not.
      const offSurface = await count(pkg, "orders.malloy", "users").catch(
         (e: unknown) => e,
      );
      expect(
         internalErrorToHttpError(offSurface as Error, { log: false }).status,
      ).toBe(404);
   });

   it("never tells a caller of a refused source curation hides: it answers 404 as if it were not there", async () => {
      const pkg = await loadLost({
         "index.malloy": [
            `source: hidden_secret is ${X} extend { dimension: d is extra }`,
            `source: shown is ${T}`,
            "export { shown }",
            "",
         ].join("\n"),
      });
      expect(summary(pkg.getLoadFindings())).toEqual([
         "source load-compile-failed hidden_secret",
      ]);
      expect(await count(pkg, "index.malloy", "shown")).toBe(2);
      const model = pkg.getModel("index.malloy")!;
      for (const request of [
         { query: "run: hidden_secret -> { aggregate: c is count() }" },
         { sourceName: "hidden_secret", queryName: "x" },
         {
            query: "run: shown extend { join_one: h is hidden_secret on id = h.id } -> { aggregate: c is count() }",
         },
      ]) {
         const error = await model
            .runQuery(unrecordedAudit(), request)
            .catch((e: unknown) => e);
         expect(error).not.toBeInstanceOf(RefusedPartError);
         const answer = internalErrorToHttpError(error as Error, {
            log: false,
         });
         expect(answer.json.message).not.toContain("SOURCE_REFUSED");
         expect(answer.json).not.toHaveProperty("finding");
      }
   });

   it("answers 404, not 409, for a refused source in a file off the surface, whatever that file exports", async () => {
      const pkg = await loadLost({
         "orders.malloy": [
            `source: orders is ${X} extend { dimension: d is extra }`,
            `source: users is ${T}`,
            "",
         ].join("\n"),
         "index.malloy": [
            'import "orders.malloy"',
            "export { users }",
            "",
         ].join("\n"),
      });
      const model = pkg.getModel("orders.malloy")!;
      for (const request of [
         { sourceName: "orders", queryName: "x" },
         { query: "run: orders -> { aggregate: c is count() }" },
      ]) {
         const error = await model
            .runQuery(unrecordedAudit(), request)
            .catch((e: unknown) => e);
         const answer = internalErrorToHttpError(error as Error, {
            log: false,
         });
         expect(answer.status).toBe(404);
         expect(answer.json).not.toHaveProperty("finding");
      }
   });

   it("answers a report's own source over an off-surface source the same 404 whether its base is healthy or refused", async () => {
      const files = (broken: boolean) => ({
         "hidden.malloy": `source: hidden is ${X}${broken ? " extend { dimension: d is extra }" : ""}\n`,
         "shown.malloy": `source: shown is ${T}\n`,
         "index.malloy": ['import "shown.malloy"', "export { shown }", ""].join(
            "\n",
         ),
         "r.malloy": [
            '## artifact { layout="grid" title="R" tiles=["mine -> v"] } dashboard { columns=12 }',
            'import "hidden.malloy"',
            "source: mine is hidden extend { view: v is { group_by: name } }",
            "",
         ].join("\n"),
      });
      const answers: unknown[] = [];
      for (const broken of [false, true]) {
         const pkg = await loadLost(files(broken));
         const error = await pkg
            .getModel("r.malloy")!
            .runQuery(unrecordedAudit(), { sourceName: "mine", queryName: "v" })
            .catch((e: unknown) => e);
         const answer = internalErrorToHttpError(error as Error, {
            log: false,
         });
         answers.push([answer.status, answer.json.reason]);
      }
      expect(answers[1]).toEqual(answers[0]);
      expect((answers[0] as unknown[])[0]).toBe(404);
   });

   it("serves nothing when index.malloy is refused for drift (load-curation-refused): degraded, never uncurated", async () => {
      const pkg = await load({
         "orders.malloy": `source: orders is ${T}\n`,
         "index.malloy": [
            'import "nowhere.malloy"',
            "export { orders }",
            "",
         ].join("\n"),
      });
      expect(summary(pkg.getLoadFindings())[0]).toBe(
         "package load-curation-refused ",
      );
      // Every file answers 404, as a package that is not there or a file
      // off its surface: never a row, never which file is refused.
      for (const modelPath of ["orders.malloy", "index.malloy"]) {
         const error = await pkg
            .getModel(modelPath)!
            .runQuery(unrecordedAudit(), {
               query: "run: orders -> { aggregate: c is count() }",
            })
            .catch((e: unknown) => e);
         expect(
            internalErrorToHttpError(error as Error, { log: false }).status,
         ).toBe(404);
         expect(pkg.getModel(modelPath)!.getSources(true) ?? []).toEqual([]);
      }
   });

   it("refuses the version whole when its curation is refused for its own text (model_text, strict)", async () => {
      const error = await load(
         {
            "orders.malloy": `source: orders is ${T}\n`,
            "index.malloy": [
               'import "nowhere.malloy"',
               "export { orders }",
               "",
            ].join("\n"),
         },
         { cause: "model_text" },
      ).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(LoadRefusedError);
      expect(summary((error as LoadRefusedError).findings)[0]).toBe(
         "package load-curation-refused ",
      );
   });

   it("refuses the curation when every name it exports is refused: the package serves nothing, degraded", async () => {
      const pkg = await loadLost({
         "orders.malloy": [
            `source: orders is ${X} extend { dimension: d is extra }`,
            `source: users is ${T}`,
            "",
         ].join("\n"),
         "index.malloy": [
            'import "orders.malloy"',
            "export { orders }",
            "",
         ].join("\n"),
      });
      expect(summary(pkg.getLoadFindings()).sort()).toEqual([
         "package load-curation-refused ",
         "source load-compile-failed orders",
         "source load-import-refused orders",
      ]);
      for (const source of ["orders", "users"]) {
         const error = await count(pkg, "index.malloy", source).catch(
            (e: unknown) => e,
         );
         expect(
            internalErrorToHttpError(error as Error, { log: false }).status,
         ).toBe(404);
      }
   });
});

describe("refusing never widens access", () => {
   const GIVEN = [
      "##! experimental.givens",
      "#(secure)",
      "given: REGIONS :: string[]",
      "",
   ];

   it.each([
      ["#(access_filter)", "#(access_filter) region in $REGIONS"],
      ["#(authorize)", "#(authorize) 'x' in $REGIONS"],
   ])(
      "a %s source over a refused base is refused, never served without its gate",
      async (_kind, gate) => {
         const pkg = await loadLost({
            "a.malloy": [
               ...GIVEN,
               `source: base is ${X} extend { dimension: d is extra }`,
               gate,
               "source: gated is base extend {}",
               gate,
               `source: gated_join is ${T} extend { join_one: b is base on id = b.id }`,
               gate,
               `source: fine is ${T}`,
               "",
            ].join("\n"),
         });
         // A join refuses nothing at load: a query reads through it or not.
         expect(summary(pkg.getLoadFindings())).toEqual([
            "source load-compile-failed base",
            "source load-dependency-refused gated",
         ]);
         // Never a row, whatever the caller passes: the gate is decided as
         // the healthy version decides it, and an admitted caller hears 409.
         const statuses = [];
         for (const givens of [
            undefined,
            { REGIONS: ["x"] },
            { REGIONS: [] },
         ]) {
            for (const query of [
               "run: gated -> { aggregate: c is count() }",
               "run: gated_join -> { group_by: b.d }",
            ]) {
               statuses.push(
                  await expectHealthyParity(pkg, "a.malloy", {
                     query,
                     ...(givens ? { givens } : {}),
                  }),
               );
            }
            // A plan that never reads the join answers as the healthy one.
            const healthyRows = await healthyLoads
               .get(pkg)!
               .getModel("a.malloy")!
               .runQuery(unrecordedAudit(), {
                  query: "run: gated_join -> { aggregate: c is count() }",
                  ...(givens ? { givens } : {}),
               })
               .then(
                  () => 200,
                  (e: unknown) =>
                     internalErrorToHttpError(e as Error, { log: false })
                        .status,
               );
            const driftedRows = await pkg
               .getModel("a.malloy")!
               .runQuery(unrecordedAudit(), {
                  query: "run: gated_join -> { aggregate: c is count() }",
                  ...(givens ? { givens } : {}),
               })
               .then(
                  () => 200,
                  (e: unknown) =>
                     internalErrorToHttpError(e as Error, { log: false })
                        .status,
               );
            expect(driftedRows).toBe(healthyRows);
         }
         expect(statuses).toContain(200);
         const answer = await refusal(
            pkg
               .getModel("a.malloy")!
               .runQuery(
                  unrecordedAudit(),
                  { query: "run: gated -> { aggregate: c is count() }" },
                  QueryPrivileges.of({ bypassAuthorize: true }),
               ),
         );
         expect(answer.status).toBe(409);
         // The surviving gated source keeps its gate.
         const denied = await pkg
            .getModel("a.malloy")!
            .runQuery(unrecordedAudit(), {
               query: "run: fine -> { aggregate: c is count() }",
            })
            .catch((e: unknown) => e);
         expect(
            internalErrorToHttpError(denied as Error, { log: false }).status,
         ).toBe(403);
      },
   );

   it("a #(carries) source over a refused base is refused with it", async () => {
      const pkg = await loadLost({
         "a.malloy": [
            "##! experimental.access_modifiers",
            `source: base is ${X} include {`,
            '  #(classification) "none"',
            "  public: id",
            '  #(classification) "none"',
            "  public: extra",
            "} extend {",
            '  #(classification) "none"',
            "  dimension: d is extra",
            "}",
            '#(carries) ["none"]',
            "source: carried is base extend {}",
            `source: fine is ${T}`,
            "",
         ].join("\n"),
      });
      expect(summary(pkg.getLoadFindings())).toEqual([
         "source load-compile-failed base",
         "source load-dependency-refused carried",
      ]);
      await expectHealthyParity(pkg, "a.malloy", {
         query: "run: carried -> { aggregate: c is count() }",
      });
   });
});

describe("findings", () => {
   it("keep one id across loads", async () => {
      const files = {
         "a.malloy": `source: orders is ${X} extend { dimension: d is extra }\nsource: ok is ${T}\n`,
      };
      const first = (await loadLost(files)).getLoadFindings();
      const second = (await loadLost(files)).getLoadFindings();
      expect(first[0].id).toMatch(/^[0-9a-f]{16}$/);
      expect(second.map((f) => f.id)).toEqual(first.map((f) => f.id));
      expect(second[0].detectedAt).toBeDefined();
   });

   it("include each refused extract's finding as a scope: extract finding, its id keyed by target", async () => {
      const pkg = await load({ "a.malloy": `source: ok is ${T}\n` });
      const spy = spyOn(pkg, "extractStatusesNow").mockReturnValue([
         {
            target: "credible.orders",
            queryName: "orders_extract",
            modelPath: "a.malloy",
            address: "x",
            state: "refused",
            finding: {
               code: "extract-origin-unreachable",
               scope: "extract",
               cause: "connection",
               severity: "error",
               location: {
                  file: "a.malloy",
                  line: 3,
                  queryName: "orders_extract",
               },
               message: "the origin could not be reached",
               why: "it answers once the origin does",
               fix: [],
            },
         } as never,
      ]);
      try {
         const [extract] = pkg.getLoadFindings();
         expect(extract).toMatchObject({
            scope: "extract",
            cause: "connection",
            code: "extract-origin-unreachable",
            location: {
               file: "a.malloy",
               line: 3,
               queryName: "orders_extract",
               target: "credible.orders",
            },
         });
         expect(extract).not.toHaveProperty("fix");
         expect(extract.id).toMatch(/^[0-9a-f]{16}$/);
      } finally {
         spy.mockRestore();
      }
   });

   it("ride the package resource with their detail", async () => {
      const pkg = await loadLost({
         "a.malloy": `source: orders is ${X} extend { dimension: d is extra }\nsource: ok is ${T}\n`,
      });
      expect(pkg.getPackageMetadata().findings).toEqual(pkg.getLoadFindings());
      expect(pkg.getPackageMetadata().findings?.[0].detail).toBeDefined();
   });
});

describe("a strict load", () => {
   it("fails on any file that does not compile, with every file's finding", async () => {
      const error = await load(
         {
            "a.malloy": `source: orders is ${T} extend { dimension: d is nope }\n`,
            "b.malloy": 'import "a.malloy"\nsource: r is orders\n',
            "c.malloy": `source: fine is ${T}\n`,
         },
         { tolerant: false },
      ).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(ModelCompilationError);
      const answer = internalErrorToHttpError(error as Error, { log: false });
      expect(answer.status).toBe(424);
      expect(summary(answer.json.findings ?? []).sort()).toEqual([
         "model load-compile-failed a.malloy",
         "model load-import-refused b.malloy",
      ]);
      expect(answer.json.findings?.[0].cause).toBe("model_text");
   });
});

describe("a stored source whose definition no longer compiles", () => {
   it("is refused with its rollup, never answered from a table, and the rest of its file still plans and serves", async () => {
      const pkg = await loadLost(
         {
            "m.malloy": [
               "##! experimental.persistence",
               '#(materialize) name="gone_summary"',
               `source: gone is ${X} -> {`,
               "  group_by: region",
               "  aggregate: n is count()",
               "}",
               "source: over_gone is gone extend {}",
               '#(materialize) name="kept_summary"',
               `source: kept is ${T} -> {`,
               "  group_by: name",
               "  aggregate: n is count()",
               "}",
               "",
            ].join("\n"),
         },
         "gone",
      );
      expect(summary(pkg.getLoadFindings())).toEqual([
         "source load-table-missing gone",
         "source load-dependency-refused over_gone",
      ]);
      const answer = await refusal(count(pkg, "m.malloy", "gone"));
      expect(answer.status).toBe(409);
      expect(await count(pkg, "m.malloy", "kept")).toBe(2);
      const planned = JSON.stringify(pkg.getBuildPlan());
      expect(planned).not.toContain("gone_summary");
      // The plan a host reads lists it refused, never absent, so the host
      // does not read it as removed and retire its table.
      const served = pkg.getServedBuildPlan();
      const refused = Object.values(served.refusedSources ?? {}).find(
         (r) => r.name === "gone",
      );
      expect(refused).toMatchObject({
         origin: "materialize",
         reason: "load-table-missing",
         modelPath: "m.malloy",
         tier: "database",
      });
      expect(refused?.sourceID).toMatch(/^gone@file:/);
      expect(Object.keys(served.sources)).not.toContain(refused?.sourceID);
      expect(refused?.message).not.toContain("gone.csv");
   });
});

describe("a refused source a gate locks", () => {
   const model = (table: string) =>
      [
         "##! experimental.givens",
         "given: ROLE :: string",
         "#(authorize) $ROLE = 'admin'",
         `source: locked is duckdb.table('${table}') extend {}`,
         "#(authorize) $ROLE = 'admin'",
         `source: gated_base is ${X}`,
         "source: child is gated_base extend { dimension: d is extra }",
         `source: ok is ${T}`,
         "",
      ].join("\n");

   async function answer(
      pkg: Package,
      source: string,
      options: { givens?: Record<string, string>; bypass?: boolean } = {},
   ) {
      const error = await pkg
         .getModel("m.malloy")!
         .runQuery(
            unrecordedAudit(),
            {
               query: `run: ${source} -> { aggregate: c is count() }`,
               ...(options.givens ? { givens: options.givens } : {}),
            },
            options.bypass
               ? QueryPrivileges.of({ bypassAuthorize: true })
               : QueryPrivileges.none,
         )
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      if (error === undefined) return { status: 200 };
      const http = internalErrorToHttpError(error as Error, { log: false });
      return {
         status: http.status,
         reason: http.json.reason,
         message: http.json.message,
      };
   }

   it("answers an unauthorized caller the gate's 403, exactly as for the healthy source; never its refusal", async () => {
      const healthy = await load({ "m.malloy": model("data/t.csv") });
      const drifted = await loadDrifted(
         { "m.malloy": model("data/gone.csv") },
         healthy,
      );
      expect(summary(drifted.getLoadFindings())).toEqual([
         "source load-table-missing locked",
         "source load-compile-failed child",
      ]);
      // Refused on its own gate, and on a gate of a source it is built from.
      for (const source of ["locked", "child"]) {
         const denied = await answer(drifted, source);
         expect(denied.status).toBe(403);
         expect(denied.reason).toBe("ACCESS_DENIED");
         expect(denied.message).not.toContain("refused");
      }
      const unrefused = await answer(healthy, "locked");
      expect(await answer(drifted, "locked")).toEqual(unrefused);
      // Admitted, as the healthy version admits it: past the gates, the
      // refusal answers.
      expect(
         (await answer(healthy, "locked", { givens: { ROLE: "admin" } }))
            .status,
      ).toBe(200);
      expect(
         (await answer(drifted, "locked", { givens: { ROLE: "admin" } }))
            .status,
      ).toBe(409);
      const bypassed = await answer(drifted, "locked", { bypass: true });
      expect([bypassed.status, bypassed.reason]).toEqual([
         409,
         "SOURCE_REFUSED",
      ]);
   });
});

describe("a refused source's lock, wherever the compiler reads it", () => {
   async function unauthorized(
      pkg: Package,
      modelPath: string,
      source: string,
   ) {
      const error = await pkg
         .getModel(modelPath)!
         .runQuery(unrecordedAudit(), {
            query: `run: ${source} -> { aggregate: c is count() }`,
         })
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      if (error === undefined) return { status: 200 };
      const http = internalErrorToHttpError(error as Error, { log: false });
      return {
         status: http.status,
         reason: http.json.reason,
         message: http.json.message,
      };
   }
   const GIVENS = ["##! experimental.givens", "given: ROLE :: string"];

   it("reads a note written after the keyword, on the definition itself", async () => {
      const model = (table: string) =>
         [
            ...GIVENS,
            "source:",
            "  #(authorize) $ROLE = 'admin'",
            `  locked is duckdb.table('${table}') extend {}`,
            `source: ok is ${T}`,
            "",
         ].join("\n");
      const healthy = await load({ "m.malloy": model("data/t.csv") });
      const drifted = await loadDrifted(
         { "m.malloy": model("data/gone.csv") },
         healthy,
      );
      expect(summary(drifted.getLoadFindings())).toEqual([
         "source load-table-missing locked",
      ]);
      const answer = await unauthorized(drifted, "m.malloy", "locked");
      expect(answer.status).toBe(403);
      expect(answer).toEqual(await unauthorized(healthy, "m.malloy", "locked"));
   });

   it("follows a lock on a refused base declared in an imported file", async () => {
      const files = (table: string) => ({
         "b.malloy": [
            ...GIVENS,
            "#(authorize) $ROLE = 'admin'",
            `source: base is duckdb.table('${table}')`,
            `source: b_ok is ${T}`,
            "",
         ].join("\n"),
         "a.malloy": [
            'import "b.malloy"',
            "source: child is base extend {}",
            `source: ok is ${T}`,
            "",
         ].join("\n"),
      });
      const healthy = await load(files("data/t.csv"));
      const drifted = await loadDrifted(files("data/gone.csv"), healthy);
      expect(summary(drifted.getLoadFindings()).sort()).toEqual([
         "source load-import-refused child",
         "source load-table-missing base",
      ]);
      const answer = await unauthorized(drifted, "a.malloy", "child");
      expect(answer.status).toBe(403);
      expect(answer).toEqual(await unauthorized(healthy, "a.malloy", "child"));
      // The refused base itself, reached by name through the importing file.
      const base = await unauthorized(drifted, "a.malloy", "base");
      expect(base.status).toBe(403);
      expect(base).toEqual(await unauthorized(healthy, "a.malloy", "base"));
   });
});

describe("a refused source answers each caller as the healthy one would deny it", () => {
   const GIVENS = ["##! experimental.givens", "given: ROLE :: string"];
   const model = (table: string) =>
      [
         ...GIVENS,
         "#(authorize) $ROLE = 'admin'",
         `source: locked is duckdb.table('${table}') extend {}`,
         "#(access_filter) region = $ROLE",
         `source: filtered is duckdb.table('${table}') extend {}`,
         "source: child is filtered extend {",
         `  join_one: z is ${T} on id = z.id`,
         "}",
         "source: locked_child is locked extend {}",
         "query: q is locked -> { aggregate: c is count() }",
         `source: ok is ${T}`,
         "",
      ].join("\n");

   async function answer(
      pkg: Package,
      request: { source?: string; queryName?: string },
      givens?: Record<string, string>,
   ) {
      const result = await pkg
         .getModel("m.malloy")!
         .runQuery(unrecordedAudit(), {
            ...(request.queryName
               ? { queryName: request.queryName }
               : {
                    query: `run: ${request.source} -> { aggregate: c is count() }`,
                 }),
            ...(givens ? { givens } : {}),
         })
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      if (result === undefined) return { status: 200 };
      const http = internalErrorToHttpError(result as Error, { log: false });
      return {
         status: http.status,
         reason: http.json.reason,
         message: http.json.message,
      };
   }

   const cases: [
      string,
      { source?: string; queryName?: string },
      Record<string, string> | undefined,
   ][] = [
      ["locked, no givens", { source: "locked" }, undefined],
      ["locked, wrong givens", { source: "locked" }, { ROLE: "other" }],
      ["filtered, no givens", { source: "filtered" }, undefined],
      ["inherited filter, no givens", { source: "child" }, undefined],
      ["derived from a locked source", { source: "locked_child" }, undefined],
      ["a named query over a locked source", { queryName: "q" }, undefined],
   ];

   it.each(cases)(
      "denies a caller the healthy source denies, exactly as it does: %s",
      async (_case, request, givens) => {
         const healthy = await load({ "m.malloy": model("data/t.csv") });
         const drifted = await loadDrifted(
            { "m.malloy": model("data/gone.csv") },
            healthy,
         );
         const expected = await answer(healthy, request, givens);
         expect(expected.status).toBe(403);
         expect(await answer(drifted, request, givens)).toEqual(expected);
      },
   );

   it("tells a caller the healthy source serves, a lock's admitted caller included, that it is refused", async () => {
      const healthy = await load({ "m.malloy": model("data/t.csv") });
      const drifted = await loadDrifted(
         { "m.malloy": model("data/gone.csv") },
         healthy,
      );
      for (const [source, givens] of [
         ["filtered", { ROLE: "x" }],
         ["filtered", { ROLE: "nobody" }],
         ["child", { ROLE: "x" }],
      ] as const) {
         expect((await answer(healthy, { source }, givens)).status).toBe(200);
         const refused = await answer(drifted, { source }, givens);
         expect([refused.status, refused.reason]).toEqual([
            409,
            "SOURCE_REFUSED",
         ]);
      }
      // The stand-in decides the lock as the healthy version does: an
      // admitted caller hears that it is refused.
      expect(
         (await answer(healthy, { source: "locked" }, { ROLE: "admin" }))
            .status,
      ).toBe(200);
      expect(
         (await answer(drifted, { source: "locked" }, { ROLE: "admin" }))
            .status,
      ).toBe(409);
   });
});

describe("a refused name resolves as the compiler resolves it for the file queried", () => {
   async function ask(
      pkg: Package,
      modelPath: string,
      source: string,
      givens?: Record<string, unknown>,
   ) {
      const result = await pkg
         .getModel(modelPath)!
         .runQuery(unrecordedAudit(), {
            query: `run: ${source} -> { aggregate: c is count() }`,
            ...(givens ? { givens: givens as never } : {}),
         })
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      if (result === undefined) return { status: 200 };
      const http = internalErrorToHttpError(result as Error, { log: false });
      return {
         status: http.status,
         reason: http.json.reason,
         message: http.json.message,
      };
   }
   const GIVENS = ["##! experimental.givens", "given: ROLE :: string"];

   it("never reaches a refused definition in a file the queried one does not import", async () => {
      const files = (table: string) => ({
         "a.malloy": [`source: orders is ${T}`, ""].join("\n"),
         "d.malloy": [
            ...GIVENS,
            "#(authorize) $ROLE = 'admin'",
            `source: orders is duckdb.table('${table}')`,
            "#(authorize) $ROLE = 'admin'",
            `source: only_d is duckdb.table('${table}')`,
            `source: d_ok is ${T}`,
            "",
         ].join("\n"),
      });
      const healthy = await load(files("data/t.csv"));
      const drifted = await loadDrifted(files("data/gone.csv"), healthy);
      for (const source of ["orders", "only_d"]) {
         const expected = await ask(healthy, "a.malloy", source);
         expect(await ask(drifted, "a.malloy", source)).toEqual(expected);
      }
      expect((await ask(drifted, "a.malloy", "orders")).status).toBe(200);
      expect((await ask(drifted, "a.malloy", "only_d")).status).toBe(400);
   });

   it("follows a lock through every hop of an import and extend chain", async () => {
      const files = (table: string) => ({
         "base.malloy": [
            ...GIVENS,
            "#(authorize) $ROLE = 'admin'",
            `source: fbase is duckdb.table('${table}')`,
            `source: base_ok is ${T}`,
            "",
         ].join("\n"),
         "mid.malloy": [
            'import "base.malloy"',
            "source: fmid is fbase extend {}",
            `source: mid_ok is ${T}`,
            "",
         ].join("\n"),
         "top.malloy": [
            'import "mid.malloy"',
            "source: ftop is fmid extend {}",
            `source: top_ok is ${T}`,
            "",
         ].join("\n"),
      });
      const healthy = await load(files("data/t.csv"));
      const drifted = await loadDrifted(files("data/gone.csv"), healthy);
      for (const givens of [undefined, { ROLE: "x" }]) {
         const expected = await ask(healthy, "top.malloy", "ftop", givens);
         expect(expected.status).toBe(403);
         expect(await ask(drifted, "top.malloy", "ftop", givens)).toEqual(
            expected,
         );
      }
   });

   it("answers a wrong-typed or unknown given as the healthy source does, before the refusal", async () => {
      const model = (table: string) =>
         [
            ...GIVENS,
            "#(access_filter) region = $ROLE",
            `source: filtered is duckdb.table('${table}') extend {}`,
            `source: plain is duckdb.table('${table}')`,
            `source: ok is ${T}`,
            "",
         ].join("\n");
      const healthy = await load({ "m.malloy": model("data/t.csv") });
      const drifted = await loadDrifted(
         { "m.malloy": model("data/gone.csv") },
         healthy,
      );
      for (const [source, givens] of [
         ["filtered", { ROLE: 5 }],
         ["plain", { ROLE: 5 }],
         ["plain", { NOPE: "x" }],
         ["filtered", { NOPE: "x" }],
      ] as const) {
         const expected = await ask(healthy, "m.malloy", source, givens);
         expect(expected.status).not.toBe(200);
         expect(await ask(drifted, "m.malloy", source, givens)).toEqual(
            expected,
         );
      }
   });

   it("refuses the whole file when a base cannot be read and no baseline answers it (fail closed)", async () => {
      const drifted = await load({
         "m.malloy": [
            "source: unreadable is f'x' extend {}",
            `source: ok is ${T}`,
            "",
         ].join("\n"),
      });
      expect(summary(drifted.getLoadFindings())).toEqual([
         "package load-nothing-servable ",
         "model load-compile-failed m.malloy",
      ]);
      for (const source of ["unreadable", "ok"]) {
         await deniedWhole(count(drifted, "m.malloy", source), source);
         expect(
            (await refusal(count(drifted, "m.malloy", source, PAST_GATES))).json
               .reason,
         ).toBe("MODEL_REFUSED");
      }
   });

   it("answers a gate reading a defaulted given as the healthy version does", async () => {
      const model = (table: string) =>
         [
            "##! experimental.givens",
            "given: ROLE :: string is 'x'",
            "#(access_filter) region = $ROLE",
            `source: filtered is duckdb.table('${table}') extend {}`,
            `source: ok is ${T}`,
            "",
         ].join("\n");
      const healthy = await load({ "m.malloy": model("data/t.csv") });
      const drifted = await loadDrifted(
         { "m.malloy": model("data/gone.csv") },
         healthy,
      );
      for (const givens of [undefined, { ROLE: "x" }]) {
         expect(await ask(drifted, "m.malloy", "filtered", givens)).toEqual(
            await ask(healthy, "m.malloy", "filtered", givens),
         );
      }
   });

   it("never re-exports: a name a file reaches only through an import's import is the healthy 400", async () => {
      const files = (table: string) => ({
         "base.malloy": [
            `source: fbase is duckdb.table('${table}')`,
            `source: base_ok is ${T}`,
            "",
         ].join("\n"),
         "mid.malloy": [
            'import "base.malloy"',
            "source: fmid is fbase extend {}",
            "",
         ].join("\n"),
         "top.malloy": [
            'import "mid.malloy"',
            `source: top_ok is ${T}`,
            "",
         ].join("\n"),
      });
      const healthy = await load(files("data/t.csv"));
      const drifted = await loadDrifted(files("data/gone.csv"), healthy);
      const expected = await ask(healthy, "top.malloy", "fbase");
      expect(expected.status).toBe(400);
      expect(await ask(drifted, "top.malloy", "fbase")).toEqual(expected);
   });

   it("answers a malformed timestamp given, a misspelled given and an undefined view as the healthy version does", async () => {
      const model = (table: string) =>
         [
            "##! experimental.givens",
            "given: ROLE :: string",
            "given: AT :: timestamp",
            `source: plain is duckdb.table('${table}') extend {}`,
            `source: ok is ${T}`,
            "",
         ].join("\n");
      const healthy = await load({ "m.malloy": model("data/t.csv") });
      const drifted = await loadDrifted(
         { "m.malloy": model("data/gone.csv") },
         healthy,
      );
      for (const givens of [
         { AT: "not a time" },
         { AT: "2024-01-01T00:00:00Z" },
         { ROLL: "x" },
      ]) {
         const expected = await ask(healthy, "m.malloy", "plain", givens);
         expect(expected.status).toBe(400);
         expect(await ask(drifted, "m.malloy", "plain", givens)).toEqual(
            expected,
         );
      }
      const view = async (pkg: Package) => {
         const error = await pkg
            .getModel("m.malloy")!
            .runQuery(unrecordedAudit(), { query: "run: plain -> nope" })
            .catch((e: unknown) => e);
         const http = internalErrorToHttpError(error as Error, { log: false });
         return [http.status, http.json.message];
      };
      expect(await view(drifted)).toEqual(await view(healthy));
   });

   it("fails closed without a stand-in: a gated refused source answers the healthy denial's 403 body, byte for byte", async () => {
      const model = (table: string) =>
         [
            ...GIVENS,
            "#(authorize) $ROLE = 'admin'",
            `source: locked is duckdb.table('${table}') extend {}`,
            `source: ungated is duckdb.table('${table}') extend {}`,
            `source: ok is ${T}`,
            "query: lq is locked -> { aggregate: c is count() }",
            "",
         ].join("\n");
      const healthy = await load({ "m.malloy": model("data/t.csv") });
      // No recorded baseline: no stand-in can be built.
      const drifted = await load({ "m.malloy": model("data/gone.csv") });
      const denied = async (pkg: Package) => {
         const error = await pkg
            .getModel("m.malloy")!
            .runQuery(unrecordedAudit(), {
               query: "run: locked -> { aggregate: c is count() }",
            })
            .catch((e: unknown) => e);
         return internalErrorToHttpError(error as Error, { log: false });
      };
      const healthyDenial = await denied(healthy);
      expect(healthyDenial.status).toBe(403);
      expect(await denied(drifted)).toEqual(healthyDenial);
      // A named query of it, run by its name: the healthy denial names the
      // source it runs on; with nothing compiled, which source that is
      // cannot be known, so the denial names the query (still a 403, never
      // a row or a refusal).
      const byName = async (pkg: Package) => {
         const error = await pkg
            .getModel("m.malloy")!
            .runQuery(unrecordedAudit(), { queryName: "lq" })
            .catch((e: unknown) => e);
         return internalErrorToHttpError(error as Error, { log: false });
      };
      const healthyNamed = await byName(healthy);
      expect(healthyNamed.status).toBe(403);
      expect(await byName(drifted)).toEqual({
         ...healthyNamed,
         json: {
            ...healthyNamed.json,
            message: 'Access denied for source "lq".',
         },
      });
      // The file is refused whole, so no name in it can be told ungated:
      // each answers a 403, fail closed, never a row.
      const ungated = await ask(drifted, "m.malloy", "ungated");
      expect([ungated.status, ungated.reason]).toEqual([403, "ACCESS_DENIED"]);
      expect(ungated.message).toBe('Access denied for source "ungated".');
   });
});

describe("a rollup on a refused source", () => {
   it("stays in the served plan under the name the plan gives it when its base serves", async () => {
      const model = (table: string) =>
         [
            `source: sales is duckdb.table('${table}') extend {`,
            '  #(rollup) grain=["region"]',
            "  measure: total is count()",
            "}",
            `source: ok is ${T}`,
            "",
         ].join("\n");
      const healthy = await load({ "m.malloy": model("data/t.csv") });
      const planned = Object.values(healthy.getServedBuildPlan().sources)
         .map((p) => (p as { name?: string }).name)
         .filter((n) => n?.includes("__rollup__"));
      expect(planned).toHaveLength(1);
      // Same model text, its table gone: the rollup is listed, refused.
      const drifted = await loadDrifted(
         {
            "m.malloy": model("data/t.csv").replace(
               "data/t.csv",
               "data/gone.csv",
            ),
         },
         healthy,
      );
      expect(summary(drifted.getLoadFindings())).toEqual([
         "source load-table-missing sales",
      ]);
      const refused = Object.values(
         drifted.getServedBuildPlan().refusedSources ?? {},
      ).filter((r) => r.origin === "rollup");
      expect(refused.map((r) => [r.name, r.reason])).toEqual([
         [planned[0]!, "load-table-missing"],
      ]);
      expect(refused[0].sourceID).toEndWith("/m.malloy.preaggregate.malloy");
   });
});

describe("a published version's manifest bind", () => {
   it("refuses a file that stopped compiling instead of keeping its last compiled model (no stale)", async () => {
      const pkg = await load({
         "a.malloy": `source: orders is ${T}\n`,
         "b.malloy": `source: ok is ${T}\n`,
      });
      const before = pkg.getModel("a.malloy");
      // The recompile finds a.malloy's table gone; the bind asks the worker
      // to refuse what no longer compiles.
      const original = PackageLoadPool.prototype.loadPackage;
      let tolerant: unknown;
      const spy = spyOn(
         PackageLoadPool.prototype,
         "loadPackage",
      ).mockImplementation(async function (this: PackageLoadPool, request) {
         tolerant = request.tolerant;
         const outcome = await original.call(this, request);
         return {
            ...outcome,
            models: outcome.models.map((m) =>
               m.modelPath === "a.malloy"
                  ? {
                       modelPath: m.modelPath,
                       modelType: m.modelType,
                       compilationError: { name: "Error", message: "gone" },
                       refused: [
                          {
                             scope: "model" as const,
                             code: "load-table-missing",
                             names: [],
                          },
                       ],
                    }
                  : m,
            ),
         };
      });
      try {
         await pkg.reloadAllModels({});
      } finally {
         spy.mockRestore();
      }
      expect(tolerant).toBeDefined();
      expect(summary(pkg.getLoadFindings())).toEqual([
         "model load-table-missing a.malloy",
      ]);
      expect(pkg.getModel("a.malloy")).not.toBe(before);
      expect(pkg.getKeptModelStaleness()).toBeUndefined();
      expect(
         (pkg.getPackageMetadata().warnings ?? []).filter(
            (w) => w.code === MODEL_RECOMPILE_FAILED,
         ),
      ).toEqual([]);
      expect(await count(pkg, "b.malloy", "ok")).toBe(2);
      await deniedWhole(count(pkg, "a.malloy", "orders"), "orders");
      expect(
         (await refusal(count(pkg, "a.malloy", "orders", PAST_GATES))).json
            .reason,
      ).toBe("MODEL_REFUSED");
   });
});
