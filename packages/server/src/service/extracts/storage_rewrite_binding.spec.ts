// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A retired `storage=` declaration bound, in process, over a DuckDB origin
 * and a DuckLake destination on local files: it fails the package's load as
 * the route's `-retired-key`. Hand-written `#(extract)` sources not written as a
 * query, bound the same way, are copied as queries.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig, Runtime, type Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { fileURLToPath, pathToFileURL } from "url";
import { errorReason, internalErrorToHttpError } from "../../errors";
import {
   managedSchemas,
   recordConnectionType,
} from "../connections/connection_type";
import { recordManagedScope } from "../connections/types/ducklake_catalog";
import { snapshotsChangingTables } from "../materialization/run/extract_catalog";
import { describeExtractColumns } from "./describe_extract";
import {
   ExtractBinder,
   ExtractBoundConnection,
   ExtractDeclarationError,
   type ExtractEnvironment,
} from "./extract_binding";
import type { ExtractManifestEntry } from "../materialization/domain/extract_resolution";
import { extractTextDigest } from "./extract_scan";
import { generatedTableName } from "./storage_rewrite";
import { extractRefusalWarnings } from "../materialization/package_warnings";

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "storage-rewrite-bind-"));
const lake = path.join(tmp, "data") + "/";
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
/** The destination `storage="lake"` names, over `credible`'s catalog. */
const lakeConfig = {
   name: "lake",
   type: "ducklake",
   ducklakeConnection: {
      catalog,
      storage: { bucketUrl: lake },
      destinationSchema: "extracts",
   },
};

let destination: DuckDBConnection;
let origin: DuckDBConnection;
let managed: Connection;
let bigquery: Connection;
let destinations: MalloyConfig;

const env = (
   connections: object[] = [managedConfig],
   describe: Describe = describing(),
   entriesAtLoad?: readonly ExtractManifestEntry[],
): ExtractEnvironment => ({
   ...(entriesAtLoad ? { entriesAtLoad: Promise.resolve(entriesAtLoad) } : {}),
   environmentName: "e",
   snapshotsChangingTables,
   destinations: () => [lakeConfig as never],
   connections: () => connections as never,
   describe,
   destinationConfig: () => destinations,
});

type Describe = typeof describeExtractColumns;
type Description = Awaited<ReturnType<Describe>>;

/** A describe that finds what `description` says, whatever it is asked. */
const describing =
   (description: Partial<Description> = {}): Describe =>
   async () => ({ columns: [], findings: [], notices: [], ...description });

function packageDir(files: Record<string, string>): string {
   const dir = fs.mkdtempSync(path.join(tmp, "pkg-"));
   for (const [file, text] of Object.entries(files)) {
      fs.writeFileSync(path.join(dir, file), text);
   }
   return dir;
}

function binderFor(
   files: Record<string, string> | string,
   options: {
      describe?: Describe;
      connections?: object[];
      entriesAtLoad?: readonly ExtractManifestEntry[];
      /** The origin cannot be reached: its lookup fails as a refused connection. */
      originDown?: boolean;
      /** The origin connection, in place of the shared one. */
      pg?: Connection;
   } = {},
): ExtractBinder {
   const dir = typeof files === "string" ? files : packageDir(files);
   return new ExtractBinder(
      { packageName: path.basename(dir), packagePath: dir },
      env(options.connections, options.describe, options.entriesAtLoad),
      async (n) => {
         if (n === "credible") return managed;
         if (n === "pg" && options.originDown) {
            throw new Error("connect ECONNREFUSED 127.0.0.1:5432");
         }
         if (n === "pg") return options.pg ?? origin;
         if (n === "bq") return bigquery;
         throw new Error(`no connection ${n}`);
      },
   );
}

/** What `p` rejects with, as text, or undefined. */
const failureOf = (p: Promise<unknown>) =>
   p.then(
      () => undefined,
      (e: unknown) => String(e),
   );

/** The load error `p` rejects with, as its text. */
const loadError = async (p: Promise<unknown>) => {
   const error = await p.then(
      () => undefined,
      (e: unknown) => e,
   );
   expect(error).toBeInstanceOf(ExtractDeclarationError);
   return (error as Error).message;
};

/**
 * The load of `binder`, which succeeds, and each extract it refused alone,
 * as `/status` reports it: `[code, message]`.
 */
const refusedAlone = async (binder: ExtractBinder) => {
   await binder.adopt(await binder.scan());
   const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
   return (await bound.statuses())
      .filter((s) => s.state === "refused")
      .map((s) => [s.finding?.code, s.finding?.message]);
};

/**
 * What a reader of `source` in `file` of package `dir` gets, its files
 * compiled as `binder`'s load compiles them: `answered`, or the error's
 * HTTP status and reason.
 */
const readerAnswer = async (
   binder: ExtractBinder,
   dir: string,
   file: string,
   source: string,
   body = "select: id",
) => {
   const runtime = new Runtime({
      urlReader: {
         readURL: async (url) => {
            const at = fileURLToPath(url);
            return binder.rerootedText(
               path.relative(dir, at),
               fs.readFileSync(at, "utf8"),
            );
         },
      },
      connections: {
         lookupConnection: async (n) =>
            n === "credible" ? (await binder.lookup("credible"))! : origin,
      },
   });
   return runtime
      .loadModel(pathToFileURL(path.join(dir, file)))
      .loadQuery(`run: ${source} -> { ${body} }`)
      .run()
      .then(
         () => "answered",
         (error: Error) => {
            const http = internalErrorToHttpError(error, { log: false });
            // An extract's refusal answers SOURCE_REFUSED, its reason the
            // message's prefix; no detail since 0.26.0.
            expect(http.json).not.toHaveProperty("detail");
            const extract = http.json.extract
               ? /^(EXTRACT_[A-Z_]+):/.exec(http.json.message)?.[1]
               : undefined;
            return `${http.status} ${extract ?? errorReason(error) ?? error.message}`;
         },
      );
};

const ORDERS = `#(materialize) storage="lake" freshness.window="1h"
source: orders is pg.table('main.src_orders_r') -> { select: id, name, amount } extend {
  measure: n is count()
}

source: totals is orders extend { measure: total is amount.sum() }
`;

/** A query-shaped source target. */
const ORDER_ROWS = `#(materialize) storage="lake" freshness.window="1h"
source: order_rows is pg.table('main.src_orders_r') -> { select: id, name, amount }
`;

beforeAll(async () => {
   // Files of their own: in-memory instances are shared in a process, so
   // the attached catalog would outlive this spec.
   destination = new DuckDBConnection(
      "lake_dest",
      path.join(tmp, "lake_dest.duckdb"),
   );
   await destination.runSQL("INSTALL ducklake");
   await destination.runSQL("LOAD ducklake");
   await destination.runSQL(
      `ATTACH 'ducklake:${path.join(tmp, "meta.ducklake")}' AS lake (DATA_PATH '${lake}')`,
   );
   await destination.runSQL("CREATE SCHEMA lake.extracts");
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(() => ({
      lookupConnection: async () => destination,
   }));
   destinations = config;
   origin = new DuckDBConnection("pg", path.join(tmp, "pg.duckdb"));
   await origin.runSQL(
      "CREATE OR REPLACE TABLE src_orders_r AS SELECT 1::BIGINT AS id, 'Acme' AS name, 2.5::DECIMAL(10,2) AS amount, 'a' AS tenant",
   );
   managed = recordConnectionType(
      new DuckDBConnection("credible", path.join(tmp, "credible.duckdb")),
      "ducklake",
      { managed: true, schemas: managedSchemas(), config: managedConfig },
   );
   recordManagedScope(managed, "credible", [`${lake}main/`]);
   bigquery = recordConnectionType(
      {
         name: "bq",
         dialectName: "standardsql",
         getDigest: () => "bq",
         fetchSchemaForTables: async (tables: Record<string, string>) => ({
            schemas: Object.fromEntries(
               Object.entries(tables).map(([k, t]) => [
                  k,
                  {
                     type: "table",
                     name: k,
                     dialect: "standardsql",
                     connection: "bq",
                     tablePath: t,
                     fields: [{ name: "id", type: "number" }],
                  },
               ]),
            ),
            errors: {},
         }),
         fetchSchemaForSQLStruct: async () => ({ error: "no" }),
      } as unknown as Connection,
      "bigquery",
      {
         config: {
            name: "bq",
            type: "bigquery",
            bigqueryConnection: { defaultProjectId: "acme-data" },
         },
      },
   );
});

afterAll(async () => {
   await destination?.close();
   await origin?.close();
   await managed?.close();
   fs.rmSync(tmp, { recursive: true, force: true });
});

describe("a retired storage= declaration, bound", () => {
   it("fails the load as materialize-retired-key, naming the #(extract) to write, and plans nothing for it", async () => {
      const message = await loadError(binderFor({ "m.malloy": ORDERS }).scan());
      expect(message).toContain(
         `m.malloy:2: [materialize-retired-key] #(materialize) storage="lake" on orders is retired: write \`#(extract) into="credible.${generatedTableName("m.malloy", { name: "orders" })}" freshness.window="1h"\` in its place.`,
      );
   });

   it("fails the load as materialize-retired-key with no managed DuckLake connection over its destination's catalog, naming the connection to add", async () => {
      expect(
         await loadError(
            binderFor({ "m.malloy": ORDER_ROWS }, { connections: [] }).scan(),
         ),
      ).toContain(
         `m.malloy:2: [materialize-retired-key] #(materialize) storage="lake" on order_rows is retired: write \`#(extract) into="<the managed DuckLake connection over lake>.`,
      );
   });
});

describe("a hand-written #(extract) source not written as a query, bound", () => {
   it("plans a .sql() root and a source built on a query-rooted name as extracts copied as queries", async () => {
      const binder = binderFor({
         "m.malloy": `#(extract) into="credible.raw_rows"
source: raw_rows is pg.sql("SELECT id, name FROM main.src_orders_r") extend {
  measure: n is count()
}

source: q is pg.table('main.src_orders_r') -> { select: id, name }

#(extract) into="credible.named_rows"
source: named_rows is q extend { dimension: upper_name is upper(name) }
`,
      });
      binder.adopt(await binder.scan());
      const planned = (await binder.planExtracts()).sort((a, b) =>
         a.queryName < b.queryName ? -1 : 1,
      );
      expect(planned.map((p) => [p.queryName, p.refusal?.code])).toEqual([
         ["named_rows", undefined],
         ["raw_rows", undefined],
      ]);
      expect(planned.map((p) => p.columns.map((c) => c.name))).toEqual([
         ["id", "name"],
         ["id", "name"],
      ]);
   });

   it("binds the file as it is on disk, which the load's compile reads, not as copied", async () => {
      const text = `#(extract) into="credible.raw_rows"
source: raw_rows is pg.sql("SELECT id, name FROM main.src_orders_r") extend {
  measure: n is count()
}
`;
      const dir = packageDir({ "m.malloy": text });
      const binder = binderFor(dir);
      binder.adopt(await binder.scan());
      // The compile refuses any text holding an extract note whose digest
      // the load did not bind (package_load_worker.ts).
      expect(await binder.boundFiles()).toEqual([
         { modelPath: "m.malloy", sha256: extractTextDigest(text) },
      ]);
   });

   it("fails the load for a source built on a table-rooted name (extract-not-query)", async () => {
      expect(
         await loadError(
            binderFor({
               "m.malloy": `source: t is pg.table('main.src_orders_r')

#(extract) into="credible.b"
source: b is t extend { dimension: x is 1 }
`,
            }).scan(),
         ),
      ).toContain("m.malloy:4: [extract-not-query] #(extract) on source b");
   });

   it("never fails the load when its origin cannot be reached: copied from its text and refused alone", async () => {
      const binder = binderFor(
         {
            "m.malloy": `source: q is pg.table('main.src_orders_r') -> { select: id }

#(extract) into="credible.b"
source: b is q
`,
         },
         { originDown: true },
      );
      const scan = await binder.scan();
      expect(scan.declarations.map((d) => d.shapeUndecided?.code)).toEqual([
         "extract-origin-unreachable",
      ]);
      const bound = (await binder.lookup(
         "credible",
         scan,
      )) as ExtractBoundConnection;
      // Its address is its text's and its connection's configuration, so the
      // outage is the origin's state: with nothing bound, refused alone.
      expect(
         (await bound.loadVerdicts([])).map((v) => [
            v.finding?.code,
            v.generationBound,
         ]),
      ).toEqual([["extract-origin-unreachable", false]]);
      expect(
         (await bound.statuses()).map((st) => [st.state, st.finding?.code]),
      ).toEqual([["refused", "extract-origin-unreachable"]]);
   });
});

describe("an extract its origin cannot describe, beside one it can", () => {
   it("F-58: compiles a file with one extract its origin cannot describe beside a good one: the good one serves, the other answers 409 EXTRACT_REFUSED in full", async () => {
      const dir = packageDir({
         "m.malloy": `#(extract) into="credible.f58_good"
query: f58_good is pg.table('main.src_orders_r') -> { select: id }

#(extract) into="credible.f58_gone"
query: f58_gone is pg.table('main.f58_no_such_table') -> { select: id }

source: good is f58_good extend { }
source: gone is f58_gone extend { }
`,
      });
      const binder = binderFor(dir, { describe: describeExtractColumns });
      const refused = await refusedAlone(binder);
      expect(refused).toEqual([
         [
            "extract-origin-incompatible",
            expect.stringContaining("pg could not describe f58_gone: "),
         ],
      ]);
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const good = (await bound.statuses()).find(
         (st) => st.target === "credible.f58_good",
      );
      expect(good?.state).toBe("awaiting_build");
      // The file compiles: the good extract's readers reach its copy (not
      // built yet here, so 409 EXTRACT_AWAITING_BUILD, never a compile
      // error), and the refused one's readers answer its refusal in full.
      expect(await readerAnswer(binder, dir, "m.malloy", "good")).toBe(
         "409 EXTRACT_AWAITING_BUILD",
      );
      const error = await failureOf(
         new Runtime({
            urlReader: {
               readURL: async (url) =>
                  binder.rerootedText(
                     path.relative(dir, fileURLToPath(url)),
                     fs.readFileSync(fileURLToPath(url), "utf8"),
                  ),
            },
            connections: {
               lookupConnection: async (n) =>
                  n === "credible"
                     ? (await binder.lookup("credible"))!
                     : origin,
            },
         })
            .loadModel(pathToFileURL(path.join(dir, "m.malloy")))
            .loadQuery("run: gone -> { aggregate: n is count() }")
            .run(),
      );
      expect(error).toContain(
         "extract-origin-incompatible: pg could not describe f58_gone: ",
      );
      expect(error).toContain("f58_no_such_table");
      expect(
         await readerAnswer(
            binder,
            dir,
            "m.malloy",
            "gone",
            "aggregate: n is count()",
         ),
      ).toBe("409 EXTRACT_REFUSED");
      // Planned refused with its finding, so its warning (and its summary
      // row and verdict, which read the plan) name it; the good one builds.
      const planned = await binder.planExtracts();
      expect(planned.map((p) => [p.queryName, p.refusal?.code])).toEqual([
         ["f58_gone", "extract-origin-incompatible"],
         ["f58_good", undefined],
      ]);
      expect(
         extractRefusalWarnings(planned).map((w) => [w.subject, w.reason]),
      ).toEqual([["f58_gone", "extract_origin_incompatible"]]);
   });
});

describe("an extract refused at load, on the package's warnings", () => {
   it("R3-C-03: warns extract-refused once per refused extract, carrying its code and its message naming the column and type", async () => {
      const geography = describing({
         findings: [
            {
               code: "extract-type-unmapped",
               severity: "error",
               location: { column: "geo" },
               message:
                  "r3_geo.geo is GEOGRAPHY on pg; no DuckDB type holds it exactly",
               why: "why",
               fix: [],
            },
         ],
      });
      const binder = binderFor(
         {
            "m.malloy": `#(extract) into="credible.r3_ok"
query: r3_ok is pg.table('main.src_orders_r') -> { select: id }

#(extract) into="credible.r3_geo"
query: r3_geo is pg.table('main.src_orders_r') -> { select: id, geo is name }
`,
         },
         {
            describe: async (connection, query, options) => {
               const name = (
                  options?.target as { queryName: string } | undefined
               )?.queryName;
               return name === "r3_geo"
                  ? geography(connection, query, options)
                  : describing()(connection, query, options);
            },
         },
      );
      await binder.adopt(await binder.scan());
      expect(extractRefusalWarnings(await binder.planExtracts())).toEqual([
         {
            model: "m.malloy",
            subject: "r3_geo",
            code: "extract-refused",
            reason: "extract_type_unmapped",
            severity: "warn",
            message:
               'm.malloy:5: [extract-refused] r3_geo (into="credible.r3_geo") is refused at load: extract-type-unmapped: r3_geo.geo is GEOGRAPHY on pg; no DuckDB type holds it exactly',
         },
      ]);
   });
});

describe("a malformed #(column) note on an extract query's output", () => {
   it("M-13: fails the load with the #(column) check's code and wording, as on a dimension, once per note", async () => {
      const message = await loadError(
         binderFor({
            "m.malloy": `#(extract) into="credible.m13"
query: m13 is pg.table('main.src_orders_r') -> {
  select:
    id
    #(column) compare="bogus"
    name
}

#(extract) into="credible.m13b"
query: m13b is pg.table('main.src_orders_r') -> {
  #(column) compare="nocase"
  select: id, name
}
`,
         }).scan(),
      );
      const lines = message.split("\n").filter((l) => l.includes("column-"));
      expect(lines).toEqual([
         'm.malloy:5: [column-bad-value] #(extract) on m13: `#(column) compare="bogus"`: compare="bogus" is not read; write compare="exact" (origin, nocase, noaccent, pad and icu.<locale> are reserved), or remove the #(column) note',
         'm.malloy:11: [column-bad-value] #(extract) on m13b: `#(column) compare="nocase"`: compare="nocase" is not read; write compare="exact" (origin, nocase, noaccent, pad and icu.<locale> are reserved), or remove the #(column) note',
      ]);
   });

   it("M-13: reports one before a select: *, and one written as a block", async () => {
      const message = await loadError(
         binderFor({
            "m.malloy": `#(extract) into="credible.m13c"
query: m13c is pg.table('main.src_orders_r') -> {
  #(column) compare="bogus"
  select: *
}

#(extract) into="credible.m13d"
query: m13d is pg.table('main.src_orders_r') -> {
  select:
    id
    #|(column)
      compare="bogus"
    |#
    name
}
`,
         }).scan(),
      );
      expect(
         message
            .split("\n")
            .filter((l) => l.includes("column-"))
            .map((l) => l.split(" #(extract)")[0]),
      ).toEqual([
         "m.malloy:3: [column-bad-value]",
         "m.malloy:11: [column-bad-value]",
      ]);
   });
});
