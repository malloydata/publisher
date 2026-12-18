// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A retired `storage=` declaration bound as its generated extract, in
 * process, over a DuckDB origin and a DuckLake destination on local files:
 * the extract it is planned as (`generatedFrom`), the text its file compiles
 * as, what its binder infers from the origin's describe, the warning it
 * raises, and each derivation that fails the package's load. The Postgres
 * case, built and read end to end, is
 * tests/integration/extracts/storage_rewrite.integration.spec.ts.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig, Runtime, type Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { fileURLToPath, pathToFileURL } from "url";
import { errorReason, internalErrorToHttpError } from "../../errors";
import { managedSchemas, recordConnectionType } from "../connection_type";
import { recordManagedScope } from "../dialects/ducklake_catalog";
import { snapshotsChangingTables } from "../materialization/run/extract_catalog";
import {
   gateReadsOfSource,
   queryFilterReadsOfQuery,
} from "../materialization/reads/gate_reads";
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
   gateReads: (struct, modelDef) => gateReadsOfSource(struct, modelDef),
   queryFilterReads: (runnable) =>
      queryFilterReadsOfQuery(runnable, new Set(), {
         fromStage: 0,
         namedMeasures: true,
      }),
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

/** An origin that opens, then refuses every read for its login. */
const refusesLogin = (() => {
   const refused = () =>
      Object.assign(new Error('password authentication failed for user "x"'), {
         code: "28P01",
      });
   return {
      name: "pg",
      dialectName: "duckdb",
      getDigest: () => "pg",
      fetchSchemaForTables: async () => {
         throw refused();
      },
      fetchSchemaForSQLStruct: async () => {
         throw refused();
      },
      runSQL: async () => {
         throw refused();
      },
   } as unknown as Connection;
})();

const table = (modelPath: string, name: string) =>
   generatedTableName(modelPath, { name });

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
const ORDER_ROWS = `#@ persist storage="lake" freshness.window="1h"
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

describe("a rewritten storage= declaration, bound", () => {
   it("is planned as a generated extract into the managed connection over its destination's catalog", async () => {
      const binder = binderFor({ "m.malloy": ORDER_ROWS });
      binder.adopt(await binder.scan());
      const [planned] = await binder.planExtracts();
      expect(planned).toMatchObject({
         target: `credible.${table("m.malloy", "order_rows")}`,
         queryName: "order_rows",
         modelPath: "m.malloy",
         destination: { name: "lake", schema: "extracts" },
         originConnection: "pg",
         freshnessWindow: "1h",
         generatedFrom: {
            modelPath: "m.malloy",
            annotation: "persist",
            sourceName: "order_rows",
         },
      });
      expect(planned.address).toMatch(
         new RegExp(
            `^${table("m.malloy", "order_rows").toLowerCase()}__x[0-9a-f]{16}$`,
         ),
      );
      expect(binder.noticeWarnings()).toEqual([
         {
            code: "storage-rewritten",
            modelPath: "m.malloy",
            subject: "order_rows",
            message: `m.malloy:2: [storage-rewritten] order_rows: \`storage="lake"\` is retired: write \`#(extract) into="credible.${table("m.malloy", "order_rows")}" freshness.window="1h"\`. It is served as that extract now, so it never answers live and answers only once its extract is built; on a host that does not build extracts yet it will not answer. This will fail the load in a future release.`,
         },
      ]);
   });

   it("plans a rewritten source's query_metadata onto its extract, and warns for each key it translated or dropped", async () => {
      const binder = binderFor({
         "m.malloy": `#@ persist storage="lake" queryMetadata.team="growth" freshness.fallback="stale_ok"
source: order_rows is pg.table('main.src_orders_r') -> { select: id, name, amount }
`,
      });
      binder.adopt(await binder.scan());
      const [planned] = await binder.planExtracts();
      expect(planned.queryMetadata).toEqual({ team: "growth" });
      expect(
         binder
            .noticeWarnings()
            .filter((w) => w.code === "storage-rewritten-key")
            .map((w) => w.message),
      ).toEqual([
         'm.malloy:1: [storage-rewritten-key] order_rows: on #@ persist storage="lake", freshness.fallback="stale_ok" is dropped: an extract is never answered live, so remove it.',
         'm.malloy:1: [storage-rewritten-key] order_rows: on #@ persist storage="lake", queryMetadata is read as query_metadata, its spelling now, and its labels ride its extract\'s origin reads: write query_metadata.',
      ]);
   });

   it("plans a hand-written #(extract)'s query_metadata onto its extract as it plans a rewritten source's", async () => {
      const planOf = async (text: string) => {
         const binder = binderFor({ "m.malloy": text });
         binder.adopt(await binder.scan());
         const [planned] = await binder.planExtracts();
         return planned.queryMetadata;
      };
      const body = `source: order_rows is pg.table('main.src_orders_r') -> { select: id, name, amount }\n`;
      expect(
         await planOf(
            `#@ persist storage="lake" query_metadata.team="growth"\n${body}`,
         ),
      ).toEqual({ team: "growth" });
      expect(
         await planOf(
            `#(extract) into="credible.order_rows" query_metadata.team="growth"\n${body}`,
         ),
      ).toEqual({ team: "growth" });
   });

   it("fails the load for a key its extract refuses, naming the declaration as its author wrote it, at its line", async () => {
      const message = await loadError(
         binderFor({
            "m.malloy": `source: raw is pg.table('main.src_orders_r')

#(materialize) storage="lake" refresh="incremental" watermark="id" merge_key=["id","name"]
source: order_rows is raw -> { select: id, name, amount }
`,
         }).scan(),
      );
      expect(message).toContain(
         'm.malloy:3: [extract-merge-key-invalid] #(materialize) storage="lake" on order_rows (m.malloy:3): merge_key= names one output column',
      );
      expect(message).not.toContain("#(extract) on");
   });

   it("plans a rewritten source as a generated extract", async () => {
      const binder = binderFor({ "m.malloy": ORDERS });
      binder.adopt(await binder.scan());
      const [planned] = await binder.planExtracts();
      expect(planned).toMatchObject({
         target: `credible.${table("m.malloy", "orders")}`,
         generatedFrom: {
            modelPath: "m.malloy",
            annotation: "materialize",
            sourceName: "orders",
         },
      });
   });

   it("compiles its file's text on disk as the rewritten text, the target re-rooted on its copy", async () => {
      const binder = binderFor({ "m.malloy": ORDERS });
      binder.adopt(await binder.scan());
      const compiled = await binder.rerootedText("m.malloy", ORDERS);
      const lines = compiled.split("\n");
      expect(lines[0]).toBe(
         `#(extract) into="credible.${table("m.malloy", "orders")}" freshness.window="1h"`,
      );
      // Read through a stage that gives its outputs in the order live does.
      expect(lines[1]).toBe(
         `source: orders is credible.table('${table("m.malloy", "orders")}') -> { select: id, name, amount } extend {`,
      );
      expect(lines.length).toBe(ORDERS.split("\n").length);
      expect([...(await binder.rerootedTexts())]).toEqual([
         ["m.malloy", compiled],
      ]);
      // An edit not yet scanned never compiles live.
      await expect(
         binder.rerootedText("m.malloy", ORDERS.replace("1h", "2h")),
      ).rejects.toThrow("is not the text its extracts were bound from");
   });

   it('infers compare="exact" and a numeric cast from its describe, and names them in its warning', async () => {
      const binder = binderFor(
         { "m.malloy": ORDER_ROWS },
         {
            describe: describing({
               columns: ["id", "name", "amount"].map((name) => ({
                  name,
                  originType: "x",
                  strings: [],
               })),
               findings: [
                  {
                     code: "extract-collation-unacknowledged",
                     severity: "error",
                     location: { column: "name" },
                     message: "name compares case-insensitively",
                     why: "why",
                     fix: [],
                  },
                  {
                     code: "extract-numeric-unconstrained",
                     severity: "error",
                     location: { column: "amount" },
                     message: "amount is numeric",
                     why: "why",
                     fix: [
                        {
                           requiresConfirmation: true,
                           edits: [
                              {
                                 kind: "set_query_column",
                                 column: "amount",
                                 expression: 'amount::"DECIMAL(38,9)"',
                              },
                           ],
                        },
                     ],
                  },
               ],
            }),
         },
      );
      const scan = await binder.scan();
      binder.adopt(scan);
      const [d] = scan.declarations;
      expect(d.exactCompare).toEqual(["name"]);
      // The cast is in what it builds, never in the text its address hashes.
      expect(d.queryText).toBe(
         "__publisher_extract_query is pg . table ( 'main.src_orders_r' ) -> { select: id , name , amount }",
      );
      expect(d.compileText.split("\n").pop()).toBe(
         `query: __publisher_extract_query is (pg . table ( 'main.src_orders_r' ) -> { select: id , name , amount }) -> { select: id, name, amount is amount::"DECIMAL(38,9)" }`,
      );
      const [planned] = await binder.planExtracts();
      expect(planned.exactCompare).toEqual(["name"]);
      expect(planned.sql).toContain("DECIMAL(38,9)");
      expect(binder.noticeWarnings()[0].message).toBe(
         [
            `m.malloy:2: [storage-rewritten] order_rows: \`storage="lake"\` is retired: write \`#(extract) into="credible.${table("m.malloy", "order_rows")}" freshness.window="1h"\`. It is served as that extract now, so it never answers live and answers only once its extract is built; on a host that does not build extracts yet it will not answer. This will fail the load in a future release.`,
            'compare="exact" is inferred on name: each compares case-insensitively at the origin, or its comparison could not be read, and the copy compares it exactly.',
            "amount is cast to DECIMAL(38,9): the origin gives it no fixed scale.",
         ].join(" "),
      );
   });

   it("fails the load when its describe refuses it for its text", async () => {
      const message = await loadError(
         binderFor(
            { "m.malloy": ORDERS },
            {
               describe: describing({
                  findings: [
                     {
                        code: "extract-origin-unsupported",
                        severity: "error",
                        location: {},
                        message:
                           "pg is a duckdb connection, which an extract cannot read from",
                        why: "why",
                        fix: [],
                     },
                  ],
               }),
            },
         ).scan(),
      );
      expect(message).toContain(
         "m.malloy:2: [extract-origin-unsupported] pg is a duckdb connection, which an extract cannot read from: change orders's own query, or drop storage= from it",
      );
   });

   it("refuses the extract alone for a finding of the origin's state, reachable or not, unless a generation is bound at its address", async () => {
      const unreachable = describing({
         findings: [
            {
               code: "extract-origin-unreachable",
               severity: "error",
               location: {},
               message: "pg could not describe orders: down",
               why: "why",
               fix: [],
            },
         ],
      });
      expect(
         await refusedAlone(
            binderFor(
               { "m.malloy": ORDERS },
               {
                  describe: describing({
                     findings: [
                        {
                           code: "extract-origin-incompatible",
                           severity: "error",
                           location: {},
                           message: "pg could not describe orders: no table",
                           why: "why",
                           fix: [],
                        },
                     ],
                  }),
               },
            ),
         ),
      ).toEqual([
         [
            "extract-origin-incompatible",
            "pg could not describe orders: no table",
         ],
      ]);
      // An unreachable origin never fails the load: with nothing bound, the
      // extract is refused alone.
      const alone = binderFor(
         { "m.malloy": ORDERS },
         { describe: unreachable },
      );
      const aloneScan = await alone.scan();
      const verdicts = await (
         (await alone.lookup("credible", aloneScan)) as ExtractBoundConnection
      ).loadVerdicts([]);
      expect(
         verdicts.map((v) => [
            v.declaration.rewrite?.originFinding?.code,
            v.generationBound,
         ]),
      ).toEqual([["extract-origin-unreachable", false]]);
      // The same package, with its generation bound: it keeps serving.
      const dir = packageDir({ "m.malloy": ORDERS });
      const healthy = binderFor(dir);
      const bound = (await healthy.lookup(
         "credible",
         await healthy.scan(),
      )) as ExtractBoundConnection;
      const address = [...bound.addresses][0];
      const target = `credible.${table("m.malloy", "orders")}`;
      const binder = binderFor(dir, { describe: unreachable });
      const entries: ExtractManifestEntry[] = [
         {
            physicalTableName: `${address}__g1`,
            destination: "lake",
            dataAsOf: new Date().toISOString(),
            generation: 1,
            extract: { target, address, snapshot: 1 },
         },
      ];
      binder.setManifestEntries(() => entries);
      const scan = await binder.scan();
      expect(scan.declarations[0].rewrite?.originFinding).toEqual({
         code: "extract-origin-unreachable",
         message: "pg could not describe orders: down",
         why: "why",
      });
      // A fresh load (a restart), before its package sets the bound
      // entries: the manifest it will bind is weighed instead.
      const restarted = binderFor(dir, {
         describe: unreachable,
         entriesAtLoad: entries,
      });
      expect(
         (await restarted.scan()).declarations[0].rewrite?.originFinding?.code,
      ).toBe("extract-origin-unreachable");
   });

   it("fails the load when more than one managed connection is over its destination's catalog, and none has its name", async () => {
      expect(
         await loadError(
            binderFor(
               { "m.malloy": ORDERS },
               {
                  connections: [
                     managedConfig,
                     { ...managedConfig, name: "credible2" },
                  ],
               },
            ).scan(),
         ),
      ).toContain(
         "m.malloy:2: [extract-destination-unconfigured] lake has more than one managed DuckLake connection or storage destination over its catalog (connections credible, credible2; destinations lake): name the managed connection to extract into lake",
      );
      // One of the destination's name is chosen.
      const named = binderFor(
         { "m.malloy": ORDERS },
         {
            connections: [managedConfig, { ...managedConfig, name: "lake" }],
         },
      );
      expect((await failureOf(named.scan())) ?? "").not.toContain(
         "more than one",
      );
   });

   it("refuses the extract alone when an access gate reads a column it would infer exact", async () => {
      const refused = await refusedAlone(
         binderFor(
            {
               "m.malloy": `#(access_filter) tenant = 'a'
#(materialize) storage="lake"
source: orders is pg.table('main.src_orders_r') -> { select: id, tenant }
`,
            },
            {
               describe: describing({
                  findings: [
                     {
                        code: "extract-collation-unacknowledged",
                        severity: "error",
                        location: { column: "tenant" },
                        message: "tenant compares case-insensitively",
                        why: "why",
                        fix: [],
                     },
                  ],
               }),
            },
         ),
      );
      expect(refused).toEqual([
         [
            "extract-collation-unacknowledged",
            expect.stringContaining(
               "orders's access gate, or one on a source that reads it, reads tenant",
            ),
         ],
      ]);
   });

   it("refuses the extract alone when a source that reads the target gates, or filters by a given, a column it would infer exact", async () => {
      const tenantCi = describing({
         findings: [
            {
               code: "extract-collation-unacknowledged",
               severity: "error",
               location: { column: "tenant" },
               message: "tenant compares case-insensitively",
               why: "why",
               fix: [],
            },
         ],
      });
      for (const [label, text] of [
         [
            "a gate on a source built on it",
            `#(materialize) storage="lake"
source: orders is pg.table('main.src_orders_r') -> { select: id, tenant }

#(access_filter) tenant != 'blocked'
source: guarded is orders extend { }
`,
         ],
         [
            "a given-reading where: on a source built on it",
            `##! experimental.givens
given: T :: string is 'a'
#(materialize) storage="lake"
source: orders is pg.table('main.src_orders_r') -> { select: id, tenant }

source: guarded is orders extend { where: tenant = $T }
`,
         ],
         [
            "a gate on a dimension a source built on it computes from the column",
            `#(materialize) storage="lake"
source: orders is pg.table('main.src_orders_r') -> { select: id, tenant }

#(access_filter) t != 'blocked'
source: guarded is orders extend { dimension: t is tenant }
`,
         ],
         [
            "a gate on a rename of the column, in a source built on it",
            `#(materialize) storage="lake"
source: orders is pg.table('main.src_orders_r') -> { select: id, tenant }

#(access_filter) t != 'blocked'
source: guarded is orders extend { rename: t is tenant }
`,
         ],
         [
            "a where: through a dimension that reads a given, with no given in the where",
            `##! experimental.givens
given: T :: string is 'a'
#(materialize) storage="lake"
source: orders is pg.table('main.src_orders_r') -> { select: id, tenant }

source: guarded is orders extend {
  dimension: mine is tenant = $T
  where: mine
}
`,
         ],
         [
            "a gate on the target's own dimension over the column",
            `#(access_filter) t = 'a'
#(materialize) storage="lake"
source: orders is pg.table('main.src_orders_r') -> { select: id, tenant } extend { dimension: t is tenant }
`,
         ],
         [
            "a model-level gate",
            `##(access_filter) tenant != 'blocked'
#(materialize) storage="lake"
source: orders is pg.table('main.src_orders_r') -> { select: id, tenant }
`,
         ],
         [
            "a given-reading where: in a named query over a reader in another file",
            `#(materialize) storage="lake"
source: orders is pg.table('main.src_orders_r') -> { select: id, tenant }
`,
         ],
         [
            "a named query's where: through a dimension of a source built on it",
            `##! experimental.givens
given: T :: string is 'a'
#(materialize) storage="lake"
source: orders is pg.table('main.src_orders_r') -> { select: id, tenant }

source: g is orders extend { dimension: t is tenant }
query: q is g -> { where: t != $T; select: id }
`,
         ],
         [
            "a gate in a notebook cell, which the scan does not read",
            `#(materialize) storage="lake"
source: orders is pg.table('main.src_orders_r') -> { select: id, tenant }
`,
         ],
         [
            "a gate on a source two imports away",
            `#(materialize) storage="lake"
source: orders is pg.table('main.src_orders_r') -> { select: id, tenant }
`,
         ],
      ] as const) {
         const files: Record<string, string> = { "m.malloy": text };
         if (label.includes("notebook")) {
            files["n.malloynb"] = `>>>malloy
import "m.malloy"
#(access_filter) t != 'blocked'
source: nb is orders extend { dimension: t is tenant }
`;
         }
         if (label.includes("two imports")) {
            files["r1.malloy"] = `import "m.malloy"
source: mid is orders extend { }
`;
            files["r2.malloy"] = `import "r1.malloy"
#(access_filter) tenant != 'blocked'
source: top is mid extend { }
`;
         }
         if (label.includes("another file")) {
            files["r.malloy"] = `##! experimental.givens
given: T :: string is 'a'
import "m.malloy"
source: mid is orders extend { }
query: mine is mid -> { where: tenant = $T; select: id }
`;
         }
         const dir = packageDir(files);
         const binder = binderFor(dir, { describe: tenantCi });
         const refused = await refusedAlone(binder);
         // The gated reader, or the target where the gate is its own.
         const [file, reader] = text.includes("source: guarded")
            ? ["m.malloy", "guarded"]
            : label.includes("two imports")
              ? ["r2.malloy", "top"]
              : ["m.malloy", "orders"];
         expect([label, await readerAnswer(binder, dir, file, reader)]).toEqual(
            [label, "409 EXTRACT_REFUSED"],
         );
         expect([label, refused]).toEqual([
            label,
            [
               [
                  "extract-collation-unacknowledged",
                  expect.stringContaining(
                     label.includes("notebook")
                        ? "orders's access gates, or those of a source that reads it, cannot be resolved to the columns they read, and tenant may be one of them"
                        : "orders's access gate, or one on a source that reads it, reads tenant",
                  ),
               ],
            ],
         ]);
      }
   });

   it("refuses a source over a head alone, on the origin's state, never the author's, when its origin cannot be reached", async () => {
      const binder = binderFor(
         {
            "m.malloy": `source: activity is pg.table('main.src_orders_r') -> { select: id, tenant }

#(materialize) storage="lake"
source: report is activity extend { }
`,
         },
         { originDown: true },
      );
      const scan = await binder.scan();
      const finding = scan.declarations[0].rewrite?.originFinding;
      expect(finding?.code).toBe("extract-origin-unreachable");
      expect(finding?.message).toContain("ECONNREFUSED");
      expect(finding?.message).not.toContain("does not compile");
      expect(
         (
            await (
               (await binder.lookup("credible", scan)) as ExtractBoundConnection
            ).loadVerdicts([])
         ).map((v) => v.generationBound),
      ).toEqual([false]);
   });

   it("decides a .table()-rooted source from its text while its origin cannot be reached: not a query, the load fails", async () => {
      expect(
         await loadError(
            binderFor(
               {
                  "m.malloy": `#(materialize) storage="lake"
source: t is pg.table('main.src_orders_r') extend { measure: n is count() }
`,
               },
               { originDown: true },
            ).scan(),
         ),
      ).toContain(
         `m.malloy:2: [extract-not-query] t's storage="lake" is retired, and t is not a query`,
      );
   });

   it("refuses alone, as unreachable, a schema read whose driver said nothing", async () => {
      // node-pg's AggregateError on localhost: an empty message, its codes
      // dropped by the time the compile reports it.
      const silent = new Proxy(origin, {
         get(target, prop) {
            if (prop === "fetchSchemaForTables") {
               return async (tables: Record<string, string>) => ({
                  schemas: {},
                  errors: Object.fromEntries(
                     Object.entries(tables).map(([key, path]) => [
                        key,
                        `Error fetching schema for ${path}: `,
                     ]),
                  ),
               });
            }
            const value = Reflect.get(target, prop, target) as unknown;
            return typeof value === "function" ? value.bind(target) : value;
         },
      });
      const scan = await binderFor(
         {
            "m.malloy": `source: activity is pg.table('main.src_orders_r') -> { select: id }

#(materialize) storage="lake"
source: report is activity extend { }
`,
         },
         { pg: silent },
      ).scan();
      expect(scan.declarations[0].rewrite?.originFinding?.code).toBe(
         "extract-origin-unreachable",
      );
   });

   it("tells an unreachable origin by the transient verdict, never by a word in a message: a missing table named timeout_events and a login its reads refuse are incompatible, never unreachable", async () => {
      expect(
         await refusedAlone(
            binderFor({
               "m.malloy": `source: activity is pg.table('main.timeout_events') -> { select: id }

#(materialize) storage="lake"
source: report is activity extend { }
`,
            }),
         ),
      ).toEqual([["extract-origin-incompatible", expect.any(String)]]);
      expect(
         await refusedAlone(
            binderFor(
               {
                  "m.malloy": `source: activity is pg.table('main.src_orders_r') -> { select: id }

#(materialize) storage="lake"
source: report is activity extend { }
`,
               },
               {
                  // Opened, then refused at its first read: the origin
                  // answered, so it is not unreachable.
                  pg: refusesLogin,
               },
            ),
         ),
      ).toEqual([["extract-origin-incompatible", expect.any(String)]]);
   });

   it("refuses alone a head that reads a table its origin does not hold, and reports an author's error beside it", async () => {
      const [[code, message]] = await refusedAlone(
         binderFor({
            "m.malloy": `source: activity is pg.table('main.src_typo') -> { select: id, tenant }

#(materialize) storage="lake"
source: report is activity extend { dimension: oops is no_such_field }
`,
         }),
      );
      expect(code).toBe("extract-origin-incompatible");
      expect(message).toContain("src_typo");
      expect(message).toContain("no_such_field");
   });

   it("holds its bound generation on a restart while its origin answers no read or cannot be looked up, standalone and hosted", async () => {
      const dir = packageDir({ "m.malloy": ORDERS });
      const healthy = binderFor(dir);
      const address = [
         ...(
            (await healthy.lookup(
               "credible",
               await healthy.scan(),
            )) as ExtractBoundConnection
         ).addresses,
      ][0];
      const target = `credible.${table("m.malloy", "orders")}`;
      const entries: ExtractManifestEntry[] = [
         {
            physicalTableName: `${address}__g1`,
            destination: "lake",
            dataAsOf: new Date().toISOString(),
            generation: 1,
            extract: { target, address, snapshot: 1 },
         },
      ];
      /** Configured, and every read of it refused, as a server that is down refuses it. */
      const down = (): never => {
         throw new Error("connect ECONNREFUSED 127.0.0.1:5432");
      };
      const answersNoRead = {
         name: "pg",
         dialectName: "duckdb",
         getDigest: () => "pg",
         fetchSchemaForTables: async () => down(),
         fetchSchemaForSQLStruct: async () => down(),
         runSQL: async () => down(),
      } as unknown as Connection;
      const verdictOf = async (
         mode: "standalone" | "hosted",
         origin: { pg: Connection } | { originDown: true },
      ) => {
         const binder = binderFor(dir, {
            describe: describeExtractColumns,
            ...origin,
            ...(mode === "standalone" ? { entriesAtLoad: entries } : {}),
         });
         if (mode === "hosted") binder.setManifestEntries(() => entries);
         const scan = await binder.scan();
         const bound = (await binder.lookup(
            "credible",
            scan,
         )) as ExtractBoundConnection;
         return (await bound.loadVerdicts(entries)).map((v) => [
            v.finding?.code,
            v.generationBound,
         ]);
      };
      for (const mode of ["standalone", "hosted"] as const) {
         expect([mode, await verdictOf(mode, { pg: answersNoRead })]).toEqual([
            mode,
            [["extract-origin-unreachable", true]],
         ]);
         // Its address comes from the connection's configuration, so a
         // lookup that fails (an outage) leaves it the same address.
         expect([mode, await verdictOf(mode, { originDown: true })]).toEqual([
            mode,
            [["extract-origin-unreachable", true]],
         ]);
      }
   });

   it("keeps serving a bound generation of a source over a head, on a restart after its origin lost the table it reads", async () => {
      // Connections of their own over the origin's file: each reads its
      // catalog afresh, as a restarted server does.
      const fresh = () =>
         new DuckDBConnection("pg", path.join(tmp, "pg.duckdb"));
      const before = fresh();
      await before.runSQL(
         "CREATE OR REPLACE TABLE src_gone AS SELECT 1::BIGINT AS id, 'a' AS tenant",
      );
      const dir = packageDir({
         "m.malloy": `source: activity is pg.table('main.src_gone') -> { select: id, tenant }

#(materialize) storage="lake"
source: report is activity extend { }
`,
      });
      const healthy = binderFor(dir, { pg: before });
      const bound = (await healthy.lookup(
         "credible",
         await healthy.scan(),
      )) as ExtractBoundConnection;
      const address = [...bound.addresses][0];
      const target = `credible.${table("m.malloy", "report")}`;
      await before.runSQL("DROP TABLE src_gone");
      expect(
         (await refusedAlone(binderFor(dir, { pg: fresh() }))).map(
            ([code]) => code,
         ),
      ).toEqual(["extract-origin-incompatible"]);
      const restarted = binderFor(dir, {
         pg: fresh(),
         entriesAtLoad: [
            {
               physicalTableName: `${address}__g1`,
               destination: "lake",
               dataAsOf: new Date().toISOString(),
               generation: 1,
               extract: { target, address, snapshot: 1 },
            },
         ],
      });
      const scan = await restarted.scan();
      expect(scan.declarations[0].rewrite?.originFinding?.code).toBe(
         "extract-origin-incompatible",
      );
      expect([
         ...(
            (await restarted.lookup("credible", scan)) as ExtractBoundConnection
         ).addresses,
      ]).toEqual([address]);
   });

   it("fails the load when a target written as a query selects a classified field, which its copy cannot carry", async () => {
      for (const [label, text, line, name] of [
         [
            "a named query",
            `source: patients is pg.table('main.src_orders_r') -> { select: id, name, tenant } extend {
  #(classification) "phi.direct_identifier"
  dimension: full_name is name
}

#@ persist storage="lake"
source: report is patients -> { select: id, full_name }
`,
            7,
            "report",
         ],
         [
            "a rename of the classified field",
            `source: patients is pg.table('main.src_orders_r') -> { select: id, name, tenant } extend {
  #(classification) "phi.direct_identifier"
  dimension: full_name is name
}

#@ persist storage="lake"
source: report is patients -> { select: id, nm is full_name }
`,
            7,
            "report",
         ],
         [
            "a classified field read through a join, renamed",
            `source: patients is pg.table('main.src_orders_r') -> { select: id, name, tenant } extend {
  #(classification) "phi.direct_identifier"
  dimension: full_name is name
}
source: visits is pg.table('main.src_orders_r') -> { select: id } extend { join_one: p is patients on id = p.id }

#@ persist storage="lake"
source: report is visits -> { select: id, nm is p.full_name }
`,
            8,
            "report",
         ],
         [
            "an expression over the classified field",
            `source: patients is pg.table('main.src_orders_r') -> { select: id, name, tenant } extend {
  #(classification) "phi.direct_identifier"
  dimension: full_name is name
}

#@ persist storage="lake"
source: report is patients -> { select: id, up is upper(full_name) }
`,
            7,
            "report",
         ],
         [
            "a source written as a query",
            `source: patients is pg.table('main.src_orders_r') -> { select: id, name, tenant } extend {
  #(classification) "phi.direct_identifier"
  dimension: full_name is name
}

#(materialize) storage="lake"
source: report is patients -> { select: * } extend { dimension: twice is id * 2 }
`,
            7,
            "report",
         ],
      ] as const) {
         const message = await loadError(
            binderFor({ "m.malloy": text }).scan(),
         );
         expect([label, message]).toEqual([
            label,
            expect.stringContaining(
               `m.malloy:${line}: [extract-invalid] ${name}'s storage="lake" is retired, and its copy cannot carry the #(classification) of ${label.includes("join") ? "p.full_name" : "full_name"}: a copy holds columns only, so drop storage=`,
            ),
         ]);
      }
   });

   it("holds a bound generation while its origin cannot be read only while its text, notes included, is what that generation was decided from", async () => {
      const fresh = () =>
         new DuckDBConnection("pg", path.join(tmp, "pg.duckdb"));
      const before = fresh();
      await before.runSQL(
         "CREATE OR REPLACE TABLE src_gone5 AS SELECT 1::BIGINT AS id, 'a' AS tenant, 'n' AS name",
      );
      const text = (headNote = "", targetNote = "", carries = "") =>
         `${carries}source: activity is pg.table('main.src_gone5') -> { select: id, tenant, name } extend {
  ${headNote}
  dimension: full_name is name
}

${targetNote}
#(materialize) storage="lake"
source: report is activity extend { }
`;
      const dir = packageDir({ "m.malloy": text() });
      const healthy = binderFor(dir, { pg: before });
      const decided = await healthy.scan();
      const address = [
         ...(
            (await healthy.lookup(
               "credible",
               decided,
            )) as ExtractBoundConnection
         ).addresses,
      ][0];
      const target = `credible.${table("m.malloy", "report")}`;
      // Its build, by hand: a tagged generation recording its decision.
      const tag = JSON.stringify({
         publisherExtract: {
            address,
            generation: 1,
            decision: decided.declarations[0].decisionDigest,
         },
      });
      await destination.runSQL("BEGIN TRANSACTION");
      await destination.runSQL(
         `CALL lake.set_commit_message('malloy-publisher', 'extract ${address}__g1', extra_info => '${tag}')`,
      );
      await destination.runSQL(
         `CREATE TABLE lake.extracts.${address}__g1 AS SELECT 1::BIGINT AS id, 'a' AS tenant, 'n' AS name, 'n' AS full_name`,
      );
      await destination.runSQL("COMMIT");
      const snapshot = Number(
         (
            await destination.runSQL(
               "SELECT max(snapshot_id) AS s FROM ducklake_snapshots('lake')",
            )
         ).rows[0].s,
      );
      await before.runSQL("DROP TABLE src_gone5");
      const entries: ExtractManifestEntry[] = [
         {
            physicalTableName: `${address}__g1`,
            destination: "lake",
            dataAsOf: new Date().toISOString(),
            generation: 1,
            extract: { target, address, snapshot },
         },
      ];
      const stateOf = async (written: string, message = false) => {
         fs.writeFileSync(path.join(dir, "m.malloy"), written);
         const restarted = binderFor(dir, {
            pg: fresh(),
            entriesAtLoad: entries,
         });
         restarted.setManifestEntries(() => entries);
         const scan = await restarted.scan();
         restarted.adopt(scan);
         const bound = (await restarted.lookup(
            "credible",
            scan,
         )) as ExtractBoundConnection;
         // What a reader of the target gets: its generation, or a 409.
         return bound
            .admit(`SELECT * FROM lake.extracts.${address}`, destination)
            .then(
               () => "served",
               (e: unknown) => {
                  const said = String((e as Error).message ?? e);
                  if (message) return said;
                  return /EXTRACT_[A-Z_]+/.exec(said)?.[0] ?? said;
               },
            );
      };
      expect(await stateOf(text())).toBe("served");
      // A notebook that imports any model, the target's or another, with a
      // gate or none: its cells are not read, so no generated extract in
      // the package keeps a hold beside it. The guard is the notebook
      // itself, not the decision digest, which it leaves as it was.
      fs.writeFileSync(
         path.join(dir, "other.malloy"),
         "source: o is pg.table('x')\n",
      );
      for (const [label, cells] of [
         [
            "a gate over the target",
            `import "m.malloy"\n#(access_filter) tenant != 'blocked'\nsource: nb is report extend { }\n`,
         ],
         ["another model, and no gate", `import "other.malloy"\n`],
      ] as const) {
         fs.writeFileSync(path.join(dir, "n.malloynb"), `>>>malloy\n${cells}`);
         const withNotebook = binderFor(dir, {
            pg: fresh(),
            entriesAtLoad: entries,
         });
         expect([
            label,
            (await withNotebook.scan()).declarations[0].decisionDigest,
         ]).toEqual([label, decided.declarations[0].decisionDigest]);
         expect([label, await stateOf(text(), true)]).toEqual([
            label,
            expect.stringContaining(
               "is not held: a notebook in the package imports a model, whose cells are not read, so no generated extract in the package keeps its bound generation",
            ),
         ]);
      }
      fs.rmSync(path.join(dir, "n.malloynb"));
      fs.rmSync(path.join(dir, "other.malloy"));
      expect(await stateOf(text())).toBe("served");
      for (const [label, written] of [
         [
            "a #(classification) added upstream",
            text(`#(classification) "phi.direct_identifier"`),
         ],
         ["a #(carries) added upstream", text("", "", `#(carries) "phi"\n`)],
         [
            "a gate added on the target",
            text("", `#(access_filter) tenant != 'blocked'`),
         ],
      ] as const) {
         expect([label, await stateOf(written)]).toEqual([
            label,
            "EXTRACT_REFUSED",
         ]);
      }
      // A generation that records no decision (built before decisions were
      // recorded) never holds.
      const untagged = JSON.stringify({
         publisherExtract: { address, generation: 2 },
      });
      await destination.runSQL("BEGIN TRANSACTION");
      await destination.runSQL(
         `CALL lake.set_commit_message('malloy-publisher', 'extract ${address}__g2', extra_info => '${untagged}')`,
      );
      await destination.runSQL(
         `CREATE TABLE lake.extracts.${address}__g2 AS SELECT 1::BIGINT AS id, 'a' AS tenant, 'n' AS name, 'n' AS full_name`,
      );
      await destination.runSQL("COMMIT");
      const second = Number(
         (
            await destination.runSQL(
               "SELECT max(snapshot_id) AS s FROM ducklake_snapshots('lake')",
            )
         ).rows[0].s,
      );
      entries[0] = {
         ...entries[0],
         physicalTableName: `${address}__g2`,
         generation: 2,
         extract: { target, address, snapshot: second },
      };
      expect(await stateOf(text())).toBe("EXTRACT_REFUSED");
   });

   it("refuses alone, whatever generation is bound, a target whose reads gain a #(classification) while its query cannot be compiled", async () => {
      const fresh = () =>
         new DuckDBConnection("pg", path.join(tmp, "pg.duckdb"));
      const before = fresh();
      await before.runSQL(
         "CREATE OR REPLACE TABLE src_gone4 AS SELECT 1::BIGINT AS id, 'a' AS name",
      );
      const text = (
         note: string,
      ) => `source: patients is pg.table('main.src_gone4') -> { select: id, name } extend {
  ${note}
  dimension: full_name is name
}

#@ persist storage="lake"
source: report is patients -> { select: id, full_name }
`;
      const dir = packageDir({ "m.malloy": text("") });
      const healthy = binderFor(dir, { pg: before });
      const address = [
         ...(
            (await healthy.lookup(
               "credible",
               await healthy.scan(),
            )) as ExtractBoundConnection
         ).addresses,
      ][0];
      const target = `credible.${table("m.malloy", "report")}`;
      await before.runSQL("DROP TABLE src_gone4");
      const entries: ExtractManifestEntry[] = [
         {
            physicalTableName: `${address}__g1`,
            destination: "lake",
            dataAsOf: new Date().toISOString(),
            generation: 1,
            extract: { target, address, snapshot: 1 },
         },
      ];
      // Unchanged: its bound generation keeps serving.
      const unchanged = binderFor(dir, { pg: fresh(), entriesAtLoad: entries });
      const kept = await unchanged.scan();
      expect(kept.declarations[0].rewrite?.refused).toBeUndefined();
      fs.writeFileSync(
         path.join(dir, "m.malloy"),
         text(`#(classification) "phi.direct_identifier"`),
      );
      for (const originDown of [false, true]) {
         const restarted = binderFor(dir, {
            pg: fresh(),
            originDown,
            entriesAtLoad: entries,
         });
         const scan = await restarted.scan();
         const bound = (await restarted.lookup(
            "credible",
            scan,
         )) as ExtractBoundConnection;
         expect([originDown, [...bound.addresses]]).toEqual([
            originDown,
            [`${target.split(".")[1]}__xrefused`],
         ]);
         expect(scan.declarations[0].rewrite?.refused?.message).toContain(
            "carries a #(classification) or #(carries) note",
         );
      }
   });

   it("names, in its warning, the outputs whose annotations its copy does not carry", async () => {
      const binder = binderFor({
         "m.malloy": `source: activity is pg.table('main.src_orders_r') -> { select: id, name, tenant } extend {
  #(doc) "The customer's name"
  dimension: full_name is name
}

#(materialize) storage="lake"
source: report is activity extend { dimension: twice is id * 2 }
`,
      });
      binder.adopt(await binder.scan());
      const warning = binder
         .noticeWarnings()
         .find((w) => w.code === "storage-rewritten");
      expect(warning?.message).toContain(
         "the annotations on full_name (#(doc) and the like) are not applied: a copy of its rows holds columns only.",
      );
   });

   it("fails the load, naming the compile error, when a declaring file does not compile as written", async () => {
      const message = await loadError(
         binderFor({
            "m.malloy": `source: activity is pg.table('main.src_orders_r') -> { select: id, name, amount } extend {
  measure: window_count is count()
}

#(materialize) storage="lake"
source: report is activity extend { dimension: oops is no_such_field }
`,
         }).scan(),
      );
      expect(message).toMatch(
         /m\.malloy:6: \[extract-invalid\] report's storage="lake" is retired, and m\.malloy does not compile as written \(.+\), so whether report is a query cannot be decided: fix the file, or drop storage=/,
      );
   });

   it("never converts from the text when its file reads a copy no generation holds yet: it is refused alone on that read", async () => {
      const refused = await refusedAlone(
         binderFor({
            "m.malloy": `#(extract) into="credible.up"
query: up is pg.table('main.src_orders_r') -> { select: id, name, amount }

source: copy_reader is credible.table('up')

source: activity is pg.table('main.src_orders_r') -> { select: id, name, amount } extend {
  measure: window_count is count()
}

#(materialize) storage="lake"
source: report is activity extend { dimension: twice is id * 2 }
`,
         }),
      );
      expect(refused).toEqual([
         [
            "extract-origin-incompatible",
            expect.stringMatching(
               /^credible: .*whether report's storage="lake" converts could not be decided at load$/s,
            ),
         ],
      ]);
   });

   it("fails the load for two storage= declarations on one definition, and for one note over a statement of several", async () => {
      const message = await loadError(
         binderFor({
            "m.malloy": `#(materialize) storage="lake"
#@ persist storage="lake"
source: twice is pg.table('main.src_orders_r') -> { select: id }

#(materialize) storage="lake"
source:
  one is pg.table('main.src_orders_r') -> { select: id }
  two is pg.table('main.src_orders_r') -> { select: name }
`,
         }).scan(),
      );
      expect(message).toContain(
         `[extract-invalid] twice's storage="lake" is retired, and it declares storage= in both #(materialize) and #@ persist: keep one storage= declaration`,
      );
      expect(message).toContain(
         `[extract-invalid] one's storage="lake" is retired, and its note covers one, two, defined in one statement: give each its own statement and note, or drop storage=`,
      );
   });

   it("fails the load for a storage= over a managed database, on a #@ persist source and a #(materialize) source, and still rewrites one over a regular origin", async () => {
      for (const text of [
         `#@ persist storage="lake"\nsource: by_name is credible.table('main.orders') -> { select: id }\n`,
         `#(materialize) storage="lake"\nsource: by_name is credible.table('main.orders') -> { select: id }\n`,
      ]) {
         expect(
            await loadError(binderFor({ "m.malloy": text }).scan()),
         ).toContain(
            `m.malloy:2: [extract-invalid] by_name's storage="lake" is retired, and credible is a managed database: drop storage= and it builds in credible itself`,
         );
      }
      const regular = binderFor({ "m.malloy": ORDER_ROWS });
      regular.adopt(await regular.scan());
      const [planned] = await regular.planExtracts();
      expect(planned).toMatchObject({
         generatedFrom: { annotation: "persist", sourceName: "order_rows" },
      });
   });

   it("fails the load for a nested result, on a #@ persist and a #(materialize) query-shaped source", async () => {
      const nest =
         "pg.table('main.src_orders_r') -> { group_by: name; nest: rows is { select: id, amount } }";
      for (const [text, line] of [
         [`#@ persist storage="lake"\nsource: by_name is ${nest}\n`, 2],
         [`#(materialize) storage="lake"\nsource: by_name is ${nest}\n`, 2],
      ] as const) {
         expect(
            await loadError(binderFor({ "m.malloy": text }).scan()),
         ).toContain(
            `m.malloy:${line}: [extract-invalid] by_name's storage="lake" is retired, and its nested result rows has no extract form: drop the nest from the stored query (store the flat rows, and nest at read), or drop storage=`,
         );
      }
   });

   it("fails the load when its copied query reads a given", async () => {
      const message = await loadError(
         binderFor({
            "m.malloy": `##! experimental.givens
given: T :: string

#(materialize) storage="lake"
source: orders is pg.table('main.src_orders_r') -> { where: tenant = $T; select: id }
`,
         }).scan(),
      );
      expect(message).toContain(
         "m.malloy:5: [extract-caller-dependent] orders reads the given $T",
      );
   });

   it("fails the load when it reads a table not named in full, which only a BigQuery project fills", async () => {
      expect(
         await loadError(
            binderFor({
               "m.malloy": `#(materialize) storage="lake"
source: orders is pg.table('src_orders_r') -> { select: id }
`,
            }).scan(),
         ),
      ).toContain(
         "m.malloy:2: [extract-table-unqualified] orders reads src_orders_r on pg without naming its schema",
      );
      const binder = binderFor({
         "m.malloy": `#(materialize) storage="lake"
source: orders is bq.table('sales.orders') -> { select: id }
`,
      });
      const scan = await binder.scan();
      binder.adopt(scan);
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      expect((await bound.loadVerdicts([])).map((v) => v.finding)).toEqual([
         undefined,
      ]);
      expect(binder.noticeWarnings()[0].message).toContain(
         "sales.orders is read in project acme-data, the connection's default.",
      );
   });

   it("copies a source the compiler roots on a query (an include, an extend, a bare alias, a head imported from another file, a .sql() read) as a query over it", async () => {
      const binder = binderFor({
         "base.malloy": `source: rows is pg.table('main.src_orders_r') -> { select: id, name, amount }
`,
         "m.malloy": `##! experimental.access_modifiers
import "base.malloy"

#(materialize) storage="lake"
source: included is rows include { except: name }

#@ persist storage="lake"
source: extended is rows extend { measure: n is count() }

#(materialize) storage="lake"
source: aliased is rows

#(materialize) storage="lake"
source: by_sql is pg.sql("select id, name from main.src_orders_r") extend { measure: n is count() }
`,
      });
      const scan = await binder.scan();
      const lines = scan.texts?.get("m.malloy")?.split("\n") ?? [];
      expect([lines[4], lines[7], lines[10], lines[13]]).toEqual([
         "source: included is rows -> { select: * } include { except: name }",
         "source: extended is rows -> { select: * } extend { measure: n is count() }",
         "source: aliased is rows -> { select: * }",
         `source: by_sql is pg.sql("select id, name from main.src_orders_r") -> { select: * } extend { measure: n is count() }`,
      ]);
      binder.adopt(scan);
      const planned = await binder.planExtracts();
      expect(
         planned.map((p) => [p.queryName, p.originConnection, p.upstreams]),
      ).toEqual([
         ["aliased", "pg", []],
         ["by_sql", "pg", []],
         ["extended", "pg", []],
         ["included", "pg", []],
      ]);
      // The copy holds every column; the include applies to its reader.
      expect(
         planned
            .find((p) => p.queryName === "included")
            ?.columns.map((c) => c.name),
      ).toEqual(["amount", "id", "name"]);
   });

   it("builds each source of a chain of rewritten sources from its upstream's copy, never from the origin", async () => {
      const binder = binderFor({
         "m.malloy": `query: base is pg.table('main.src_orders_r') -> { select: id, name, amount }

#(materialize) storage="lake"
source: step_one is base

#@ persist storage="lake"
source: step_two is step_one extend { dimension: twice is id * 2 }

#(materialize) storage="lake"
source: step_three is step_two extend { measure: n is count() }
`,
      });
      const scan = await binder.scan();
      binder.adopt(scan);
      const planned = await binder.planExtracts();
      const byName = new Map(planned.map((p) => [p.queryName, p]));
      const target = (name: string) =>
         `credible.${table("m.malloy", name)}`.toLowerCase();
      expect(byName.get("step_one")).toMatchObject({
         originConnection: "pg",
         upstreams: [],
      });
      expect(byName.get("step_two")).toMatchObject({
         originConnection: "credible",
         upstreams: [target("step_one")],
         upstreamAddresses: {
            [target("step_one")]: byName.get("step_one")!.address,
         },
      });
      expect(byName.get("step_three")).toMatchObject({
         originConnection: "credible",
         upstreams: [target("step_two")],
         upstreamAddresses: {
            [target("step_two")]: byName.get("step_two")!.address,
         },
      });
      // Each chained build reads its upstream's copy, never the origin.
      for (const name of ["step_two", "step_three"]) {
         expect(byName.get(name)!.sql).not.toContain("src_orders_r");
      }
      expect(byName.get("step_three")!.columns.map((c) => c.name)).toEqual([
         "amount",
         "id",
         "name",
         "twice",
      ]);
   });

   it("fails the load for a source rooted on a table: a .table() read, extended or not, and a source over one", async () => {
      const message = await loadError(
         binderFor({
            "m.malloy": `source: raw is pg.table('main.src_orders_r')

#(materialize) storage="lake"
source: direct is pg.table('main.src_orders_r') extend { measure: n is count() }

#@ persist storage="lake"
source: over is raw extend { measure: n is count() }

#(materialize) storage="lake"
source: alias is over
`,
         }).scan(),
      );
      for (const [line, name] of [
         [4, "direct"],
         [7, "over"],
         [10, "alias"],
      ] as const) {
         expect(message).toContain(
            `m.malloy:${line}: [extract-not-query] ${name}'s storage="lake" is retired, and ${name} is not a query: write it as a query, e.g. source: ${name} is pg.table('main.src_orders_r') -> { select: id, amount } extend { … }, naming the columns it needs (select: * also copies a column an extract cannot hold, such as a GEOGRAPHY), or drop storage=`,
         );
      }
   });

   describe("a source built on a head whose definition a copy of its rows cannot carry", () => {
      /** The retired-declaration line for `name` over `head`, losing `what`. */
      const lost = (line: number, name: string, head: string, what: string) =>
         `m.malloy:${line}: [extract-not-query] ${name}'s storage="lake" is retired, and ${name} builds on ${head}, whose ${what} a copy of its rows cannot carry: write ${name} as a query that selects the columns it needs, then extend it, or drop storage=`;

      it("fails the load for a head with a measure its body reads, through an extend, an include or a bare alias", async () => {
         const message = await loadError(
            binderFor({
               "m.malloy": `##! experimental.access_modifiers
source: activity is pg.table('main.src_orders_r') -> { select: id, name, amount } extend {
  measure: window_count is count()
}

#(materialize) storage="lake"
source: activity_report is activity extend { measure: share is window_count / 10 }

#(materialize) storage="lake"
source: activity_narrow is activity include { except: amount }

#(materialize) storage="lake"
source: activity_alias is activity
`,
            }).scan(),
         );
         for (const [line, name] of [
            [7, "activity_report"],
            [10, "activity_narrow"],
            [13, "activity_alias"],
         ] as const) {
            expect(message).toContain(
               lost(line, name, "activity", "measures (window_count)"),
            );
         }
      });

      it("fails the load for a head with a join a view of its body reads", async () => {
         const message = await loadError(
            binderFor({
               "m.malloy": `source: accounts is pg.table('main.src_orders_r') -> { select: id, name }

source: activity is pg.table('main.src_orders_r') -> { select: id, name, amount } extend {
  join_one: account is accounts on id = account.id
}

#(materialize) storage="lake"
source: by_account is activity extend {
  view: report_window is { group_by: account.name; aggregate: c is count() }
}
`,
            }).scan(),
         );
         expect(message).toContain(
            lost(8, "by_account", "activity", "joins (account)"),
         );
      });

      it("names up to three of what it loses, then how many more, a primary_key among them", async () => {
         const message = await loadError(
            binderFor({
               "m.malloy": `source: activity is pg.table('main.src_orders_r') -> { select: id, name, amount } extend {
  primary_key: id
  measure: m1 is count()
  measure: m2 is amount.sum()
  measure: m3 is amount.max()
  view: v1 is { group_by: name }
}

#(materialize) storage="lake"
source: report is activity extend { dimension: twice is id * 2 }
`,
            }).scan(),
         );
         expect(message).toContain(
            lost(10, "report", "activity", "measures (m1, m2, m3) and 2 more"),
         );
      });

      it("fails the load for a head that sets a timezone", async () => {
         const message = await loadError(
            binderFor({
               "m.malloy": `source: zoned is pg.table('main.src_orders_r') -> { select: id, name, amount } extend {
  timezone: 'America/Los_Angeles'
}

#(materialize) storage="lake"
source: report is zoned extend { dimension: twice is id * 2 }
`,
            }).scan(),
         );
         expect(message).toContain(
            lost(6, "report", "zoned", "timezone (America/Los_Angeles)"),
         );
      });

      it("fails the load for a head whose field is classified in a bracket, block or near-miss spelling", async () => {
         for (const note of [
            '#[classification] "phi.direct_identifier"',
            '#|(classification) "phi.direct_identifier"\n  |#',
            '#( classification ) "phi.direct_identifier"',
         ]) {
            const message = await loadError(
               binderFor({
                  "m.malloy": `source: patients is pg.table('main.src_orders_r') -> { select: id, name, amount } extend {
  ${note}
  dimension: full_name is name
}

#(materialize) storage="lake"
source: report is patients extend { dimension: twice is id * 2 }
`,
               }).scan(),
            );
            expect({
               note,
               lost: message.includes("classified fields (full_name)"),
            }).toEqual({
               note,
               lost: true,
            });
         }
      });

      it("fails the load for a head with a classified field", async () => {
         const message = await loadError(
            binderFor({
               "m.malloy": `source: patients is pg.table('main.src_orders_r') -> { select: id, name, amount } extend {
  #(classification) "phi.direct_identifier"
  dimension: full_name is name
}

#(materialize) storage="lake"
source: report is patients extend { dimension: twice is id * 2 }
`,
            }).scan(),
         );
         expect(message).toContain(
            lost(7, "report", "patients", "classified fields (full_name)"),
         );
      });

      it("fails the load for a head with an internal field", async () => {
         const message = await loadError(
            binderFor({
               "m.malloy": `##! experimental.access_modifiers
source: activity is pg.table('main.src_orders_r') -> { select: id, name, amount } include { internal: name; public: * }

#(materialize) storage="lake"
source: report is activity extend { dimension: twice is id * 2 }
`,
            }).scan(),
         );
         expect(message).toContain(
            lost(5, "report", "activity", "internal fields (name)"),
         );
      });

      it("refuses every link of a three-deep chain over the root's measure, and converts the root", async () => {
         const message = await loadError(
            binderFor({
               "m.malloy": `#(materialize) storage="lake"
source: chain_root is pg.table('main.src_orders_r') -> { select: id, amount } extend {
  measure: total is amount.sum()
}

#(materialize) storage="lake"
source: chain_mid is chain_root extend { dimension: twice is id * 2 }

#(materialize) storage="lake"
source: chain_top is chain_mid extend { dimension: thrice is id * 3 }
`,
            }).scan(),
         );
         expect(message).toContain(
            lost(7, "chain_mid", "chain_root", "measures (total)"),
         );
         expect(message).toContain(
            lost(10, "chain_top", "chain_mid", "measures (total)"),
         );
         expect(message).not.toContain("chain_root's storage");
      });

      it("converts a source whose head holds only columns", async () => {
         const binder = binderFor({
            "m.malloy": `source: rows is pg.table('main.src_orders_r') -> { select: id, name, amount }

#(materialize) storage="lake"
source: rows_report is rows extend { measure: n is count() }
`,
         });
         const scan = await binder.scan();
         expect(scan.findings).toEqual([]);
         expect(scan.texts?.get("m.malloy")?.split("\n")[3]).toBe(
            "source: rows_report is rows -> { select: * } extend { measure: n is count() }",
         );
      });

      it("fails the load for an include that leaves out what its head defines, which names a field the copy does not have", async () => {
         const message = await loadError(
            binderFor({
               "m.malloy": `##! experimental.access_modifiers
source: activity is pg.table('main.src_orders_r') -> { select: id, name, amount } extend {
  measure: window_count is count()
}

#(materialize) storage="lake"
source: activity_columns is activity include { except: window_count }
`,
            }).scan(),
         );
         expect(message).toContain(
            lost(7, "activity_columns", "activity", "measures (window_count)"),
         );
      });
   });

   it("fails the load when no managed DuckLake connection is over its destination's catalog", async () => {
      expect(
         await loadError(
            binderFor({ "m.malloy": ORDERS }, { connections: [] }).scan(),
         ),
      ).toContain(
         "m.malloy:2: [extract-destination-unconfigured] lake has no managed DuckLake connection over its catalog: add one",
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
      expect(
         planned.map((p) => [p.queryName, p.generatedFrom, p.refusal?.code]),
      ).toEqual([
         ["named_rows", undefined, undefined],
         ["raw_rows", undefined, undefined],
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
         'm.malloy:5: [column-invalid] #(extract) on m13: `#(column) compare="bogus"`: compare="bogus" is not read; write compare="exact" (origin, nocase, noaccent, pad and icu.<locale> are reserved), or remove the #(column) note',
         'm.malloy:11: [column-invalid] #(extract) on m13b: `#(column) compare="nocase"`: compare="nocase" is not read; write compare="exact" (origin, nocase, noaccent, pad and icu.<locale> are reserved), or remove the #(column) note',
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
         "m.malloy:3: [column-invalid]",
         "m.malloy:11: [column-invalid]",
      ]);
   });
});
