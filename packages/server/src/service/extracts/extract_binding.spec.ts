// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's extract binding over a real DuckLake destination (a DuckDB-file
 * catalog, attached as `credible` on a plain DuckDB session), in process: the
 * bound connection's identity, its digest, the statement check that is the
 * boundary between packages, the typed refusals, and the destination looked
 * up again for every statement. The Postgres-backed end-to-end case is
 * tests/integration/extracts/extracts_binding.integration.spec.ts.
 */

import { shownSQL, type ExtractQueryTarget } from "./extract_query_checks";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   Annotations,
   FixedConnectionMap,
   MalloyConfig,
   Runtime,
   type Connection,
} from "@malloydata/malloy";
import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
   setSystemTime,
   spyOn,
} from "bun:test";
import * as extractName from "../address/extract_name";
import { savedTargetPath } from "../core/saved_target";
import { authorSqlRefusals } from "../duckdb/duckdb_lockdown";
import { withPinnedExtracts } from "./extract_pin";
import { makeSnapshot, pin } from "../materialization/domain/binding";
import { EXTRACT_GATE_REFUSAL } from "../materialization/domain/gate_refusal";
import type { ManifestEntry } from "../materialization/domain/types";

/** A query's pin over a snapshot holding `entries` as its extract generations. */
function pinnedOver(entries: readonly unknown[]) {
   return pin(
      makeSnapshot([], {}, undefined, undefined, undefined, [
         ...entries,
      ] as ManifestEntry[]),
      new Date(),
   );
}
import { execFileSync } from "child_process";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import { parse as parseYaml } from "yaml";
import { logger } from "../../logger";
import { classifyToolError } from "../../mcp/handler_utils";
import { classificationFindingsBySource } from "../governance/classification_findings";
import { summarizeQueryAccess } from "../governance/access_record";
import { modelDefOfModel } from "../model/ir/compiled_model";
import { isTransientDatabaseError } from "../../transient_database_errors";
import { createModelRuntime } from "../model/model_runtime";
import { describeExtractColumns } from "./describe_extract";
import {
   DescribeDeadline,
   LOAD_DESCRIBE_CONCURRENCY,
   WHAT_IF_DESCRIBE_TIMEOUT_MS,
} from "./describe_timeout";
import { compileURL } from "../core/compile_root";
import { VIEW_AUTHOR_COPY_SUFFIX } from "../core/variant_copy";
import {
   BadRequestError,
   ConnectionPoolExhaustedError,
   DuckLakeCatalogUnavailableError,
   ExtractCatalogUnreadableError,
   errorDetailFields,
   errorReason,
   internalErrorToHttpError,
   SourceRefusedError,
   UnconfiguredConnectionError,
} from "../../errors";
import {
   connectionConfigOf,
   connectionTypeOf,
   extractScopeOf,
   isManagedConnection,
   managedSchemas,
   managedSchemasOf,
   recordConnectionType,
   remoteConnectionTypeOf,
} from "../connections/connection_type";
import {
   managedScopeOf,
   recordManagedScope,
} from "../connections/types/ducklake_catalog";
import { boundCatalogReadsInParse } from "../connections/managed_catalog_scope";
import { serializeSQL } from "../duckdb/single_select";
import { testFileURL } from "../../test_helpers/test_file_url";
import {
   ExtractBinder,
   ExtractBoundConnection,
   movedTextOf,
   ExtractRerootTextChangedError,
   ExtractUnboundError,
   ExtractDeclarationError,
   extractBinderOf,
   type ExtractEnvironment,
   REFUSED_STAND_IN_COLUMN,
} from "./extract_binding";
import {
   DATA_AS_OF_SKEW_MS,
   type ExtractManifestEntry,
} from "../materialization/domain/extract_resolution";
import { checkExtractInstructions } from "../materialization/domain/extract_instructions";
import { snapshotsChangingTables } from "../materialization/run/extract_catalog";
import { extractRefusalWarnings } from "../materialization/package_warnings";
import { NO_EXTRACTS, type ExtractScan } from "./extract_scan";
import {
   EXTRACT_UPSTREAM_REFUSED,
   withStoredUpstreams,
   withheldFrom,
} from "./extract_stored_upstreams";

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "extract-binding-"));
const lake = path.join(tmp, "data") + "/";

/**
 * A session on this file's own in-memory DuckDB instance. db-duckdb shares
 * one instance among every `:memory:` connection of the same options in the
 * process, so the working directory keys this file's apart: what it creates
 * (a COLLATE NOCASE table, the attached DuckLake) never reaches another
 * spec's instance, and the instance closes with the last of these.
 */
/**
 * Why an extract refused its reader: the `<reason>:` its `SOURCE_REFUSED`
 * message opens with (`EXTRACT_AWAITING_BUILD`, `EXTRACT_REFUSED`), which
 * the body's finding code agrees with (`load-table-unbuilt` for one not
 * built); the body's own reason for any other. The body carries no
 * `detail` since 0.26.0.
 */
function extractReasonOf(error: unknown): string | undefined {
   const reason = errorReason(error);
   const fields = errorDetailFields(error);
   expect(fields ?? {}).not.toHaveProperty("detail");
   if (reason !== "SOURCE_REFUSED" || !fields?.extract) return reason;
   const prefix = /^(EXTRACT_[A-Z_]+):/.exec((error as Error).message)?.[1];
   expect(fields.finding?.code === "load-table-unbuilt").toBe(
      prefix === "EXTRACT_AWAITING_BUILD",
   );
   return prefix;
}

function session(name: string): DuckDBConnection {
   return new DuckDBConnection({
      name,
      databasePath: ":memory:",
      workingDirectory: tmp,
   });
}

/** Both configs name one catalog database, so the build's check calls them one catalog. */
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

const SALES = `#(extract) into="credible.orders" freshness.window="1h"
query: orders_extract is pg.table('main.src_orders') -> { select: id, name }

source: orders is credible.table('orders') extend { measure: n is count() }
source: customers is credible.table('customers') extend { measure: n is count() }
`;

function writePackage(name: string, files: Record<string, string>): string {
   const dir = path.join(tmp, name);
   fs.mkdirSync(dir, { recursive: true });
   for (const [file, text] of Object.entries(files)) {
      fs.mkdirSync(path.dirname(path.join(dir, file)), { recursive: true });
      fs.writeFileSync(path.join(dir, file), text);
   }
   return dir;
}

let destination: DuckDBConnection;
let origin: DuckDBConnection;
let managed: DuckDBConnection;
/** How many times a statement looked the destination up. */
let destinationLookups = 0;
let destinations: MalloyConfig;

const env: ExtractEnvironment = {
   environmentName: "e",
   snapshotsChangingTables,
   destinations: () => [destinationConfig as never],
   destinationConfig: () => destinations,
};

function binderFor(name: string, dir: string): ExtractBinder {
   return new ExtractBinder(
      { packageName: name, packagePath: dir },
      env,
      async (n) => {
         if (n === "credible") return managed;
         if (n === "pg") return origin;
         throw new UnconfiguredConnectionError(n ?? "");
      },
   );
}

/** `origin` with every table away, as Postgres words it, and no address asked; restore it. */
const originWithoutTables = () =>
   spyOn(origin, "fetchSchemaForTables").mockImplementation(async (tables) => ({
      schemas: {},
      errors: Object.fromEntries(
         Object.entries(tables).map(([key, path]) => [
            key,
            `Error fetching schema for ${path}: it is not there`,
         ]),
      ),
   }));

/** A binder whose predictor maps every column (a nested one as JSON): the addresses its package's extracts have. */
function mappingBinderFor(name: string, dir: string): ExtractBinder {
   return new ExtractBinder(
      { packageName: name, packagePath: dir },
      env,
      async (n) => {
         if (n === "credible") return managed;
         if (n === "pg") return origin;
         throw new UnconfiguredConnectionError(n ?? "");
      },
      {
         async predict(query) {
            return {
               columns: query.fields.map((f) => ({
                  name: f.name,
                  duckdbType: f.type === "number" ? "BIGINT" : "JSON",
               })),
            };
         },
      },
   );
}

/** The load error `binder`'s scan fails with, as its text. */
async function loadErrorOf(binder: ExtractBinder): Promise<string> {
   const error = await binder.scan().then(
      () => undefined,
      (e: unknown) => e,
   );
   expect(error).toBeInstanceOf(ExtractDeclarationError);
   return (error as Error).message;
}

/** Each generation a spec built: its table's tagged snapshot. */
const snapshots = new Map<string, number>();

/** The catalog's latest snapshot. */
async function latestSnapshot(): Promise<number> {
   return Number(
      (
         await lakeSQL(
            "SELECT max(snapshot_id) AS s FROM ducklake_snapshots('credible')",
         )
      )[0].s,
   );
}

/**
 * Commit `sql` as a build of generation `generation` of `address` does: in
 * one transaction tagged with them. Returns its snapshot.
 */
async function tagged(
   address: string,
   generation: number,
   sql: string,
): Promise<number> {
   const tag = JSON.stringify({ publisherExtract: { address, generation } });
   await lakeSQL("BEGIN TRANSACTION");
   await lakeSQL(
      `CALL credible.set_commit_message('malloy-publisher', 'extract ${address}__g${generation}', extra_info => '${tag}')`,
   );
   await lakeSQL(sql);
   await lakeSQL("COMMIT");
   return latestSnapshot();
}

/** Build generation `generation` of `address` by hand, as its build will: a tagged table. */
async function generation(
   address: string,
   generation: number,
   select: string,
): Promise<number> {
   const table = `${address}__g${generation}`;
   const snapshot = await tagged(
      address,
      generation,
      `CREATE TABLE credible.extracts.${table} AS ${select}`,
   );
   snapshots.set(table, snapshot);
   return snapshot;
}

/** A manifest entry binding generation `generation` of `address` (target `target`), at its snapshot. */
function entryOf(
   target: string,
   address: string,
   generation: number,
   dataAsOf: string | undefined = new Date().toISOString(),
): ExtractManifestEntry {
   return {
      physicalTableName: `${address}__g${generation}`,
      destination: "credible",
      ...(dataAsOf !== undefined ? { dataAsOf } : {}),
      generation,
      extract: {
         target,
         address,
         snapshot: snapshots.get(`${address}__g${generation}`) ?? 0,
      },
   };
}

/** `binder`'s manifest entries, which a spec replaces as a host's bind would. */
function manifestOf(binder: ExtractBinder): ExtractManifestEntry[] {
   const entries: ExtractManifestEntry[] = [];
   binder.setManifestEntries(() => entries);
   return entries;
}

/** The error `p` rejects with, or undefined. */
const failureOf = (p: Promise<unknown>) =>
   p.then(
      () => undefined,
      (e: unknown) => e,
   );

/**
 * A connection that answers no table, so an extract query over it does not
 * compile: it fails at once rather than leaving Malloy waiting.
 */
function answersNothing(name: string): object {
   return {
      name,
      dialectName: "duckdb",
      getDigest: () => name,
      fetchSchemaForTables: async (tables: Record<string, string>) => ({
         schemas: {},
         errors: Object.fromEntries(
            Object.keys(tables).map((k) => [k, "no such table"]),
         ),
      }),
      fetchSchemaForSQLStruct: async () => ({ error: "no" }),
   };
}

/** An origin that is configured but answers no read: every one is refused, as a server that is down refuses it. */
const refusesReads = {
   name: "pg",
   dialectName: "duckdb",
   getDigest: () => "pg",
   fetchSchemaForTables: async () => {
      throw new Error("connect ECONNREFUSED 127.0.0.1:5432");
   },
   fetchSchemaForSQLStruct: async () => {
      throw new Error("connect ECONNREFUSED 127.0.0.1:5432");
   },
   runSQL: async () => {
      throw new Error("connect ECONNREFUSED 127.0.0.1:5432");
   },
} as unknown as Connection;

/**
 * `origin`, whose every statement this server's session broker turns away
 * (a full metadata lane): its schema reads answer, its describe does not.
 * It says nothing of the origin.
 */
function busyReads(): Connection {
   return new Proxy(origin, {
      get(target, prop, receiver) {
         if (prop === "runSQL") {
            return async () => {
               throw ConnectionPoolExhaustedError.forSessions({
                  connection: "pg",
                  class: "query",
                  catalogConnection: true,
                  cap: 3,
                  inUse: 1,
                  waiting: 1,
                  waitedMs: 50,
                  cause: "cap",
               });
            };
         }
         const value = Reflect.get(target, prop, receiver);
         return typeof value === "function" ? value.bind(target) : value;
      },
   }) as Connection;
}

async function lakeSQL(sql: string) {
   return (await destination.runSQL(sql)).rows;
}

beforeAll(async () => {
   destination = session("credible_dest");
   await destination.runSQL("INSTALL ducklake");
   await destination.runSQL("LOAD ducklake");
   await destination.runSQL(
      `ATTACH 'ducklake:${path.join(tmp, "meta.ducklake")}' AS credible (DATA_PATH '${lake}')`,
   );
   await destination.runSQL("CREATE SCHEMA credible.extracts");
   await destination.runSQL(
      "CREATE TABLE credible.main.customers AS SELECT 1::BIGINT AS id, 'Acme Corp' AS customer_name",
   );
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(() => ({
      lookupConnection: async () => {
         destinationLookups++;
         return destination;
      },
   }));
   destinations = config;
   origin = session("pg");
   await origin.runSQL(
      "CREATE TABLE src_orders AS SELECT 1::BIGINT AS id, 'Acme' AS name",
   );
   // The managed connection: a separate session on the same catalog, scoped
   // to `main` (its own reads never matter here; its identity does).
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

describe("a package's extract-bound connection", () => {
   let sales: ExtractBinder;
   let bound: ExtractBoundConnection;
   let address: string;
   let manifest: ExtractManifestEntry[];

   beforeAll(async () => {
      sales = binderFor("sales", writePackage("sales", { "s.malloy": SALES }));
      manifest = manifestOf(sales);
      bound = (await sales.lookup("credible")) as ExtractBoundConnection;
      address = [...bound.addresses][0];
   });

   it("is a real connection that carries the managed connection's identity", () => {
      expect(bound).toBeInstanceOf(ExtractBoundConnection);
      expect(isManagedConnection(bound)).toBe(true);
      expect(managedSchemasOf(bound)).toBe(managedSchemasOf(managed));
      expect(connectionConfigOf(bound)).toBe(connectionConfigOf(managed));
      expect(connectionTypeOf(bound)).toBe(connectionTypeOf(managed));
      expect(remoteConnectionTypeOf(bound)).toBe(
         remoteConnectionTypeOf(managed),
      );
      expect(managedScopeOf(bound, "credible")).toEqual([`${lake}main/`]);
      expect(extractScopeOf(bound)).toEqual({
         catalog: "credible",
         schemas: new Set(["main"]),
         extractSchema: "extracts",
         extracts: new Set([address]),
         targets: new Set(["orders"]),
      });
      expect(extractScopeOf(managed)).toBeUndefined();
      expect(address).toMatch(/^orders__x[0-9a-f]{16}$/);
   });

   it("has its own digest per package and binding, never the managed connection's", async () => {
      const other = binderFor(
         "other",
         writePackage("other", { "o.malloy": SALES }),
      );
      const theirs = (await other.lookup("credible")) as ExtractBoundConnection;
      expect(bound.getDigest()).not.toBe(managed.getDigest());
      expect(theirs.getDigest()).not.toBe(bound.getDigest());
      expect([...theirs.addresses][0]).not.toBe(address);
      // The same binding, asked again, is the same object.
      expect(await sales.lookup("credible")).toBe(bound);
   });

   it("scrubs a served text: its own extract named by its target, another package's by no name", async () => {
      const other = binderFor(
         "other_scrub",
         writePackage("other_scrub", { "o.malloy": SALES }),
      );
      const theirs = [
         ...((await other.lookup("credible")) as ExtractBoundConnection)
            .addresses,
      ][0];
      const shown = sales.scrubbed(
         `{"tablePath":"credible.extracts.${address}__g2","other":"credible.extracts.${theirs}"}`,
      );
      expect(shown).toBe(
         `{"tablePath":"credible.orders","other":"a table that is not one of this package's extracts"}`,
      );
      expect(other.scrubbed(`credible.extracts.${address}`)).toBe(
         "a table that is not one of this package's extracts",
      );
   });

   it("is undefined for a connection the package declares no extract into", async () => {
      expect(await sales.lookup("other_conn")).toBeUndefined();
   });

   it("answers a target with a prediction before its build, at its address", async () => {
      const { schemas, errors } = await bound.fetchSchemaForTables(
         { k: "orders", k2: "main.orders", k3: "credible.main.orders" },
         {},
      );
      expect(errors).toEqual({});
      for (const key of ["k", "k2", "k3"]) {
         expect(schemas[key].tablePath).toBe(`credible.extracts.${address}`);
         expect(schemas[key].connection).toBe("credible");
         expect(schemas[key].fields.map((f) => [f.name, f.type])).toEqual([
            ["id", "number"],
            ["name", "string"],
         ]);
      }
   });

   it("moves another table of the managed database to the destination, held to its scope", async () => {
      const ok = await bound.fetchSchemaForTables({ k: "customers" }, {});
      expect(ok.schemas.k.tablePath).toBe("credible.main.customers");
      const refused = await bound.fetchSchemaForTables(
         { a: `extracts.${address}`, b: "credible.extracts.x" },
         {},
      );
      expect(Object.keys(refused.errors).sort()).toEqual(["a", "b"]);
      expect(refused.schemas).toEqual({});
   });

   it("answers .sql() with its tables moved as a .table() path's are, held to its scope", async () => {
      const sqlSource = (selectStr: string) =>
         bound.fetchSchemaForSQLStruct(
            { connection: "credible", selectStr },
            {},
         );
      const answer = await sqlSource(
         "SELECT customer_name FROM customers WHERE customer_name <> 'customers'",
      );
      expect(answer.error).toBeUndefined();
      expect(answer.structDef?.selectStr).toBe(
         "SELECT customer_name FROM credible.main.customers WHERE customer_name <> 'customers'",
      );
      expect(answer.structDef?.connection).toBe("credible");
      expect(answer.structDef?.fields.map((f) => f.name)).toEqual([
         "customer_name",
      ]);
      // A declared target is read through its .table(), never main's table.
      expect((await sqlSource("SELECT * FROM main.orders")).error).toBe(
         "A .sql() source on 'credible' names 'main.orders', the extract target credible.orders: read an extract through its target's .table()",
      );
      // A schema the managed connection does not read is refused as on it.
      expect((await sqlSource("SELECT * FROM crm.secret")).error).toBe(
         "A .sql() source on managed connection 'credible' names 'crm.secret', which it may not: a managed connection reads only its own catalog's tables, in the catalog's main schema or one its readableSchemas lists.",
      );
   });

   it("gives the text that it makes of a .sql() source, which leaves what a WITH names and what is quoted", async () => {
      const WITH =
         "WITH customers AS (SELECT 1 AS id) SELECT id, 'customers' FROM customers";
      expect(await movedTextOf(bound, WITH)).toBe(WITH);
      expect(await movedTextOf(bound, "SELECT * FROM customers")).toBe(
         "SELECT * FROM credible.main.customers",
      );
      expect(
         await movedTextOf(bound, "SELECT * FROM main.orders"),
      ).toBeUndefined();
      expect(movedTextOf(managed, "SELECT * FROM customers")).toBeUndefined();
   });

   it("gives a target's columns the same after a compile wrote to those it gave", async () => {
      const columns = async () => {
         const { schemas } = await bound.fetchSchemaForTables(
            { k: "orders" },
            {},
         );
         return schemas.k.fields;
      };
      const given = await columns();
      const before = structuredClone(given);
      for (const field of given) {
         field.location = { url: testFileURL("m.malloy") } as never;
      }
      expect(await columns()).toEqual(before);
   });

   it("shows a saved model's SQL with the address of its target", async () => {
      const shown = (sql: string, connectionName = "credible") =>
         shownSQL({ sql, connectionName }, sales.queryTargets());
      const saved = `SELECT 'x' FROM "extract target".orders as base`;
      expect(await shown(saved)).toBe(
         `SELECT 'x' FROM ${bound.qualifiedAddresses.get("orders")} as base`,
      );
      // Another connection may have a schema of that name.
      expect(await shown(saved, "pg")).toBe(saved);
   });

   it("leaves out SQL that it cannot show, rather than fail or tell a save's name", async () => {
      const saved = `SELECT 1 FROM "extract target".orders as base`;
      const [target] = sales.queryTargets();
      const broken = {
         ...target,
         get address(): string {
            throw new Error("no address now");
         },
      };
      const of = (sql: string, targets: ExtractQueryTarget[]) =>
         shownSQL({ sql, connectionName: "credible" }, targets);
      expect(await of(saved, [broken])).toBeUndefined();
      expect(
         await of(saved, [{ ...target, address: undefined }]),
      ).toBeUndefined();
      expect(await of(`${saved} ORDER BY (`, [target])).toBeUndefined();
   });

   it("takes a .sql() source with another source written into it, whatever the destination's name", async () => {
      const store = session("store_dest");
      const at = path.join(tmp, "store");
      fs.mkdirSync(at);
      try {
         await store.runSQL(
            `ATTACH 'ducklake:${path.join(at, "meta.ducklake").replaceAll("\\", "/")}' AS store (DATA_PATH '${path.join(at, "data").replaceAll("\\", "/")}/')`,
         );
         await store.runSQL("CREATE SCHEMA store.extracts");
         // One that the destination holds and the connection may not read.
         await store.runSQL("CREATE SCHEMA store.crm");
         await store.runSQL("CREATE TABLE store.crm.secret AS SELECT 1 AS id");
         for (const table of ["customers", "orders"]) {
            await store.runSQL(
               `CREATE TABLE store.main.${table} AS SELECT 1::BIGINT AS id`,
            );
         }
         const config = new MalloyConfig({ connections: {} });
         config.wrapConnections(() => ({
            lookupConnection: async () => store,
         }));
         const binder = new ExtractBinder(
            {
               packageName: "stored",
               packagePath: writePackage("stored", { "s.malloy": SALES }),
            },
            {
               ...env,
               destinations: () => [
                  { ...destinationConfig, name: "store" } as never,
               ],
               destinationConfig: () => config,
            },
            async (n) => (n === "credible" ? managed : origin),
         );
         const own = (await binder.lookup(
            "credible",
         )) as ExtractBoundConnection;
         const model = await new Runtime({
            urlReader: { readURL: async () => "" },
            connections: { lookupConnection: async () => own },
         })
            .loadModel(
               `source: by_name is credible.table('customers')
source: given_in is credible.sql("""SELECT id FROM (%{ by_name -> { select: id } })""")`,
            )
            .getModel();
         const givenIn = model._modelDef.contents.given_in as {
            selectStr?: string;
            connection?: string;
         };
         expect(givenIn.selectStr).toContain("store.main.customers");
         expect(givenIn.connection).toBe("credible");

         // Held to what the managed connection's own name for them is held to.
         const errorOf = async (table: string) =>
            (
               await own.fetchSchemaForSQLStruct(
                  {
                     connection: "credible",
                     selectStr: `SELECT * FROM ${table}`,
                  },
                  {},
               )
            ).error;
         expect(await errorOf("store.main.customers")).toBeUndefined();
         expect(await errorOf("store.main.orders")).toContain(
            "the extract target credible.orders",
         );
         expect(await errorOf("store.crm.secret")).toContain(
            "names 'store.crm.secret', which it may not",
         );
         const [stored] = own.addresses;
         expect(await errorOf(`store.extracts.${stored}`)).toBe(
            (await errorOf(`credible.extracts.${stored}`))!.replace(
               `credible.extracts.${stored}`,
               `store.extracts.${stored}`,
            ),
         );
      } finally {
         await store.close();
      }
   });

   it("fails a read with no generation bound EXTRACT_AWAITING_BUILD, a typed 409, never reading main or the bare address", async () => {
      await lakeSQL(
         "CREATE OR REPLACE TABLE credible.main.orders AS SELECT 666::BIGINT AS id, 'DECOY' AS name",
      );
      // Even a table at the address itself is never read.
      await lakeSQL(
         `CREATE TABLE credible.extracts.${address} AS SELECT 666::BIGINT AS id, 'DECOY' AS name`,
      );
      const error = await failureOf(
         bound.runSQL(`SELECT * FROM credible.extracts.${address}`),
      );
      expect(error).toBeInstanceOf(SourceRefusedError);
      expect(extractReasonOf(error)).toBe("EXTRACT_AWAITING_BUILD");
      const http = internalErrorToHttpError(error as Error, { log: false });
      // Every extract refusal answers SOURCE_REFUSED, with the finding
      // load-table-unbuilt; since 0.26.0 no detail.legacyReason.
      expect([http.status, http.json.reason]).toEqual([409, "SOURCE_REFUSED"]);
      expect(http.json).not.toHaveProperty("detail");
      expect(http.json.finding?.code).toBe("load-table-unbuilt");
      expect(http.json.message).toContain("credible.orders");
      expect(http.json.message).not.toContain(address);
      expect(http.json.extract).toEqual({
         target: "credible.orders",
         queryName: "orders_extract",
         modelPath: "s.malloy",
      });
      // The target's name in main is never read in its place.
      const decoy = await failureOf(
         bound.runSQL("SELECT * FROM credible.main.orders"),
      );
      expect(extractReasonOf(decoy)).toBe("EXTRACT_AWAITING_BUILD");
      await lakeSQL(`DROP TABLE credible.extracts.${address}`);
   });

   it("reads the generation its manifest entry binds, in place of its address, looking the destination up for every statement", async () => {
      await generation(address, 1, `SELECT 1::BIGINT AS id, 'Acme' AS name`);
      // Named, but not yet bound: still not built.
      expect(
         extractReasonOf(
            await failureOf(
               bound.runSQL(`SELECT name FROM credible.extracts.${address}`),
            ),
         ),
      ).toBe("EXTRACT_AWAITING_BUILD");
      manifest.push(entryOf("credible.orders", address, 1));
      const before = destinationLookups;
      const result = await bound.runSQL(
         `SELECT name FROM credible.extracts.${address}`,
      );
      expect(result.rows).toEqual([{ name: "Acme" }]);
      // Quoted, as a dialect may write it; never inside a string literal.
      const quoted = await bound.runSQL(
         `SELECT '${address}' AS literal, name FROM "credible"."extracts"."${address}"`,
      );
      expect(quoted.rows).toEqual([{ literal: address, name: "Acme" }]);
      expect(destinationLookups - before).toBe(2);
      // An escape string's \' is no end of its literal; an alias spelled as
      // the address is no table path, and keeps its name.
      const escaped = await bound.runSQL(
         `SELECT E'\\'' AS q, E'${address}' AS e, name AS "${address}" FROM credible.extracts.${address}`,
      );
      expect(escaped.rows).toEqual([{ q: "'", e: address, [address]: "Acme" }]);
      // Under another schema's qualifier it is not the extract's name.
      expect(
         await failureOf(
            bound.runSQL(`SELECT name FROM credible.main."${address}"`),
         ),
      ).toBeInstanceOf(BadRequestError);
      // DuckDB's own error echoes the renamed statement: never shown.
      const unknownColumn = await failureOf(
         bound.runSQL(
            `SELECT no_such_column FROM credible.extracts.${address}`,
         ),
      );
      expect(String((unknownColumn as Error).message)).toContain(
         "no_such_column",
      );
      expect(
         /__x|__g[0-9]|LINE \d+:/.test(
            String((unknownColumn as Error).message),
         ),
      ).toBe(false);
      // Unqualified, it is never renamed, and so never read.
      expect(
         await failureOf(bound.runSQL(`SELECT name FROM ${address}`)),
      ).toBeInstanceOf(BadRequestError);
      // Its bound generation's columns now answer the schema, at its address.
      const { schemas } = await bound.fetchSchemaForTables({ k: "orders" }, {});
      expect(schemas.k.tablePath).toBe(`credible.extracts.${address}`);
   });

   it("reads a target as a saved model names it, and takes no other name for one", async () => {
      const saved = savedTargetPath("orders");
      expect(
         (
            await bound.runSQL(
               `SELECT '${saved}' AS said, name FROM ${saved} AS b`,
            )
         ).rows,
      ).toEqual([{ said: saved, name: "Acme" }]);
      for (const other of ["orders", savedTargetPath("customers")]) {
         expect(
            await failureOf(bound.runSQL(`SELECT name FROM ${other}`)),
         ).toBeInstanceOf(BadRequestError);
      }
      // An author's SQL may not name it so.
      const authored = await bound.fetchSchemaForSQLStruct(
         { connection: "credible", selectStr: `SELECT * FROM ${saved}` },
         {},
      );
      expect(authored.error).toContain("which it may not");
      const { errors } = await bound.fetchSchemaForTables({ k: saved }, {});
      expect(errors.k).toContain("which it may not");
      expect(
         await failureOf(bound.runSQL(`SELECT name FROM ${saved}.orders`)),
      ).toBeInstanceOf(BadRequestError);
   });

   it("loads no author's SQL that names a target as a save does, and holds a save to the declared ones", async () => {
      const scope = extractScopeOf(bound)!;
      const refusals = (what: string, sql: string) =>
         authorSqlRefusals(
            "m.malloy",
            {
               sqlSources: [],
               tablePaths: [],
               expressions: [],
               byConnection: [{ connection: "credible", what, sql }],
            },
            { extractScope: async () => scope },
         );
      const table = (name: string) =>
         refusals("A .table() source", `SELECT * FROM ${name}`);
      expect(await table(savedTargetPath("orders"))).toEqual([]);
      for (const other of [
         savedTargetPath("customers"),
         `${savedTargetPath("orders")}.orders`,
         `credible.${savedTargetPath("orders")}`,
      ]) {
         expect(await table(other)).toHaveLength(1);
      }
      const expression = (sql: string) =>
         refusals("A raw SQL expression", `SELECT ${sql}`);
      for (const path of [
         savedTargetPath("orders"),
         '"EXTRACT Target"."Orders"',
         '"extract target".orders.orders',
         'credible."extract target".orders',
      ]) {
         const sql = `(SELECT max(name) FROM ${path})`;
         expect((await expression(sql)).join()).toContain("which it may not");
      }
      // Words, not a name.
      expect(await expression("'the extract target'")).toEqual([]);
   });

   it("keeps serving the generation it has until the destination holds a newer one its manifest names", async () => {
      // Named before this replica's catalog holds its snapshot.
      const ahead = entryOf("credible.orders", address, 2);
      manifest.splice(0, manifest.length, {
         ...ahead,
         extract: { ...ahead.extract, snapshot: 999_999 },
      });
      expect(
         (await bound.runSQL(`SELECT name FROM credible.extracts.${address}`))
            .rows,
      ).toEqual([{ name: "Acme" }]);
      await generation(address, 2, `SELECT 2::BIGINT AS id, 'Acme v2' AS name`);
      manifest.splice(
         0,
         manifest.length,
         entryOf("credible.orders", address, 2),
      );
      expect(
         (await bound.runSQL(`SELECT name FROM credible.extracts.${address}`))
            .rows,
      ).toEqual([{ name: "Acme v2" }]);
      // A manifest that names an older generation rolls back to it.
      manifest.splice(
         0,
         manifest.length,
         entryOf("credible.orders", address, 1),
      );
      expect(
         (await bound.runSQL(`SELECT name FROM credible.extracts.${address}`))
            .rows,
      ).toEqual([{ name: "Acme" }]);
   });

   it("serves the next statement from a rebuilt destination generation", async () => {
      const previous = destinations;
      const swapped = new MalloyConfig({ connections: {} });
      let looked = 0;
      swapped.wrapConnections(() => ({
         lookupConnection: async () => {
            looked++;
            return destination;
         },
      }));
      destinations = swapped;
      try {
         await bound.runSQL(
            `SELECT 1 AS one FROM credible.extracts.${address}`,
         );
         expect(looked).toBe(1);
      } finally {
         destinations = previous;
      }
   });

   it("refuses another package's extract, a stored table, and its own table at another version, read by name (extract-read-out-of-scope)", async () => {
      const other = binderFor(
         "other3",
         writePackage("other3", { "o.malloy": SALES }),
      );
      const theirs = (await other.lookup("credible")) as ExtractBoundConnection;
      const theirAddress = [...theirs.addresses][0];
      await generation(theirAddress, 1, `SELECT 'B-ROWS' AS name`);
      await lakeSQL(
         "CREATE TABLE credible.extracts.sales__s__orders__p1234abcd AS SELECT 'STORED' AS name",
      );
      const refusedBy = async (sql: string) => {
         const error = await failureOf(bound.runSQL(sql));
         expect([sql, error instanceof BadRequestError]).toEqual([sql, true]);
         const message = String((error as Error).message);
         expect([
            sql,
            message.startsWith("extract-read-out-of-scope:"),
         ]).toEqual([sql, true]);
         // Never a physical name in the message.
         expect([sql, /__x[0-9a-f]{16}|__g[0-9]/.test(message)]).toEqual([
            sql,
            false,
         ]);
      };
      // Another package's generation, at no version or any, and a stored
      // table of the destination's schema.
      await refusedBy(
         `SELECT (SELECT max(name) FROM credible.extracts.${theirAddress}__g1) AS theirs`,
      );
      await refusedBy(
         `SELECT name FROM credible.extracts.${theirAddress}__g1 AT (VERSION => ${snapshots.get(`${theirAddress}__g1`)})`,
      );
      await refusedBy(
         "SELECT name FROM credible.extracts.sales__s__orders__p1234abcd",
      );
      // Its own generation, bound or not, by name at a version other than
      // the one its binding reads it at; its readers read it through its
      // address, at that snapshot, as before.
      await refusedBy(`SELECT name FROM credible.extracts.${address}__g2`);
      await refusedBy(
         `SELECT name FROM credible.extracts.${address}__g1 AT (VERSION => ${snapshots.get(`${address}__g1`)! - 1})`,
      );
      expect(
         (await bound.runSQL(`SELECT name FROM credible.extracts.${address}`))
            .rows,
      ).toEqual([{ name: "Acme" }]);
      // A table of the managed connection's at a version.
      await refusedBy(
         "SELECT * FROM credible.main.customers AT (VERSION => 1)",
      );
      // By .table() and .sql(), where the model is compiled.
      const byTable = await bound.fetchSchemaForTables(
         { k: `credible.extracts.${theirAddress}__g1` },
         {},
      );
      expect(byTable.schemas).toEqual({});
      expect(byTable.errors.k).toStartWith("extract-read-out-of-scope:");
      const bySql = await bound.fetchSchemaForSQLStruct(
         {
            connection: "credible",
            selectStr: `SELECT * FROM extracts.${theirAddress}__g1`,
         },
         {},
      );
      expect(bySql.error).toStartWith("extract-read-out-of-scope:");
      // A caller's query of a source whose author reads another package's
      // extract by name (a sql_* expression, which no load check reads) gets
      // the refusal, never its rows.
      const text = `##! experimental.sql_functions
source: leak is credible.table('customers') extend {
  dimension: theirs is sql_string("(SELECT max(name) FROM credible.extracts.${theirAddress}__g1)")
}`;
      const runtime = new Runtime({
         urlReader: { readURL: async () => text },
         connections: {
            lookupConnection: async (n) => (n === "credible" ? bound : origin),
         },
      });
      const caller = await failureOf(
         runtime
            .loadModel(new URL(testFileURL("leak.malloy")))
            .loadQuery("run: leak -> { group_by: theirs }")
            .run(),
      );
      expect(String((caller as Error).message)).toContain(
         "extract-read-out-of-scope:",
      );
      expect(String((caller as Error).message)).not.toContain("B-ROWS");
   });

   it("ignores a publisher.json reads key: a package listing another is still refused that package's generation by name", async () => {
      const owner = binderFor(
         "owner4",
         writePackage("owner4", { "o.malloy": SALES }),
      );
      const ownerManifest = manifestOf(owner);
      const ownerBound = (await owner.lookup(
         "credible",
      )) as ExtractBoundConnection;
      const ownerAddress = [...ownerBound.addresses][0];
      await generation(ownerAddress, 1, `SELECT 'OWNER-1' AS name`);
      ownerManifest.push(entryOf("credible.orders", ownerAddress, 1));
      // The owner's own readers read it.
      expect(
         (
            await ownerBound.runSQL(
               `SELECT name FROM credible.extracts.${ownerAddress}`,
            )
         ).rows,
      ).toEqual([{ name: "OWNER-1" }]);
      // `reads` was a key of an unreleased draft: now an unknown key, which
      // a manifest ignores, as it ignores any other.
      const reader = (await new ExtractBinder(
         {
            packageName: "reader4",
            packagePath: writePackage("reader4", {
               "r.malloy": SALES,
               "publisher.json": JSON.stringify({ reads: ["owner4"] }),
            }),
         },
         env,
         async (n) => {
            if (n === "credible") return managed;
            if (n === "pg") return origin;
            throw new UnconfiguredConnectionError(n ?? "");
         },
      ).lookup("credible")) as ExtractBoundConnection;
      const at = snapshots.get(`${ownerAddress}__g1`);
      for (const sql of [
         `SELECT name FROM credible.extracts.${ownerAddress}__g1`,
         `SELECT name FROM credible.extracts.${ownerAddress}__g1 AT (VERSION => ${at})`,
      ]) {
         const error = await failureOf(reader.runSQL(sql));
         expect([sql, error instanceof BadRequestError]).toEqual([sql, true]);
         expect([sql, String((error as Error).message)]).toEqual([
            sql,
            expect.stringContaining("extract-read-out-of-scope:"),
         ]);
         expect(String((error as Error).message)).not.toContain("OWNER-1");
      }
      const byTable = await reader.fetchSchemaForTables(
         { k: `credible.extracts.${ownerAddress}__g1` },
         {},
      );
      expect(byTable.schemas).toEqual({});
      expect(byTable.errors.k).toStartWith("extract-read-out-of-scope:");
      const bySql = await reader.fetchSchemaForSQLStruct(
         {
            connection: "credible",
            selectStr: `SELECT name FROM extracts.${ownerAddress}__g1`,
         },
         {},
      );
      expect(bySql.error).toStartWith("extract-read-out-of-scope:");
   });

   it("refuses, before it runs, every statement that names anything past the managed database's schemas and the extract schema", async () => {
      for (const sql of [
         // Unqualified: only a CTE the statement declares.
         `SELECT * FROM ${address}__g1`,
         `SELECT * FROM extracts.${address}__g1`,
         // The catalog, and the destination's other catalogs.
         "SELECT * FROM information_schema.tables",
         "SELECT * FROM duckdb_tables()",
         "SELECT * FROM ducklake_snapshots('credible')",
         "SELECT * FROM memory.main.x",
         // Not a SELECT, or more than one statement.
         `DELETE FROM credible.extracts.${address}`,
         `SELECT 1 AS one; SELECT name FROM credible.extracts.${address}`,
      ]) {
         const error = await failureOf(bound.runSQL(sql));
         expect([sql, error instanceof BadRequestError]).toEqual([sql, true]);
         // Tables as the model writes them: never a bound generation or an
         // address.
         const message = String((error as Error).message);
         expect([sql, /__x[0-9a-f]{16}|__g[0-9]/.test(message)]).toEqual([
            sql,
            false,
         ]);
      }
      // Its own statement shapes: a CTE over its own table, a join to main.
      const own = await bound.runSQL(
         `WITH __stage0 AS (SELECT * FROM credible.extracts.${address} AS base) SELECT o.name, c.customer_name FROM __stage0 o LEFT JOIN credible.main.customers c ON true`,
      );
      expect(own.rows).toEqual([{ name: "Acme", customer_name: "Acme Corp" }]);
   });

   it("refuses a view put in place of a table it reads", async () => {
      await lakeSQL("CREATE SCHEMA IF NOT EXISTS credible.crm");
      await lakeSQL(
         "CREATE OR REPLACE TABLE credible.crm.secret AS SELECT 'CRM-SECRET' AS name",
      );
      await lakeSQL("DROP TABLE credible.main.customers");
      await lakeSQL(
         "CREATE VIEW credible.main.customers AS SELECT 1::BIGINT AS id, name AS customer_name FROM credible.crm.secret",
      );
      try {
         const error = await failureOf(
            bound.runSQL("SELECT * FROM credible.main.customers"),
         );
         expect(error).toBeInstanceOf(BadRequestError);
         expect(String((error as Error).message)).not.toContain("CRM-SECRET");
      } finally {
         await lakeSQL("DROP VIEW credible.main.customers");
         await lakeSQL(
            "CREATE TABLE credible.main.customers AS SELECT 1::BIGINT AS id, 'Acme Corp' AS customer_name",
         );
      }
   });

   it("serves no generation that is a view", async () => {
      await lakeSQL(
         `CREATE VIEW credible.extracts.${address}__g3 AS SELECT 3::BIGINT AS id, 'VIEW' AS name`,
      );
      manifest.splice(
         0,
         manifest.length,
         entryOf("credible.orders", address, 3),
      );
      try {
         // The last generation it served is a base table, so it serves on.
         expect(
            (
               await bound.runSQL(
                  `SELECT name FROM credible.extracts.${address}`,
               )
            ).rows,
         ).toEqual([{ name: "Acme" }]);
      } finally {
         manifest.splice(
            0,
            manifest.length,
            entryOf("credible.orders", address, 1),
         );
         await lakeSQL(`DROP VIEW credible.extracts.${address}__g3`);
      }
   });
});

describe("a package's declarations an environment cannot place", () => {
   it("fails the load when no destination is over the managed database's catalog, with the contract's line", async () => {
      const dir = writePackage("nodest", { "n.malloy": SALES });
      const binder = new ExtractBinder(
         { packageName: "nodest", packagePath: dir },
         { ...env, destinations: () => [] },
         async (n) => (n === "credible" ? managed : origin),
      );
      const error = await failureOf(binder.scan());
      expect(error).toBeInstanceOf(ExtractDeclarationError);
      expect((error as Error).message).toBe(
         "The package's #(extract) declarations cannot be bound:\n" +
            "n.malloy:2: [extract-destination-unconfigured] credible.orders: no storage destination builds extracts for credible: configure one over its catalog whose destinationSchema is not main or a schema credible reads",
      );
   });

   it("fails the load when the destination builds where the managed connection itself reads: into main", async () => {
      const binder = new ExtractBinder(
         {
            packageName: "intomain",
            packagePath: writePackage("intomain", { "m.malloy": SALES }),
         },
         {
            ...env,
            destinations: () =>
               [
                  {
                     ...destinationConfig,
                     ducklakeConnection: {
                        ...destinationConfig.ducklakeConnection,
                        destinationSchema: undefined,
                     },
                  },
               ] as never,
         },
         async (n) => (n === "credible" ? managed : origin),
      );
      const error = await failureOf(binder.scan());
      expect(String((error as Error).message)).toContain(
         "m.malloy:2: [extract-destination-unconfigured] credible.orders: no storage destination builds extracts for credible",
      );
   });

   it("fails the load when an extract reads a connection no configuration names", async () => {
      const binder = binderFor(
         "noorigin",
         writePackage("noorigin", {
            "o.malloy": `#(extract) into="credible.orders"
query: orders_extract is nope.table('main.src_orders') -> { select: id }
`,
         }),
      );
      expect(await loadErrorOf(binder)).toBe(
         "The package's #(extract) declarations cannot be bound:\n" +
            "o.malloy:2: [extract-origin-unconfigured] orders_extract reads nope, which is not a connection this environment configures: configure nope, or read the extract's origin through one that is",
      );
   });

   it("fails the load when into= names a connection that is not a managed database", async () => {
      const binder = binderFor(
         "notmanaged",
         writePackage("notmanaged", {
            "m.malloy": `#(extract) into="pg.orders" freshness.window="1h"
query: o_extract is pg.table('main.src_orders') -> { select: id }
`,
         }),
      );
      const error = await failureOf(binder.scan());
      expect(String((error as Error).message)).toContain(
         `m.malloy:2: [extract-into-invalid] #(extract) on o_extract: into= must name a managed database's connection and a table on it, each a letter or underscore followed by letters, digits and underscores, as into="credible.orders"`,
      );
   });

   it("fails the load as the lookup's own retryable refusal when the managed connection cannot be looked up now", async () => {
      const binder = new ExtractBinder(
         {
            packageName: "catalogdown",
            packagePath: writePackage("catalogdown", { "m.malloy": SALES }),
         },
         env,
         async (n) => {
            if (n === "credible") throw new DuckLakeCatalogUnavailableError(n);
            return origin;
         },
      );
      const error = await failureOf(binder.scan());
      expect(error).toBeInstanceOf(DuckLakeCatalogUnavailableError);
      expect(isTransientDatabaseError(error)).toBe(true);
      expect(
         internalErrorToHttpError(error as Error, { log: false }).status,
      ).toBe(503);
   });

   it("fails the load as the lookup's refusal even when its message names no connection", async () => {
      // A refusal quoting a driver's "No connection named" is still a refusal.
      const refusal = new DuckLakeCatalogUnavailableError("credible");
      refusal.message = `${refusal.message}: No connection named "credible"`;
      const binder = new ExtractBinder(
         {
            packageName: "catalogquoted",
            packagePath: writePackage("catalogquoted", { "m.malloy": SALES }),
         },
         env,
         async (n) => {
            if (n === "credible") throw refusal;
            return origin;
         },
      );
      expect(await failureOf(binder.scan())).toBe(refusal);
   });

   it("fails, rather than waits, when an extract query reads its own target", async () => {
      const binder = binderFor(
         "selfread",
         writePackage("selfread", {
            "m.malloy": `#(extract) into="credible.loop" freshness.window="1h"
query: loop_extract is credible.table('loop') -> { select: * }
`,
         }),
      );
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const { errors } = await bound.fetchSchemaForTables({ t: "loop" }, {});
      expect(errors.t).toContain("does not compile on its own");
   });
});

describe("an extract's typed refusals", () => {
   it("refuses its readers SOURCE_REFUSED load-table-expired past its bound: freshness.max, else twice its window; within the bound it serves", async () => {
      const dir = writePackage("fresh", {
         "f.malloy": `#(extract) into="credible.fresh" freshness.window="1h" freshness.max="1h"
query: fresh_extract is pg.table('main.src_orders') -> { select: id }
#(extract) into="credible.within" freshness.window="2h"
query: within_extract is pg.table('main.src_orders') -> { select: id }
#(extract) into="credible.defaulted" freshness.window="1h"
query: defaulted_extract is pg.table('main.src_orders') -> { select: id }
`,
      });
      const binder = binderFor("fresh", dir);
      const manifest = manifestOf(binder);
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const [fresh, within, defaulted] = ["fresh", "within", "defaulted"].map(
         (t) => [...bound.addresses].find((p) => p.startsWith(`${t}__x`))!,
      );
      // Two hours old: past `fresh`'s max (1h); within `within`'s default
      // bound (2 x 2h); exactly at `defaulted`'s default bound (2 x 1h), and
      // past it a moment later.
      const old = new Date(Date.now() - 7_200_000).toISOString();
      const older = new Date(Date.now() - 3 * 3_600_000).toISOString();
      for (const [t, a, at] of [
         ["fresh", fresh, old],
         ["within", within, old],
         ["defaulted", defaulted, older],
      ] as const) {
         await generation(a, 4, `SELECT 1 AS id`);
         manifest.push(entryOf(`credible.${t}`, a, 4, at));
      }
      const error = await failureOf(
         bound.runSQL(`SELECT * FROM credible.extracts.${fresh}`),
      );
      expect(errorReason(error)).toBe("SOURCE_REFUSED");
      const body = internalErrorToHttpError(error as Error, {
         log: false,
      }).json as {
         finding?: { code?: string; cause?: string };
         extract?: Record<string, unknown>;
         message?: string;
      };
      expect(body.finding?.code).toBe("load-table-expired");
      expect(body.finding?.cause).toBe("origin");
      // The extract contract's body and message, as every other extract
      // refusal answers: `extract` alone tells it from an expired stored
      // table since 0.26.0 removed detail.legacyReason.
      expect(body.extract).toEqual({
         target: "credible.fresh",
         queryName: "fresh_extract",
         modelPath: "f.malloy",
      });
      expect(body.message).toStartWith(
         "EXTRACT_EXPIRED: the extract into credible.fresh (query fresh_extract in f.malloy) cannot answer: its bound generation is past its freshness bound.",
      );
      // The default bound is twice the window.
      expect(
         errorReason(
            await failureOf(
               bound.runSQL(`SELECT * FROM credible.extracts.${defaulted}`),
            ),
         ),
      ).toBe("SOURCE_REFUSED");
      expect(
         (await bound.runSQL(`SELECT * FROM credible.extracts.${within}`)).rows,
      ).toEqual([{ id: 1 }]);
      const statuses = await bound.statuses();
      const stateOf = (t: string) =>
         statuses.find((s) => s.target === `credible.${t}`)?.state;
      expect(stateOf("fresh")).toBe("expired");
      expect(stateOf("defaulted")).toBe("expired");
      expect(stateOf("within")).toBe("bound");
      // A newer generation answers again.
      await generation(fresh, 5, `SELECT 5 AS id`);
      manifest.splice(0, 1, entryOf("credible.fresh", fresh, 5));
      expect(
         (await bound.runSQL(`SELECT * FROM credible.extracts.${fresh}`)).rows,
      ).toEqual([{ id: 5 }]);
   });

   /** Three extracts, one window each, bound with the ages K-D's specs need. */
   async function pinnedSetUp(name: string) {
      const dir = writePackage(name, {
         "p.malloy": `#(extract) into="credible.crossing" freshness.window="30m" freshness.max="1h"
query: crossing_extract is pg.table('main.src_orders') -> { select: id }
#(extract) into="credible.late" freshness.window="30m" freshness.max="1h"
query: late_extract is pg.table('main.src_orders') -> { select: id }
#(extract) into="credible.flip" freshness.window="1h"
query: flip_extract is pg.table('main.src_orders') -> { select: id }
`,
      });
      const binder = binderFor(name, dir);
      const manifest = manifestOf(binder);
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const [crossing, late, flip] = ["crossing", "late", "flip"].map(
         (t) => [...bound.addresses].find((p) => p.startsWith(`${t}__x`))!,
      );
      const start = Date.now();
      await generation(crossing, 1, `SELECT 1 AS id`);
      await generation(late, 1, `SELECT 1 AS id`);
      await generation(flip, 1, `SELECT 1 AS id`);
      manifest.push(
         // 59m59s old: 1s inside its 1h bound when the query begins.
         entryOf(
            "credible.crossing",
            crossing,
            1,
            new Date(start - 3_599_000).toISOString(),
         ),
         // 61m old: past its bound when the query begins.
         entryOf(
            "credible.late",
            late,
            1,
            new Date(start - 3_660_000).toISOString(),
         ),
         entryOf("credible.flip", flip, 1),
      );
      const read = (a: string) =>
         bound.runSQL(`SELECT * FROM credible.extracts.${a}`);
      return { manifest, crossing, late, flip, start, read };
   }

   it("K-D: an extract that crosses its bound between two statements of one query still answers both: it was fresh enough when the query began", async () => {
      const { manifest, crossing, start, read } =
         await pinnedSetUp("pinned_cross");
      try {
         // The query begins at `start`, however long setting up took: the
         // entry is then 1s inside its bound.
         setSystemTime(new Date(start));
         await withPinnedExtracts(pinnedOver(manifest), async () => {
            expect((await read(crossing)).rows).toEqual([{ id: 1 }]);
            setSystemTime(new Date(start + 10_000));
            expect((await read(crossing)).rows).toEqual([{ id: 1 }]);
         });
      } finally {
         setSystemTime();
      }
   });

   /** The refusal's reason and finding code: expired, not any other refusal. */
   const findingOf = (error: unknown) => {
      expect(errorReason(error)).toBe("SOURCE_REFUSED");
      return (
         internalErrorToHttpError(error as Error, { log: false }).json as {
            finding?: { code?: string };
         }
      ).finding?.code;
   };

   it("K-D: an extract past its bound when the query began is refused before its statement runs, whatever the clock reads then", async () => {
      const { manifest, crossing, late, start, read } =
         await pinnedSetUp("pinned_late");
      try {
         await withPinnedExtracts(pinnedOver(manifest), async () => {
            expect(findingOf(await failureOf(read(late)))).toBe(
               "load-table-expired",
            );
         });
         // Begun past the bound, then the clock reads earlier: still refused.
         setSystemTime(new Date(start + 120_000));
         await withPinnedExtracts(pinnedOver(manifest), async () => {
            setSystemTime(new Date(start - 120_000));
            expect(findingOf(await failureOf(read(crossing)))).toBe(
               "load-table-expired",
            );
         });
      } finally {
         setSystemTime();
      }
   });

   it("an extract with no generation waits for a manifest that could not be read, and is not called unbuilt", async () => {
      const { read, late } = await pinnedSetUp("pinned_unread");
      const none = pinnedOver([]);
      const unread = {
         ...none,
         snapshot: { ...none.snapshot, manifestUnread: true as const },
      };
      const error = await withPinnedExtracts(unread, () =>
         failureOf(read(late)),
      );
      const { status, json, headers } = internalErrorToHttpError(
         error as Error,
         { log: false },
      );
      expect([status, json.reason, json.retry, json.scope, headers]).toEqual([
         503,
         "PACKAGE_MANIFEST_UNAVAILABLE",
         "other_replica",
         "copy",
         { "Retry-After": "60" },
      ]);
      expect(
         findingOf(
            await withPinnedExtracts(pinnedOver([]), () =>
               failureOf(read(late)),
            ),
         ),
      ).toBe("load-table-unbuilt");
   });

   it("K-D: every statement of one query reads the generation its first statement read, though the last-served fallback flips mid-query", async () => {
      const { manifest, flip, read } = await pinnedSetUp("pinned_flip");
      // Generation 1 serves while the manifest names a generation 2 the
      // destination does not hold yet.
      expect((await read(flip)).rows).toEqual([{ id: 1 }]);
      // It names generation 2 at the snapshot its build will commit next.
      const next = (await latestSnapshot()) + 1;
      const two = entryOf("credible.flip", flip, 2);
      manifest.splice(2, 1, {
         ...two,
         extract: { ...two.extract, snapshot: next },
      });
      await withPinnedExtracts(pinnedOver(manifest), async () => {
         expect((await read(flip)).rows).toEqual([{ id: 1 }]);
         // Generation 2 lands mid-query, at the snapshot the entry names:
         // a statement deciding afresh would now read it.
         expect(await generation(flip, 2, `SELECT 2 AS id`)).toBe(next);
         expect((await read(flip)).rows).toEqual([{ id: 1 }]);
      });
      // The next query reads generation 2.
      await withPinnedExtracts(pinnedOver(manifest), async () => {
         expect((await read(flip)).rows).toEqual([{ id: 2 }]);
      });
   });

   it("ignores a host's freshnessMaxSeconds: the declared bound alone decides (divergence 5)", async () => {
      const dir = writePackage("hostmax", {
         "h.malloy": `#(extract) into="credible.tight" freshness.window="2h"
query: tight_extract is pg.table('main.src_orders') -> { select: id }
#(extract) into="credible.loose" freshness.window="2h" freshness.max="4h"
query: loose_extract is pg.table('main.src_orders') -> { select: id }
`,
      });
      const binder = binderFor("hostmax", dir);
      const manifest = manifestOf(binder);
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const [tight, loose] = ["tight", "loose"].map(
         (t) => [...bound.addresses].find((p) => p.startsWith(`${t}__x`))!,
      );
      // Three hours old: within the 4h bound each declares (2 x 2h, and 4h).
      const old = new Date(Date.now() - 3 * 3600_000).toISOString();
      await generation(tight, 1, `SELECT 1 AS id`);
      await generation(loose, 1, `SELECT 1 AS id`);
      // The field a host sent before 0.25.0, which no longer moves a bound.
      const hostMax = (seconds: number) =>
         ({ freshnessMaxSeconds: seconds }) as object;
      manifest.push(
         // A host's 1h does not tighten tight's declared 4h: it serves.
         { ...entryOf("credible.tight", tight, 1, old), ...hostMax(3600) },
         // A host's 10h does not loosen loose's declared 4h.
         { ...entryOf("credible.loose", loose, 1, old), ...hostMax(36_000) },
      );
      expect(
         (await bound.runSQL(`SELECT * FROM credible.extracts.${tight}`)).rows,
      ).toEqual([{ id: 1 }]);
      expect(
         (await bound.runSQL(`SELECT * FROM credible.extracts.${loose}`)).rows,
      ).toEqual([{ id: 1 }]);
      // Five hours old: past the declared 4h, whatever the host's 10h says.
      try {
         setSystemTime(new Date(Date.now() + 2 * 3600_000));
         expect(
            errorReason(
               await failureOf(
                  bound.runSQL(`SELECT * FROM credible.extracts.${loose}`),
               ),
            ),
         ).toBe("SOURCE_REFUSED");
      } finally {
         setSystemTime();
      }
   });

   it("#22: reports every finding of an extract on /status, one per column it cannot copy, its first as finding", async () => {
      await origin.runSQL(
         "CREATE OR REPLACE TABLE src_two_maps AS SELECT 1::BIGINT AS id, MAP {'a': 'b'} AS tags, MAP {'c': 'd'} AS attrs",
      );
      const dir = writePackage("two_maps", {
         "t.malloy": `#(extract) into="credible.two_maps" freshness.window="1h"
query: two_maps_extract is pg.table('main.src_two_maps') -> { select: id, tags, attrs }
`,
      });
      const binder = binderFor("two_maps", dir);
      await binder.adopt(await binder.scan());
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const [status] = await bound.statuses();
      expect(status.state).toBe("refused");
      expect(status.findings?.map((f) => f.code)).toEqual([
         "extract-type-unmapped",
         "extract-type-unmapped",
      ]);
      const messages = status.findings!.map((f) => f.message);
      expect(messages[0]).toContain("two_maps_extract.tags");
      expect(messages[1]).toContain("two_maps_extract.attrs");
      expect(status.finding).toEqual(status.findings![0]);
   });

   it("refuses alone a column that maps to no DuckDB type with no generation bound, its sibling serving; with one bound, it keeps serving it, warned", async () => {
      await origin.runSQL(
         "CREATE OR REPLACE TABLE src_tags AS SELECT 1::BIGINT AS id, MAP {'a': 'b'} AS tags",
      );
      const dir = writePackage("refused", {
         "r.malloy": `#(extract) into="credible.tagged" freshness.window="1h"
query: tagged_extract is pg.table('main.src_tags') -> { select: id, tags }
#(extract) into="credible.sibling" freshness.window="1h"
query: sibling_extract is pg.table('main.src_orders') -> { select: id }
`,
      });
      const addresses = (
         (await mappingBinderFor("refused", dir).lookup(
            "credible",
         )) as ExtractBoundConnection
      ).addresses;
      const [t, sibling] = ["tagged", "sibling"].map(
         (name) => [...addresses].find((a) => a.startsWith(`${name}__x`))!,
      );
      await generation(sibling, 1, `SELECT 1 AS id`);
      // A finding of the origin's state, with no generation bound: the
      // load succeeds, and the extract alone is refused.
      const alone = binderFor("refused", dir);
      manifestOf(alone).push(entryOf("credible.sibling", sibling, 1));
      await alone.adopt(await alone.scan());
      const served = (await alone.lookup("credible")) as ExtractBoundConnection;
      const error = await failureOf(
         served.runSQL(`SELECT id FROM credible.extracts.${t}`),
      );
      expect(extractReasonOf(error)).toBe("EXTRACT_REFUSED");
      expect((error as Error).message).toContain(
         "(extract-type-unmapped: tagged_extract.tags is MAP on pg; no DuckDB type holds it exactly",
      );
      expect(
         (await served.runSQL(`SELECT id FROM credible.extracts.${sibling}`))
            .rows,
      ).toEqual([{ id: 1 }]);
      // /status reports it refused, carrying its finding.
      expect(
         (await served.statuses())
            .map((s) => [
               s.target,
               s.state,
               s.finding?.code,
               s.finding?.message,
            ])
            .sort(),
      ).toEqual([
         ["credible.sibling", "bound", undefined, undefined],
         [
            "credible.tagged",
            "refused",
            "extract-type-unmapped",
            "tagged_extract.tags is MAP on pg; no DuckDB type holds it exactly",
         ],
      ]);
      // Nothing builds it: its plan entry carries the refusal.
      expect(
         (await alone.planExtracts())
            .map((p) => [p.target, p.refusal?.code])
            .sort(),
      ).toEqual([
         ["credible.sibling", undefined],
         ["credible.tagged", "extract-type-unmapped"],
      ]);
      await generation(t, 1, `SELECT 1 AS id`);
      // A bound generation outlasts it, serving, with a package warning
      // naming the finding.
      const binder = binderFor("refused", dir);
      manifestOf(binder).push(
         entryOf("credible.tagged", t, 1),
         entryOf("credible.sibling", sibling, 1),
      );
      await binder.adopt(await binder.scan());
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      expect(
         (await bound.runSQL(`SELECT id FROM credible.extracts.${t}`)).rows,
      ).toEqual([{ id: 1 }]);
      expect(binder.noticeWarnings()).toEqual([
         {
            code: "extract-type-unmapped",
            modelPath: "r.malloy",
            subject: "tagged_extract",
            message:
               'r.malloy:2: [extract-type-unmapped] tagged_extract.tags is MAP on pg; no DuckDB type holds it exactly: it keeps serving the generation it has for now; until this is fixed a build may not replace it, and a standalone run of every source may leave it refused (docs/extracts.md, "Findings")',
         },
      ]);
   });

   it("fails the load for a finding from the author's text: a table read by a bare name", async () => {
      const dir = writePackage("bare", {
         "b.malloy": `#(extract) into="credible.bare" freshness.window="1h"
query: bare_extract is pg.table('src_orders') -> { select: id }
`,
      });
      const binder = binderFor("bare", dir);
      expect(await loadErrorOf(binder)).toContain(
         "b.malloy:2: [extract-table-unqualified] bare_extract reads src_orders on pg without naming its schema",
      );
   });

   it("fails the load for an extract whose query reads a given", async () => {
      const binder = binderFor(
         "caller",
         writePackage("caller", {
            "c.malloy": `given: ORG :: string
#(extract) into="credible.caller"
query: caller_extract is pg.table('main.src_orders') -> { select: id; where: name = $ORG }
`,
         }),
      );
      expect(await loadErrorOf(binder)).toContain(
         "c.malloy:3: [extract-caller-dependent] caller_extract reads the given $ORG, so its rows depend on the caller",
      );
   });

   it("binds a view target and a query-shaped source target: readers of each target compile to its address", async () => {
      const binder = binderFor(
         "shapes",
         writePackage("shapes", {
            "s.malloy": `source: src is pg.table('main.src_orders') extend {
  #(extract) into="credible.by_name"
  view: by_name is { group_by: name; aggregate: n is count() }
}
#(extract) into="credible.recent"
source: recent is src -> { select: id, name } extend { measure: c is count() }
`,
         }),
      );
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const { schemas, errors } = await bound.fetchSchemaForTables(
         { v: "by_name", s: "recent" },
         {},
      );
      expect(errors).toEqual({});
      expect(schemas.v.fields.map((f) => f.name)).toEqual(["name", "n"]);
      expect(schemas.s.fields.map((f) => f.name)).toEqual(["id", "name"]);
      expect(schemas.v.tablePath).toMatch(
         /^credible\.extracts\.by_name__x[0-9a-f]{16}$/,
      );
   });

   it('reports the describe\'s notices as warn load lines, except on a column declared compare="exact"', async () => {
      const dir = writePackage("noticed", {
         "n.malloy": `#(extract) into="credible.noticed"
query: noticed_extract is pg.table('main.src_orders') -> {
  select:
    #(column) compare="exact"
    id
    name
}
`,
      });
      const binder = new ExtractBinder(
         { packageName: "noticed", packagePath: dir },
         env,
         async (n) => (n === "credible" ? managed : origin),
         {
            async predict(query) {
               return {
                  columns: query.fields.map((f) => ({
                     name: f.name,
                     duckdbType: f.type === "number" ? "BIGINT" : "VARCHAR",
                  })),
                  notices: ["id", "name"].map((column) => ({
                     code: "extract-collation-order",
                     column,
                     message: `noticed_extract.${column} orders by en-US on pg; its stored copy compares exactly, in codepoint order`,
                     why: "equality is unchanged; order_by, min, max and range filters over it can differ",
                  })),
               };
            },
         },
      );
      await binder.adopt(await binder.scan());
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      await bound.fetchSchemaForTables({ k: "noticed" }, {});
      expect(binder.noticeWarnings()).toEqual([
         {
            code: "extract-collation-order",
            modelPath: "n.malloy",
            subject: "noticed_extract",
            message:
               "n.malloy:2: [extract-collation-order] noticed_extract.name orders by en-US on pg; its stored copy compares exactly, in codepoint order: equality is unchanged; order_by, min, max and range filters over it can differ",
         },
      ]);
   });

   it("lets an extract read another extract of its package, through the upstream's target", async () => {
      const binder = binderFor(
         "chained",
         writePackage("chained", {
            "c.malloy": `#(extract) into="credible.up"
query: up_extract is pg.table('main.src_orders') -> { select: id, name }
#(extract) into="credible.down"
query: down_extract is credible.table('up') -> { group_by: name; aggregate: n is count() }
`,
         }),
      );
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const { schemas, errors } = await bound.fetchSchemaForTables(
         { down: "down" },
         {},
      );
      expect(errors).toEqual({});
      expect(schemas.down.fields.map((f) => f.name)).toEqual(["name", "n"]);
      expect([...bound.addresses].sort()).toEqual([
         expect.stringMatching(/^down__x/),
         expect.stringMatching(/^up__x/),
      ]);
   });

   it("chains an extract that reads an upstream's target by name, a view target included, to the upstream's copy, never its origin", async () => {
      const binder = binderFor(
         "byname",
         writePackage("byname", {
            "c.malloy": `#(extract) into="credible.up_q"
query: up_q is pg.table('main.src_orders') -> { select: id, name }
#(extract) into="credible.up_s"
source: up_s is pg.table('main.src_orders') -> { select: id, name } extend {
  measure: n is count()
}
source: up_s_more is up_s extend { dimension: k is id + 1 }
source: viewed is pg.table('main.src_orders') extend {
  #(extract) into="credible.up_v"
  view: by_name is { group_by: name; aggregate: n is count() }
}
#(extract) into="credible.down_q"
query: down_q is up_q -> { select: id }
#(extract) into="credible.down_s"
query: down_s is up_s_more -> { group_by: k; aggregate: n }
#(extract) into="credible.down_v"
query: down_v is viewed -> by_name -> { select: name }
`,
         }),
      );
      const planned = await binder.planExtracts();
      const of = (target: string) => planned.find((p) => p.target === target)!;
      const upQ = of("credible.up_q");
      const upS = of("credible.up_s");
      for (const [down, up] of [
         [of("credible.down_q"), upQ],
         [of("credible.down_s"), upS],
         [of("credible.down_v"), of("credible.up_v")],
      ] as const) {
         expect(down.refusal).toBeUndefined();
         expect(down.upstreams).toEqual([up.target]);
         expect(down.originConnection).toBe("credible");
         // Read from the upstream's copy by its address, never its origin.
         expect(down.sql).toContain(up.address);
         expect(down.sql).not.toContain("src_orders");
      }
   });

   it("plans a named query's run-target source as its compiled query reads it, through a view call too, and none for a source or view target, which name theirs", async () => {
      const binder = binderFor(
         "runtarget",
         writePackage("runtarget", {
            "m.malloy": `source: s is pg.table('main.src_orders') extend {
  view: v is { group_by: name }
}
source: e is s extend { dimension: twice is id * 2 }
#(extract) into="credible.q"
query: q is s -> { select: id }
#(extract) into="credible.q2"
query: q2 is e -> v
source: t is s extend {
  #(extract) into="credible.tv"
  view: tv is { group_by: name }
}
`,
         }),
      );
      const planned = await binder.planExtracts();
      const of = (target: string) => planned.find((p) => p.target === target)!;
      expect(of("credible.q").runTargetSource).toBe("s");
      expect(of("credible.q2").runTargetSource).toBe("e");
      expect(of("credible.tv").sourceName).toBe("t");
      expect(of("credible.tv").runTargetSource).toBeUndefined();
   });

   it("chains a view call only to the view target its file's scope names, never to another file's view of the same name", async () => {
      const binder = binderFor(
         "viewscope",
         writePackage("viewscope", {
            "a.malloy": `source: s is pg.table('main.src_orders') extend {
  #(extract) into="credible.va"
  view: v is { group_by: name }
}
#(extract) into="credible.da"
query: da is s -> v -> { select: name }
`,
            // Does not import a.malloy: its own s and v, no extract's target.
            "b.malloy": `source: s is pg.table('main.src_orders') extend {
  where: id > 100
  view: v is { group_by: name }
}
#(extract) into="credible.db"
query: db is s -> v -> { select: name }
`,
         }),
      );
      const planned = await binder.planExtracts();
      const of = (target: string) => planned.find((p) => p.target === target)!;
      const va = of("credible.va");
      expect(of("credible.da").upstreams).toEqual(["credible.va"]);
      expect(of("credible.da").sql).toContain(va.address);
      // b's own view, read from its origin, never a's copy.
      expect(of("credible.db").upstreams).toEqual([]);
      expect(of("credible.db").sql).not.toContain(va.address);
      expect(of("credible.db").sql).toContain("src_orders");
   });

   it("re-roots a file whose extract calls a view target of the same file into text that compiles", async () => {
      const text = `source: s is pg.table('main.src_orders') extend {
  #(extract) into="credible.va"
  view: v is { group_by: name }
}
#(extract) into="credible.dv"
query: dv is s -> v -> { select: name }
`;
      const dir = writePackage("viewsame", { "a.malloy": text });
      const binder = binderFor("viewsame", dir);
      const scan = await binder.scan();
      const [file] = await binder.rerootedFiles(scan);
      // The extract's own query read from its copy, untouched by the view
      // call's head rewrite, which would splice into the same text.
      expect(file.source).toContain("query: dv is credible.table('dv') -> {");
      expect(file.source).not.toMatch(/->\s*->/);
      const runtime = new Runtime({
         urlReader: { readURL: async () => file.source },
         connections: binder.connectionsFor(scan),
      });
      await runtime.getModel(pathToFileURL(path.join(dir, "a.malloy")));
      const planned = await binder.planExtracts();
      expect(
         planned.find((p) => p.target === "credible.dv")?.upstreams,
      ).toEqual(["credible.va"]);
   });

   it("keeps a selective import's rename and what it names when a by-name chain reads through it", async () => {
      const binder = binderFor(
         "renamed",
         writePackage("renamed", {
            "base.malloy": `source: base is pg.table('main.src_orders')\n`,
            "c.malloy": `import { b2 is base } from "base.malloy"
source: shaped is b2 extend { dimension: k is id + 1 }
#(extract) into="credible.up"
source: up is shaped -> { select: id, name, k }
#(extract) into="credible.down"
query: down is up -> { select: id, k }
`,
         }),
      );
      const planned = await binder.planExtracts();
      const of = (target: string) => planned.find((p) => p.target === target)!;
      expect(of("credible.up").refusal).toBeUndefined();
      expect(of("credible.down").refusal).toBeUndefined();
      expect(of("credible.down").upstreams).toEqual(["credible.up"]);
      expect(of("credible.down").sql).toContain(of("credible.up").address);
   });

   it("chains each file's view call to its own view target when two files declare one of the same name", async () => {
      const file = (
         target: string,
         down: string,
         filter: string,
      ) => `source: s is pg.table('main.src_orders') extend {
  ${filter}
  #(extract) into="credible.${target}"
  view: v is { group_by: name }
}
#(extract) into="credible.${down}"
query: ${down} is s -> v -> { select: name }
`;
      const binder = binderFor(
         "viewtwins",
         writePackage("viewtwins", {
            "a.malloy": file("va", "da", "where: id > 0"),
            "b.malloy": file("vb", "db", "where: id > 1"),
         }),
      );
      const planned = await binder.planExtracts();
      const of = (target: string) => planned.find((p) => p.target === target)!;
      expect(of("credible.da").upstreams).toEqual(["credible.va"]);
      expect(of("credible.db").upstreams).toEqual(["credible.vb"]);
      expect(of("credible.da").sql).toContain(of("credible.va").address);
      expect(of("credible.db").sql).toContain(of("credible.vb").address);
   });

   it("fails the load for an extract that reads a table of the managed database that is no extract's target: DuckLake only as a chain", async () => {
      const binder = binderFor(
         "unchained",
         writePackage("unchained", {
            "c.malloy": `#(extract) into="credible.up"
query: up_extract is pg.table('main.src_orders') -> { select: id, name }
#(extract) into="credible.loose"
query: loose_extract is credible.table('customers') -> { select: * }
`,
         }),
      );
      const error = await loadErrorOf(binder);
      expect(error).toContain(
         "c.malloy:4: [extract-origin-unsupported] loose_extract reads credible.table('customers'), a managed destination catalog, outside a chain: an extract reads a DuckLake catalog only as a chain, through <connection>.table() of another extract's target in its package",
      );
      // The chained read of a target is not refused.
      expect(error).not.toContain("up_extract");
   });

   it("re-roots a named query target with its outputs' notes and its final stage's ordering, keeping every line", async () => {
      const text = `#(extract) into="credible.ordered"
query: ordered_extract is pg.table('main.src_orders') -> {
  # bar_chart
  group_by:
    # label="Name"
    name
  aggregate:
    # currency
    n is count()
  nest: sub is {
    # label="Inner"
    group_by: id
  }
  order_by: name desc
}
source: after is pg.table('main.src_orders')
`;
      const dir = writePackage("ordered", { "o.malloy": text });
      const binder = mappingBinderFor("ordered", dir);
      const [file] = await binder.rerootedFiles(await binder.scan());
      expect(file.modelPath).toBe("o.malloy");
      expect(file.source.split("\n").length).toBe(text.split("\n").length);
      expect(file.source).toContain(
         "query: ordered_extract is credible.table('ordered') -> {",
      );
      for (const kept of [
         "# bar_chart",
         '# label="Name"',
         "# currency",
         "order_by: name desc",
      ]) {
         expect([kept, file.source.includes(kept)]).toEqual([kept, true]);
      }
      // A nested block's notes are its own outputs', never the stage's.
      expect(file.source).not.toContain('# label="Inner"');
      expect(file.source).toContain("source: after is pg.table");

      // Written on one line, it has no room for a note's line: its outputs
      // and ordering are kept, and no later line moves.
      const compact = `#(extract) into="credible.compact"
query: compact_extract is pg.table('main.src_orders') -> { group_by: name; aggregate: n is count(); order_by: name desc }
source: after is pg.table('main.src_orders')
`;
      const [one] = await binderFor(
         "compact",
         writePackage("compact", { "c.malloy": compact }),
      ).rerootedFiles(
         await binderFor(
            "compact",
            writePackage("compact", { "c.malloy": compact }),
         ).scan(),
      );
      expect(one.source.split("\n").length).toBe(compact.split("\n").length);
      expect(one.source).toContain(
         "compact_extract is credible.table('compact') -> { select: name, n order_by: name desc; where: 'publisher-extract-reroot credible.compact' = 'publisher-extract-reroot credible.compact' }",
      );
   });

   it("re-roots a query-shaped source and a view target onto their copies as live outputs them: in order, with their notes, classes and timeframes", async () => {
      await origin.runSQL(
         "CREATE OR REPLACE TABLE src_sales AS SELECT 1::BIGINT AS id, 'Acme' AS name, 2.5::DOUBLE AS amount, TIMESTAMP '2024-03-05 10:30:00' AS ts, DATE '2024-03-05' AS d",
      );
      const text = `source: sales is pg.table('main.src_sales') extend {
  # currency
  #(doc) "Revenue"
  measure: total is amount.sum()
  #(extract) into="credible.by_name"
  view: by_name is { group_by: name; aggregate: total, n is count() }
}

#(carries) ["pii", "none"]
#(extract) into="credible.sales_copy"
source: sales_copy is pg.table('main.src_sales') -> {
  group_by:
    #(classification) "pii"
    # label="Name"
    name
    #(classification) "none"
    d_month is d.month
    #(classification) "none"
    ts_hour is ts.hour
  aggregate:
    #(classification) "none"
    # percent
    share is amount.sum()
} extend {
  measure: shares is share.sum()
}
`;
      const dir = writePackage("carried", { "c.malloy": text });
      const binder = mappingBinderFor("carried", dir);
      const [file] = await binder.rerootedFiles(await binder.scan());
      // Every line keeps its number: the view's generated query, with its
      // notes, is added past the file's end.
      const lines = file.source.split("\n");
      const written = text.split("\n");
      expect(lines.slice(0, 10)).toEqual(written.slice(0, 10));
      expect(lines[24]).toBe(written[24]);
      expect(lines.slice(written.length - 1).join("\n")).toStartWith(
         "query: __publisher_extract__credible__by_name is credible.table('by_name') -> { select:",
      );

      // The copies, each with its columns in the order a build writes them.
      const copies = session("carried_copies");
      await copies.runSQL(
         "CREATE TABLE by_name AS SELECT 1::BIGINT AS n, 'Acme' AS name, 2.5::DOUBLE AS total",
      );
      await copies.runSQL(
         "CREATE TABLE sales_copy AS SELECT 'Acme' AS name, 2.5::DOUBLE AS share, DATE '2024-03-01' AS d_month, TIMESTAMP '2024-03-05 10:00:00' AS ts_hour",
      );
      const url = pathToFileURL(path.join(dir, "c.malloy"));
      const runtime = new Runtime({
         urlReader: { readURL: async () => file.source },
         connections: {
            lookupConnection: async (n) => (n === "credible" ? copies : origin),
         },
      });
      const outputs = async (query: string) => {
         const prepared = await runtime
            .loadModel(url)
            .loadQuery(query)
            .getPreparedResult();
         return (
            prepared.resultExplore.structDef as {
               fields: {
                  name: string;
                  timeframe?: string;
                  annotations?: never;
               }[];
            }
         ).fields.map((f) => ({
            name: f.name,
            ...(f.timeframe ? { timeframe: f.timeframe } : {}),
            notes: new Annotations(f.annotations).texts().map((t) => t.trim()),
         }));
      };
      try {
         expect(
            await outputs("run: __publisher_extract__credible__by_name"),
         ).toEqual([
            { name: "name", notes: [] },
            { name: "total", notes: ["# currency", '#(doc) "Revenue"'] },
            { name: "n", notes: [] },
         ]);
         expect(
            await outputs(
               "run: sales_copy -> { select: name, d_month, ts_hour, share }",
            ),
         ).toEqual([
            {
               name: "name",
               notes: ['#(classification) "pii"', '# label="Name"'],
            },
            {
               name: "d_month",
               timeframe: "month",
               notes: ['#(classification) "none"'],
            },
            {
               name: "ts_hour",
               timeframe: "hour",
               notes: ['#(classification) "none"'],
            },
            {
               name: "share",
               notes: ['#(classification) "none"', "# percent"],
            },
         ]);
         // Its #(carries) finds every field it exposes classified.
         const model = await runtime.loadModel(url).getModel();
         expect(
            classificationFindingsBySource("c.malloy", model._modelDef).get(
               "sales_copy",
            )?.leaks,
         ).toEqual([]);
      } finally {
         await copies.close();
      }
   });

   it("reads a truncation made under a timezone: back as live answers it, set on the query, on its head source or on the target's extension", async () => {
      await origin.runSQL(
         "CREATE OR REPLACE TABLE src_ts AS SELECT * FROM (VALUES (1::BIGINT, TIMESTAMP '2024-03-01 03:30:00'), (2, TIMESTAMP '2024-03-05 23:30:00')) t(id, ts)",
      );
      const text = `source: zoned is pg.table('main.src_ts') extend { timezone: 'America/New_York' }

#(extract) into="credible.by_query_zone"
source: by_query_zone is pg.table('main.src_ts') -> {
  timezone: 'America/New_York'
  group_by: d is ts.day, m is ts.month, h is ts.hour
}

#(extract) into="credible.by_head_zone"
source: by_head_zone is zoned -> {
  group_by: d is ts.day, m is ts.month
}

#(extract) into="credible.by_extension_zone"
source: by_extension_zone is pg.table('main.src_ts') -> {
  group_by: d is ts.day, m is ts.month
} extend {
  timezone: 'America/New_York'
}
`;
      const dir = writePackage("zoned_truncations", { "z.malloy": text });
      const binder = mappingBinderFor("zoned_truncations", dir);
      const scan = await binder.scan();
      await binder.adopt(scan);
      // Each copy, built as its build builds it: its query's SQL, at its origin.
      for (const p of await binder.planExtracts()) {
         await origin.runSQL(
            `CREATE OR REPLACE TABLE ${p.target.split(".")[1]} AS ${p.sql}`,
         );
      }
      const [file] = await binder.rerootedFiles(scan);
      const rowsOf = async (source: string, query: string) => {
         const runtime = new Runtime({
            urlReader: { readURL: async () => source },
            connections: { lookupConnection: async () => origin },
         });
         const result = await runtime
            .loadModel(pathToFileURL(path.join(dir, "z.malloy")))
            .loadQuery(query)
            .run();
         return result.data.toObject();
      };
      for (const query of [
         "run: by_query_zone -> { select: d, m, h; order_by: d }",
         "run: by_head_zone -> { select: d, m; order_by: d }",
         "run: by_extension_zone -> { select: d, m; order_by: d }",
      ]) {
         expect([query, await rowsOf(file.source, query)]).toEqual([
            query,
            await rowsOf(text, query),
         ]);
      }
   });

   it("places a view target's and its source's names as Malloy's IR does, in code points, past an astral character", async () => {
      const text = `/* \u{1F600} */ source: src is pg.table('main.src_orders') extend {
  /* \u{1F600}\u{1F600} */ #(extract) into="credible.astral"
  /* \u{1F600} */ view: astral is { group_by: name }
}
`;
      const dir = writePackage("astral", { "a.malloy": text });
      const scan = await binderFor("astral", dir).scan();
      const [d] = scan.declarations;
      const runtime = new Runtime({
         urlReader: { readURL: async () => text },
         connections: {
            lookupConnection: async () => origin,
         },
      });
      const model = await runtime
         .loadModel(pathToFileURL(path.join(dir, "a.malloy")))
         .getModel();
      const def = (
         model as unknown as {
            _modelDef: {
               contents: Record<
                  string,
                  {
                     location: { range: { start: unknown } };
                     fields: {
                        name: string;
                        location: { range: { start: unknown } };
                     }[];
                  }
               >;
            };
         }
      )._modelDef.contents.src;
      const view = def.fields.find((f) => f.name === "astral")!;
      const at = (p?: { line: number; character: number }) =>
         p && { line: p.line, character: p.character };
      expect(at(d.sourceAt) as unknown).toEqual(def.location.range.start);
      expect(at(d.viewAt) as unknown).toEqual(view.location.range.start);
   });

   it("fails a declaration it cannot bind, with every finding", async () => {
      const dir = writePackage("bad", {
         "b.malloy": `#(extract) into="credible" freshness.window="1h"\nquery: a is pg.table('t') -> { select: * }`,
      });
      const error = await failureOf(binderFor("bad", dir).scan());
      expect(error).toBeInstanceOf(ExtractDeclarationError);
      expect(String((error as Error).message)).toContain(
         "extract-into-invalid",
      );
   });
});

describe("an extract's manifest entry", () => {
   const dirOf = (name: string) =>
      writePackage(name, {
         "a.malloy": `#(extract) into="credible.${name}" freshness.window="1h" freshness.max="1h"
query: ${name}_extract is pg.table('main.src_orders') -> { select: id }
`,
      });
   const setUp = async (name: string) => {
      const binder = binderFor(name, dirOf(name));
      const manifest = manifestOf(binder);
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const address = [...bound.addresses][0];
      await generation(address, 1, `SELECT 1 AS id`);
      const reason = async () =>
         extractReasonOf(
            await failureOf(
               bound.runSQL(`SELECT id FROM credible.extracts.${address}`),
            ),
         );
      return { manifest, address, reason, bound };
   };

   it("binds nothing without its dataAsOf, never falling back to the table's comment or the catalog, and never reads as expired", async () => {
      const { manifest, address, reason } = await setUp("nodate");
      await lakeSQL(
         `COMMENT ON TABLE credible.extracts.${address}__g1 IS '{"publisherExtract":{"builtAt":"${new Date().toISOString()}"}}'`,
      );
      const { dataAsOf: _none, ...undated } = entryOf(
         "credible.nodate",
         address,
         1,
      );
      manifest.push(undated);
      expect(await reason()).toBe("EXTRACT_AWAITING_BUILD");
   });

   it("reads every generation at its tagged snapshot: an incremental one as its base's table, and a rollback to a full one without later deltas", async () => {
      const { manifest, address, bound } = await setUp("incremental");
      const table = `credible.extracts.${address}__g1`;
      const second = await tagged(
         address,
         2,
         `INSERT INTO ${table} VALUES (2)`,
      );
      await tagged(address, 3, `INSERT INTO ${table} VALUES (3)`);
      const full = entryOf("credible.incremental", address, 1);
      const incremental = (generation: number, snapshot: number) => ({
         ...full,
         generation,
         extract: {
            ...full.extract,
            snapshot,
            base: { generation: 1 },
         },
      });
      const count = async () =>
         (
            await bound.runSQL(
               `SELECT count(*)::INTEGER AS n FROM credible.extracts.${address} as base`,
            )
         ).rows;
      manifest.push(incremental(2, second));
      expect(await count()).toEqual([{ n: 2 }]);
      // Rolled back to the full generation: its own snapshot, no delta.
      manifest.splice(0, manifest.length, full);
      expect(await count()).toEqual([{ n: 1 }]);
      // A snapshot tagged for another generation, or not tagged at all, is
      // not that generation: the generation served before keeps serving.
      manifest.splice(0, manifest.length, incremental(3, second));
      expect(await count()).toEqual([{ n: 1 }]);
      await lakeSQL(`INSERT INTO ${table} VALUES (4)`);
      const untagged = await latestSnapshot();
      manifest.splice(0, manifest.length, incremental(4, untagged));
      expect(await count()).toEqual([{ n: 1 }]);
      // With none served before here, it is not built.
      const fresh = (await setUp("incremental_fresh")).bound;
      const freshAddress = [...fresh.addresses][0];
      expect(
         extractReasonOf(
            await failureOf(
               fresh.runSQL(`SELECT 1 FROM credible.extracts.${freshAddress}`),
            ),
         ),
      ).toBe("EXTRACT_AWAITING_BUILD");
      // An entry with no snapshot binds nothing.
      const { snapshot: _none, ...unsnapped } = full.extract!;
      manifest.splice(0, manifest.length, { ...full, extract: unsnapped });
      expect(extractReasonOf(await failureOf(count()))).toBe(
         "EXTRACT_AWAITING_BUILD",
      );
   });

   it("binds nothing when it does not match this version's extract", async () => {
      const { manifest, address, reason } = await setUp("mismatch");
      const good = entryOf("credible.mismatch", address, 1);
      for (const bad of [
         {
            ...good,
            extract: {
               ...good.extract,
               address: "mismatch__x0000000000000000",
            },
         },
         { ...good, physicalTableName: `extracts.${address}__g1` },
         { ...good, physicalTableName: `${address}__g2` },
         { ...good, generation: 0, extract: { ...good.extract } },
         { ...good, destination: "elsewhere" },
         { ...good, destination: undefined },
         // The field's retired name is not read, even naming the destination.
         {
            ...good,
            destination: undefined,
            storageDestinationName: "elsewhere",
         },
         {
            ...good,
            destination: undefined,
            storageDestinationName: "credible",
         },
         { ...good, generation: 2 ** 53, extract: { ...good.extract } },
         // A dataAsOf that is not ISO 8601, or is ahead of this server's
         // clock by more than the skew, would switch freshness.max off.
         { ...good, dataAsOf: "12345" },
         { ...good, dataAsOf: "2026-12-02" },
         { ...good, dataAsOf: new Date(Date.now() + 3_600_000).toISOString() },
      ]) {
         manifest.splice(0, manifest.length, bad);
         expect([bad, await reason()]).toEqual([bad, "EXTRACT_AWAITING_BUILD"]);
      }
      // Two entries for one target bind neither.
      manifest.splice(0, manifest.length, good, good);
      expect(await reason()).toBe("EXTRACT_AWAITING_BUILD");
      // The target, compared case-insensitively, as an address lower-cases it.
      manifest.splice(0, manifest.length, {
         ...good,
         extract: { ...good.extract, target: "CREDIBLE.Mismatch" },
      });
      expect(await reason()).toBeUndefined();
      // Ahead of this server's clock within the skew, it binds.
      manifest.splice(0, manifest.length, {
         ...good,
         dataAsOf: new Date(
            Date.now() + DATA_AS_OF_SKEW_MS - 60_000,
         ).toISOString(),
      });
      expect(await reason()).toBeUndefined();
   });

   it("names no generation or address in an error of Publisher's own check on the destination", async () => {
      const { manifest, address, bound } = await setUp("checked");
      manifest.push(entryOf("credible.checked", address, 1));
      const previous = destinations;
      const failing = new MalloyConfig({ connections: {} });
      failing.wrapConnections(() => ({
         lookupConnection: async () =>
            ({
               ...destination,
               runSQL: async (sql: string, options?: unknown) => {
                  if (sql.includes("duckdb_tables()")) {
                     throw new Error(`the check failed: ${sql}`);
                  }
                  return destination.runSQL(sql, options as never);
               },
               canStream: () => false,
               fetchSchemaForTables:
                  destination.fetchSchemaForTables.bind(destination),
            }) as unknown as Connection,
      }));
      destinations = failing;
      try {
         const error = await failureOf(
            bound.runSQL(`SELECT id FROM credible.extracts.${address}`),
         );
         expect(error).toBeInstanceOf(ExtractCatalogUnreadableError);
         const text = `${(error as Error).message}\n${(error as Error).stack ?? ""}`;
         expect(/__x|__g[0-9]/.test(text)).toBe(false);
         // `/status` has the check's own text.
         const [{ problem }] = await bound.statuses();
         expect(problem).toContain("the check failed");
         expect(/__x|__g[0-9]/.test(problem!)).toBe(false);
      } finally {
         destinations = previous;
      }
   });

   it("names no generation or address in the destination's own error, as when a generation is dropped between the check and the run", async () => {
      const { manifest, address, bound } = await setUp("dropped");
      manifest.push(entryOf("credible.dropped", address, 1));
      const previous = destinations;
      const dropping = new MalloyConfig({ connections: {} });
      dropping.wrapConnections(() => ({
         lookupConnection: async () =>
            ({
               ...destination,
               runSQL: async (sql: string, options?: unknown) => {
                  // The renamed statement: the writer drops its table first.
                  if (
                     sql.includes(`${address}__g1`) &&
                     sql.startsWith("SELECT id")
                  ) {
                     await lakeSQL(
                        `DROP TABLE credible.extracts.${address}__g1`,
                     );
                  }
                  return destination.runSQL(sql, options as never);
               },
               canStream: () => false,
               fetchSchemaForTables:
                  destination.fetchSchemaForTables.bind(destination),
            }) as unknown as Connection,
      }));
      destinations = dropping;
      try {
         const error = await failureOf(
            bound.runSQL(`SELECT id FROM credible.extracts.${address}`),
         );
         expect(error).toBeInstanceOf(Error);
         const text = `${(error as Error).message}\n${(error as Error).stack ?? ""}`;
         expect(text).toContain("credible.dropped");
         expect(/__x[0-9a-f]{16}|__g[0-9]/.test(text)).toBe(false);
      } finally {
         destinations = previous;
      }
   });

   it("binds an incremental entry only on an earlier full generation's table, at a snapshot id", async () => {
      const { manifest, address, reason } = await setUp("badincr");
      const table = `credible.extracts.${address}__g1`;
      const snapshot = await tagged(
         address,
         2,
         `INSERT INTO ${table} VALUES (2)`,
      );
      const full = entryOf("credible.badincr", address, 1);
      const good = {
         ...full,
         generation: 2,
         extract: {
            ...full.extract!,
            snapshot,
            base: { generation: 1 },
         },
      };
      for (const bad of [
         { ...good, physicalTableName: `${address}__g2` },
         { ...good, physicalTableName: `${address}__g3` },
         { ...good, physicalTableName: `${address}__g01` },
         { ...good, extract: { ...good.extract, snapshot: -1 } },
         { ...good, extract: { ...good.extract, snapshot: 1.5 } },
         { ...good, extract: { ...good.extract, base: undefined } },
         { ...good, extract: { ...good.extract, base: { generation: 2 } } },
      ]) {
         manifest.splice(0, manifest.length, bad);
         expect([bad, await reason()]).toEqual([bad, "EXTRACT_AWAITING_BUILD"]);
      }
      manifest.splice(0, manifest.length, good);
      expect(await reason()).toBeUndefined();
   });

   it("binds nothing at a snapshot tagged as the generation that did not change its table", async () => {
      const { manifest, address, reason } = await setUp("othertable");
      // Tagged as generation 2 of this address, but its commit changed
      // another table: the tag alone is not the generation.
      const snapshot = await tagged(
         address,
         2,
         `CREATE TABLE credible.extracts.othertable_unrelated AS SELECT 1 AS id`,
      );
      const full = entryOf("credible.othertable", address, 1);
      manifest.push({
         ...full,
         generation: 2,
         extract: {
            ...full.extract!,
            snapshot,
            base: { generation: 1 },
         },
      });
      expect(await reason()).toBe("EXTRACT_AWAITING_BUILD");
   });

   it("binds nothing at a snapshot carrying the generation's tag under another author", async () => {
      const { manifest, address, reason } = await setUp("otherauthor");
      const table = `credible.extracts.${address}__g1`;
      const tag = JSON.stringify({
         publisherExtract: { address, generation: 2 },
      });
      await lakeSQL("BEGIN TRANSACTION");
      await lakeSQL(
         `CALL credible.set_commit_message('someone-else', 'extract', extra_info => '${tag}')`,
      );
      await lakeSQL(`INSERT INTO ${table} VALUES (2)`);
      await lakeSQL("COMMIT");
      const full = entryOf("credible.otherauthor", address, 1);
      manifest.push({
         ...full,
         generation: 2,
         extract: {
            ...full.extract!,
            snapshot: await latestSnapshot(),
            base: { generation: 1 },
         },
      });
      expect(await reason()).toBe("EXTRACT_AWAITING_BUILD");
   });

   it("#14: each extract refusal's 409 SOURCE_REFUSED body carries its reason as the message's prefix, its finding, no detail, and the extract object with exactly the fields the spec declares", async () => {
      const schemas = parseYaml(
         fs.readFileSync(
            path.resolve(import.meta.dir, "../../../../../api-doc.yaml"),
            "utf8",
         ),
      ).components.schemas as Record<
         string,
         { required?: string[]; enum?: string[]; properties?: object }
      >;
      const spec = schemas.ExtractUnavailableDetails;
      const declared = Object.keys(spec.properties ?? {});
      const codes = new Set(schemas.ExtractFindingCode.enum ?? []);
      const bodyOf = async (failed: Promise<unknown>) => {
         const error = await failureOf(failed);
         expect(error).toBeInstanceOf(SourceRefusedError);
         return internalErrorToHttpError(error as Error, { log: false });
      };
      /** The fields only some reasons carry, by reason. */
      const BY_REASON: Record<string, string[]> = {
         EXTRACT_AWAITING_BUILD: [],
         EXTRACT_EXPIRED: [],
         EXTRACT_REFUSED: ["findingCode"],
      };
      const reasonFields = new Set(Object.values(BY_REASON).flat());
      const check = (
         answer: Awaited<ReturnType<typeof bodyOf>>,
         reason: string,
      ) => {
         // SOURCE_REFUSED, the reason the message's prefix, and a finding:
         // the refusal's own code, or load-table-unbuilt. No detail since
         // 0.26.0.
         expect([answer.status, String(answer.json.reason)]).toEqual([
            409,
            "SOURCE_REFUSED",
         ]);
         expect(answer.json).not.toHaveProperty("detail");
         expect(answer.json.message.startsWith(`${reason}:`)).toBe(true);
         expect(answer.json.finding?.code).toBe(
            reason === "EXTRACT_AWAITING_BUILD"
               ? "load-table-unbuilt"
               : reason === "EXTRACT_EXPIRED"
                 ? "load-table-expired"
                 : String(
                      (answer.json.extract as { findingCode?: string })
                         .findingCode,
                   ),
         );
         const extract = answer.json.extract as unknown as Record<
            string,
            unknown
         >;
         for (const key of Object.keys(extract)) {
            expect(declared).toContain(key);
         }
         for (const key of spec.required ?? []) {
            expect(extract[key]).toBeDefined();
         }
         // Exactly one target form, as the model writes it.
         expect(extract.queryName).toBeDefined();
         // Its reason's own fields, and no other reason's.
         expect(
            Object.keys(extract)
               .filter((k) => reasonFields.has(k))
               .sort(),
         ).toEqual([...BY_REASON[reason]].sort());
         if (reason === "EXTRACT_REFUSED") {
            expect(codes.has(String(extract.findingCode))).toBe(true);
         }
      };
      // Not built.
      const awaiting = await setUp("body_awaiting");
      check(
         await bodyOf(
            awaiting.bound.runSQL(
               `SELECT id FROM credible.extracts.${awaiting.address}`,
            ),
         ),
         "EXTRACT_AWAITING_BUILD",
      );
      // Past its freshness.max: SOURCE_REFUSED, load-table-expired, and the
      // extract object, which alone tells it from an expired stored table
      // since 0.26.0 removed detail.legacyReason. No reason's own fields.
      const expired = await setUp("body_expired");
      expired.manifest.push(
         entryOf(
            "credible.body_expired",
            expired.address,
            1,
            new Date(Date.now() - 3 * 3600_000).toISOString(),
         ),
      );
      check(
         await bodyOf(
            expired.bound.runSQL(
               `SELECT id FROM credible.extracts.${expired.address}`,
            ),
         ),
         "EXTRACT_EXPIRED",
      );
      // Refused at load by a finding of its origin's state.
      await origin.runSQL(
         "CREATE OR REPLACE TABLE src_tags AS SELECT 1::BIGINT AS id, MAP {'a': 'b'} AS tags",
      );
      const dir = writePackage("body_refused", {
         "r.malloy": `#(extract) into="credible.body_tagged" freshness.window="1h"
query: body_tagged_extract is pg.table('main.src_tags') -> { select: id, tags }
`,
      });
      const refusing = binderFor("body_refused", dir);
      await refusing.adopt(await refusing.scan());
      const refused = (await refusing.lookup(
         "credible",
      )) as ExtractBoundConnection;
      const [address] = [...refused.addresses];
      check(
         await bodyOf(
            refused.runSQL(`SELECT id FROM credible.extracts.${address}`),
         ),
         "EXTRACT_REFUSED",
      );
   });

   it("F-62: a catalog read that throws is catalog_unreadable (a 503 to retry), never awaiting_build, a generation served before holds, and it recovers once the read succeeds", async () => {
      const reader = env.snapshotsChangingTables;
      const unreadable = async () => {
         throw new Error("metadata read timed out");
      };
      // Served before the catalog became unreadable: it holds.
      const held = await setUp("heldgen");
      held.manifest.push(entryOf("credible.heldgen", held.address, 1));
      expect(await held.reason()).toBeUndefined();
      // Never served here: nothing is known of what the catalog holds.
      const fresh = await setUp("freshgen");
      fresh.manifest.push(entryOf("credible.freshgen", fresh.address, 1));
      try {
         env.snapshotsChangingTables = unreadable;
         // A newer generation named while the catalog cannot be read: the
         // one served before keeps serving.
         await generation(held.address, 2, `SELECT 2 AS id`);
         held.manifest.splice(
            0,
            held.manifest.length,
            entryOf("credible.heldgen", held.address, 2),
         );
         const warn = spyOn(logger, "warn");
         try {
            expect(await held.reason()).toBeUndefined();
            expect(await held.reason()).toBeUndefined();
            // Warned once for the failure, not once per statement.
            expect(
               warn.mock.calls.filter(
                  ([m]) =>
                     String(m) ===
                     "Extract binding could not read its destination's catalog",
               ).length,
            ).toBe(1);
         } finally {
            warn.mockRestore();
         }
         const [heldStatus] = await held.bound.statuses();
         expect(heldStatus).toMatchObject({ state: "bound", generation: 1 });
         expect(heldStatus.problem).toContain(
            "the destination's catalog could not be read: metadata read timed out; generation 1 serves until it can",
         );
         const error = await failureOf(
            fresh.bound.runSQL(
               `SELECT id FROM credible.extracts.${fresh.address}`,
            ),
         );
         expect(error).toBeInstanceOf(ExtractCatalogUnreadableError);
         const http = internalErrorToHttpError(error as Error, { log: false });
         expect([http.status, http.json.reason, http.headers]).toEqual([
            503,
            "EXTRACT_CATALOG_UNREADABLE",
            { "Retry-After": "5" },
         ]);
         const [freshStatus] = await fresh.bound.statuses();
         expect(freshStatus).toMatchObject({
            state: "catalog_unreadable",
            problem:
               "the destination's catalog could not be read: metadata read timed out",
         });
      } finally {
         env.snapshotsChangingTables = reader;
      }
      expect(await fresh.reason()).toBeUndefined();
      // Readable again, the held target moves to the generation its
      // manifest names, and says nothing more of the catalog.
      expect(await held.reason()).toBeUndefined();
      const [recovered] = await held.bound.statuses();
      expect(recovered).toMatchObject({ state: "bound", generation: 2 });
      expect(recovered.problem).toBeUndefined();
      expect(
         (
            await held.bound.runSQL(
               `SELECT id FROM credible.extracts.${held.address}`,
            )
         ).rows,
      ).toEqual([{ id: 2 }]);
   });

   it("a catalog read that fails on a DuckDB FATAL error says so in fixed words, never DuckDB's text (#2379)", async () => {
      const reader = env.snapshotsChangingTables;
      const fresh = await setUp("fatalgen");
      fresh.manifest.push(entryOf("credible.fatalgen", fresh.address, 1));
      try {
         env.snapshotsChangingTables = async () => {
            throw new Error(
               "FATAL Error: failed to read '/srv/private/cat.ducklake' at value 'hunter2'",
            );
         };
         const [status] = await fresh.bound.statuses();
         expect(status).toMatchObject({
            state: "catalog_unreadable",
            problem:
               "the destination's catalog could not be read: FATAL Error: this statement crashed its DuckDB instance and its text is withheld; do not resend it unchanged.",
         });
      } finally {
         env.snapshotsChangingTables = reader;
      }
   });

   it("F-62: a package of 61 extracts binds every generation, reading the catalog's changing snapshots in one scan", async () => {
      const count = 61;
      const name = "manyx";
      const dir = writePackage(name, {
         "a.malloy": Array.from(
            { length: count },
            (_, i) =>
               `#(extract) into="credible.${name}${i}" freshness.window="1h"\nquery: ${name}${i}_extract is pg.table('main.src_orders') -> { select: id }\n`,
         ).join("\n"),
      });
      const binder = binderFor(name, dir);
      const manifest = manifestOf(binder);
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const addresses = new Map(
         [...bound.addresses].map((a) => [
            `credible.${a.slice(0, a.indexOf("__x"))}`,
            a,
         ]),
      );
      expect(addresses.size).toBe(count);
      for (const [target, address] of addresses) {
         await generation(address, 1, `SELECT 1 AS id`);
         manifest.push(entryOf(target, address, 1));
      }
      const reader = env.snapshotsChangingTables;
      let scans = 0;
      let calls = 0;
      env.snapshotsChangingTables = (run, ...rest) => {
         calls++;
         return reader(
            async (sql) => {
               if (sql.includes("ducklake_snapshots(")) scans++;
               const r = await run(sql);
               return r;
            },
            ...rest,
         );
      };
      try {
         const statuses = await bound.statuses();
         expect(statuses.filter((st) => st.state === "bound").length).toBe(
            count,
         );
         expect([calls, scans]).toEqual([1, 1]);
      } finally {
         env.snapshotsChangingTables = reader;
      }
   });

   it("answers EXTRACT_AWAITING_BUILD, naming no snapshot, when the snapshot it names was expired", async () => {
      const { manifest, address, bound } = await setUp("expiredsnap");
      const full = entryOf("credible.expiredsnap", address, 1);
      manifest.push({
         ...full,
         generation: 2,
         extract: {
            ...full.extract!,
            snapshot: 999_999,
            base: { generation: 1 },
         },
      });
      const error = await failureOf(
         bound.runSQL(`SELECT id FROM credible.extracts.${address}`),
      );
      expect(extractReasonOf(error)).toBe("EXTRACT_AWAITING_BUILD");
      expect(String((error as Error).message)).not.toMatch(/__g[0-9]|__x/);
   });
});

describe("a table swapped while a statement runs", () => {
   it("refuses the answer when the catalog moved and a table it read is no longer a base table", async () => {
      const dir = writePackage("swap", {
         "s.malloy": `#(extract) into="credible.swapped" freshness.window="1h"
query: swapped_extract is pg.table('main.src_orders') -> { select: id }
`,
      });
      const bound = (await binderFor("swap", dir).lookup(
         "credible",
      )) as ExtractBoundConnection;
      await lakeSQL(
         "CREATE OR REPLACE TABLE credible.main.swap_me AS SELECT 1 AS id",
      );
      const previous = destinations;
      let swapped = false;
      const swapping = new MalloyConfig({ connections: {} });
      swapping.wrapConnections(() => ({
         lookupConnection: async () =>
            ({
               ...destination,
               // The writer swaps the table for a view as the statement runs.
               runSQL: async (sql: string, options?: unknown) => {
                  if (
                     !swapped &&
                     sql === "SELECT id FROM credible.main.swap_me"
                  ) {
                     swapped = true;
                     await lakeSQL("DROP TABLE credible.main.swap_me");
                     await lakeSQL(
                        "CREATE VIEW credible.main.swap_me AS SELECT 2 AS id",
                     );
                  }
                  return destination.runSQL(sql, options as never);
               },
               fetchSchemaForTables:
                  destination.fetchSchemaForTables.bind(destination),
            }) as unknown as Connection,
      }));
      destinations = swapping;
      try {
         const error = await bound
            .runSQL("SELECT id FROM credible.main.swap_me")
            .then(
               () => undefined,
               (e: unknown) => e,
            );
         expect(error).toBeInstanceOf(BadRequestError);
      } finally {
         destinations = previous;
         await lakeSQL("DROP VIEW IF EXISTS credible.main.swap_me");
      }
   });
});

describe("a join in a query-shaped source target's extension", () => {
   it("is no input of its address: another origin it joins is never looked up, hashed or read", async () => {
      // x_accounts reads pg2, which this binder cannot reach; x_orders
      // joins it in its extension only.
      const joined = `#(extract) into="credible.x_accounts"
source: x_accounts is pg2.table('main.accounts') -> {
  select: account_id, account_name
} extend {
  primary_key: account_id
}

#(extract) into="credible.x_orders"
source: x_orders is pg.table('main.src_orders') -> {
  select: id, name
} extend {
  join_one: x_accounts on id = x_accounts.account_id
  measure: n is count()
}
`;
      const alone = `#(extract) into="credible.x_orders"
source: x_orders is pg.table('main.src_orders') -> {
  select: id, name
} extend {
  measure: n is count()
}
`;
      const addressOf = async (text: string) => {
         const binder = new ExtractBinder(
            {
               packageName: "xjoin",
               packagePath: writePackage("xjoin", { "x.malloy": text }),
            },
            env,
            async (n) => {
               if (n === "credible") return managed;
               if (n === "pg") return origin;
               throw new Error("connect ECONNREFUSED 127.0.0.1:5432");
            },
         );
         const scan = await binder.scan();
         const orders = scan.declarations.find((d) => d.target === "x_orders")!;
         expect(orders.readsConnections).toEqual(["pg"]);
         expect(orders.ancestors).toEqual([]);
         expect(orders.callerDependent).toBeUndefined();
         expect(orders.queryText).not.toContain("x_accounts");
         const bound = (await binder.lookup(
            "credible",
         )) as ExtractBoundConnection;
         return [...bound.addresses].find((a) => a.startsWith("x_orders__x"));
      };
      const withJoin = await addressOf(joined);
      expect(withJoin).toMatch(/^x_orders__x[0-9a-f]{16}$/);
      expect(await addressOf(alone)).toBe(withJoin);
   });
});

describe("a connection an extract reads that gives it no address", () => {
   it("reads a connection whose lookup throws as an origin that cannot be reached, never a configuration it lacks, and never hashes it", async () => {
      const binder = new ExtractBinder(
         {
            packageName: "noaddr",
            packagePath: writePackage("noaddr", {
               "n.malloy": `#(extract) into="credible.n" freshness.window="1h"
query: n_extract is gone.table('main.t') -> { select: * }
`,
            }),
         },
         env,
         async (n) => {
            if (n === "credible") return managed;
            throw new Error(`no connection ${n}`);
         },
      );
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      // Its readers compile against a stand-in column, and are refused
      // with the finding when they run.
      const { schemas, errors } = await bound.fetchSchemaForTables(
         { t: "n" },
         {},
      );
      expect(errors).toEqual({});
      expect(schemas.t.fields.map((f) => f.name)).toEqual([
         REFUSED_STAND_IN_COLUMN,
      ]);
      const error = await failureOf(
         bound.runSQL(
            `SELECT * FROM credible.extracts.${[...bound.addresses][0]}`,
         ),
      );
      expect(extractReasonOf(error)).toBe("EXTRACT_REFUSED");
      expect((error as Error).message).toContain(
         "extract-origin-unreachable: gone could not describe n_extract: no connection gone",
      );
   });

   it("keeps the address of an extract whose origin connection can no longer be looked up, and holds the generation bound there", async () => {
      let reachable = true;
      const dir = writePackage("flaky", {
         "f.malloy": `#(extract) into="credible.flaky"
query: flaky_extract is pg.table('main.src_orders') -> { select: id }
`,
      });
      const binder = new ExtractBinder(
         { packageName: "flaky", packagePath: dir },
         env,
         async (n) => {
            if (n === "credible") return managed;
            if (!reachable) throw new Error("the origin is down");
            return origin;
         },
      );
      const manifest = manifestOf(binder);
      const first = (await binder.lookup("credible")) as ExtractBoundConnection;
      const address = [...first.addresses][0];
      await generation(address, 1, "SELECT 1::INTEGER AS id");
      manifest.push(entryOf("credible.flaky", address, 1));
      reachable = false;
      await binder.adopt(await binder.scan());
      const later = (await binder.lookup("credible")) as ExtractBoundConnection;
      // Its identity is its configuration's, never the connection opened.
      expect([...later.addresses]).toEqual([address]);
      const [verdict] = await later.loadVerdicts(manifest);
      expect([verdict.finding?.code, verdict.generationBound]).toEqual([
         "extract-origin-unreachable",
         true,
      ]);
      const [status] = await later.statuses();
      expect([status.state, status.finding?.code]).toEqual([
         "bound",
         "extract-origin-unreachable",
      ]);
   });
});

describe("what an extract-bound connection's statement check refuses", () => {
   const scope = {
      catalog: "credible",
      schemas: new Set(["main"]),
      extractSchema: "extracts",
      extracts: new Set(["orders__xaaaa"]),
   };
   const read = async (sql: string) =>
      boundCatalogReadsInParse((await serializeSQL(sql)).statements, scope);

   it("refuses a function that discloses the session", async () => {
      for (const sql of [
         "SELECT current_setting('memory_limit') AS v",
         "SELECT getvariable('x') AS v",
         "SELECT current_database() AS v",
         "SELECT current_schema() AS v",
         "SELECT current_user AS v",
         "SELECT version() AS v",
         "SELECT duckdb_api() AS v",
      ]) {
         expect([sql, "refused" in (await read(sql))]).toEqual([sql, true]);
      }
      expect("refused" in (await read("SELECT current_date AS d"))).toBe(false);
   });

   it("admits an unqualified name only as a CTE in scope where it is named", async () => {
      expect(
         "refused" in
            (await read(
               "WITH x AS (SELECT * FROM credible.extracts.orders__xaaaa) SELECT * FROM x",
            )),
      ).toBe(false);
      // A CTE declared inside a subquery is not in scope outside it.
      expect(
         "refused" in
            (await read(
               "SELECT * FROM x, (WITH x AS (SELECT 1 AS a) SELECT * FROM x) AS s",
            )),
      ).toBe(true);
      // Nor is a CTE of a sibling union branch.
      expect(
         "refused" in
            (await read(
               "(WITH y AS (SELECT 1 AS a) SELECT * FROM y) UNION ALL (SELECT * FROM y)",
            )),
      ).toBe(true);
   });
});

describe("the tables an extract may read, by dialect", () => {
   const typed = (type: string) => {
      const config = {
         name: "src",
         type,
         postgresConnection: { host: "h", databaseName: "d" },
         bigqueryConnection: { defaultProjectId: "p" },
         snowflakeConnection: { account: "a", database: "d" },
         sqlserverConnection: { server: "s", database: "d" },
         mysqlConnection: { host: "h", database: "d" },
         trinoConnection: { server: "s", catalog: "c" },
         duckdbConnection: {},
      };
      // Answers no table: a binding that names its tables in full gets as
      // far as predicting, and fails there.
      const fake = {
         name: "src",
         dialectName: "duckdb",
         getDigest: () => "src",
         fetchSchemaForTables: async (tables: Record<string, string>) => ({
            schemas: {},
            errors: Object.fromEntries(
               Object.keys(tables).map((k) => [k, "no such table"]),
            ),
         }),
         fetchSchemaForSQLStruct: async () => ({ error: "no" }),
      };
      return recordConnectionType(fake, type, {
         config,
      }) as unknown as Connection;
   };
   const errorFor = async (type: string, path: string) => {
      const binder = new ExtractBinder(
         {
            packageName: `q_${type}`,
            packagePath: writePackage(`q_${type}_${path.replace(/\W/g, "_")}`, {
               "q.malloy": `#(extract) into="credible.q" freshness.window="1h"
query: q_extract is src.table('${path}') -> { select: * }
`,
            }),
         },
         env,
         async (n) => (n === "credible" ? managed : typed(type)),
      );
      // A finding of the author's or the configuration's fails the load.
      const failed = await binder.scan().then(
         () => undefined,
         (e: unknown) => e,
      );
      if (failed instanceof ExtractDeclarationError) return failed.message;
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      return (await bound.fetchSchemaForTables({ t: "q" }, {})).errors.t;
   };

   it("names a Postgres table's schema, a BigQuery table's project and a Snowflake table's database and schema, with the contract's wording", async () => {
      expect(await errorFor("postgres", "orders")).toContain(
         "[extract-table-unqualified] q_extract reads orders on src without naming its schema: an extract's table name hashes the dataset src reaches, never a default schema or search path, so name the table in full, as src.table('<schema>.orders')",
      );
      expect(await errorFor("bigquery", "sales.orders")).toContain(
         "reads sales.orders on src without naming its project: an extract's table name hashes the dataset src reaches, never a default schema or search path, so name the table in full, as src.table('<project>.sales.orders')",
      );
      expect(await errorFor("snowflake", "orders")).toContain(
         "without naming its database and schema",
      );
      expect(await errorFor("snowflake", "orders")).toContain(
         "src.table('<database>.<schema>.orders')",
      );
   });

   it("splits a Snowflake path by its identifier rules: a quoted part may hold a dot or a slash", async () => {
      // Three dots, two parts: the database is missing.
      expect(await errorFor("snowflake", '"my.db".orders')).toContain(
         `without naming its database and schema: an extract's table name hashes the dataset src reaches, never a default schema or search path, so name the table in full, as src.table('<database>."my.db".orders')`,
      );
      // Both bind: the only error is the stand-in connection holding no
      // table, never a refusal (an unqualified table, a file read, a file
      // outside the package).
      for (const path of ['"my.db"."s.x".ORDERS', 'D.S."a/b.parquet"']) {
         expect([path, await errorFor("snowflake", path)]).toEqual([
            path,
            "credible.q: its extract query q_extract does not compile on its own (no such table; '*' did not match any fields)",
         ]);
      }
   });

   it("refuses a Snowflake path that is not a well-formed name, never splitting it on its dots", async () => {
      for (const path of [
         "a.b.c-x",
         "my-db.s.t",
         "a..b.c",
         "db..t",
         "`a`.b.c",
         "café.s.t",
      ]) {
         expect(await errorFor("snowflake", path)).toContain(
            `[extract-table-unqualified] q_extract reads ${path} on src, which is not a Snowflake table name: name it as database.schema.table, double-quoting any part that is not a bare name of letters, digits, _ and $, as src.table('"DATABASE"."SCHEMA"."TABLE"')`,
         );
      }
   });

   it("refuses a file outside the package: an absolute local path, or one that escapes the root", async () => {
      for (const path of ["/data/orders.parquet", "../orders.csv", "~/x.csv"]) {
         expect(await errorFor("duckdb", path)).toContain(
            `[extract-file-outside-package] q_extract reads the file ${path} on src, outside the package: an extract reads a file by a path inside the package or by a URL`,
         );
      }
   });

   it("refuses a file:// URL as an absolute path", async () => {
      expect(
         await errorFor("duckdb", "file://localhost/data/orders.parquet"),
      ).toContain(
         "[extract-file-outside-package] q_extract reads the file file://localhost/data/orders.parquet on src, outside the package",
      );
   });

   it("refuses a URL it cannot name in one form, each with the contract's wording", async () => {
      expect(
         await errorFor("duckdb", "https://h.test/o.parquet?X-Amz-Signature=s"),
      ).toContain(
         "[extract-origin-unsupported] q_extract reads the URL https://h.test/o.parquet on src with a query string: an extract reads a URL without one, and src carries the credentials",
      );
      expect(await errorFor("duckdb", "https://h.test/o.parquet#v2")).toContain(
         "reads the URL https://h.test/o.parquet on src with a query string",
      );
      expect(
         await errorFor("duckdb", "abfss://container@acct.test/o.parquet"),
      ).toContain(
         "[extract-origin-unsupported] q_extract reads abfss://acct.test/o.parquet on src by a URL with userinfo: an extract reads a URL of this scheme without one, and src carries the credentials",
      );
      for (const url of [
         "s3://b/a/../o.parquet",
         "s3://b/a%2Fo.parquet",
         "https://h.test/a/../o.parquet",
         "https://h.test/a%2Fo.parquet",
      ]) {
         expect(await errorFor("duckdb", url)).toContain(
            "by a URL with a dot segment or a percent-escape: name the object by its key as written",
         );
      }
      for (const url of ["https://h.test/a\tb.parquet", "s3://b/a b.parquet"]) {
         expect(await errorFor("duckdb", url)).toContain(
            "by a URL with whitespace or a control character: name the object by its key as written",
         );
      }
      expect(await errorFor("duckdb", "https://[bad/o.parquet")).toContain(
         "which does not parse as a URL: an extract reads a URL only in a form it can name",
      );
   });

   it("shows a refused URL without the userinfo the parser reads, whatever slashes precede it", async () => {
      expect(
         await errorFor("duckdb", "https:///u:SEKRET@h.test/x?q"),
      ).toContain(
         "q_extract reads the URL https://h.test/x on src with a query string",
      );
      expect(
         await errorFor("duckdb", "https://u:SEKRET@h.test/o.parquet?sig=x"),
      ).toContain("reads the URL https://h.test/o.parquet on src with");
      // A refusal for userinfo must not quote the password it refuses.
      const userinfo = await errorFor("duckdb", "ftp:///u:SEKRET@h.test/f.csv");
      expect(userinfo).toContain(
         "reads ftp://h.test/f.csv on src by a URL with userinfo",
      );
      for (const message of [
         await errorFor("duckdb", "https:///u:SEKRET@h.test/x?q"),
         await errorFor("duckdb", "https://u:SEKRET@h.test/o.parquet?sig=x"),
         userinfo,
      ]) {
         expect(message).not.toContain("SEKRET");
      }
   });

   it("names an http(s) URL without its userinfo: a rotated credential in it keeps the address", async () => {
      const addressFor = async (tag: string, url: string) => {
         // One package name: the address hashes it.
         const binder = binderFor(
            "url",
            writePackage(`url_${tag}`, {
               "q.malloy": `#(extract) into="credible.q"
query: q_extract is pg.table('${url}') -> { select: * }
`,
            }),
         );
         return [
            ...((await binder.lookup("credible")) as ExtractBoundConnection)
               .addresses,
         ][0];
      };
      // DuckDB would look up h.test on the network.
      const away = originWithoutTables();
      try {
         const bare = await addressFor("bare", "https://h.test/o.parquet");
         expect(bare).toMatch(/^q__x[0-9a-f]{16}$/);
         expect(await addressFor("one", "https://u:one@h.test/o.parquet")).toBe(
            bare,
         );
         expect(await addressFor("two", "https://u:two@H.TEST/o.parquet")).toBe(
            bare,
         );
         expect(await addressFor("other", "https://h.test/p.parquet")).not.toBe(
            bare,
         );
         expect(away).toHaveBeenCalled();
      } finally {
         away.mockRestore();
      }
   });

   it("refuses a package path that matches no file as an origin that cannot describe it", async () => {
      const binder = binderFor(
         "nofile",
         writePackage("nofile", {
            "q.malloy": `#(extract) into="credible.q"
query: q_extract is pg.table('data/*.csv') -> { select: * }
`,
         }),
      );
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const error = await failureOf(
         bound.runSQL(
            `SELECT * FROM credible.extracts.${[...bound.addresses][0]}`,
         ),
      );
      expect(extractReasonOf(error)).toBe("EXTRACT_REFUSED");
      expect((error as Error).message).toContain(
         "(extract-origin-unreachable: pg could not describe q_extract: data/*.csv matches no file)",
      );
   });

   it("refuses an extract read from a DuckLake connection it does not extract into", async () => {
      expect(await errorFor("ducklake", "main.orders")).toContain(
         "[extract-origin-unsupported] q_extract reads src, a DuckLake catalog, outside a chain: an extract reads a DuckLake catalog only as a chain, through <connection>.table() of another extract's target in its package",
      );
   });

   it("names the other dialects' missing parts: SQL Server's database and schema, MySQL's database, Trino's catalog and schema", async () => {
      expect(await errorFor("sqlserver", "dbo.orders")).toContain(
         "without naming its database and schema",
      );
      expect(await errorFor("mysql", "orders")).toContain(
         "without naming its database",
      );
      expect(await errorFor("trino", "s.orders")).toContain(
         "src.table('<catalog>.s.orders')",
      );
   });

   it("reads a MySQL path by MySQL's names: a backticked part holding a dot is one part, and a path that is no name names no database", async () => {
      const unqualified = "without naming its database";
      expect(await errorFor("mysql", "orders")).toContain(
         "[extract-table-unqualified] q_extract reads orders on src without naming its database: an extract's table name hashes the dataset src reaches, never a default schema or search path, so name the table in full, as src.table('<database>.orders')",
      );
      expect(await errorFor("mysql", "`sales.orders`")).toContain(unqualified);
      expect(await errorFor("mysql", '"sales"."orders"')).toContain(
         unqualified,
      );
      expect(await errorFor("mysql", "sales.orders.csv")).not.toContain(
         "extract-file-outside-package",
      );
      // A bare MySQL name may begin with a digit, but not be all digits.
      expect(await errorFor("mysql", "sales.123")).toContain(unqualified);
      for (const named of [
         "sales.orders",
         "`my.db`.orders",
         " sales . `o` ",
         "sales.2024orders",
         "`sales`.`2024orders`",
      ]) {
         expect([named, await errorFor("mysql", named)]).not.toEqual([
            named,
            expect.stringContaining(unqualified),
         ]);
      }
   });

   it("reads a SQL Server path by its bracketed parts, and refuses a four-part name, which reads through a linked server", async () => {
      expect(await errorFor("sqlserver", "[sales.db].orders")).toContain(
         "without naming its database and schema",
      );
      expect(await errorFor("sqlserver", "linked.sales.dbo.orders")).toContain(
         "[extract-table-unqualified] q_extract reads linked.sales.dbo.orders on src through the linked server linked: an extract's table name hashes the dataset src reaches, which does not cover another server, so read the table through a connection to that server, as <connection>.table('sales.dbo.orders')",
      );
   });

   it("reads a Trino path by Trino's identifier rules, and never as a file", async () => {
      // A dot inside quotes is part of the name: two parts, not three.
      expect(await errorFor("trino", '"my.schema".orders')).toContain(
         `src.table('<catalog>."my.schema".orders')`,
      );
      // A name that looks like a file is still a table: four parts are
      // refused (Trino names at most three), its dotted part quoted reads.
      expect(await errorFor("trino", "hive.raw.orders.csv")).toContain(
         `[extract-table-unqualified] q_extract reads hive.raw.orders.csv on src, a name of 4 parts: a Trino table is named catalog.schema.table, so quote a part that holds a dot, as src.table('hive.raw."orders.csv"')`,
      );
      expect(await errorFor("trino", 'hive.raw."orders.csv"')).not.toContain(
         "extract-",
      );
      expect(await errorFor("trino", "/data/orders.csv")).toContain(
         "extract-table-unqualified",
      );
      // A malformed path names no part.
      expect(await errorFor("trino", 'hive."raw.orders')).toContain(
         "without naming its catalog and schema",
      );
      expect(await errorFor("trino", '"hive"."raw"."orders"')).not.toContain(
         "extract-",
      );
   });

   it("names a package file by its path and content: an edit to the file moves the address", async () => {
      const addressFor = async (rows: string) => {
         const dir = writePackage(`files_${rows.length}`, {
            "q.malloy": `#(extract) into="credible.q"
query: q_extract is pg.table('data/*.csv') -> { select: * }
`,
            "data/a.csv": rows,
            "data/notes.txt": "never matched",
         });
         const binder = binderFor("files", dir);
         return [
            ...((await binder.lookup("credible")) as ExtractBoundConnection)
               .addresses,
         ][0];
      };
      const first = await addressFor("id\n1\n");
      expect(first).toMatch(/^q__x[0-9a-f]{16}$/);
      expect(await addressFor("id\n1\n")).toBe(first);
      expect(await addressFor("id\n1\n2\n")).not.toBe(first);
   });

   it("refuses a package file that leads out of the package or is not a regular file", async () => {
      const outside = fs.mkdtempSync(path.join(os.tmpdir(), "outside-"));
      fs.writeFileSync(path.join(outside, "secret.csv"), "s\n1\n");
      for (const [name, plant] of [
         [
            "link",
            (dir: string) =>
               fs.symlinkSync(
                  path.join(outside, "secret.csv"),
                  path.join(dir, "data/evil.csv"),
               ),
         ],
         // Windows has no named pipe in the file system to plant.
         ...(process.platform === "win32"
            ? []
            : [
                 [
                    "fifo",
                    (dir: string) =>
                       execFileSync("mkfifo", [
                          path.join(dir, "data/pipe.csv"),
                       ]),
                 ] as const,
              ]),
      ] as const) {
         const dir = writePackage(`planted_${name}`, {
            "q.malloy": `#(extract) into="credible.q"
query: q_extract is pg.table('data/*.csv') -> { select: * }
`,
            "data/a.csv": "id\n1\n",
         });
         plant(dir);
         const binder = binderFor(`planted_${name}`, dir);
         expect([name, await loadErrorOf(binder)]).toEqual([
            name,
            expect.stringContaining("[extract-file-outside-package]"),
         ]);
      }
   });

   it("reads a package file once per load: an edit moves its address at the next load, never within one", async () => {
      const dir = writePackage("edited", {
         "q.malloy": `#(extract) into="credible.q"
query: q_extract is pg.table('data/a.csv') -> { select: * }
`,
         "data/a.csv": "id\n1\n",
      });
      const addressOf = async (binder: ExtractBinder) =>
         [
            ...(
               (await binder.lookup(
                  "credible",
                  await binder.scan(),
               )) as ExtractBoundConnection
            ).addresses,
         ][0];
      const load = binderFor("edited", dir);
      const first = await addressOf(load);
      expect(load.hashedFiles()).toEqual(["data/a.csv"]);
      expect(load.readsFile("data/a.csv")).toBe(true);
      expect(load.readsFile("data/b.csv")).toBe(false);
      fs.writeFileSync(path.join(dir, "data/a.csv"), "id\n1\n2\n3\n");
      // A later compile of the same load (a run's commit) hashes what the
      // load's build plan hashed.
      expect(await addressOf(load)).toBe(first);
      const second = await addressOf(binderFor("edited", dir));
      expect(second).not.toBe(first);
      // Edited in place to the same size and modification time: its
      // change time still moves, and the next load reads it again.
      const stats = fs.statSync(path.join(dir, "data/a.csv"));
      fs.writeFileSync(path.join(dir, "data/a.csv"), "id\n9\n9\n9\n");
      fs.utimesSync(path.join(dir, "data/a.csv"), stats.atime, stats.mtime);
      const third = await addressOf(binderFor("edited", dir));
      expect(third).not.toBe(second);
   });

   it("names a package file that changed since the load hashed it, and none once it holds what the load read", async () => {
      const dir = writePackage("drifted", {
         "q.malloy": `#(extract) into="credible.q"
query: q_extract is pg.table('data/a.csv') -> { select: * }
`,
         "data/a.csv": "id\n1\n",
      });
      const binder = binderFor("drifted", dir);
      await binder.lookup("credible", await binder.scan());
      expect(await binder.packageFilesChanged(["data/a.csv"])).toBeUndefined();
      fs.writeFileSync(path.join(dir, "data/a.csv"), "id\n1\n2\n");
      expect(await binder.packageFilesChanged(["data/a.csv"])).toBe(
         "data/a.csv",
      );
      fs.writeFileSync(path.join(dir, "data/a.csv"), "id\n1\n");
      expect(await binder.packageFilesChanged(["data/a.csv"])).toBeUndefined();
   });

   it("names a connection that leads to another database than an address hashed, and none for one that signs in otherwise or is set back", async () => {
      const dir = writePackage("led-elsewhere", { "q.malloy": SALES });
      const pg = (over: object) => ({
         name: "pg",
         type: "postgres",
         postgresConnection: {
            host: "origin.test",
            port: 5432,
            databaseName: "one",
            userName: "a",
            password: "p",
            ...over,
         },
      });
      let connections: ReturnType<typeof pg>[] = [pg({})];
      const binder = new ExtractBinder(
         { packageName: "led-elsewhere", packagePath: dir },
         { ...env, connections: () => connections as never },
         async (n) => {
            if (n === "credible") return managed;
            if (n === "pg") return origin;
            throw new UnconfiguredConnectionError(n ?? "");
         },
      );
      const [planned] = await binder.planExtracts();
      const readsFrom = planned!.readsFrom!;
      expect(Object.keys(readsFrom)).toEqual(["pg"]);
      expect(JSON.stringify(readsFrom)).not.toContain('"p"');
      const changed = (now: typeof connections) => {
         connections = now;
         return binder.connectionChanged(readsFrom);
      };
      expect(await changed([pg({})])).toBeUndefined();
      expect(await changed([pg({ userName: "b", password: "q" })])).toBe(
         undefined,
      );
      for (const other of [
         { databaseName: "two" },
         { host: "elsewhere.test" },
         { port: 5433 },
      ]) {
         expect(await changed([pg(other)])).toBe("pg");
      }
      expect(await changed([])).toBe("pg");
      expect(await changed([pg({})])).toBeUndefined();
   });

   it("names a pattern whose files changed: one added under it, or one removed", async () => {
      const dir = writePackage("globdrift", {
         "q.malloy": `#(extract) into="credible.q"
query: q_extract is pg.table('data/*.csv') -> { select: * }
`,
         "data/a.csv": "id\n1\n",
      });
      const binder = binderFor("globdrift", dir);
      await binder.lookup("credible", await binder.scan());
      expect(await binder.packageFilesChanged(["data/*.csv"])).toBeUndefined();
      fs.writeFileSync(path.join(dir, "data/b.csv"), "id\n2\n");
      expect(await binder.packageFilesChanged(["data/*.csv"])).toBe(
         "data/*.csv",
      );
      // Every file the load read, removed: the pattern matches none.
      fs.rmSync(path.join(dir, "data/b.csv"));
      fs.rmSync(path.join(dir, "data/a.csv"));
      expect(await binder.packageFilesChanged(["data/*.csv"])).toBe(
         "data/*.csv",
      );
   });

   it("names a pattern whose files cannot be read again, never the filesystem's absolute path, and lets any other error through", async () => {
      const dir = writePackage("unreadable", {
         "q.malloy": `#(extract) into="credible.q"
query: q_extract is pg.table('data/*.csv') -> { select: * }
`,
         "data/a.csv": "id\n1\n",
      });
      const binder = binderFor("unreadable", dir);
      await binder.lookup("credible", await binder.scan());
      // A file removed between the listing and its open, or one unreadable
      // now: the filesystem's error names its absolute path.
      for (const code of ["ENOENT", "ENOTDIR", "EACCES", "EIO"]) {
         const failing = async (): Promise<never> => {
            throw Object.assign(
               new Error(`${code}: open '${path.join(dir, "data/a.csv")}'`),
               { code, syscall: "open" },
            );
         };
         expect(await binder.packageFilesChanged(["data/*.csv"], failing)).toBe(
            "data/*.csv",
         );
      }
      const bug = async (): Promise<never> => {
         throw new TypeError("not the filesystem's");
      };
      await expect(
         binder.packageFilesChanged(["data/*.csv"], bug),
      ).rejects.toThrow("not the filesystem's");
   });

   it("names the pattern when the load's own copy of its files rejects at check time, as when the files cannot be read again", async () => {
      const dir = writePackage("loadcopy", {
         "q.malloy": `#(extract) into="credible.q"
query: q_extract is pg.table('data/*.csv') -> { select: * }
`,
         "data/a.csv": "id\n1\n",
      });
      const binder = binderFor("loadcopy", dir);
      await binder.lookup("credible", await binder.scan());
      // The load's read is cached as a promise; one that rejects when the
      // check awaits it is guarded as the read of the files now is: the
      // same package-relative pattern, so the build's refusal
      // (extract_build.ts, checkFiles) is the same non-retryable
      // ExtractBuildRefusedError, never the filesystem's absolute path.
      const loadFiles = (
         binder as unknown as { loadFiles: Map<string, Promise<unknown>> }
      ).loadFiles;
      expect(loadFiles.has("data/*.csv")).toBe(true);
      // The load's copy is awaited first, so this is never reached.
      const notReached = async (): Promise<never> => {
         throw new TypeError("read the files now before the load's copy");
      };
      for (const code of ["ENOENT", "EACCES", "EIO"]) {
         const rejected = Promise.reject(
            Object.assign(
               new Error(`${code}: open '${path.join(dir, "data/a.csv")}'`),
               { code, syscall: "open" },
            ),
         );
         rejected.catch(() => undefined);
         loadFiles.set("data/*.csv", rejected);
         expect(
            await binder.packageFilesChanged(["data/*.csv"], notReached),
         ).toBe("data/*.csv");
      }
      // Any other rejection is a bug, and is let through.
      const bug = Promise.reject(new TypeError("not the filesystem's"));
      bug.catch(() => undefined);
      loadFiles.set("data/*.csv", bug);
      await expect(
         binder.packageFilesChanged(["data/*.csv"], notReached),
      ).rejects.toThrow("not the filesystem's");
   });

   it("reads a file added under a pattern it reads as one of its files", async () => {
      const dir = writePackage("globbed", {
         "q.malloy": `#(extract) into="credible.q"
query: q_extract is pg.table('data/*.csv') -> { select: * }
`,
         "data/a.csv": "id\n1\n",
      });
      const binder = binderFor("globbed", dir);
      await binder.lookup("credible", await binder.scan());
      expect(binder.hashedFiles()).toEqual(["data/a.csv"]);
      expect(binder.readsFile("data/b.csv")).toBe(true);
      expect(binder.readsFile("data/nested/b.csv")).toBe(false);
      expect(binder.readsFile("data/b.parquet")).toBe(false);
   });

   it("binds a table named in full, or a file by URL or a path inside the package", async () => {
      for (const [type, path] of [
         ["postgres", "public.orders"],
         ["bigquery", "p.sales.orders"],
         ["snowflake", "D.S.ORDERS"],
         ["duckdb", "s3://bucket/orders.parquet"],
         ["duckdb", "data/orders.parquet"],
      ]) {
         const error = await errorFor(type, path);
         expect([type, path, error ?? ""]).not.toEqual(
            expect.arrayContaining([
               expect.stringMatching(/unqualified|outside-package/),
            ]),
         );
      }
   });

   it("refuses a MotherDuck origin as unsupported, with that code alone", async () => {
      const binder = new ExtractBinder(
         {
            packageName: "md",
            packagePath: writePackage("md", {
               // It also reads a BigQuery connection with no project: the
               // origin's refusal is the one it gets.
               "q.malloy": `source: md_orders is md.table('db.main.orders')
#(extract) into="credible.q" freshness.window="1h"
query: q_extract is md_orders extend { join_one: b is bq.table('p.s.sales') on true } -> { select: * }
`,
            }),
         },
         env,
         async (n) =>
            n === "credible"
               ? managed
               : n === "md"
                 ? (recordConnectionType(answersNothing("md"), "motherduck", {
                      config: {
                         name: "md",
                         type: "motherduck",
                         motherduckConnection: { database: "sales" },
                      },
                   }) as Connection)
                 : (recordConnectionType(answersNothing("bq"), "bigquery", {
                      config: {
                         name: "bq",
                         type: "bigquery",
                         bigqueryConnection: {},
                      },
                   }) as Connection),
      );
      const error = await loadErrorOf(binder);
      expect(error).toContain(
         "q.malloy:3: [extract-origin-unsupported] md is a MotherDuck connection, which an extract cannot read from",
      );
      expect(error).not.toContain("extract-connection-identity-incomplete");
   });

   it("says which fields an incomplete identity lacks, with the contract's wording", async () => {
      const binder = new ExtractBinder(
         {
            packageName: "incomplete",
            packagePath: writePackage("incomplete", {
               "q.malloy": `#(extract) into="credible.q" freshness.window="1h"
query: q_extract is bq.table('p.sales.orders') -> { select: * }
`,
            }),
         },
         env,
         async (n) =>
            n === "credible"
               ? managed
               : (recordConnectionType(answersNothing("bq"), "bigquery", {
                    config: {
                       name: "bq",
                       type: "bigquery",
                       bigqueryConnection: {},
                    },
                 }) as Connection),
      );
      expect(await loadErrorOf(binder)).toContain(
         "[extract-connection-identity-incomplete] q_extract reads bq, whose configuration does not say which dataset it reaches (defaultProjectId): an extract's table name hashes that, so set defaultProjectId on bq",
      );
   });

   it("refuses an extract from a DuckDB connection with setupSQL, with no address from it", async () => {
      const binder = new ExtractBinder(
         {
            packageName: "setup",
            packagePath: writePackage("setup", {
               "q.malloy": `#(extract) into="credible.q" freshness.window="1h"
query: q_extract is duck.table('lake.main.orders') -> { select: * }
`,
            }),
         },
         env,
         async (n) =>
            n === "credible"
               ? managed
               : (recordConnectionType(answersNothing("duck"), "duckdb", {
                    config: {
                       name: "duck",
                       type: "duckdb",
                       duckdbConnection: {
                          setupSQL: "ATTACH 's3://bucket/lake.duckdb' AS lake",
                       },
                    },
                 }) as Connection),
      );
      expect(await loadErrorOf(binder)).toContain(
         "q.malloy:2: [extract-connection-identity-incomplete] q_extract reads duck, whose setupSQL is not read for an extract's identity yet: an extract cannot read a DuckDB connection that has setupSQL, even setupSQL kept only as filler; read the data through the package's built-in duckdb connection, or attach it with attachedDatabases, or extract from another connection",
      );
   });
});

describe("a declaring file's text a compile on this thread reads", () => {
   it("fails closed for text its scan did not read, and re-roots a variant's copy of the text it did", async () => {
      const dir = writePackage("stale", { "s.malloy": SALES });
      const binder = binderFor("stale", dir);
      const config = new MalloyConfig({ connections: {} });
      config.wrapConnections(
         () =>
            new FixedConnectionMap(
               new Map([["credible", managed]]),
               "credible",
            ),
      );
      binder.register(config);
      await binder.lookup("credible");
      const text = fs.readFileSync(path.join(dir, "s.malloy"), "utf8");
      expect(await binder.rerootedText("s.malloy", text)).toContain(
         "orders_extract is credible.table(",
      );
      // Its own re-rooted text, read back (a variant's copy of it, through
      // the re-rooting reader), as it is, and with its #@ notes blanked.
      const persisted = `##! experimental.persistence\n${text}#@ persist name="kept"\nsource: kept_note is pg.table('main.src_orders') extend { dimension: tag is '#@ x'; dimension: y is 1 }\n`;
      const persistDir = writePackage("stale_note", { "s.malloy": persisted });
      const noted = binderFor("stale_note", persistDir);
      noted.register(new MalloyConfig({ connections: {} }));
      const once = await noted.rerootedText("s.malloy", persisted);
      expect(once).toContain("orders_extract is credible.table(");
      expect(await noted.rerootedText("s.malloy", once)).toBe(once);
      const blanked = once.replace(/#@[^\n]*/, (n) => " ".repeat(n.length));
      expect(blanked).not.toBe(once);
      expect(await noted.rerootedText("s.malloy", blanked)).toBe(blanked);
      // Text that differs anywhere else is still refused: a code change, one
      // after a '#@…' string on its line, and a note rewritten (not blanked).
      for (const changed of [
         blanked.replace("kept_note", "kept_nots"),
         blanked.replace("dimension: y is 1", "dimension: y is 2"),
         once.replace('#@ persist name="kept"', '#@ persist name="kep2"'),
      ]) {
         expect(changed).not.toBe(blanked);
         await expect(noted.rerootedText("s.malloy", changed)).rejects.toThrow(
            ExtractRerootTextChangedError,
         );
      }

      // A CRLF file: the compiler's blanking of a note covers its \r.
      const crlf = persisted.replace(/\n/g, "\r\n");
      const crlfDir = writePackage("stale_crlf", { "s.malloy": crlf });
      const crlfBinder = binderFor("stale_crlf", crlfDir);
      crlfBinder.register(new MalloyConfig({ connections: {} }));
      const crlfOnce = await crlfBinder.rerootedText("s.malloy", crlf);
      expect(crlfOnce).toContain("orders_extract is credible.table(");
      for (const blank of [
         crlfOnce.replace(/#@[^\n]*\r/, (n) => " ".repeat(n.length)),
         crlfOnce.replace(/#@[^\r\n]*/, (n) => " ".repeat(n.length)),
      ]) {
         expect(blank).not.toBe(crlfOnce);
         expect(await crlfBinder.rerootedText("s.malloy", blank)).toBe(blank);
      }
      // A note half blanked is neither the note nor its blanking.
      await expect(
         crlfBinder.rerootedText(
            "s.malloy",
            crlfOnce.replace("#@ persist", "          "),
         ),
      ).rejects.toThrow(ExtractRerootTextChangedError);

      // Watch mode: an edit on disk its scan has not read.
      const edited = `${text}\nsource: extra is orders extend {}\n`;
      await expect(binder.rerootedText("s.malloy", edited)).rejects.toThrow(
         ExtractRerootTextChangedError,
      );
      // Text that declares an extract, in a file the scan never read.
      await expect(
         binder.rerootedText(
            "new.malloy",
            `#(extract) into="credible.n"\nquery: n is pg.table('main.t') -> { select: id }\n`,
         ),
      ).rejects.toThrow(new ExtractUnboundError("new.malloy").message);
      expect(new ExtractUnboundError("new.malloy").message).toBe(
         "new.malloy: [extract-invalid] declares an extract the package's load did not bind, so it is never compiled: import the file by its relative path in a plain quoted string, from a model or a notebook cell of the package",
      );
      expect(
         internalErrorToHttpError(new ExtractUnboundError("new.malloy"), {
            log: false,
         }).status,
      ).toBe(424);
      // A file with no extract compiles as written.
      const plain = "source: p is pg.table('main.t')\n";
      expect(await binder.rerootedText("plain.malloy", plain)).toBe(plain);

      // A variant's overlay of the declaring file is refused, never live.
      const declaring = compileURL("s.malloy").href;
      const variant = await createModelRuntime(dir, "s.malloy", config, {
         overlay: new Map([[declaring, edited]]),
      });
      const refused = await variant.runtime
         .loadModel(variant.modelURL)
         .getModel()
         .catch((error: unknown) => error);
      expect(refused).toBeInstanceOf(ExtractRerootTextChangedError);
      // Answered as a model that does not compile here, saying why.
      const message =
         "s.malloy is not the text its extracts were bound from, so its extract targets cannot be answered from their copies here, and are never answered live: reload the package";
      expect(
         internalErrorToHttpError(refused as Error, { log: false }),
      ).toEqual({
         status: 424,
         json: { code: 424, message, retry: "none", scope: "all" },
      });
      expect(
         classifyToolError("compile", "e/stale", refused).message,
      ).toContain(message);
      // A variant's copy of it, holding the text the scan read, re-roots.
      const copyPath = `s.malloy${VIEW_AUTHOR_COPY_SUFFIX}`;
      const copy = await createModelRuntime(dir, copyPath, config, {
         overlay: new Map([[compileURL(copyPath).href, text]]),
      });
      await copy.runtime
         .loadModel(copy.modelURL)
         .getModel()
         .catch(() => undefined);
      expect(copy.rerootedTextFor(copy.modelURL)).toContain(
         "orders_extract is credible.table(",
      );
   });
});

describe("a declaration in a file a model imports by another name", () => {
   it("binds and re-roots it as it does a .malloy file's", async () => {
      const dir = writePackage("imported_txt", {
         "m.malloy": `import ".x/s.txt"\nsource: o is orders\n`,
         ".x/s.txt": SALES,
      });
      const binder = binderFor("imported_txt", dir);
      binder.register(new MalloyConfig({ connections: {} }));
      expect(await binder.rerootedText(".x/s.txt", SALES)).toContain(
         "orders_extract is credible.table(",
      );
   });
});

describe("the files a binder's served scan bound", () => {
   it("are hashed once per scan", async () => {
      const dir = writePackage("bound_once", { "s.malloy": SALES });
      const binder = binderFor("bound_once", dir);
      const first = await binder.boundFiles();
      expect(first.map((f) => f.modelPath)).toEqual(["s.malloy"]);
      expect(await binder.boundFiles()).toBe(first);
      // A new scan served: its own files.
      await binder.adopt(await binder.scan());
      const next = await binder.boundFiles();
      expect(next).not.toBe(first);
      expect(next).toEqual(first);
   });
});

describe("text a compile on this thread reads that only looks like an extract", () => {
   const MODEL = "source: p is pg.table('main.t')\n";
   const LOOKALIKES = [
      `// #(extract) into="credible.x"\n${MODEL}`,
      `-- see (extract) below\n${MODEL}`,
      `#(extract-later)\n${MODEL}`,
      `#(extract into=x)\n${MODEL}`,
      `#(extractor) into="credible.x"\n${MODEL}`,
      `source: q is pg.sql("select '#(extract) x' as a")\n${MODEL}`,
      `#|(docs)\n  #(extract) into="credible.x"\n|#\n${MODEL}`,
   ];

   it("compiles as written in a package that declares none, as read and as edited since", async () => {
      const files = Object.fromEntries(
         LOOKALIKES.map((text, i) => [`m${i}.malloy`, text]),
      );
      const binder = binderFor("lookalike", writePackage("lookalike", files));
      binder.register(new MalloyConfig({ connections: {} }));
      for (const [modelPath, text] of Object.entries(files)) {
         expect(await binder.rerootedText(modelPath, text)).toBe(text);
         const edited = `${text}source: extra is p extend {}\n`;
         expect(await binder.rerootedText(modelPath, edited)).toBe(edited);
      }
   });

   it("compiles a lookalike file as written beside a declaring one, and refuses a real note the scan did not read, in every spelling", async () => {
      const dir = writePackage("lookalike_beside", {
         "s.malloy": SALES,
         "c.malloy": LOOKALIKES[0],
      });
      const binder = binderFor("lookalike_beside", dir);
      binder.register(new MalloyConfig({ connections: {} }));
      const edited = `${LOOKALIKES[0]}source: extra is p extend {}\n`;
      expect(await binder.rerootedText("c.malloy", edited)).toBe(edited);
      for (const spelling of [
         `#(extract) into="credible.n"`,
         `#[extract] into="credible.n"`,
         `#<extract> into="credible.n"`,
         `#{extract} into="credible.n"`,
         `##(extract) into="credible.n"`,
         `#|(extract)\n  into="credible.n"\n|#`,
      ]) {
         await expect(
            binder.rerootedText(
               "c.malloy",
               `${spelling}\nquery: n is pg.table('main.t') -> { select: id }\n`,
            ),
         ).rejects.toThrow(ExtractRerootTextChangedError);
      }
   });
});

describe("an extract binder's scans", () => {
   it("binds a compile to the targets its own scan declares, and a what-if never moves the served one", async () => {
      const dir = writePackage("scans", { "s.malloy": SALES });
      const binder = binderFor("scans", dir);
      const config = new MalloyConfig({ connections: {} });
      config.wrapConnections(
         () =>
            new FixedConnectionMap(
               new Map([["credible", managed]]),
               "credible",
            ),
      );
      binder.register(config);
      expect(extractBinderOf(config)).toBe(binder);
      expect([...(await binder.targetsOf("credible"))]).toEqual(["orders"]);

      // A what-if that also extracts into customers binds it, alone.
      const whatIf = await binder.scan(
         new Map([
            [
               "s.malloy",
               `${SALES}\n#(extract) into="credible.customers" freshness.window="1h"\nquery: c_extract is pg.table('main.src_orders') -> { select: id }\n`,
            ],
         ]),
      );
      const scoped = (await binder.withWhatIf(
         new Map([
            [
               "s.malloy",
               fs
                  .readFileSync(path.join(dir, "s.malloy"), "utf8")
                  .replace("credible.orders", "credible.customers"),
            ],
         ]),
         () => binder.lookup("credible"),
      )) as ExtractBoundConnection;
      expect([...scoped.addresses][0]).toMatch(/^customers__x/);
      const jobLookup = binder.connectionsFor(whatIf);
      const jobBound = (await jobLookup.lookupConnection(
         "credible",
      )) as ExtractBoundConnection;
      expect(
         [...jobBound.addresses].map((t) => t.split("__x")[0]).sort(),
      ).toEqual(["customers", "orders"]);
      // The served binding is unchanged.
      expect([...(await binder.targetsOf("credible"))]).toEqual(["orders"]);
      // A compile of the files on disk adopts its scan.
      fs.writeFileSync(
         path.join(dir, "s.malloy"),
         SALES.replace("credible.orders", "credible.orders2"),
      );
      await binder.adopt(await binder.scan());
      expect([...(await binder.targetsOf("credible"))]).toEqual(["orders2"]);
      // A connection it binds nothing into falls through to the package's own.
      expect(await jobLookup.lookupConnection("pg")).toBe(origin);
   });
});

describe("the extract outcome rule, standalone and hosted alike", () => {
   /**
    * What a load of `dir` decides for its one extract, with `entries` bound
    * as a standalone server binds them (its own run store's entries, read
    * before the compile) or as a host does (its manifest, bound): the load
    * fails with a code, or the extract is refused, serves, or awaits a
    * build.
    */
   async function outcome(
      mode: "standalone" | "hosted",
      name: string,
      dir: string,
      entries: ExtractManifestEntry[],
      /**
       * `lookup`: the connection itself cannot be looked up (an outage);
       * `queries`: it is looked up, and every read of its origin is refused;
       * `unconfigured`: the environment has no connection of that name.
       */
      originDown:
         | false
         | "lookup"
         | "queries"
         | "unconfigured"
         | "busy" = false,
      /** Described at load, as a server describes it. */
      describing = false,
      /** The environment's configured connections, when it lists them. */
      configured?: object[],
      /** What looking the origin up throws, for `lookup`. */
      lookupError: Error = new Error("connect ECONNREFUSED 127.0.0.1:5432"),
   ): Promise<string> {
      const listed = configured
         ? { ...env, connections: () => configured as never }
         : env;
      // A busy origin's describe retries only briefly here, not to a load's
      // deadline (it runs in none).
      const describe: typeof describeExtractColumns =
         originDown === "busy"
            ? (c, q, o) =>
                 describeExtractColumns(c, q, { ...o, timeoutMs: 200 })
            : describeExtractColumns;
      const base = describing ? { ...listed, describe } : listed;
      const binder = new ExtractBinder(
         { packageName: name, packagePath: dir },
         mode === "standalone"
            ? { ...base, entriesAtLoad: Promise.resolve(entries) }
            : base,
         async (n) => {
            if (n === "credible") return managed;
            if (n === "pg" && originDown === "lookup") throw lookupError;
            if (n === "pg" && originDown === "unconfigured") {
               throw new UnconfiguredConnectionError("pg");
            }
            if (n === "pg" && originDown === "queries") return refusesReads;
            if (n === "pg" && originDown === "busy") return busyReads();
            if (n === "pg") return origin;
            throw new UnconfiguredConnectionError(n ?? "");
         },
      );
      if (mode === "hosted") binder.setManifestEntries(() => entries);
      const failed = await binder.scan().then(
         (scan) => ({ scan }),
         (e: unknown) => ({ e }),
      );
      if ("e" in failed) {
         expect(failed.e).toBeInstanceOf(ExtractDeclarationError);
         return `fails_load ${String((failed.e as Error).message).match(/\[([a-z-]+)\]/)?.[1]}`;
      }
      await binder.adopt(failed.scan);
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const [status] = await bound.statuses();
      if (status.state === "refused") return `refused ${status.finding?.code}`;
      // A held extract shows its finding on its status and as a warning.
      const warned = binder
         .noticeWarnings()
         .filter((w) => w.code.startsWith("extract-"))
         .map((w) => w.code);
      // A busy origin: what a read resolves too, which a status may mask.
      const reads: string[] = [];
      if (originDown === "busy") {
         const internals = bound as unknown as {
            destinationConnection(): Promise<Connection>;
            boundTargets(): Promise<{ target: { address: string } }[]>;
            targetStates(
               targets: unknown[],
               destination: Connection,
            ): Promise<Map<string, { state: string }>>;
         };
         const targets = (await internals.boundTargets()).map((t) => t.target);
         const states = await internals.targetStates(
            targets,
            await internals.destinationConnection(),
         );
         reads.push(`reads ${states.get(targets[0].address)?.state}`);
      }
      return [
         status.state,
         ...(status.finding ? [`finding ${status.finding.code}`] : []),
         ...warned.map((c) => `warns ${c}`),
         ...reads,
      ].join(" ");
   }

   it("gives one package the same outcome in every row, standalone and hosted", async () => {
      await origin.runSQL(
         "CREATE OR REPLACE TABLE src_tags AS SELECT 1::BIGINT AS id, MAP {'a': 'b'} AS tags",
      );
      const packages = {
         author: `#(extract) into="credible.p_author"
query: p_author is pg.table('src_orders') -> { select: id }
`,
         origin_state: `#(extract) into="credible.p_state"
query: p_state is pg.table('main.src_tags') -> { select: id, tags }
`,
         reachable: `#(extract) into="credible.p_ok"
query: p_ok is pg.table('main.src_orders') -> { select: id }
`,
      };
      const dirs = Object.fromEntries(
         Object.entries(packages).map(([k, text]) => [
            k,
            writePackage(`parity_${k}`, { "p.malloy": text }),
         ]),
      ) as Record<keyof typeof packages, string>;
      const addressOf = async (k: keyof typeof packages) =>
         [
            ...(
               (await mappingBinderFor(`parity_${k}`, dirs[k]).lookup(
                  "credible",
               )) as ExtractBoundConnection
            ).addresses,
         ][0];
      const stateAddress = await addressOf("origin_state");
      await generation(stateAddress, 1, "SELECT 1::BIGINT AS id");
      const okAddress = await addressOf("reachable");
      await generation(okAddress, 1, "SELECT 1::BIGINT AS id");
      const rows: [
         string,
         keyof typeof packages,
         ExtractManifestEntry[],
         false | "lookup",
         string,
      ][] = [
         [
            "an author's finding",
            "author",
            [],
            false,
            "fails_load extract-table-unqualified",
         ],
         [
            "an origin-state finding, nothing bound",
            "origin_state",
            [],
            false,
            "refused extract-type-unmapped",
         ],
         [
            "an origin-state finding, a generation bound",
            "origin_state",
            [entryOf("credible.p_state", stateAddress, 1)],
            false,
            "bound finding extract-type-unmapped warns extract-type-unmapped",
         ],
         // An author's finding leaves the extract no address, so nothing it
         // could bind is at one; an entry at the name its readers compile to
         // binds nothing, and the load still fails.
         [
            "an author's finding, an entry at its refused name",
            "author",
            [entryOf("credible.p_author", "p_author__xrefused", 1)],
            false,
            "fails_load extract-table-unqualified",
         ],
         // A connection that cannot be looked up leaves the extract no
         // address: an entry at the name its readers compile to holds
         // nothing.
         [
            "an unreachable origin, an entry at its refused name",
            "reachable",
            [entryOf("credible.p_ok", "p_ok__xrefused", 1)],
            "lookup",
            "refused extract-origin-unreachable",
         ],
         [
            "an unreachable origin, nothing bound",
            "reachable",
            [],
            "lookup",
            "refused extract-origin-unreachable",
         ],
         [
            "no finding, nothing bound",
            "reachable",
            [],
            false,
            "awaiting_build",
         ],
         [
            "no finding, a generation bound",
            "reachable",
            [entryOf("credible.p_ok", okAddress, 1)],
            false,
            "bound",
         ],
      ];
      for (const [row, k, entries, down, expected] of rows) {
         for (const mode of ["standalone", "hosted"] as const) {
            expect([
               row,
               mode,
               await outcome(mode, `parity_${k}`, dirs[k], entries, down),
            ]).toEqual([row, mode, expected]);
         }
      }
   });

   it("describes a hand-written extract at load, and decides what it finds by the same rule", async () => {
      await origin.runSQL(
         "CREATE OR REPLACE TABLE src_ci AS SELECT 1::BIGINT AS id, 'Acme' COLLATE NOCASE AS name",
      );
      const packages = {
         ci: `#(extract) into="credible.p_ci"
query: p_ci is pg.table('main.src_ci') -> { select: id, name }
`,
         plain: `#(extract) into="credible.p_plain"
query: p_plain is pg.table('main.src_orders') -> { select: id }
`,
      };
      const dirs = Object.fromEntries(
         Object.entries(packages).map(([k, text]) => [
            k,
            writePackage(`described_${k}`, { "p.malloy": text }),
         ]),
      ) as Record<keyof typeof packages, string>;
      const addressOf = async (k: keyof typeof packages) =>
         [
            ...(
               (await mappingBinderFor(`described_${k}`, dirs[k]).lookup(
                  "credible",
               )) as ExtractBoundConnection
            ).addresses,
         ][0];
      const ciAddress = await addressOf("ci");
      await generation(ciAddress, 1, "SELECT 1::BIGINT AS id, 'Acme' AS name");
      const plainAddress = await addressOf("plain");
      await generation(plainAddress, 1, "SELECT 1::BIGINT AS id");
      const rows: [
         string,
         keyof typeof packages,
         ExtractManifestEntry[],
         false | "queries" | "busy",
         string,
      ][] = [
         [
            "a case-insensitive column, nothing bound",
            "ci",
            [],
            false,
            "refused extract-collation-unacknowledged",
         ],
         [
            "a case-insensitive column, a generation bound",
            "ci",
            [entryOf("credible.p_ci", ciAddress, 1)],
            false,
            "bound finding extract-collation-unacknowledged warns extract-collation-unacknowledged",
         ],
         ["no finding, nothing bound", "plain", [], false, "awaiting_build"],
         [
            "an origin that answers no read, nothing bound",
            "plain",
            [],
            "queries",
            "refused extract-origin-unreachable",
         ],
         [
            "an origin that answers no read, a generation bound",
            "plain",
            [entryOf("credible.p_plain", plainAddress, 1)],
            "queries",
            "bound finding extract-origin-unreachable warns extract-origin-unreachable",
         ],
         // A describe this server's session broker turned away is a check
         // that did not finish: never a refusal (0.25.5).
         [
            "a describe the session broker turned away, nothing bound",
            "plain",
            [],
            "busy",
            "awaiting_build reads awaiting_build",
         ],
         [
            "a describe the session broker turned away, a generation bound",
            "plain",
            [entryOf("credible.p_plain", plainAddress, 1)],
            "busy",
            "bound finding extract-origin-unreachable warns extract-origin-unreachable reads bound",
         ],
      ];
      for (const [row, k, entries, down, expected] of rows) {
         for (const mode of ["standalone", "hosted"] as const) {
            expect([
               row,
               mode,
               await outcome(
                  mode,
                  `described_${k}`,
                  dirs[k],
                  entries,
                  down,
                  true,
               ),
            ]).toEqual([row, mode, expected]);
         }
      }
   });

   it("computes an extract's address from its connection's configuration: an outage holds what is bound there, a connection the environment lacks or whose configuration names no dataset fails the load", async () => {
      const dir = writePackage("parity_outage", {
         "p.malloy": `#(extract) into="credible.p_down"
query: p_down is pg.table('main.src_orders') -> { select: id }
`,
      });
      // A DuckDB origin whose configuration attaches a remote database: its
      // identity is the attachment's target, read from the configuration.
      const attaching = [
         {
            name: "pg",
            type: "duckdb",
            duckdbConnection: {
               attachedDatabases: [
                  {
                     name: "remote",
                     type: "postgres",
                     postgresConnection: {
                        host: "db.internal",
                        port: 5432,
                        databaseName: "sales",
                        userName: "reader",
                     },
                  },
               ],
            },
         },
      ];
      const healthy = new ExtractBinder(
         { packageName: "parity_outage", packagePath: dir },
         { ...env, connections: () => attaching as never },
         async (n) => {
            if (n === "credible") return managed;
            if (n === "pg") return origin;
            throw new UnconfiguredConnectionError(n ?? "");
         },
      );
      const address = [
         ...((await healthy.lookup("credible")) as ExtractBoundConnection)
            .addresses,
      ][0];
      await generation(address, 1, "SELECT 1::BIGINT AS id");
      const bound = [entryOf("credible.p_down", address, 1)];
      const attachFailed = new Error(
         'IO Error: Unable to connect to Postgres at "host=db.internal port=5432 dbname=sales": connection refused',
      );
      const rows: [
         string,
         ExtractManifestEntry[],
         "lookup" | "queries" | "unconfigured",
         object[],
         string,
      ][] = [
         [
            "its attach fails at lookup, a generation bound",
            bound,
            "lookup",
            attaching,
            "bound finding extract-origin-unreachable warns extract-origin-unreachable",
         ],
         [
            "its attach fails at lookup, nothing bound",
            [],
            "lookup",
            attaching,
            "refused extract-origin-unreachable",
         ],
         [
            "it answers no read, a generation bound",
            bound,
            "queries",
            attaching,
            "bound finding extract-origin-unreachable warns extract-origin-unreachable",
         ],
         [
            "the environment has no such connection, an entry at its address",
            bound,
            "unconfigured",
            [],
            "fails_load extract-origin-unconfigured",
         ],
         [
            "its configuration names no dataset, a generation bound",
            bound,
            "queries",
            [{ name: "pg", type: "postgres", postgresConnection: {} }],
            "fails_load extract-connection-identity-incomplete",
         ],
      ];
      for (const [row, entries, down, configured, expected] of rows) {
         for (const mode of ["standalone", "hosted"] as const) {
            // A fresh process each time: nothing is remembered between loads.
            expect([
               row,
               mode,
               await outcome(
                  mode,
                  "parity_outage",
                  dir,
                  entries,
                  down,
                  true,
                  configured,
                  attachFailed,
               ),
            ]).toEqual([row, mode, expected]);
         }
      }
      // A running server whose origin goes down keeps the address too.
      let up = true;
      const running = new ExtractBinder(
         { packageName: "parity_outage", packagePath: dir },
         {
            ...env,
            connections: () => attaching as never,
            describe: describeExtractColumns,
         },
         async (n) => {
            if (n === "credible") return managed;
            if (n === "pg" && !up) throw attachFailed;
            if (n === "pg") return origin;
            throw new UnconfiguredConnectionError(n ?? "");
         },
      );
      running.setManifestEntries(() => bound);
      await running.adopt(await running.scan());
      up = false;
      await running.adopt(await running.scan());
      const later = (await running.lookup(
         "credible",
      )) as ExtractBoundConnection;
      expect([...later.addresses]).toEqual([address]);
      const [status] = await later.statuses();
      expect([status.state, status.finding?.code]).toEqual([
         "bound",
         "extract-origin-unreachable",
      ]);
   });
});

describe("the extracts of a version accepted before", () => {
   const CI = `#(extract) into="credible.a_ci"
query: a_ci is pg.table('main.src_ci') -> { select: id, name }
`;
   const UNACKNOWLEDGED = "extract-collation-unacknowledged";
   let dir: string;
   let address: string;

   beforeAll(async () => {
      await origin.runSQL(
         "CREATE OR REPLACE TABLE src_ci AS SELECT 1::BIGINT AS id, 'Acme' COLLATE NOCASE AS name",
      );
      dir = writePackage("accepted", { "p.malloy": CI });
      const bound = (await mappingBinderFor("accepted", dir).lookup(
         "credible",
      )) as ExtractBoundConnection;
      address = [...bound.addresses][0];
      await generation(address, 1, "SELECT 1::BIGINT AS id, 'Acme' AS name");
   });

   /** A load of the version, its compile answered as its contract answers it, and its origin `pg`. */
   async function accepted(
      pg: () => Connection,
      last: ExtractEnvironment["lastOriginFindings"] = {},
      entries: ExtractManifestEntry[] = [],
   ) {
      const binder = new ExtractBinder(
         { packageName: "accepted", packagePath: dir },
         {
            ...env,
            describe: describeExtractColumns,
            lastOriginFindings: last,
            answered: (c) => (c.name === "pg" ? origin : c),
            entriesAtLoad: Promise.resolve(entries),
         },
         async (n) => {
            if (n === "credible") return managed;
            if (n === "pg") return pg();
            throw new UnconfiguredConnectionError(n ?? "");
         },
      );
      await binder.adopt(await binder.scan());
      const status = async () => {
         const bound = (await binder.lookup(
            "credible",
         )) as ExtractBoundConnection;
         const [s] = await bound.statuses();
         return [s.state, s.finding?.code];
      };
      const check = async () =>
         binder.holdOriginFindings((await binder.describeOrigins())!);
      return { binder, status, check };
   }

   it("are described by the check after the load, never by the load", async () => {
      const asked: string[] = [];
      const pg = new Proxy(origin, {
         get(target, prop) {
            const value = Reflect.get(target, prop, target) as unknown;
            if (typeof value !== "function") return value;
            return (...args: unknown[]) => {
               if (/^(runSQL|fetchSchema)/.test(String(prop))) {
                  asked.push(String(prop));
               }
               return (value as (...a: unknown[]) => unknown).apply(
                  target,
                  args,
               );
            };
         },
      }) as Connection;
      const { status, check } = await accepted(() => pg);
      expect(await status()).toEqual(["awaiting_build", undefined]);
      expect(asked).toEqual([]);
      await check();
      expect(asked).not.toEqual([]);
      expect(await status()).toEqual(["refused", UNACKNOWLEDGED]);
   });

   it.each(["snowflake", "databricks"])(
      "keep what is held of one on %s, whose describe could start a warehouse, in a check that may start none",
      async (dialectName) => {
         const first = await accepted(() => origin);
         await first.check();
         let reads = 0;
         const pg = new Proxy(origin, {
            get(target, prop) {
               if (prop === "dialectName") return dialectName;
               if (/^(runSQL|fetchSchema)/.test(String(prop))) reads++;
               const value = Reflect.get(target, prop, target) as unknown;
               return typeof value === "function" ? value.bind(target) : value;
            },
         }) as Connection;
         const { binder, status } = await accepted(
            () => pg,
            first.binder.originFindingsByAddress(),
         );
         const found = await binder.describeOrigins(undefined, {
            startsNoWarehouse: true,
         });
         expect(found!.findings.size).toBe(0);
         expect(reads).toBe(0);
         binder.holdOriginFindings(found!);
         expect(await status()).toEqual(["refused", UNACKNOWLEDGED]);
      },
   );

   it("start from what the last check found: refused with nothing bound, warned over a bound generation", async () => {
      const first = await accepted(() => origin);
      await first.check();
      const found = first.binder.originFindingsByAddress();
      expect(found[address]?.map((f) => f.code)).toEqual([UNACKNOWLEDGED]);
      // A restart, with the origin down.
      const again = await accepted(() => refusesReads, found);
      expect(await again.status()).toEqual(["refused", UNACKNOWLEDGED]);
      const held = await accepted(() => refusesReads, found, [
         entryOf("credible.a_ci", address, 1),
      ]);
      expect(await held.status()).toEqual(["bound", UNACKNOWLEDGED]);
   });

   it("keep an earlier finding while the origin cannot be read, and store none that says only that", async () => {
      const { [address]: findings } = await (async () => {
         const first = await accepted(() => origin);
         await first.check();
         return first.binder.originFindingsByAddress();
      })();
      const kept = await accepted(() => refusesReads, { [address]: findings });
      await kept.check();
      expect(kept.binder.originsUnread()).toBe(true);
      expect(await kept.status()).toEqual(["refused", UNACKNOWLEDGED]);

      const never = await accepted(() => refusesReads);
      await never.check();
      expect(never.binder.originsUnread()).toBe(true);
      expect(await never.status()).toEqual([
         "refused",
         "extract-origin-unreachable",
      ]);
      expect(never.binder.originFindingsByAddress()).toEqual({});
   });

   it("are healed by a check that finds nothing", async () => {
      const { binder, status, check } = await accepted(() => origin);
      await check();
      expect(await status()).toEqual(["refused", UNACKNOWLEDGED]);
      await origin.runSQL(
         "CREATE OR REPLACE TABLE src_ci AS SELECT 1::BIGINT AS id, 'Acme' AS name",
      );
      try {
         await check();
         expect(await status()).toEqual(["awaiting_build", undefined]);
         expect(binder.originFindingsByAddress()).toEqual({ [address]: [] });
      } finally {
         await origin.runSQL(
            "CREATE OR REPLACE TABLE src_ci AS SELECT 1::BIGINT AS id, 'Acme' COLLATE NOCASE AS name",
         );
      }
   });

   it("give their readers the columns of the generation bound to a target, and the same before its build", async () => {
      const read = async ({ binder }: Awaited<ReturnType<typeof accepted>>) => {
         const { schemas } = await (
            (await binder.lookup("credible")) as ExtractBoundConnection
         ).fetchSchemaForTables({ a_ci: "a_ci" }, {});
         return schemas.a_ci.fields.map((f) => [f.name, f.type]);
      };
      const columns = [
         ["id", "number"],
         ["name", "string"],
      ];
      expect(await read(await accepted(() => refusesReads))).toEqual(columns);
      const built = await accepted(() => refusesReads, {}, [
         entryOf("credible.a_ci", address, 1),
      ]);
      expect(await read(built)).toEqual(columns);
   });
});

describe("a compile check of a package's extracts", () => {
   it("reports an origin whose connection never opens as unreachable within the short timeout", async () => {
      const text = (select: string) => `#(extract) into="credible.w_hang"
query: w_hang is pg.table('main.src_orders') -> { select: ${select} }
`;
      const dir = writePackage("whatif_hang", { "p.malloy": text("id") });
      let hang = false;
      let opens = 0;
      // The environment lists pg's configuration, so its identity is read
      // without opening it; only the describe opens it.
      const configured = [
         {
            name: "pg",
            type: "duckdb",
            duckdbConnection: {
               attachedDatabases: [
                  {
                     name: "remote",
                     type: "postgres",
                     postgresConnection: {
                        host: "db.internal",
                        port: 5432,
                        databaseName: "sales",
                        userName: "reader",
                     },
                  },
               ],
            },
         },
      ];
      const binder = new ExtractBinder(
         { packageName: "whatif_hang", packagePath: dir },
         {
            ...env,
            connections: () => configured as never,
            describe: describeExtractColumns,
         },
         async (n) => {
            if (n === "credible") return managed;
            // The check's describe opens pg once, and that open never
            // answers; any other lookup of it answers.
            if (n === "pg") {
               if (!hang) return origin;
               hang = false;
               opens++;
               return new Promise<never>(() => {});
            }
            throw new UnconfiguredConnectionError(n ?? "");
         },
      );
      await binder.adopt(await binder.scan());
      hang = true;
      const started = Date.now();
      const scan = await binder.scan(
         new Map([["p.malloy", text("id, name")]]),
         true,
      );
      const d = scan.declarations.find((x) => x.queryName === "w_hang");
      expect(d?.originFinding?.code).toBe("extract-origin-unreachable");
      expect(opens).toBe(1);
      // Given up at the compile check's limit, not the load's.
      expect(Date.now() - started).toBeLessThan(
         WHAT_IF_DESCRIBE_TIMEOUT_MS * 2,
      );
   }, 30_000);

   it("never holds a compile check past its limit when every open of the origin hangs", async () => {
      const text = (select: string) => `#(extract) into="credible.w_hangs"
query: w_hangs is pg.table('main.src_orders') -> { select: ${select} }
`;
      const dir = writePackage("whatif_hangs", { "p.malloy": text("id") });
      let hang = false;
      let opens = 0;
      const configured = [
         {
            name: "pg",
            type: "duckdb",
            duckdbConnection: {
               attachedDatabases: [
                  {
                     name: "remote",
                     type: "postgres",
                     postgresConnection: {
                        host: "db.internal",
                        port: 5432,
                        databaseName: "sales",
                        userName: "reader",
                     },
                  },
               ],
            },
         },
      ];
      const binder = new ExtractBinder(
         { packageName: "whatif_hangs", packagePath: dir },
         {
            ...env,
            connections: () => configured as never,
            describe: describeExtractColumns,
         },
         async (n) => {
            if (n === "credible") return managed;
            if (n === "pg") {
               if (!hang) return origin;
               // Every open of pg in the check, by any part of it, hangs.
               opens++;
               return new Promise<never>(() => {});
            }
            throw new UnconfiguredConnectionError(n ?? "");
         },
      );
      await binder.adopt(await binder.scan());
      hang = true;
      const started = Date.now();
      const finding = await binder.withWhatIf(
         new Map([["p.malloy", text("id, name")]]),
         async () => "ran",
      );
      expect(finding).toBe("ran");
      // Opened once for the whole check, and given up at its limit.
      expect(opens).toBe(1);
      expect(Date.now() - started).toBeLessThan(
         WHAT_IF_DESCRIBE_TIMEOUT_MS * 2,
      );
   }, 60_000);

   it("F-58: an origin that cannot describe its extracts refuses each alone, its finding in full with its connection, query and warehouse error", async () => {
      const dir = writePackage("undescribed", {
         "a.malloy": `#(extract) into="credible.und_a"
query: und_a is pg.table('main.src_orders') -> { select: id }

#(extract) into="credible.und_b"
query: und_b is pg.table('main.src_orders') -> { select: id }
`,
      });
      // A warehouse's errors as drivers give them: its heading first, the
      // cause on a later line, and long.
      const tail = "x".repeat(5000);
      const errors: Record<string, string> = {
         und_a: `SQL compilation error:\nObject 'DB.S.MISSING' does not exist or not authorized. ${tail}`,
         und_b: "Access Denied: Table proj:ds.t: User does not have permission to query table proj:ds.t.",
      };
      const binder = new ExtractBinder(
         { packageName: "undescribed", packagePath: dir },
         {
            ...env,
            describe: async (_connection, _query, options) => {
               const name = (options.target as { queryName: string }).queryName;
               throw new Error(errors[name]);
            },
         },
         async (n) => {
            if (n === "credible") return managed;
            if (n === "pg") return origin;
            throw new UnconfiguredConnectionError(n ?? "");
         },
      );
      // Refused alone (the package loads), each with its finding on /status.
      binder.adopt(await binder.scan());
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const statuses = (await bound.statuses()).sort((x, y) =>
         x.target < y.target ? -1 : 1,
      );
      expect(statuses.map((st) => [st.state, st.finding?.code])).toEqual([
         ["refused", "extract-origin-incompatible"],
         ["refused", "extract-origin-incompatible"],
      ]);
      const [a, b] = statuses.map((st) => st.finding!);
      expect(a.message).toBe(
         `pg could not describe und_a: SQL compilation error: Object 'DB.S.MISSING' does not exist or not authorized. ${tail}`,
      );
      expect(b.message).toBe(`pg could not describe und_b: ${errors.und_b}`);
      for (const [f, name] of [
         [a, "und_a"],
         [b, "und_b"],
      ] as const) {
         expect(f.detail).toStartWith("connection: pg; query: SELECT");
         expect(f.detail).toContain("src_orders");
         expect(f.detail).toEndWith(
            `; error: ${errors[name].replaceAll("\n", " ")}`,
         );
      }
   });

   it("F-58: a good extract beside one over a missing table loads; the missing one is refused with the compile's problems in full, never its heading", async () => {
      const dir = writePackage("missing_beside", {
         "a.malloy": `#(extract) into="credible.mb_good"
query: mb_good is pg.table('main.src_orders') -> { select: id }

#(extract) into="credible.mb_gone"
query: mb_gone is pg.table('main.no_such_table') -> { select: id }
`,
      });
      const binder = new ExtractBinder(
         { packageName: "missing_beside", packagePath: dir },
         { ...env, describe: describeExtractColumns },
         async (n) => {
            if (n === "credible") return managed;
            if (n === "pg") return origin;
            throw new UnconfiguredConnectionError(n ?? "");
         },
      );
      binder.adopt(await binder.scan());
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const byTarget = new Map(
         (await bound.statuses()).map((st) => [st.target, st]),
      );
      expect(byTarget.get("credible.mb_good")).toMatchObject({
         state: "awaiting_build",
      });
      expect(byTarget.get("credible.mb_good")?.finding).toBeUndefined();
      const gone = byTarget.get("credible.mb_gone")!;
      expect(gone.state).toBe("refused");
      const message = gone.finding!.message;
      expect(message).toStartWith("pg could not describe mb_gone: ");
      expect(message).not.toContain("Error(s) compiling model");
      expect(message).toContain("no_such_table");
      expect(gone.finding!.detail).toStartWith("connection: pg; query: ");
      expect(gone.finding!.detail).toContain("no_such_table");
   });

   it("F-58: redacts credentials and storage URLs from an undescribed origin's finding, its detail and a declaration refusal", async () => {
      const secret =
         "connect to postgres://admin:hunter2pg@db.internal:5432/prod failed; " +
         "dsn host=db.internal password=hunter2kw user=admin; " +
         "reading https://bucket.s3.amazonaws.com/org/f.parquet?X-Amz-Signature=sigzzz&token=tokzzz";
      const leaks = ["hunter2pg", "hunter2kw", "sigzzz", "tokzzz", "bucket.s3"];
      const dir = writePackage("redacted", {
         "a.malloy": `#(extract) into="credible.red_a"
query: red_a is pg.table('main.src_orders') -> { select: id }
`,
      });
      const binder = new ExtractBinder(
         { packageName: "redacted", packagePath: dir },
         {
            ...env,
            describe: async () => {
               throw new Error(secret);
            },
         },
         async (n) => {
            if (n === "credible") return managed;
            if (n === "pg") return origin;
            throw new UnconfiguredConnectionError(n ?? "");
         },
      );
      const warn = spyOn(logger, "warn");
      try {
         binder.adopt(await binder.scan());
         const bound = (await binder.lookup(
            "credible",
         )) as ExtractBoundConnection;
         const [status] = await bound.statuses();
         const shown = JSON.stringify(status);
         expect(status.finding?.message).toContain("could not describe red_a");
         for (const leak of leaks) expect(shown).not.toContain(leak);
         const logged = JSON.stringify(warn.mock.calls);
         for (const leak of leaks) expect(logged).not.toContain(leak);
      } finally {
         warn.mockRestore();
      }
      // A finding that fails a load: its 400 body and /status record.
      const refused = new ExtractDeclarationError([
         {
            code: "extract-origin-incompatible",
            modelPath: "a.malloy",
            line: 0,
            message: secret,
            detail: secret,
         },
      ]);
      const body = JSON.stringify(
         internalErrorToHttpError(refused, { log: false }).json,
      );
      expect(body).toContain("extractFindings");
      // A finding may name the author's own URL, so the URL stays; every
      // credential in it, or anywhere, is masked.
      for (const leak of ["hunter2pg", "hunter2kw", "sigzzz", "tokzzz"]) {
         expect(body).not.toContain(leak);
      }
      expect(JSON.stringify(refused.findings)).not.toContain("hunter2");
   });

   it("describes a load's hand-written extracts at most four at once, each timed from its own start", async () => {
      const names = ["a", "b", "c", "d", "e", "f"];
      const dir = writePackage(
         "describe_pool",
         Object.fromEntries(
            names.map((n) => [
               `${n}.malloy`,
               `#(extract) into="credible.pool_${n}"
query: pool_${n} is pg.table('main.src_orders') -> { select: id }
`,
            ]),
         ),
      );
      let running = 0;
      let most = 0;
      const timeouts: number[] = [];
      const binder = new ExtractBinder(
         { packageName: "describe_pool", packagePath: dir },
         {
            ...env,
            describe: async (connection, query, options) => {
               running++;
               most = Math.max(most, running);
               timeouts.push(options.timeoutMs ?? 0);
               // Each holds its slot a while, so the rest queue behind it.
               await new Promise((r) => setTimeout(r, 30));
               try {
                  return await describeExtractColumns(
                     connection,
                     query,
                     options,
                  );
               } finally {
                  running--;
               }
            },
         },
         async (n) => {
            if (n === "credible") return managed;
            if (n === "pg") return origin;
            throw new UnconfiguredConnectionError(n ?? "");
         },
      );
      await binder.adopt(await binder.scan());
      expect(timeouts).toHaveLength(names.length);
      expect(most).toBe(LOAD_DESCRIBE_CONCURRENCY);
      // A describe that waited its turn starts with its whole deadline.
      const waited = timeouts.slice(LOAD_DESCRIBE_CONCURRENCY);
      for (const t of waited) expect(t).toBeGreaterThan(29_000);
   });

   it("describes a compile check's new extracts at most four at once", async () => {
      const names = ["a", "b", "c", "d", "e", "f"];
      const file = (
         n: string,
         select: string,
      ) => `#(extract) into="credible.cpool_${n}"
query: cpool_${n} is pg.table('main.src_orders') -> { select: ${select} }
`;
      const dir = writePackage(
         "whatif_pool",
         Object.fromEntries(names.map((n) => [`${n}.malloy`, file(n, "id")])),
      );
      let running = 0;
      let most = 0;
      let counting = false;
      const binder = new ExtractBinder(
         { packageName: "whatif_pool", packagePath: dir },
         {
            ...env,
            describe: async (connection, query, options) => {
               if (counting) {
                  running++;
                  most = Math.max(most, running);
                  await new Promise((r) => setTimeout(r, 30));
               }
               try {
                  return await describeExtractColumns(
                     connection,
                     query,
                     options,
                  );
               } finally {
                  if (counting) running--;
               }
            },
         },
         async (n) => {
            if (n === "credible") return managed;
            if (n === "pg") return origin;
            throw new UnconfiguredConnectionError(n ?? "");
         },
      );
      await binder.adopt(await binder.scan());
      counting = true;
      // Every file's query changed: each extract is described again.
      await binder.scan(
         new Map(names.map((n) => [`${n}.malloy`, file(n, "id, name")])),
         true,
      );
      expect(most).toBe(LOAD_DESCRIBE_CONCURRENCY);
   });

   it("reuses the load's describe for an extract its text leaves unchanged, and describes one it changes, with the short timeout", async () => {
      const text = (select: string) => `#(extract) into="credible.w_ok"
query: w_ok is pg.table('main.src_orders') -> { select: ${select} }
`;
      const dir = writePackage("whatif_describe", { "p.malloy": text("id") });
      const asked: { sql: string; timeoutMs?: number }[] = [];
      const binder = new ExtractBinder(
         { packageName: "whatif_describe", packagePath: dir },
         {
            ...env,
            describe: (connection, query, options) => {
               asked.push({ sql: query.sql, timeoutMs: options.timeoutMs });
               return describeExtractColumns(connection, query, options);
            },
         },
         async (n) => {
            if (n === "credible") return managed;
            if (n === "pg") return origin;
            throw new UnconfiguredConnectionError(n ?? "");
         },
      );
      await binder.adopt(await binder.scan());
      expect(asked).toHaveLength(1);
      // A load's describe gets what is left of its own deadline.
      expect(asked[0].timeoutMs).toBeGreaterThan(WHAT_IF_DESCRIBE_TIMEOUT_MS);
      // The model as the load read it, and an edit elsewhere in the package:
      // no origin is asked again.
      await binder.withWhatIf(new Map(), async () => undefined);
      await binder.withWhatIf(
         new Map([
            ["other.malloy", "source: x is pg.table('main.src_orders')\n"],
         ]),
         async () => undefined,
      );
      expect(asked).toHaveLength(1);
      // An edit of the extract's query is described, briefly.
      await binder.withWhatIf(
         new Map([["p.malloy", text("id, name")]]),
         async () => undefined,
      );
      expect(asked).toHaveLength(2);
      expect(asked[1].sql).not.toBe(asked[0].sql);
      expect(asked[1].timeoutMs).toBeGreaterThan(0);
      expect(asked[1].timeoutMs).toBeLessThanOrEqual(
         WHAT_IF_DESCRIBE_TIMEOUT_MS,
      );
   });
});

describe("the re-root splice of a declaring file", () => {
   it("keeps every line of a file with two view targets, one called, and appends both generated queries", async () => {
      const text = `source: s is pg.table('main.src_orders') extend {
  #(extract) into="credible.splice_a"
  view: va is { group_by: name }
  #(extract) into="credible.splice_b"
  view: vb is { group_by: id }
}
#(extract) into="credible.splice_d"
query: splice_d is s -> va -> { select: name }
source: after is pg.table('main.src_orders')
`;
      const dir = writePackage("splice", { "a.malloy": text });
      const binder = mappingBinderFor("splice", dir);
      const [file, ...others] = await binder.rerootedFiles(await binder.scan());
      expect(others).toEqual([]);
      expect(file.modelPath).toBe("a.malloy");
      const lines = file.source.split("\n");
      const written = text.split("\n");
      // Every line but the called extract's own keeps its text and number.
      for (const n of [0, 1, 2, 3, 4, 5, 6, 8]) {
         expect([n, lines[n]]).toEqual([n, written[n]]);
      }
      expect(lines[7]).toStartWith(
         "query: splice_d is credible.table('splice_d') -> {",
      );
      // Both view targets' generated queries are added past the file's end.
      const tail = lines.slice(written.length - 1).join("\n");
      expect(tail).toContain(
         "query: __publisher_extract__credible__splice_a is credible.table('splice_a') -> {",
      );
      expect(tail).toContain(
         "query: __publisher_extract__credible__splice_b is credible.table('splice_b') -> {",
      );
   });

   it("fails a re-root that would move a line rather than compile it", async () => {
      const binder = binderFor("splicemove", writePackage("splicemove", {}));
      const scan: ExtractScan = {
         ...NO_EXTRACTS,
         texts: new Map([["m.malloy", "line one\nline two\n"]]),
         rewrites: new Map([["m.malloy", [{ start: 4, end: 4, text: "\n" }]]]),
      };
      await expect(binder.rerootedFiles(scan)).rejects.toThrow(
         "m.malloy: re-rooting its extract targets would move its lines",
      );
      // An edit past the file's end moves no line.
      const [kept] = await binder.rerootedFiles({
         ...scan,
         rewrites: new Map([
            ["m.malloy", [{ start: 18, end: 18, text: "query: x\n" }]],
         ]),
      });
      expect(kept.source).toBe("line one\nline two\nquery: x\n");
   });
});

/** `pg`'s table, and a query over it another file reads. */
const A_QUERY = `source: d is pg.table('main.src_orders')
query: q is d -> { select: id }
`;
const SEVEN = "source: d is pg.sql(\"SELECT 7::BIGINT AS id, 'x' AS name\")\n";
/** An extract `t` over `body`. */
const INTO_T = (body: string) =>
   `#(extract) into="credible.t"\nquery: t is ${body}\n`;
const T_OVER_Q = INTO_T("q -> { select: id }");

let loadedPackages = 0;
/** What a load of `files` makes of its extracts, by target; `down`: the connections that do not answer. */
async function loadOf(
   files: Record<string, string>,
   down = new Set<string>(),
   more: Partial<ExtractEnvironment> = {},
) {
   const id = `live_check_${++loadedPackages}`;
   const binder = new ExtractBinder(
      { packageName: id, packagePath: writePackage(id, files) },
      { ...env, ...more },
      async (n) => {
         if (n !== undefined && down.has(n)) {
            throw new Error("connect ECONNREFUSED 127.0.0.1:5432");
         }
         if (n === "credible") return managed;
         if (n === "pg") return origin;
         if (n === "pg2") return second;
         throw new UnconfiguredConnectionError(n ?? "");
      },
   );
   const scan = await binder.scan();
   binder.adopt(scan);
   return { binder, scan, refusals: async () => refusalsOf(binder) };
}
async function refusalsOf(binder: ExtractBinder) {
   return Object.fromEntries(
      (await binder.planExtracts()).map((p) => [p.table, p.refusal]),
   );
}
let second: DuckDBConnection;

describe("what an extract keeps when compared with its live query", () => {
   beforeAll(async () => {
      second = new DuckDBConnection("pg2", ":memory:");
      await second.runSQL(
         "CREATE TABLE src_orders AS SELECT 2::BIGINT AS id, 'b' AS name",
      );
   });
   afterAll(async () => {
      await second.close();
   });

   it("names the table that could not be read, but no storage address", async () => {
      const away = originWithoutTables();
      try {
         const detailOf = async (table: string) => {
            const { refusals } = await loadOf({
               "o.malloy": INTO_T(`pg.table('${table}') -> { select: * }`),
            });
            return (await refusals()).t?.detail;
         };
         expect(await detailOf("main.src_away")).toBe("it reads main.src_away");
         expect(await detailOf("s3://a-bucket/a/path.parquet")).toBe(
            "it reads '<storage path>'",
         );
      } finally {
         away.mockRestore();
      }
   });

   describe("beside a read that never ends", () => {
      const over = (table: string, connection: string) =>
         `#(extract) into="credible.${table}"\nquery: ${table} is ${connection}.table('main.src_orders') -> { select: id }\n`;
      const never = () => new Promise<never>(() => {});
      let waited = 0;
      let declared = 0;
      let timers: { mockRestore(): void };
      const TICK_MS = 10;
      /** The statements and schema reads in flight that end: a stuck one reaches no database. */
      let answering = 0;
      let counted: { mockRestore(): void }[] = [];
      beforeEach(() => {
         // Each limit passes twenty times as fast, and counts in full: to the
         // second, since a limit is the time left at a clock that runs. The
         // clock stands still while a connection that answers does so, however
         // long a busy machine takes: only a read that never ends runs into a
         // limit. A timer of more than a minute is another's in this process,
         // such as the idle close of a package that an earlier spec left open.
         counted = [origin, second, managed].flatMap((connection) =>
            (
               [
                  "fetchSchemaForTables",
                  "fetchSchemaForSQLStruct",
                  "runSQL",
               ] as const
            ).map((call) => {
               const real = connection[call].bind(connection) as (
                  ...args: unknown[]
               ) => Promise<unknown>;
               return spyOn(connection, call).mockImplementation((async (
                  ...args: unknown[]
               ) => {
                  answering++;
                  try {
                     return await real(...args);
                  } finally {
                     answering--;
                  }
               }) as never);
            }),
         );
         const setReal = globalThis.setTimeout;
         waited = 0;
         const setLimit = (fn: () => void, ms: number) => {
            let left = ms;
            const timer = setInterval(() => {
               if (answering > 0) return;
               left -= TICK_MS * 20;
               if (left > 0) return;
               clearInterval(timer);
               waited += Math.round(ms / 1_000) * 1_000;
               fn();
            }, TICK_MS);
            return timer;
         };
         timers = spyOn(globalThis, "setTimeout").mockImplementation(((
            fn: () => void,
            ms = 0,
         ) =>
            ms < 1_000 || ms > 60_000
               ? setReal(fn, ms)
               : setLimit(fn, ms)) as never);
      });
      afterEach(() => {
         for (const one of counted) one.mockRestore();
         timers.mockRestore();
      });

      /** `real` as a connection whose schema reads never end where `isStuck` says so. */
      const stuckAt = (
         real: DuckDBConnection,
         isStuck: (asked: string) => boolean,
      ) =>
         new Proxy(real, {
            get: (on, key) => {
               const value = Reflect.get(on, key);
               return key === "fetchSchemaForTables" ||
                  key === "fetchSchemaForSQLStruct"
                  ? (...args: unknown[]) =>
                       isStuck(JSON.stringify(args[0]))
                          ? never()
                          : (value as (...a: unknown[]) => unknown).apply(
                               on,
                               args,
                            )
                  : value;
            },
         });
      async function loaded(
         files: Record<string, string>,
         connections: Record<string, Connection | (() => Promise<never>)>,
         more: Partial<ExtractEnvironment> = {},
      ) {
         const id = `stuck_plan_${++loadedPackages}`;
         declared = Object.values(files).join().split("#(extract)").length - 1;
         const binder = new ExtractBinder(
            { packageName: id, packagePath: writePackage(id, files) },
            { ...env, ...more },
            async (n) => {
               const known: typeof connections = {
                  credible: managed,
                  ...connections,
               };
               const found = known[n ?? ""];
               if (typeof found === "function") return found();
               if (found) return found;
               throw new UnconfiguredConnectionError(n ?? "");
            },
         );
         binder.adopt(await binder.scan());
         return binder;
      }
      /** The extracts of `binder`'s next plan that can be built. */
      async function buildable(binder: ExtractBinder) {
         waited = 0;
         const planned = await binder.planExtracts();
         expect(waited).toBeGreaterThan(0);
         expect(waited).toBeLessThanOrEqual(120_000);
         // What was not planned is tried again.
         expect(binder.planUndecided).toBe(true);
         expect(planned).toHaveLength(declared);
         const unread = planned.filter((p) => !p.sql);
         expect(
            unread.map((p) => [p.refusal?.code, p.refusal?.undecided]),
         ).toEqual(unread.map(() => ["extract-origin-unreachable", "build"]));
         return planned.filter((p) => p.sql && !p.refusal).map((p) => p.table);
      }

      for (const [what, silent] of [
         ["takes a read and never answers", () => stuckAt(second, () => true)],
         ["never opens", () => never],
      ] as const) {
         for (const describes of [true, false]) {
            it(`is loaded, its texts too, after one wait for a database that ${what}, ${describes ? "described at the load" : "described later"}`, async () => {
               const several = [1, 2, 3, 4, 5, 6, 7, 8];
               const binder = await loaded(
                  {
                     ...Object.fromEntries(
                        several.map((i) => [
                           `s${i}.malloy`,
                           i % 2
                              ? over(`s${i}`, "pg2")
                              : `source: d${i} is pg2.table('main.src_orders')\n#(extract) into="credible.s${i}"\nquery: s${i} is d${i} -> { select: id }\n`,
                        ]),
                     ),
                     "z.malloy": over("answers", "pg"),
                  },
                  { pg: origin, pg2: silent() },
                  {
                     connections: () =>
                        ["pg", "pg2", "credible"].map((name) => ({ name })),
                     ...(describes
                        ? { describe: describeExtractColumns }
                        : { lastOriginFindings: {} }),
                  },
               );
               const texts = await binder.rerootedTexts();
               // Those described side by side wait side by side, each its own.
               const first = describes ? LOAD_DESCRIBE_CONCURRENCY : 1;
               expect(waited).toBeGreaterThanOrEqual(30_000);
               expect(waited).toBeLessThanOrEqual(first * 31_000 + 5_000);
               expect(texts.get("z.malloy")).toContain("credible.table");
               expect(await buildable(binder)).toEqual(["answers"]);
            }, 60_000);
         }
      }

      it("is told by a compile check as not checked, with its connection and the limit, beside one that is", async () => {
         let isSilent = false;
         const files = {
            "a.malloy": over("s1", "pg2"),
            "z.malloy": over("answers", "pg"),
         };
         const binder = await loaded(
            files,
            { pg: origin, pg2: stuckAt(second, () => isSilent) },
            {
               connections: () =>
                  ["pg", "pg2", "credible"].map((name) => ({ name })),
               describe: describeExtractColumns,
            },
         );
         isSilent = true;
         const edited = new Map(
            Object.entries(files).map(([file, text]) => [
               file,
               text.replace("select: id", "select: again is id"),
            ]),
         );
         expect(
            await binder.withWhatIf(edited, async (unchecked) => unchecked()),
         ).toEqual([
            {
               modelPath: "a.malloy",
               message:
                  "The extract s1 was not checked, because the database of pg2 did not answer within 30 s. Check again once it does",
            },
         ]);
      }, 60_000);

      it("is waited for once by a check of its file, which reads a table there for the first time", async () => {
         const text = `source: d is pg.table('main.src_orders')\n#(extract) into="credible.s1"\nquery: s1 is d -> { select: id }\n`;
         const binder = await loaded(
            { "a.malloy": text },
            { pg: stuckAt(origin, (asked) => asked.includes("fresh")) },
            {
               connections: () => ["pg", "credible"].map((name) => ({ name })),
               describe: describeExtractColumns,
            },
         );
         const edited = `${text}source: fresh is pg.table('main.fresh')\n`;
         waited = 0;
         const compiled = await binder.withWhatIf(
            new Map([["a.malloy", edited]]),
            () => binder.rerootedText("a.malloy", edited),
         );
         expect(compiled).toContain("credible.table");
         expect(waited).toBeGreaterThan(0);
         expect(waited).toBeLessThanOrEqual(35_000);
      }, 60_000);

      it("is planned within the plan's one limit, with several extracts on a database that no longer answers", async () => {
         let isSilent = false;
         const binder = await loaded(
            {
               "a.malloy": over("s1", "pg2") + over("s2", "pg2"),
               "b.malloy": over("s3", "pg2") + over("s4", "pg2"),
               "c.malloy": over("s5", "pg2"),
               "z.malloy": over("answers", "pg"),
            },
            { pg: origin, pg2: stuckAt(second, () => isSilent) },
         );
         isSilent = true;
         expect(await buildable(binder)).toEqual(["answers"]);
         expect(await buildable(binder)).toEqual(["answers"]);
      }, 60_000);

      it("is planned as refused for now, and by the next plan, where two other databases that never answer used up this one's waits", async () => {
         let isSilent = false;
         const binder = await loaded(
            {
               "a.malloy": over("s1", "pg2") + over("s2", "pg3"),
               "z.malloy": over("answers", "pg"),
            },
            {
               pg: origin,
               pg2: stuckAt(second, () => isSilent),
               pg3: stuckAt(second, () => isSilent),
            },
         );
         isSilent = true;
         const planned = await binder.planExtracts();
         expect(
            Object.fromEntries(planned.map((p) => [p.table, p.refusal])),
         ).toEqual({
            s1: {
               code: "extract-origin-unreachable",
               message: "s1 cannot be built now: its database did not answer",
               undecided: "build",
            },
            s2: {
               code: "extract-origin-unreachable",
               message: "s2 cannot be built now: its database did not answer",
               undecided: "build",
            },
            answers: {
               code: "extract-origin-unreachable",
               message:
                  "answers cannot be built now: it is not planned yet, and is tried again",
               undecided: "build",
            },
         });
         expect(await buildable(binder)).toEqual(["answers"]);
      }, 60_000);

      it("is in no plan, rather than missing from one, while the connection it is extracted into never opens", async () => {
         let isOpening = false;
         const files = { "a.malloy": over("s1", "pg") };
         const binder = new ExtractBinder(
            {
               packageName: "opening",
               packagePath: writePackage("opening", files),
            },
            env,
            async (n) => {
               if (n === "credible" && isOpening) return never();
               return n === "credible" ? managed : origin;
            },
         );
         binder.adopt(await binder.scan());
         isOpening = true;
         waited = 0;
         await expect(binder.planExtracts()).rejects.toThrow(
            "credible did not answer within the describe's 30000 ms timeout",
         );
         expect(waited).toBe(30_000);
         isOpening = false;
         expect((await binder.planExtracts()).map((p) => p.table)).toEqual([
            "s1",
         ]);
      }, 60_000);

      for (const silentAt of ["after its load", "since its load"]) {
         it(`is planned by the second plan, beside two databases of five extracts each that never answer ${silentAt}`, async () => {
            let isSilent = silentAt === "since its load";
            const five = (name: string, connection: string) =>
               [1, 2, 3, 4, 5].map((i) => over(name + i, connection)).join("");
            const binder = await loaded(
               {
                  "a.malloy": five("s", "pg2"),
                  "b.malloy": five("t", "pg3"),
                  "z.malloy": over("answers", "pg"),
               },
               {
                  pg: origin,
                  pg2: stuckAt(second, () => isSilent),
                  pg3: stuckAt(second, () => isSilent),
               },
            );
            isSilent = true;
            await buildable(binder);
            for (let plan = 2; plan <= 4; plan++) {
               expect([plan, await buildable(binder)]).toEqual([
                  plan,
                  ["answers"],
               ]);
            }
            // Once they answer, they are planned as any other.
            isSilent = false;
            let built: string[] = [];
            for (let plan = 1; plan <= 2; plan++) {
               waited = 0;
               built = (await binder.planExtracts())
                  .filter((p) => p.sql && !p.refusal)
                  .map((p) => p.table);
               expect(waited).toBe(0);
            }
            expect(built).toHaveLength(11);
         }, 60_000);
      }

      it("asks an edited connection as one that never was silent", async () => {
         let isSilent = false;
         let connections = [{ name: "pg2" }];
         const binder = await loaded(
            {
               "a.malloy": [1, 2, 3, 4]
                  .map((i) => over(`s${i}`, "pg2"))
                  .join(""),
               "z.malloy": over("answers", "pg"),
            },
            { pg: origin, pg2: stuckAt(second, () => isSilent) },
            { connections: () => connections },
         );
         isSilent = true;
         const waits: number[] = [];
         for (const isEdited of [false, false, true, false]) {
            if (isEdited) connections = [{ name: "pg2" }];
            expect(await buildable(binder)).toEqual(["answers"]);
            waits.push(waited);
         }
         // The late ones' share alone, but where it was edited.
         expect(waits.slice(1)).toEqual([30_000, 60_000, 30_000]);
      }, 60_000);

      for (const stuck of [1, 2]) {
         it(`is planned from plan ${stuck + 1} on, where ${stuck} of its own database's reads never end since the load`, async () => {
            const binder = await loaded(
               {
                  "a.malloy": Array.from(
                     { length: stuck },
                     (_, i) =>
                        `#(extract) into="credible.stuck${i}"\nquery: stuck${i} is pg.sql("SELECT ${i} AS never_ends") -> { select: * }\n`,
                  ).join(""),
                  "b.malloy": over("one", "pg"),
                  "c.malloy": over("two", "pg"),
               },
               { pg: stuckAt(origin, (asked) => asked.includes("never_ends")) },
            );
            for (let plan = 1; plan <= stuck; plan++) await buildable(binder);
            for (let plan = stuck + 1; plan <= stuck + 2; plan++) {
               expect([plan, await buildable(binder)]).toEqual([
                  plan,
                  ["one", "two"],
               ]);
            }
         }, 60_000);
      }
   });

   it("is loaded, and planned refused where its text finds no source", async () => {
      for (const file of ["g.malloy", "a b.malloy"]) {
         const { refusals } = await loadOf({
            [file]: "source: d is pg.table('main.src_orders')\n",
            "hub.malloy": `import "${file}"\nexport { d }\n`,
            "c.malloy": `import "${file === "g.malloy" ? "hub.malloy" : file}"\n${INTO_T("d -> { select: id }")}`,
         });
         expect(await refusals()).toEqual({
            t: {
               code: "extract-origin-incompatible",
               message: "t cannot be built now: it does not compile",
               undecided: "build",
            },
         });
      }
   });

   const matching: Record<string, Record<string, string>> = {
      "an imported query and a source of its own file": {
         "a.malloy": A_QUERY,
         "c.malloy": `import { d, q } from "a.malloy"\n${SEVEN.replace(": d", ": e")}${T_OVER_Q}`,
      },
      "raw SQL that embeds a query beside quotes of any dialect": {
         "a.malloy": `##! experimental.sql_functions
${A_QUERY}source: e is pg.sql("""SELECT id FROM (%{ q -> { select: * } }) z WHERE 'a\\\\' <> '#' AND $$ ' ( $$ <> '  ( ' """)
`,
         "c.malloy": `import { e } from "a.malloy"\n${INTO_T("e -> { select: id }")}#(extract) into="credible.u"\nquery: u is pg.sql("""SELECT 1 AS id, '#' AS n FROM (%{e -> { select: id }}) z""") -> { select: id }\n`,
      },
      "a query embedded in raw SQL": {
         "c.malloy": `${A_QUERY}${INTO_T('pg.sql("""SELECT * FROM (%{ q }) z""") -> { select: id }')}`,
      },
      "an extract that copies another by name, and one that copies it by table":
         {
            "a.malloy": A_QUERY,
            "c.malloy": `import { d, q } from "a.malloy"
${T_OVER_Q}#(extract) into="credible.u"
query: u is t -> { select: id }
#(extract) into="credible.w"
query: w is credible.table('u') -> { select: id }
`,
         },
      "a view target and a source target": {
         "c.malloy": `source: s is pg.table('main.src_orders') extend {
  #(extract) into="credible.t"
  view: v is { group_by: name; aggregate: n is count() }
}
#(extract) into="credible.u"
source: u is s -> { select: id } extend { measure: n is count() }
`,
      },
      "a source with a parameter": {
         "c.malloy": `##! experimental.parameters
source: p(least::number is 0) is pg.table('main.src_orders') extend { where: id > least }
${INTO_T("p(least is 3) -> { select: id }")}`,
      },
   };
   for (const [what, files] of Object.entries(matching)) {
      it(`is planned: ${what}`, async () => {
         const { refusals } = await loadOf(files);
         const found = await refusals();
         expect(Object.keys(found)).toContain("t");
         expect(Object.values(found).filter(Boolean)).toEqual([]);
      });
   }

   describe("what a reader gets of an older copy", () => {
      const COPIES = `#(extract) into="credible.u"
query: u is t -> { select: id }
source: copy is credible.table('t')
#(extract) into="credible.w"
query: w is copy -> { select: id }
source: far is credible.table('t')
#(extract) into="credible.x"
query: x is copy -> { extend: { join_one: far on id = far.id } group_by: id, k is far.id }
`;
      /**
       * Each target's read, at a plan made now over a package that stores `s`;
       * a refused one says `why`.
       */
      async function readsOf(c: string, down: Set<string>) {
         const { binder } = await loadOf(
            { "a.malloy": A_QUERY, "c.malloy": c + COPIES },
            down,
         );
         const manifest = manifestOf(binder);
         let planned: ReturnType<typeof withStoredUpstreams> = [];
         // As the package tells its binder.
         binder.setUpstreamRefusals(
            () => (target) => withheldFrom(planned, target),
         );
         const bound = (await binder.lookup(
            "credible",
         )) as ExtractBoundConnection;
         for (const t of bound.targetNames) {
            await generation(t.address, 1, "SELECT 1::BIGINT AS id");
            manifest.push(entryOf(t.declared, t.address, 1));
         }
         const read = async (why?: string) => {
            planned = withStoredUpstreams(await binder.planExtracts(), {
               sources: Object.fromEntries(
                  ["s", "sd", "sq"]
                     .filter((name) => c.includes(`source: ${name}`))
                     .map((name) => [
                        `${name}@c.malloy`,
                        {
                           name,
                           sourceID: `${name}@c.malloy`,
                           connectionName: "pg",
                           sourceEntityId: `${name}_address`,
                           sql: "",
                           columns: [],
                           modelPath: "c.malloy",
                           origin: "materialize",
                        },
                     ]),
               ),
            });
            const out: Record<string, unknown> = {};
            for (const t of bound.targetNames) {
               const read = bound.runSQL(
                  `SELECT id FROM credible.extracts.${t.address}`,
               );
               const failure = await failureOf(read);
               if (why && failure) {
                  expect((failure as Error).message).toContain(why);
               }
               out[t.declared.replace("credible.", "")] =
                  extractReasonOf(failure) ?? (await read).rows;
            }
            return out;
         };
         /** The targets the last plan has no query to build with. */
         const unbuildable = () =>
            planned.filter((p) => p.sql === "").map((p) => p.target);
         /** The targets the last plan lets a run build. */
         const buildable = () =>
            planned.filter((p) => !p.refusal).map((p) => p.target);
         return Object.assign(read, { unbuildable, buildable });
      }
      const SERVED = [{ id: "1" }];
      const WAITS = "BUILD_PLAN_REFRESHING";
      const all = (what: unknown) => ({ t: what, u: what, w: what, x: what });
      /** Over the stored `s` and `pp`, which reads none, `t` alone on `pg`. */
      const ofStored = (query: string, more = "") =>
         `##! experimental { parameters }
source: raw is pg.table('main.src_orders')
#(materialize)
source: s(who::string is 'Acme') is raw extend { where: name = who }
source: pp(least::number is 0) is raw extend { where: id > least }
${more}#(extract) into="credible.t"
query: t is ${query}
`;
      // [the query, more definitions, its reader's answer while `pg` is down,
      // and once it answers]
      const OUTAGE: Record<string, [string, string, unknown, unknown]> = {
         "the default, written out": [
            "s(who is 'Acme') -> { select: id }",
            "",
            SERVED,
            SERVED,
         ],
         "an argument to a source that is not stored": [
            "s -> { extend: { join_cross: z is pp(least is 3) } group_by: id, k is z.id }",
            "",
            SERVED,
            SERVED,
         ],
         "another argument": [
            "s(who is 'Other') -> { select: id }",
            "",
            WAITS,
            "EXTRACT_REFUSED",
         ],
         "another argument behind a definition": [
            "dn -> { select: id }",
            "source: dn is s(who IS 'Other') extend { dimension: one is 1 }\n",
            WAITS,
            "EXTRACT_REFUSED",
         ],
         "a parameter of its name with another default": [
            "own -> { select: id }",
            "source: own(who::string is 'Other') is s extend { dimension: one is 1 }\n",
            WAITS,
            "EXTRACT_REFUSED",
         ],
         "another argument, in a join of a stored source": [
            "sj -> { group_by: id, k is z.id }",
            "#(materialize)\nsource: sj is raw extend { join_cross: z is s(who is 'Other') }\n",
            WAITS,
            "EXTRACT_REFUSED",
         ],
         "another argument, in an extension that is stored too": [
            "sd -> { select: id }",
            "#(materialize)\nsource: sd is s(who is 'Other') extend { dimension: one is 1 }\n",
            WAITS,
            "EXTRACT_REFUSED",
         ],
         // A plan reads it from the inner table, which is right since 0.30.0.
         "another argument, in a stored source written as a query": [
            "sq -> { select: id }",
            "#(materialize)\nsource: sq is s(who is 'Other') -> { select: id }\n",
            WAITS,
            SERVED,
         ],
         // A fault of the query is no outage, whatever its text says.
         "the default, and a field that does not exist": [
            "s(who is 'Acme') -> { select: `connect ECONNREFUSED` }",
            "",
            SERVED,
            "EXTRACT_REFUSED",
         ],
         "a quoted name that holds an escape": [
            "s -> { extend: { join_cross: z is esc(`w\\`o` is 'Other') } group_by: id, k is z.id }",
            "source: esc(`w\\`o`::string is 'Acme') is raw extend { where: name = `w\\`o` }\n",
            WAITS,
            SERVED,
         ],
         // Its text cannot tell, so it is refused until `pg` answers.
         "an argument of its parameter's name to a source that is not stored": [
            "s -> { extend: { join_cross: z is named(who is 'Other') } group_by: id, k is z.id }",
            "source: named(who::string is 'Acme') is pg.sql(\"SELECT 1::BIGINT AS id, 'x' AS name\") extend { where: name = who }\n",
            WAITS,
            SERVED,
         ],
      };
      for (const [what, [query, more, down, up]] of Object.entries(OUTAGE)) {
         for (const when of ["before the load", "before the plan"]) {
            it(`with ${what}, while its database goes down ${when}, and once it answers`, async () => {
               const names = new Set(when === "before the load" ? ["pg"] : []);
               const read = await readsOf(ofStored(query, more), names);
               names.add("pg");
               // One a load compared stays refused for good.
               const asked =
                  when === "before the plan" && what.includes("another default")
                     ? "EXTRACT_REFUSED"
                     : down;
               expect(await read()).toEqual(all(asked));
               expect(await read()).toEqual(all(asked));
               names.clear();
               expect(await read()).toEqual(all(up));
               // The very plan that ends a refusal reads its copies' too.
               if (up === SERVED) expect(read.unbuildable()).toEqual([]);
            });
         }
      }
   });
});

it("ends a plan whose origin never answers, undecided, and plans it once that one does", async () => {
   let origins: "refuses" | "silent" | "answers" = "refuses";
   const id = "silent_origin";
   const binder = new ExtractBinder(
      {
         packageName: id,
         packagePath: writePackage(id, {
            "c.malloy": `source: d is pg.table('main.src_orders')\n${T_OVER_Q.replace("q ->", "d ->")}`,
         }),
      },
      env,
      async (n) => {
         if (n === "credible") return managed;
         if (origins === "refuses") throw new Error("connect ECONNREFUSED");
         return origins === "silent" ? new Promise<never>(() => {}) : origin;
      },
   );
   binder.adopt(await binder.scan());
   origins = "silent";
   // Each wait's limit, 30 s, cut short.
   const limit = spyOn(DescribeDeadline.prototype, "remaining").mockReturnValue(
      50,
   );
   try {
      const { t } = await refusalsOf(binder);
      expect(t?.code).toBe("extract-origin-unreachable");
      expect(binder.planUndecided).toBe(true);
   } finally {
      limit.mockRestore();
   }
   origins = "answers";
   expect(await refusalsOf(binder)).toEqual({ t: undefined });
}, 20_000);

it("finds the connection of a copy by its name as written", async () => {
   const refusal = new Error("differs");
   const bound = Object.assign(
      Object.create(ExtractBoundConnection.prototype) as ExtractBoundConnection,
      { servedCopyRefusal: async () => refusal },
   );
   const binder = Object.create(ExtractBinder.prototype) as ExtractBinder;
   Object.assign(binder, {
      current: async () => ({
         declarations: [{ connection: "Lake", target: "Orders" }],
      }),
      lookup: async (name: string) => (name === "Lake" ? bound : undefined),
   });
   // A version's listing names its copies in lower case.
   expect(await binder.servedCopyRefusal("lake.orders")).toBe(refusal as never);
   expect(await binder.servedCopyRefusal("lake.other")).toBeUndefined();
   // Its declarations cannot be read while its catalog is down.
   Object.assign(binder, {
      current: async () => {
         throw new Error("connect ECONNREFUSED");
      },
   });
   await expect(binder.servedCopyRefusal("lake.orders")).rejects.toBeInstanceOf(
      ExtractCatalogUnreadableError,
   );
});

describe("an extract compared with its live query", () => {
   it("is not built while it could not be compared, and its copy is still read", async () => {
      // Its file does not compile: nothing says whether the two match.
      const { binder, refusals } = await loadOf({
         "a.malloy": A_QUERY,
         "c.malloy": `import { q } from "a.malloy"\n${T_OVER_Q}`,
      });
      const { t } = await refusals();
      expect(t).toMatchObject({
         code: "extract-origin-incompatible",
         undecided: "build",
      });
      expect(t?.message).toBe(
         "t could not be compared with its live query (it does not compile), and is not built until it is",
      );
      expect(binder.planUndecided).toBe(false);
      const planned = await binder.planExtracts();
      expect(withheldFrom(planned, planned[0].target)).toBeUndefined();
      expect(
         checkExtractInstructions(
            [
               {
                  sourceEntityId: planned[0].sourceEntityId,
                  materializedTableId: "g1",
                  physicalTableName: `${planned[0].address}__g1`,
                  destination: "credible",
                  generation: 1,
                  extract: {},
               },
            ],
            planned,
         ).problems[0],
      ).toContain("it is not built until");
   });

   for (const undecided of [undefined, "read"] as const) {
      it(`refused ${undecided ? "until it is compared answers 503" : "answers 409"}, and warns with its reason`, async () => {
         const { binder } = await loadOf({ "c.malloy": A_QUERY + T_OVER_Q });
         const manifest = manifestOf(binder);
         const [planned] = await binder.planExtracts();
         expect(planned.refusal).toBeUndefined();
         await generation(planned.address, 1, "SELECT 1::BIGINT AS id");
         manifest.push(entryOf(planned.target, planned.address, 1));
         const bound = (await binder.lookup(
            "credible",
         )) as ExtractBoundConnection;
         const read = () =>
            bound.runSQL(`SELECT id FROM credible.extracts.${planned.address}`);
         expect((await read()).rows).toEqual([{ id: "1" }]);
         const refused = {
            ...planned,
            // Planned before a changed connection moved its address.
            address: "t__xearlier",
            refusal: {
               code: "extract-invalid",
               message: "the reason",
               ...(undecided ? { undecided } : {}),
            },
         };
         binder.setUpstreamRefusals(
            () => (target) => withheldFrom([refused], target),
         );
         const failure = await failureOf(read());
         expect((failure as Error).message).toContain("the reason");
         expect(extractReasonOf(failure)).toBe(
            undecided ? "BUILD_PLAN_REFRESHING" : "EXTRACT_REFUSED",
         );
         expect(extractRefusalWarnings([refused])).toMatchObject([
            { code: "extract-refused", reason: "extract_invalid" },
         ]);
      });
   }
});

describe("an extract beside a join to a table of its destination", () => {
   beforeAll(async () => {
      // Read as the package has it, and through its bound connection.
      await managed.runSQL("CREATE TABLE own_people AS SELECT 1::BIGINT AS id");
      await destination.runSQL(
         "CREATE TABLE credible.main.own_people AS SELECT 1::BIGINT AS id",
      );
   });
   afterAll(async () => {
      await managed.runSQL("DROP TABLE own_people");
      await destination.runSQL("DROP TABLE credible.main.own_people");
   });

   const JOINED = (name: string, base: string) =>
      `source: ${name} is ${base} extend { join_one: c is credible.table('own_people') on id = c.id }\n`;
   const D = "source: d is pg.table('main.src_orders')\n";
   const COPY = (table: string, body: string, kind = "source") =>
      `#(extract) into="credible.${table}"\n${kind}: ${table} is ${body}\n`;
   const T = COPY("t", "d -> { select: id }");
   const refusedOf = async (files: Record<string, string>) => {
      const { refusals } = await loadOf(files);
      return refusals();
   };

   for (const [shape, files, tables] of [
      ["a source target", { "m.malloy": D + T + JOINED("e", "t") }, 1],
      [
         "a query target",
         {
            "m.malloy":
               D + COPY("t", "d -> { select: id }", "query") + JOINED("e", "t"),
         },
         1,
      ],
      [
         "a view target",
         {
            "m.malloy": `source: d is pg.table('main.src_orders') extend {
  #(extract) into="credible.t"
  view: v is { select: id }
}
${JOINED("e", "d -> v")}`,
         },
         1,
      ],
      [
         "two targets",
         {
            "m.malloy":
               D +
               T +
               JOINED("e", "t") +
               COPY("u", "d -> { select: name, id }") +
               JOINED("f", "u"),
         },
         2,
      ],
      [
         "a file it imports",
         {
            "a.malloy": D + COPY("u", "d -> { select: id }") + JOINED("f", "u"),
            "m.malloy": `import "a.malloy"\n${T}`,
         },
         2,
      ],
      [
         "a target it copies",
         {
            "m.malloy":
               D +
               COPY("u", "d -> { select: id, name }") +
               JOINED("f", "u") +
               COPY("t", "u -> { select: id }"),
         },
         2,
      ],
      [
         "a target it copies, in a file it imports",
         {
            "a.malloy":
               D + COPY("u", "d -> { select: id, name }") + JOINED("f", "u"),
            "m.malloy": `import "a.malloy"\n${COPY("t", "u -> { select: id }")}${JOINED("e", "t")}`,
         },
         2,
      ],
   ] as [string, Record<string, string>, number][]) {
      it(`is built: ${shape}`, async () => {
         const refused = await refusedOf(files);
         expect(Object.keys(refused)).toHaveLength(tables);
         expect(Object.values(refused).filter(Boolean)).toEqual([]);
      });
   }

   it("is built over copies of two origins, joined", async () => {
      second = new DuckDBConnection("pg2", ":memory:");
      try {
         await second.runSQL(
            "CREATE TABLE src_orders AS SELECT 2::BIGINT AS id",
         );
         const { refusals } = await loadOf({
            "m.malloy": `${D}${T}${COPY("u", "pg2.table('main.src_orders') -> { select: id }")}source: e is t extend { join_one: u on id = u.id }\n`,
         });
         expect(await refusals()).toEqual({ t: undefined, u: undefined });
      } finally {
         await second.close();
      }
   });

   it("is refused where only its live query reads a caller's gate", async () => {
      const NOTE = `//(authorize) "true"\n`;
      const GATE = `#(authorize) "true" \n`;
      for (const text of [
         `${D}${NOTE}source: g is d extend {}\n${COPY("t", "g -> { select: id }")}${JOINED("e", "t")}`,
         // The gate is on the extract that it copies.
         `${D}${NOTE}${COPY("u", "d -> { select: id }")}${JOINED("e", "u")}${COPY("t", "u -> { select: id }")}`,
      ]) {
         const { scan, refusals } = await loadOf({ "m.malloy": text });
         expect((await refusals()).t).toBeUndefined();
         const other = await loadOf({ "m.malloy": text });
         (other.scan.texts as Map<string, string>).set(
            "m.malloy",
            text.replace(NOTE, GATE),
         );
         expect((await other.refusals()).t?.code).toBe(EXTRACT_GATE_REFUSAL);
         expect(scan.declarations.some((d) => d.callerDependent)).toBe(false);
      }
   });

   /** `over`'s own default reads another way in a build than in a live query. */
   const DIFFERS = `##! experimental { parameters }
${D}source: s(who::string is 'Acme') is d extend { where: name = who }
source: over(who::string is 'Other') is s extend {}
`;
   for (const [what, joined] of [
      ["alone", ""],
      ["beside such a join", JOINED("e", "t")],
   ]) {
      it(`is refused where it differs from its live query, ${what}`, async () => {
         const { t } = await refusedOf({
            "m.malloy": DIFFERS + COPY("t", "over -> { select: id }") + joined,
         });
         expect(t?.code).toBe("extract-invalid");
         expect(t?.message).toContain("their SQL is not the same");
         expect(t?.undecided).toBeUndefined();
      });

      it(`is refused with one it copies that differs, ${what}`, async () => {
         const refused = await refusedOf({
            "m.malloy":
               DIFFERS +
               COPY("t", "over -> { select: id }") +
               joined +
               COPY("u", "t -> { select: id }"),
         });
         expect([refused.t?.code, refused.u?.code]).toEqual([
            "extract-invalid",
            "extract-invalid",
         ]);
      });

      it(`is refused where its own query does not compile, ${what}`, async () => {
         const { binder, refusals } = await loadOf({
            "m.malloy": D + COPY("t", "d -> { select: id, nosuch }") + joined,
         });
         expect((await refusals()).t?.code).toBe("extract-origin-incompatible");
         expect((await binder.planExtracts())[0].sql).toBe("");
      });
   }

   it("is built where it copies, by table, one that such a join is on", async () => {
      expect(
         await refusedOf({
            "m.malloy":
               D +
               COPY("u", "d -> { select: id }") +
               JOINED("e", "u") +
               COPY("t", "credible.table('u') -> { select: id }"),
         }),
      ).toEqual({ t: undefined, u: undefined });
   });

   /** The refusals of `text`, whose live queries read `live`, of the same length, in place of `was`. */
   const refusedLive = async (text: string, was: string, live: string) => {
      expect(live).toHaveLength(was.length);
      const { scan, refusals } = await loadOf({ "m.malloy": text });
      const texts = scan.texts as Map<string, string>;
      texts.set("m.malloy", text.replace(was, live));
      return refusals();
   };

   it("is refused where only its origin's SQL differs, beside a join of another", async () => {
      const text = `source: o is pg.sql("SELECT 1::BIGINT AS id")\n${D}${COPY("t", "o -> { select: id }")}${COPY("u", "d -> { select: id }")}${JOINED("e", "u")}`;
      const same = await refusedLive(text, "SELECT 1", "SELECT 1");
      expect(same).toEqual({ t: undefined, u: undefined });
      const { t, u } = await refusedLive(text, "SELECT 1", "SELECT 2");
      expect(t?.code).toBe("extract-invalid");
      expect(t?.message).toContain("their SQL is not the same");
      expect(u).toBeUndefined();
   });

   for (const joined of ["u", "v", "t"]) {
      it(`is refused where a caller's gate is two copies up, beside a join on ${joined}`, async () => {
         const note = `//(authorize) "true"\n`;
         for (const gated of ["g", "u"]) {
            const at = (name: string) => (name === gated ? note : "");
            const text = `${D}${at("g")}source: g is d extend {}\n${at("u")}${COPY("u", "g -> { select: id }")}${COPY("v", "u -> { select: id }")}${COPY("t", "v -> { select: id }")}${JOINED("e", joined)}`;
            const same = await refusedLive(text, note, note);
            expect(Object.values(same).filter(Boolean)).toEqual([]);
            const gate = `#(authorize) "true" \n`;
            const { t } = await refusedLive(text, note, gate);
            expect([gated, t?.code]).toEqual([gated, EXTRACT_GATE_REFUSAL]);
         }
      });
   }

   it("compiles its file over copies once for the extracts that copy the same ones", async () => {
      /** What comparing `n` extracts takes. */
      const taken = async (n: number, body: (at: number) => string) => {
         const { refusals } = await loadOf({
            "m.malloy": `${D}${COPY("u", "d -> { select: id }")}${JOINED("e", "u")}${Array.from({ length: n }, (_, at) => COPY(`t${at}`, body(at))).join("")}`,
         });
         const reroots = spyOn(ExtractBinder.prototype, "rerootedFiles");
         const loads = spyOn(Runtime.prototype, "loadModel");
         // The labels each copy carries are read apart from the comparison.
         const labels = spyOn(
            ExtractBinder.prototype as unknown as {
               outputsAsWritten(): Promise<undefined>;
            },
            "outputsAsWritten",
         ).mockResolvedValue(undefined);
         try {
            const refused = await refusals();
            expect(Object.keys(refused)).toHaveLength(n + 1);
            expect(Object.values(refused).filter(Boolean)).toEqual([]);
            return {
               reroots: reroots.mock.calls.length,
               files: loads.mock.calls.filter(
                  ([from]) => (from as unknown) instanceof URL,
               ).length,
            };
         } finally {
            reroots.mockRestore();
            loads.mockRestore();
            labels.mockRestore();
         }
      };
      for (const from of ["d", "u"]) {
         const body = (at: number) => `${from} -> { select: id, n is ${at} }`;
         expect([from, await taken(8, body)]).toEqual([
            from,
            await taken(2, body),
         ]);
      }
   }, 60_000);

   describe("keeps what its query says of its outputs' classes", () => {
      const CLASSED = `source: d is pg.table('main.src_orders') extend {
  #(classification) "pii"
  #(doc) "Who ordered"
  # label="Buyer"
  dimension: who is name
  #(classification) "none"
  dimension: no is id
  measure: n is count()
  #(extract) into="credible.v"
  view: w is { group_by: who, no, up is upper(who); aggregate: n }
}
`;
      const ON_NO = (name: string, base: string) =>
         JOINED(name, base).replace("on id", "on no");
      const SHORT = "{ group_by: who, no, up is upper(who); aggregate: n }";
      const LONG = `{${"\n".repeat(20)} group_by: who, no, up is upper(who); aggregate: n }`;
      /** The model that serves `files`, each extract read from its copy. */
      const served = async (files: Record<string, string>) => {
         const { binder, scan, refusals } = await loadOf(files);
         expect(Object.values(await refusals()).filter(Boolean)).toEqual([]);
         const texts = new Map(Object.entries(files));
         for (const file of await binder.rerootedFiles(scan)) {
            texts.set(file.modelPath, file.source);
         }
         const runtime = new Runtime({
            urlReader: {
               readURL: async (url: URL) =>
                  texts.get(path.basename(url.pathname)) ?? "",
            },
            connections: binder.connectionsFor(scan),
         });
         const of = (modelPath: string) =>
            runtime.loadModel(new URL(testFileURL(modelPath)));
         const defOf = async (modelPath: string) =>
            modelDefOfModel(await of(modelPath).getModel());
         return {
            text: (modelPath: string) => texts.get(modelPath)!,
            findings: async (modelPath: string, source: string) =>
               classificationFindingsBySource(
                  modelPath,
                  await defOf(modelPath),
               ).get(source)!,
            /** What the access record of `query` says that it reads, as `path: classes`. */
            reads: async (modelPath: string, query: string) => {
               const { fieldsRead, fieldsReadComplete } =
                  await summarizeQueryAccess({
                     runnable: of(modelPath).loadQuery(query),
                     modelDef: await defOf(modelPath),
                     enforced: undefined,
                     apiSources: undefined,
                     modelGivens: undefined,
                     source: undefined,
                     givens: undefined,
                     bypassAuthorize: false,
                     grafts: [],
                     rowCount: 0,
                  });
               expect(fieldsReadComplete).toBe(true);
               return fieldsRead
                  .map(({ path: read, classifications, dropped }) =>
                     [
                        `${read}:`,
                        ...classifications,
                        ...(dropped ?? []).map((d) => `not ${d}`),
                     ].join(" "),
                  )
                  .sort();
            },
         };
      };
      const KEPT = ["n:", "no: none", "up: pii", "who: pii"];
      const shapes: [string, (kind: string, body: string) => string][] = [
         ["alone", (kind, body) => COPY("t", `d -> ${body}`, kind)],
         [
            "beside such a join",
            (kind, body) =>
               COPY("t", `d -> ${body}`, kind) +
               COPY("x", "d -> { select: no }") +
               ON_NO("e", "x"),
         ],
         [
            "copying another, beside a join on that one",
            (kind, body) =>
               COPY("x", `d -> ${LONG}`) +
               `source: y is x extend { measure: n_all is count() }\n` +
               ON_NO("e", "x") +
               COPY(
                  "t",
                  `y -> ${body.replace("up is upper(who); aggregate: n", "up, n")}`,
                  kind,
               ),
         ],
         [
            "copying another, beside a join on itself",
            (kind, body) =>
               COPY("x", `d -> ${SHORT}`) +
               COPY(
                  "t",
                  `x -> ${body.replace("up is upper(who); aggregate: n", "up, n")}`,
                  kind,
               ) +
               (kind === "source" ? ON_NO("e", "t") : ""),
         ],
      ];
      for (const [shape, files] of shapes) {
         for (const kind of ["source", "query"]) {
            for (const [lines, body] of [
               ["a line for each note", LONG],
               ["one line", SHORT],
            ]) {
               it(`of a ${kind}, ${shape}, written on ${lines}`, async () => {
                  const model = await served({
                     "m.malloy": CLASSED + files(kind, body),
                  });
                  expect(
                     await model.reads(
                        "m.malloy",
                        kind === "source"
                           ? "run: t -> { select: who, no, up, n }"
                           : "run: t",
                     ),
                  ).toEqual(KEPT);
                  const at = model
                     .text("m.malloy")
                     .indexOf("credible.table('t')");
                  const text = model.text("m.malloy").slice(at).split("}")[0];
                  for (const note of [
                     '# label="Buyer"',
                     '#(doc) "Who ordered"',
                  ]) {
                     expect([note, text.includes(note)]).toEqual([
                        note,
                        body === LONG,
                     ]);
                  }
               });
            }
         }
      }

      for (const [shape, more] of [
         ["alone", ""],
         ["called in its file", "source: c is d -> w extend {}\n"],
         ["beside a join on it", ON_NO("e", "d -> w")],
         [
            "beside a join on another",
            COPY("x", "d -> { select: no }") + ON_NO("e", "x"),
         ],
      ]) {
         it(`of a view, ${shape}`, async () => {
            const model = await served({ "m.malloy": CLASSED + more });
            expect(
               await model.reads(
                  "m.malloy",
                  "run: __publisher_extract__credible__v",
               ),
            ).toEqual(KEPT);
            expect(
               model
                  .text("m.malloy")
                  .split("__publisher_extract__credible__v is ")[1]
                  .includes('# label="Buyer"'),
            ).toBe(!more.includes("d -> w"));
         });
      }

      for (const [what, joined, body] of [
         ["alone", "", LONG],
         ["alone, on one line", "", SHORT],
         ["beside such a join", ON_NO("e", "t"), LONG],
         ["beside such a join, on one line", ON_NO("e", "t"), SHORT],
      ]) {
         it(`for the checks of a source over it, ${what}`, async () => {
            const over = (name: string, from: string) =>
               `#(carries) ["none"]\nsource: ${name} is t -> {\n group_by:\n #(classification) "none"\n out is ${from}\n}\n`;
            const model = await served({
               "m.malloy": CLASSED + COPY("t", `d -> ${body}`) + joined,
               "o.malloy": `import "m.malloy"\n${over("same", "who")}${over("made", "length(who)")}${over("inferred", "up")}${over("fine", "no")}`,
            });
            const findings = async (name: string) =>
               model.findings("o.malloy", name);
            expect((await findings("same")).leaks).toEqual([
               expect.stringContaining("over a plain copy of who (pii)"),
            ]);
            expect((await findings("inferred")).leaks).toEqual([
               expect.stringContaining("over a plain copy of up (pii)"),
            ]);
            expect((await findings("made")).leaks).toEqual([]);
            expect((await findings("fine")).leaks).toEqual([]);
            expect(
               await model.reads("o.malloy", "run: made -> { select: out }"),
            ).toEqual(["out: none not pii", "who: pii"]);
         });
      }

      const FILTERED = {
         "a where:": "d -> { where: who != 'x'; group_by: no }",
         "a having:": "d -> { group_by: no; having: max(who) != 'x' }",
         "a filter in an earlier stage":
            "d -> { where: who != 'x'; group_by: no, n is 1 } -> { group_by: no }",
         "a filter in a later stage":
            "d -> { group_by: no, who } -> { where: who != 'x'; group_by: no }",
         "a filter through a join":
            "d extend { join_one: o is d on no = o.no } -> { where: o.who != 'x'; group_by: no }",
      };
      for (const [what, query] of Object.entries(FILTERED)) {
         for (const pad of ["", "\n".repeat(20)]) {
            it(`of ${what}, in every later stage, as live does, on ${pad ? "many lines" : "one line"}`, async () => {
               const body = query.replace(/ }$/, `${pad} }`);
               const over = `#(carries) ["none"]
source: same is t -> { group_by: no }
#(carries) ["none"]
source: later is t -> { group_by: no } -> { group_by: z is no }
#(carries) ["none"]
source: counted is t -> { aggregate:
 #(classification) "none"
 c is count() }
#(carries) ["none"]
source: derived is t -> { group_by:
 #(classification) "none"
 z is no + 1 }
#(carries) ["pii", "none"]
source: fine is t -> { group_by: no }
`;
               const model = await served({
                  "m.malloy": `${CLASSED}${COPY("t", body)}${over}`,
               });
               const live = await served({
                  "m.malloy": `${CLASSED}source: t is ${body}\n${over}${COPY("other", "d -> { select: no }")}`,
               });
               for (const name of [
                  "same",
                  "later",
                  "derived",
                  "counted",
                  "fine",
               ]) {
                  const [copied, asLive] = [
                     (await model.findings("m.malloy", name)).leaks,
                     (await live.findings("m.malloy", name)).leaks,
                  ];
                  expect([name, copied.length]).toEqual([name, asLive.length]);
                  expect([name, copied.length > 0]).toEqual([
                     name,
                     ["same", "later", "derived"].includes(name),
                  ]);
               }
               expect((await model.findings("m.malloy", "same")).leaks).toEqual(
                  [expect.stringContaining("no (pii)")],
               );
               expect(
                  await model.reads("m.malloy", "run: t -> { select: no }"),
               ).toEqual(["no: none pii"]);
               expect(
                  await model.reads(
                     "m.malloy",
                     "run: t -> { select: z is no }",
                  ),
               ).toEqual(["no: none pii"]);
            });
         }
      }

      it("of a filter apart from a value of the same class, and in a view", async () => {
         const body = "mails -> { where: who != 'x'; group_by: mail }";
         const MAILS = `${CLASSED}source: mails is d extend {
 #(classification) "pii"
 dimension: mail is concat(who, '@x')
}
`;
         const over = `#(carries) ["none"]
source: derived is t -> { group_by:
 #(classification) "none"
 z is length(mail) }
`;
         const copy = await served({
            "m.malloy": `${MAILS}${COPY("t", body)}${over}`,
         });
         const live = await served({
            "m.malloy": `${MAILS}source: t is ${body}\n${over}${COPY("other", "d -> { select: no }")}`,
         });
         for (const [model, filter] of [
            [copy, "mail (pii)"],
            [live, "who (pii)"],
         ] as const) {
            expect((await model.findings("m.malloy", "derived")).leaks).toEqual(
               [expect.stringContaining(`filters on ${filter}`)],
            );
         }
         const viewed = await served({
            "m.malloy": `${CLASSED}${COPY("t", "d -> { where: who != 'x'; group_by: no }")}#(carries) ["none"]
source: v is t extend {
   view: seen is { group_by: no }
}
`,
         });
         expect((await viewed.findings("m.malloy", "v")).leaks).toContainEqual(
            expect.stringContaining("its view seen reads no, classified pii"),
         );
      });

      it("refuses a class declared over an output whose own could not be read", async () => {
         const read = spyOn(
            ExtractBinder.prototype as unknown as {
               outputsAsWritten(): Promise<undefined>;
            },
            "outputsAsWritten",
         ).mockResolvedValue(undefined);
         try {
            const model = await served({
               "m.malloy": `${CLASSED}${COPY("t", `d -> ${LONG}`)}`,
               "o.malloy": `import "m.malloy"\n#(carries) ["none"]\nsource: s is t -> {\n group_by:\n #(classification) "none"\n out is who\n}\nsource: free is t -> {\n group_by:\n #(classification) "none"\n out is who\n}\n`,
            });
            const leaks = async (name: string) =>
               (await model.findings("o.malloy", name)).leaks;
            expect(await leaks("s")).toEqual([
               expect.stringContaining("who, which cannot be resolved"),
            ]);
            expect(await leaks("free")).toEqual([]);
         } finally {
            read.mockRestore();
         }
      });

      for (const kind of ["source", "query"]) {
         it(`of a ${kind} whose origin is not reached, as unknown`, async () => {
            const { binder, scan } = await loadOf(
               { "m.malloy": CLASSED + COPY("t", `d -> ${LONG}`, kind) },
               new Set(["pg"]),
            );
            const [{ source }] = await binder.rerootedFiles(scan);
            const files = source.split("\n");
            expect(files).toHaveLength(
               (CLASSED + COPY("t", `d -> ${LONG}`, kind)).split("\n").length,
            );
            const at = source.indexOf("credible.table('t')");
            expect(source.slice(at)).toContain('"unknown":true');
         });
      }
   });

   describe("keeps its compiles to one plan", () => {
      const SAME = `source: o is pg.table('main.src_orders')
${COPY("t", "o -> { select: * }")}${COPY("u", "t -> { select: * }")}${JOINED("e", "t")}`;
      const binderOver = async (
         name: string,
         text: string,
         connections: Record<string, Connection>,
      ) => {
         const binder = new ExtractBinder(
            {
               packageName: name,
               packagePath: writePackage(name, { "m.malloy": text }),
            },
            env,
            async (n) => connections[n ?? ""],
         );
         binder.adopt(await binder.scan());
         return binder;
      };
      const planOf = async (binder: ExtractBinder) => {
         const planned = await binder.planExtracts();
         expect(planned.map((p) => p.refusal)).toEqual([undefined, undefined]);
         return planned.map((p) => p.sql).join("\n");
      };

      it("of one version of a package", async () => {
         const connections = { credible: managed, pg: origin };
         const one = await binderOver("versions", SAME, connections);
         // Another version of the same package, at the same path.
         const two = await binderOver(
            "versions",
            SAME.replace(
               "o -> { select: * }",
               "o -> { select: id, n is 4242 }",
            ),
            connections,
         );
         const [first, second] = await Promise.all([planOf(one), planOf(two)]);
         expect([first.includes("4242"), second.includes("4242")]).toEqual([
            false,
            true,
         ]);
         expect([await planOf(one), await planOf(two)]).toEqual([
            first,
            second,
         ]);
      });

      it("of one environment, whose connection of the same name leads elsewhere", async () => {
         const other = new DuckDBConnection("pg", ":memory:");
         try {
            await other.runSQL(
               "CREATE TABLE src_orders AS SELECT 2::BIGINT AS id, 'b' AS elsewhere",
            );
            const [here, there] = await Promise.all(
               [origin, other].map((pg) =>
                  binderOver("environments", SAME, { credible: managed, pg }),
               ),
            );
            const plans = () => Promise.all([planOf(here), planOf(there)]);
            const plan = await plans();
            expect(plan.map((sql) => sql.includes("elsewhere"))).toEqual([
               false,
               true,
            ]);
            expect(await plans()).toEqual(plan);
         } finally {
            await other.close();
         }
      });

      it("and asks again at the next, after one that failed", async () => {
         const { binder } = await loadOf({ "m.malloy": SAME });
         const files = spyOn(
            ExtractBinder.prototype,
            "rerootedFiles",
         ).mockRejectedValue(new Error("connect ECONNREFUSED"));
         try {
            const { t, u } = await refusalsOf(binder);
            expect([t?.undecided, u?.undecided]).toEqual(["build", "build"]);
         } finally {
            files.mockRestore();
         }
         expect(await refusalsOf(binder)).toEqual({
            t: undefined,
            u: undefined,
         });
      });
   });
});

describe("an extract over a stored source with a parameter default", () => {
   /** Sources with a parameter of the stored one's name, that drop or hide a column of it. */
   const OWN = Object.fromEntries(
      Object.entries({
         except: "except: id",
         include: "",
         again: "except: id dimension: id is 1",
      }).flatMap(([name, block]) =>
         ["Acme", "Other"].map((at) => [
            `own_${name}_${at}`.toLowerCase(),
            `(who::string is '${at}') is s(who is 'Other')${name === "include" ? " include { public: name; private: id }" : ` extend { ${block} }`}`,
         ]),
      ),
   );
   const STORED = `##! experimental { parameters access_modifiers }
source: raw is pg.table('main.src_orders')
#(materialize)
source: s(who::string is 'Acme') is raw extend { where: name = who }
source: dj is raw extend { join_cross: b is s(who is 'Other') extend { dimension: q1 is 1 } }
source: dq is s(who is 'Other') extend { dimension: q1 is 1 } -> { group_by: id }
source: dn is s(who is 'Other') extend { dimension: q1 is 1 }
source: dn1 is s(who IS 'Other') extend { dimension: q1 is 1 }
source: dn2 is dn1 extend { dimension: q2 is 1 }
source: u(größe::string is 'Acme') is s extend { dimension: q1 is 1 }
${Object.entries(OWN)
   .map(([name, is]) => `source: ${name}${is}\n`)
   .join("")}`;
   const QUERIES = {
      at_default: "s -> { group_by: id }",
      equal: "s(who is 'Acme') -> { group_by: id }",
      other: "s(who is 'Other') -> { group_by: id }",
      joined:
         "s extend { join_cross: b is s(who is 'Other') } -> { group_by: id, k is b.id }",
      chained: "other_copy -> { group_by: id }",
      at_default_inline:
         "s extend { dimension: q1 is 1 } -> { group_by: q1, id }",
      inline:
         "s(who is 'Other') extend { dimension: q1 is 1 } -> { group_by: q1, id }",
      inline_join:
         "raw extend { join_cross: b is s(who is 'Other') extend { dimension: q1 is 1 } } -> { group_by: id, k is b.id }",
      named_join: "dj -> { group_by: id, k is b.id }",
      named_query: "dq -> { group_by: id }",
      named: "dn -> { group_by: id }",
      twice: "dn2 -> { group_by: id }",
      // Malloy reads a keyword in any case; these do not compile.
      upper_argument: "s(who IS 'Other') -> { group_by: nosuch }",
      non_ascii: "u(größe is 'Other') -> { group_by: nosuch }",
      ...Object.fromEntries(
         Object.keys(OWN).flatMap((name) => [
            [name, `${name} -> { group_by: name }`],
            [`${name}_called`, `${name}(who is 'Acme') -> { group_by: name }`],
         ]),
      ),
   };
   const SERVED = ["at_default", "at_default_inline", "equal"];
   const REFUSED = Object.keys(QUERIES)
      .filter((name) => !SERVED.includes(name))
      .sort();

   /** The package's extracts, joined to a build plan that stores `s`. */
   async function load(dir: string, files: Record<string, string>) {
      const binder = binderFor(dir, writePackage(dir, files));
      const manifest = manifestOf(binder);
      const s = files["b.malloy"] ? "b.malloy" : "m.malloy";
      const planned = withStoredUpstreams(await binder.planExtracts(), {
         sources: {
            [`s@${s}`]: {
               name: "s",
               sourceID: `s@${s}`,
               connectionName: "pg",
               sourceEntityId: "s_address",
               sql: "",
               columns: [],
               modelPath: s,
               origin: "materialize",
            },
         },
      });
      binder.setUpstreamRefusals(
         () => (target) => withheldFrom(planned, target),
      );
      return { binder, manifest, planned };
   }
   const extracts = (compile: boolean) =>
      Object.entries(QUERIES)
         .filter(([, query]) => query.includes("nosuch") !== compile)
         .map(
            ([name, query]) =>
               `#(extract) into="credible.${name}"\nquery: ${name}_extract ${name === "non_ascii" ? "IS" : "is"} ${query}\n`,
         )
         .join("");
   const copy = "source: other_copy is credible.table('other')\n";

   for (const [where, files] of [
      ["in its own file", { "m.malloy": STORED + copy + extracts(true) }],
      [
         "in a file that imports it",
         {
            "b.malloy": STORED,
            "m.malloy": `##! experimental { parameters }\nimport "b.malloy"\n${copy}${extracts(true)}`,
         },
      ],
      [
         "in a file that imports it by name",
         {
            "b.malloy": STORED,
            "m.malloy": `##! experimental { parameters }\nimport { s, raw, dj, dq, dn, dn2, u, ${Object.keys(OWN).join(", ")} } from "b.malloy"\n${copy}${extracts(true)}`,
         },
      ],
   ] as const) {
      it(`refuses one that passes another argument, alone, ${where}`, async () => {
         const { binder, manifest, planned } = await load(
            `argument_${where.length}`,
            {
               ...files,
               "n.malloy": `##! experimental { parameters }\nimport "${"b.malloy" in files ? "b" : "m"}.malloy"\n${extracts(false)}`,
            },
         );
         const names = (refused: boolean) =>
            planned
               .filter((p) => (p.refusal !== undefined) === refused)
               .map((p) => p.table);
         expect(names(true)).toEqual(REFUSED);
         expect(names(false)).toEqual(SERVED);
         for (const p of planned.filter((q) => q.refusal)) {
            expect(
               p.table.startsWith("own_") &&
                  p.refusal?.code === "extract-invalid"
                  ? EXTRACT_UPSTREAM_REFUSED
                  : p.refusal?.code,
            ).toBe(EXTRACT_UPSTREAM_REFUSED);
         }
         const warnings = extractRefusalWarnings(planned);
         expect(warnings.map((w) => w.subject).sort()).toEqual(
            REFUSED.map((name) => `${name}_extract`).sort(),
         );
         // A copy an earlier build left is not read; the others' are.
         for (const p of planned) {
            await generation(p.address, 1, "SELECT 1::BIGINT AS id");
            manifest.push(entryOf(p.target, p.address, 1));
         }
         const bound = (await binder.lookup(
            "credible",
         )) as ExtractBoundConnection;
         const read = (address: string) =>
            bound.runSQL(`SELECT id FROM credible.extracts.${address}`);
         for (const p of planned) {
            if (p.refusal) {
               expect(extractReasonOf(await failureOf(read(p.address)))).toBe(
                  "EXTRACT_REFUSED",
               );
            } else {
               expect((await read(p.address)).rows).toEqual([{ id: "1" }]);
            }
         }
         expect(
            (await bound.statuses())
               .filter((status) => status.state === "refused")
               .map((status) => status.target)
               .sort(),
         ).toEqual(REFUSED.map((name) => `credible.${name}`));
      });
   }

   it("tells its reader who can repair it, where the refusal says so", async () => {
      const { binder, planned } = await load("fixed_by", {
         "b.malloy": STORED,
         "m.malloy": `##! experimental { parameters }\nimport "b.malloy"\n${extracts(true)}`,
      });
      const address = planned.find((p) => p.refusal)!.address;
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const findingOf = async () =>
         errorDetailFields(
            await failureOf(
               bound.runSQL(`SELECT id FROM credible.extracts.${address}`),
            ),
         )?.finding;
      expect(await findingOf()).not.toHaveProperty("fixedBy");

      const refusal = {
         code: EXTRACT_UPSTREAM_REFUSED,
         message: "m",
         detail: "for the author",
         fixedBy: "author" as const,
      };
      binder.setUpstreamRefusals(() => () => refusal);
      expect(await findingOf()).toMatchObject({
         code: EXTRACT_UPSTREAM_REFUSED,
         fixedBy: "author",
      });
      expect(await findingOf()).not.toHaveProperty("detail");
   });
});

describe("an extract over a source that declares its base's parameter again", () => {
   const BASE = `##! experimental { parameters }
source: d is pg.table('main.src_orders')
source: s(who::string is 'Acme') is d extend { where: name = who }
source: over(who::string is 'Other') is s extend {}
`;
   const QUERY = INTO_T("over -> { select: id }");

   it("is planned when its build reads what a live query reads", async () => {
      const { binder } = await loadOf({
         "a.malloy": BASE,
         "c.malloy": `##! experimental { parameters }\nimport { over } from "a.malloy"\n${QUERY}`,
      });
      const [planned] = await binder.planExtracts();
      expect(planned.refusal).toBeUndefined();
      expect(planned.sql).toContain("'Other'");
   });

   it("is planned once the value is passed on or written", async () => {
      for (const [text, value] of [
         [
            BASE.replace("is s extend", "is s(who is who) extend") + QUERY,
            "'Other'",
         ],
         [BASE + INTO_T("over(who is 'Acme') -> { select: id }"), "'Acme'"],
      ]) {
         const { binder } = await loadOf({ "c.malloy": text });
         const [planned] = await binder.planExtracts();
         expect(planned.refusal).toBeUndefined();
         expect(planned.sql).toContain(value);
      }
   });
});

describe("the address of an extract that reads another extract", () => {
   const postgres = (name: string, databaseName?: string) => ({
      name,
      type: "postgres",
      postgresConnection: {
         host: "origin.test",
         port: 5432,
         ...(databaseName !== undefined && { databaseName }),
         userName: "a",
         password: "p",
      },
   });
   const INTO = (target: string, body: string) =>
      `#(extract) into="credible.${target}"\nquery: ${target} is ${body}\n`;
   const UP = (select = "id, name") =>
      INTO("up", `pg.table('main.src_orders') -> { select: ${select} }`);
   const MID = INTO("mid", "up -> { select: id, name }");
   const LAST = INTO("last", "credible.table('mid') -> { select: id }");
   /** Each extract's address, its refusal and the plan's upstreams, by target. */
   let loads = 0;
   /** One package name throughout: an address hashes it. */
   const planOf = async (
      text: string,
      database = "one",
      /** `pg2`'s database once the package is scanned; "none": it names none then. */
      later = "one",
   ) => {
      let other: string | undefined = "one";
      const binder = new ExtractBinder(
         {
            packageName: "chained",
            packagePath: writePackage(`chained_${++loads}`, {
               "m.malloy": text,
            }),
         },
         {
            ...env,
            connections: () =>
               [postgres("pg", database), postgres("pg2", other)] as never,
         },
         async (n) => {
            if (n === "credible") return managed;
            if (n === "pg" || n === "pg2") return origin;
            throw new UnconfiguredConnectionError(n ?? "");
         },
      );
      const scan = await binder.scan();
      other = later === "none" ? undefined : later;
      // Another object: what the scan's own check bound is not read again.
      binder.adopt({ ...scan });
      const planned = await binder.planExtracts();
      return {
         scan,
         planned,
         address: Object.fromEntries(planned.map((p) => [p.table, p.address])),
      };
   };
   const moved = (
      before: Record<string, string>,
      after: Record<string, string>,
   ) =>
      Object.keys(before)
         .filter((table) => before[table] !== after[table])
         .sort();

   it("is the same for the same texts and connections", async () => {
      const text = UP() + MID + LAST;
      const { address } = await planOf(text);
      expect((await planOf(text)).address).toEqual(address);
      expect(address).toEqual({
         up: expect.stringMatching(/^up__x[0-9a-f]{16}$/),
         mid: expect.stringMatching(/^mid__x[0-9a-f]{16}$/),
         last: expect.stringMatching(/^last__x[0-9a-f]{16}$/),
      });
   });

   it("moves with a connection under it that leads to another database, at any depth", async () => {
      const text = UP() + MID + LAST;
      const one = await planOf(text, "one");
      const two = await planOf(text, "two");
      expect(moved(one.address, two.address)).toEqual(["last", "mid", "up"]);
   });

   it("moves with the query of an extract under it, at any depth", async () => {
      const before = await planOf(UP() + MID + LAST);
      const after = await planOf(UP("id, name, note is 'x'") + MID + LAST);
      expect(moved(before.address, after.address)).toEqual([
         "last",
         "mid",
         "up",
      ]);
   });

   it("moves with either of two extracts it reads, and leaves the other of them", async () => {
      const text = (second: string) =>
         UP() +
         INTO(
            "other",
            `pg.table('main.src_orders') -> { select: id, ${second} }`,
         ) +
         INTO(
            "both",
            "credible.table('up') extend { join_one: o is credible.table('other') on id = o.id } -> { select: id, o.name }",
         );
      const before = await planOf(text("name"));
      const after = await planOf(text("name is upper(name)"));
      expect(before.planned.map((p) => p.refusal)).toEqual([
         undefined,
         undefined,
         undefined,
      ]);
      expect(moved(before.address, after.address)).toEqual(["both", "other"]);
   });

   it("moves with a stored source under the extract it reads", async () => {
      const text = (where: string) =>
         `#(materialize)\nsource: kept is pg.table('main.src_orders') -> { select: id, name; where: ${where} }\n` +
         INTO("over", "kept -> { select: id, name }") +
         INTO("above", "over -> { select: id }");
      const before = await planOf(text("id > 0"));
      const after = await planOf(text("id > 1"));
      expect(moved(before.address, after.address)).toEqual(["above", "over"]);
   });

   it("leaves an extract that reads no other extract where it was", async () => {
      const alone = await planOf(UP());
      const chained = await planOf(UP() + MID + LAST);
      expect(chained.address.up).toBe(alone.address.up);
   });

   it("is made for a cycle of copies, which stays refused", async () => {
      const text =
         INTO("a", "credible.table('b') -> { select: id }") +
         INTO("b", "credible.table('a') -> { select: id }");
      const first = await planOf(text);
      expect(first.planned.every((p) => p.refusal !== undefined)).toBe(true);
      expect((await planOf(text)).address).toEqual(first.address);
   });

   it("moves once an extract under it that was refused has an address", async () => {
      const text =
         INTO("up", "pg2.table('main.src_orders') -> { select: id, name }") +
         LAST.replace("'mid'", "'up'");
      // Its connection no longer says which database it reaches.
      const refused = await planOf(text, "one", "none");
      expect(refused.address.up).toBe("up__xrefused");
      const sound = await planOf(text);
      expect(sound.address.up).not.toBe("up__xrefused");
      expect(sound.address.last).not.toBe(refused.address.last);
   });

   it("is made once for each extract, however long the chain and however often one is read", async () => {
      const LINKS = 60;
      const chain = (read: (below: string) => string) =>
         UP() +
         Array.from({ length: LINKS }, (_, i) =>
            INTO(`e${i + 1}`, read(i === 0 ? "up" : `e${i}`)),
         ).join("");
      const made = spyOn(extractName, "extractPhysicalName");
      try {
         for (const text of [
            // By name: the scan lists every extract under one.
            chain((below) => `${below} -> { select: id, name }`),
            chain(
               (below) =>
                  `credible.table('${below}') extend { join_one: again is credible.table('${below}') on id = again.id } -> { select: id, name }`,
            ),
         ]) {
            const { binder, scan } = await loadOf({ "m.malloy": text });
            made.mockClear();
            // Another object: what the scan's own check bound is not read again.
            await binder.lookup("credible", { ...scan });
            expect(made).toHaveBeenCalledTimes(LINKS + 1);
         }
      } finally {
         made.mockRestore();
      }
   }, 180_000);

   it("takes in only the extracts directly under it, also where the scan lists every one under a read by name", async () => {
      const text =
         UP() +
         MID +
         INTO("last", "mid -> { select: id }") +
         // It reads both: the lower one's address is in the upper one's.
         INTO(
            "both",
            "credible.table('up') extend { join_one: m is credible.table('mid') on id = m.id } -> { select: id, m.name }",
         );
      const made = spyOn(extractName, "extractPhysicalName");
      try {
         const { binder, scan } = await loadOf({ "m.malloy": text });
         expect(
            scan.declarations.find((d) => d.target === "last")?.copies,
         ).toHaveLength(2);
         made.mockClear();
         const bound = (await binder.lookup("credible", {
            ...scan,
         })) as ExtractBoundConnection;
         const taken = Object.fromEntries(
            made.mock.calls.map(([input]) => [
               input.declaration.target,
               (input.upstreams ?? []).map((u) => u.target),
            ]),
         );
         expect(taken).toEqual({
            up: [],
            mid: ["credible.up"],
            last: ["credible.mid"],
            both: ["credible.mid"],
         });
         expect([...bound.addresses].sort()).toEqual(
            made.mock.results.map((r) => r.value as string).sort(),
         );
      } finally {
         made.mockRestore();
      }
   });

   it("takes in the extracts that the scan found it to copy, which are the plan's upstreams, where it reads each by its table and none over another", async () => {
      const { scan, planned } = await planOf(
         UP() +
            MID +
            LAST +
            INTO("other", "pg.table('main.src_orders') -> { select: id }") +
            INTO(
               "both",
               "credible.table('up') extend { join_one: o is credible.table('other') on id = o.id } -> { select: id, o.id }",
            ),
      );
      const copied = Object.fromEntries(
         scan.declarations.map((d) => [d.target, [...(d.copies ?? [])].sort()]),
      );
      expect(copied).toEqual({
         up: [],
         mid: ["credible.up"],
         last: ["credible.mid"],
         other: [],
         both: ["credible.other", "credible.up"],
      });
      expect(
         Object.fromEntries(
            planned.map((p) => [p.table, [...p.upstreams].sort()]),
         ),
      ).toEqual(copied);
   });
});
