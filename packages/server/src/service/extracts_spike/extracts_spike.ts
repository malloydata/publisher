// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * SPIKE (throwaway, never merged): extracts, load-time binding.
 *
 * A package that declares `#(extract) into="<conn>.<target>"` gets its own
 * `<conn>` connection: a per-package view of the storage destination's
 * session (the catalog `<conn>` is a managed connection over). Through it:
 *
 * - `<conn>.table('<target>')` is answered with the extract's PHYSICAL path
 *   (`<destination>.<schema>.<target>__x_<hash>`): the built table's schema
 *   once built, the prediction (origin describe mapped to DuckDB types) before;
 * - `<conn>.table('<path>')` for any other path is moved to the destination's
 *   name for the managed connection's own scope (`main` plus readable schemas,
 *   `destinationTablePath`), so a reader and a `main` table join on one
 *   connection (the c2 shape, applied to the author's compile, not a served
 *   copy);
 * - `<conn>.sql()` is refused (`extract-raw-sql`).
 *
 * Because the binding is in the author's compiled model, the model's "live"
 * form IS the bound read: no route, decline or fallback has an unbound text
 * to answer from.
 */

import * as crypto from "crypto";
import * as fs from "fs";
import * as path from "path";
import {
   type Connection,
   type MalloyConfig,
   Runtime,
   type TableSourceDef,
} from "@malloydata/malloy";
import { destinationTablePath } from "../materialization/serve/same_catalog_reads";

// ---------------------------------------------------------------------------
// Registry: the environment's destinations, reachable at load.
// ---------------------------------------------------------------------------

interface EnvDestinations {
   config: () => MalloyConfig;
   /** Each destination's name and the schema it builds into. */
   destinations: () => { name: string; schema: string }[];
}
const envs = new Map<string, EnvDestinations>();

export function registerExtractDestinations(
   environmentName: string,
   d: EnvDestinations,
): void {
   envs.set(environmentName, d);
}

// ---------------------------------------------------------------------------
// The text-level pre-pass.
// ---------------------------------------------------------------------------

export interface ExtractDecl {
   modelPath: string;
   queryName: string;
   connection: string;
   target: string;
   bytewise: string[];
   /** The annotation plus its query statement, as written. */
   statement: string;
}

const STATEMENT_START = /^(source|query|run|import|type|#|##|given)\b|^#/;

/** Every `#(extract)` in the package's `.malloy` files, by a text scan. */
export function scanExtracts(packagePath: string): ExtractDecl[] {
   const out: ExtractDecl[] = [];
   const walk = (dir: string) => {
      for (const e of fs.readdirSync(dir, { withFileTypes: true })) {
         if (e.name.startsWith(".") || e.name === "node_modules") continue;
         const p = path.join(dir, e.name);
         if (e.isDirectory()) walk(p);
         else if (e.name.endsWith(".malloy")) {
            const text = fs.readFileSync(p, "utf8");
            const lines = text.split("\n");
            for (let i = 0; i < lines.length; i++) {
               const m = /^#\(extract\)\s+(.*)$/.exec(lines[i]);
               if (!m) continue;
               const into = /into="([^".]+)\.([^"]+)"/.exec(m[1]);
               const bytewise = /bytewise=\[([^\]]*)\]/.exec(m[1]);
               const q = /^query:\s*([A-Za-z_][A-Za-z0-9_]*)\s+is\b/.exec(
                  lines[i + 1] ?? "",
               );
               if (!into || !q) continue;
               let j = i + 2;
               while (j < lines.length && !STATEMENT_START.test(lines[j])) j++;
               out.push({
                  modelPath: path.relative(packagePath, p),
                  queryName: q[1],
                  connection: into[1],
                  target: into[2],
                  bytewise: bytewise
                     ? [...bytewise[1].matchAll(/"([^"]+)"/g)].map((x) => x[1])
                     : [],
                  statement: lines.slice(i, j).join("\n"),
               });
            }
         }
      }
   };
   walk(packagePath);
   return out;
}

/** The extract's physical table name: per environment, package, version, model, query. */
export function physicalName(
   env: string,
   pkg: string,
   version: string,
   d: Pick<ExtractDecl, "modelPath" | "queryName" | "target">,
): string {
   const h = crypto
      .createHash("sha256")
      .update([env, pkg, version, d.modelPath, d.queryName].join("\0"))
      .digest("hex")
      .slice(0, 12);
   return `${d.target}__x_${h}`;
}

// ---------------------------------------------------------------------------
// Origin describe (Postgres): typmod from the prepared statement's row
// description, collation and type name from a temp view's catalog rows.
// ---------------------------------------------------------------------------

export interface DescribedColumn {
   name: string;
   /** `format_type(oid, typmod)`, e.g. `numeric(12,2)`. */
   nativeType: string;
   typmod: number;
   typname: string;
   collation?: { name: string; provider: string; deterministic: boolean };
}

interface PgClient {
   connect(): Promise<void>;
   query(
      q: string | { text: string; name?: string },
      values?: unknown[],
   ): Promise<{
      rows: Record<string, unknown>[];
      fields: { name: string; dataTypeID: number; dataTypeModifier: number }[];
   }>;
   end(): Promise<void>;
}

/** Malloy's Postgres SQL, final stage taken off, so columns keep their types. */
function unfinalized(sql: string): string {
   return sql.replace(
      /\bSELECT row_to_json\(finalStage\) as row FROM (__stage\d+) AS finalStage\s*$/,
      "SELECT * FROM $1",
   );
}

export async function describePostgres(
   origin: Connection,
   sql: string,
): Promise<DescribedColumn[]> {
   const getClient = (origin as unknown as { getClient?: () => Promise<PgClient> })
      .getClient;
   if (typeof getClient !== "function") {
      throw new Error("extract-describe-unsupported: origin is not Postgres");
   }
   const client = await getClient.call(origin);
   await client.connect();
   try {
      const body = unfinalized(sql);
      // A named query goes over the extended protocol: Parse + Describe give
      // the RowDescription, typmod included, with LIMIT 0 reading no row.
      const described = await client.query({
         name: `extract_describe_${crypto.randomBytes(4).toString("hex")}`,
         text: `SELECT * FROM (${body}) _x LIMIT 0`,
      });
      const oids = [...new Set(described.fields.map((f) => f.dataTypeID))];
      const types = new Map<number, string>();
      for (const f of described.fields) {
         const { rows } = await client.query(
            "SELECT format_type($1::oid, $2::int) AS t, (SELECT typname FROM pg_type WHERE oid = $1::oid) AS n",
            [f.dataTypeID, f.dataTypeModifier],
         );
         types.set(f.dataTypeID * 100000 + f.dataTypeModifier, `${rows[0].t}\0${rows[0].n}`);
      }
      void oids;
      // Collation: a temp view of the query, its columns' attcollation.
      await client.query("BEGIN");
      const collations = new Map<string, DescribedColumn["collation"]>();
      try {
         await client.query(`CREATE TEMP VIEW __extract_describe AS ${body}`);
         const { rows } = await client.query(
            `SELECT a.attname AS col, c.collname, c.collprovider, c.collisdeterministic
               FROM pg_attribute a JOIN pg_collation c ON c.oid = a.attcollation
              WHERE a.attrelid = 'pg_temp.__extract_describe'::regclass AND a.attnum > 0`,
         );
         for (const r of rows) {
            collations.set(String(r.col), {
               name: String(r.collname),
               provider: String(r.collprovider),
               deterministic: r.collisdeterministic === true,
            });
         }
      } finally {
         await client.query("ROLLBACK");
      }
      return described.fields.map((f) => {
         const [nativeType, typname] = types
            .get(f.dataTypeID * 100000 + f.dataTypeModifier)!
            .split("\0");
         return {
            name: f.name,
            nativeType,
            typmod: f.dataTypeModifier,
            typname,
            collation: collations.get(f.name),
         };
      });
   } finally {
      await client.end().catch(() => {});
   }
}

export interface MappedColumn {
   name: string;
   duckdbType: string;
   origin: DescribedColumn;
   note?: string;
}

export class ExtractRefused extends Error {
   constructor(
      public readonly code: string,
      message: string,
   ) {
      super(`${code}: ${message}`);
   }
}

/** The exact-mapping rule (design §3.1, §3.2) for the rows the spike covers. */
export function mapToDuckDB(
   cols: DescribedColumn[],
   bytewise: string[],
): MappedColumn[] {
   return cols.map((c) => {
      const t = c.nativeType;
      let duckdbType: string | undefined;
      let note: string | undefined;
      const num = /^numeric\((\d+),(\d+)\)$/.exec(t);
      if (["bigint", "integer", "smallint"].includes(t)) duckdbType = "BIGINT";
      else if (num && Number(num[1]) <= 38)
         duckdbType = `DECIMAL(${num[1]},${num[2]})`;
      else if (["double precision", "real"].includes(t)) duckdbType = "DOUBLE";
      else if (t === "date") duckdbType = "DATE";
      else if (t === "boolean") duckdbType = "BOOLEAN";
      else if (t === "timestamp without time zone") duckdbType = "TIMESTAMP";
      else if (t === "timestamp with time zone") duckdbType = "TIMESTAMPTZ";
      else if (
         t === "text" ||
         t.startsWith("character varying") ||
         t.startsWith("character(") ||
         c.typname === "citext"
      ) {
         duckdbType = "VARCHAR";
         const ci =
            c.typname === "citext" ||
            (c.collation !== undefined && !c.collation.deterministic);
         if (ci && !bytewise.includes(c.name)) {
            throw new ExtractRefused(
               "extract-collation-unacknowledged",
               `column ${c.name} (${t}${c.collation ? ` collate ${c.collation.name}` : ""}) compares case-insensitively at the origin; list it in bytewise= to extract it`,
            );
         }
         if (ci) note = "bytewise acknowledged";
         else if (
            c.collation &&
            !["C", "POSIX"].includes(c.collation.name) &&
            c.collation.name !== "default"
         ) {
            note = "extract-collation-order (info)";
         }
      }
      if (!duckdbType) {
         throw new ExtractRefused(
            "extract-type-unmapped",
            `column ${c.name} has origin type ${t}, which maps to no exact DuckDB type`,
         );
      }
      return { name: c.name, duckdbType, origin: c, note };
   });
}

// ---------------------------------------------------------------------------
// The per-package connection.
// ---------------------------------------------------------------------------

export interface PackageIdentity {
   environmentName: string;
   packageName: string;
   version: string;
   packagePath: string;
}

interface BoundTarget {
   decl: ExtractDecl;
   physical: string;
   /** `<destination>.<schema>.<physical>`. */
   qualified: string;
   /** The load-time prediction, or its refusal. */
   predicted?: Promise<{ columns: MappedColumn[]; sql: string }>;
}

/** Every extract-bound connection this process made, for the spike's status route. */
export const loadLog: Record<string, unknown>[] = [];
function logEvent(e: Record<string, unknown>): void {
   loadLog.push(e);
   const file = process.env.SPIKE_EXTRACT_LOG;
   if (file) fs.appendFileSync(file, JSON.stringify(e) + "\n");
}

export const EXTRACT_NOT_BUILT = "EXTRACT_NOT_BUILT";

/**
 * The package's `<connection>` when it declares extracts into it, else
 * undefined (the environment's connection serves, unchanged).
 */
export function extractBoundConnection(
   id: PackageIdentity,
   connectionName: string,
   envConfig: () => MalloyConfig,
   managed: Connection,
): Connection | undefined {
   const decls = scanExtracts(id.packagePath).filter(
      (d) => d.connection === connectionName,
   );
   if (decls.length === 0) return undefined;
   const reg = envs.get(id.environmentName);
   const dest = reg?.destinations()[0];
   if (!reg || !dest) {
      throw new ExtractRefused(
         "extract-destination-unreachable",
         `no storage destination in environment ${id.environmentName}`,
      );
   }
   const targets = new Map<string, BoundTarget>();
   for (const d of decls) {
      const physical = physicalName(
         id.environmentName,
         id.packageName,
         id.version,
         d,
      );
      targets.set(d.target.toLowerCase(), {
         decl: d,
         physical,
         qualified: `${dest.name}.${dest.schema}.${physical}`,
      });
   }
   const qualifiedNames = [...targets.values()].map((t) =>
      t.physical.toLowerCase(),
   );
   // The managed connection's own readable schemas (spike: `main` only).
   const readable = new Set(["main"]);
   const destination = async (): Promise<Connection> =>
      reg.config().connections.lookupConnection(dest.name) as Promise<Connection>;

   const predict = (t: BoundTarget) => {
      t.predicted ??= (async () => {
         const runtime = new Runtime({
            urlReader: { readURL: async () => "" },
            connections: envConfig().connections,
         });
         const sql = await runtime
            .loadModel(t.decl.statement)
            .loadQueryByName(t.decl.queryName)
            .getSQL();
         const originName =
            /query:\s*\w+\s+is\s+([A-Za-z_][A-Za-z0-9_]*)\./.exec(
               t.decl.statement,
            )?.[1] ?? "";
         const origin = (await envConfig().connections.lookupConnection(
            originName,
         )) as Connection;
         const described = await describePostgres(origin, sql);
         const columns = mapToDuckDB(described, t.decl.bytewise);
         logEvent({
            at: new Date().toISOString(),
            event: "extract-described-at-load",
            package: id.packageName,
            target: t.decl.target,
            physical: t.qualified,
            columns: columns.map((c) => ({
               name: c.name,
               origin: c.origin.nativeType,
               typmod: c.origin.typmod,
               typname: c.origin.typname,
               collation: c.origin.collation,
               duckdb: c.duckdbType,
               note: c.note,
            })),
         });
         return { columns, sql };
      })();
      return t.predicted;
   };

   const notBuilt = (err: unknown): unknown => {
      const msg = err instanceof Error ? err.message : String(err);
      const lower = msg.toLowerCase();
      const hit = qualifiedNames.find((q) => lower.includes(q));
      if (hit && /does not exist|not found|catalog error/i.test(msg)) {
         const t = [...targets.values()].find(
            (x) => x.physical.toLowerCase() === hit,
         )!;
         return new Error(
            `${EXTRACT_NOT_BUILT}: extract '${connectionName}.${t.decl.target}' (query ${t.decl.queryName}) has no built table; readers never fall back to the origin or to ${connectionName}.${t.decl.target} (${msg.split("\n")[0]})`,
         );
      }
      return err;
   };

   const fetchSchemaForTables = async (
      tables: Record<string, string>,
      options: unknown,
   ): Promise<{
      schemas: Record<string, TableSourceDef>;
      errors: Record<string, string>;
   }> => {
      const d = await destination();
      const schemas: Record<string, TableSourceDef> = {};
      const errors: Record<string, string> = {};
      for (const [key, tablePath] of Object.entries(tables)) {
         const target = targets.get(tablePath.toLowerCase());
         if (target) {
            const built = await d.fetchSchemaForTables(
               { [key]: target.qualified },
               options as never,
            );
            if (built.schemas[key]) {
               schemas[key] = {
                  ...built.schemas[key],
                  connection: connectionName,
                  tablePath: target.qualified,
               };
               logEvent({
                  at: new Date().toISOString(),
                  event: "extract-schema-from-built-table",
                  package: id.packageName,
                  target: tablePath,
                  physical: target.qualified,
               });
               continue;
            }
            try {
               const { columns } = await predict(target);
               const select = columns
                  .map((c) => `CAST(NULL AS ${c.duckdbType}) AS "${c.name}"`)
                  .join(", ");
               const struct = await d.fetchSchemaForSQLStruct(
                  { connection: dest.name, selectStr: `SELECT ${select}` },
                  {},
               );
               if (struct.error || !struct.structDef) {
                  errors[key] = struct.error ?? "prediction failed";
                  continue;
               }
               schemas[key] = {
                  type: "table",
                  name: `${connectionName}:${tablePath}`,
                  dialect: struct.structDef.dialect,
                  connection: connectionName,
                  tablePath: target.qualified,
                  fields: struct.structDef.fields,
               } as TableSourceDef;
               logEvent({
                  at: new Date().toISOString(),
                  event: "extract-schema-predicted",
                  package: id.packageName,
                  target: tablePath,
                  physical: target.qualified,
                  fields: struct.structDef.fields.map((f) => ({
                     name: f.name,
                     type: f.type,
                     ...("numberType" in f ? { numberType: f.numberType } : {}),
                  })),
               });
            } catch (err) {
               errors[key] = err instanceof Error ? err.message : String(err);
            }
            continue;
         }
         const moved = destinationTablePath(tablePath, {
            connection: connectionName,
            destination: dest.name,
            schemas: readable,
         });
         if (moved === undefined) {
            errors[key] = `extract-scope: ${connectionName}.table('${tablePath}') is outside what ${connectionName} may read`;
            continue;
         }
         // SPIKE GAP: the shipped same-catalog move also checks base-table
         // and file-prefix here and before each query (same_catalog_reads.ts).
         const fetched = await d.fetchSchemaForTables(
            { [key]: moved },
            options as never,
         );
         if (fetched.schemas[key]) {
            schemas[key] = {
               ...fetched.schemas[key],
               connection: connectionName,
               tablePath: moved,
            };
         } else {
            errors[key] = fetched.errors[key] ?? "no schema";
         }
      }
      return { schemas, errors };
   };

   const leak = process.env.SPIKE_EXTRACT_LEAK === "1";
   let destConn: Connection | undefined;
   const proxy: Connection = new Proxy(managed as object, {
      get(_t, prop) {
         if (prop === "name") return connectionName;
         if (prop === "__spikeExtractOverlay") return true;
         // Leak mode models an overlay applied INSIDE the shared connection
         // (same digest and instance): the worker's schema cache then keys it
         // by environment and connection only.
         if (prop === "__spikeMetadataOf") return leak ? managed : undefined;
         if (prop === "getDigest") {
            return () =>
               leak
                  ? managed.getDigest()
                  : `extract:${id.environmentName}/${id.packageName}@${id.version}:${managed.getDigest()}`;
         }
         if (prop === "fetchSchemaForTables") return fetchSchemaForTables;
         if (prop === "fetchSchemaForSQLStruct") {
            return async () => ({
               error: `extract-raw-sql: ${connectionName}.sql() is refused in a package that declares extracts into ${connectionName}`,
            });
         }
         if (
            prop === "runSQL" ||
            prop === "runSQLStream" ||
            prop === "runSQLBlockAndFetchResultSchema"
         ) {
            return (...args: unknown[]) => {
               const run = async () => {
                  destConn ??= await destination();
                  const f = (destConn as unknown as Record<string, unknown>)[
                     prop as string
                  ] as (...a: unknown[]) => unknown;
                  return f.apply(destConn, args);
               };
               if (prop === "runSQLStream") {
                  return (async function* () {
                     try {
                        const it = (await run()) as AsyncIterable<unknown>;
                        for await (const row of it) yield row;
                     } catch (err) {
                        throw notBuilt(err);
                     }
                  })();
               }
               return run().catch((err) => {
                  throw notBuilt(err);
               });
            };
         }
         const v = Reflect.get(managed, prop, managed);
         return typeof v === "function" ? v.bind(managed) : v;
      },
   }) as Connection;
   logEvent({
      at: new Date().toISOString(),
      event: "extract-bound-connection",
      package: id.packageName,
      connection: connectionName,
      leakMode: leak,
      targets: [...targets.values()].map((t) => ({
         target: t.decl.target,
         physical: t.qualified,
      })),
   });
   return proxy;
}

/** The spike's build: what a build of `decl` writes, for the build script. */
export async function extractBuildPlan(
   id: PackageIdentity,
   envConfig: MalloyConfig,
   decl: ExtractDecl,
   destinationName: string,
   schema: string,
): Promise<{ sql: string; columns: MappedColumn[]; qualified: string }> {
   const runtime = new Runtime({
      urlReader: { readURL: async () => "" },
      connections: envConfig.connections,
   });
   const sql = await runtime
      .loadModel(decl.statement)
      .loadQueryByName(decl.queryName)
      .getSQL();
   const originName =
      /query:\s*\w+\s+is\s+([A-Za-z_][A-Za-z0-9_]*)\./.exec(decl.statement)?.[1] ??
      "";
   const origin = (await envConfig.connections.lookupConnection(
      originName,
   )) as Connection;
   const columns = mapToDuckDB(await describePostgres(origin, sql), decl.bytewise);
   return {
      sql: unfinalized(sql),
      columns,
      qualified: `${destinationName}.${schema}.${physicalName(id.environmentName, id.packageName, id.version, decl)}`,
   };
}
