// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every catalog read has a verdict (docs/database-sessions.md §4): it routes
 * to its connection's catalog connection, or stays where it is, for a stated
 * reason. This ratchet fails on a file that newly writes brokered catalog SQL
 * (`information_schema`, `pg_catalog`, `sys.`), or that newly imports one of
 * the shared helpers that build it, until it is given a verdict here. It
 * also fails on an entry that no longer reads the catalog, so the list stays
 * true. The runtime half is the broker's: under NODE_ENV=test a catalog read
 * that reaches a user connection's `query` or `build` pool throws
 * (`CatalogReadOnUserPoolError`, broker.spec.ts).
 */

import { describe, expect, it } from "bun:test";
import fs from "node:fs";
import path from "node:path";

const SRC = path.resolve(import.meta.dir, "../..");

/** Catalog SQL as a brokered database names it. */
const CATALOG_SQL = /information_schema|pg_catalog|\bsys\.[a-z_]+/i;

/**
 * The shared modules that build catalog SQL, and the exports that do: a
 * file that imports one of these reads the catalog through it.
 */
const CATALOG_SQL_HELPERS: Record<string, readonly string[]> = {
   "service/materialization/run/warehouse_sql.ts": [
      "collationCatalogBatches",
      "defaultCollationRead",
      "duckdbStorageEstimateRead",
      "nativeTypeCatalogBatches",
      "nativeTypeCatalogRead",
      "ownedTableProbeSql",
      "snowflakeCostSQL",
      "tableCommentSql",
      "targetColumnsProbeSql",
   ],
   "service/materialization/domain/collation.ts": [
      "DUCKDB_TABLES_THAT_COMPUTE",
      "PG_COLLATION_IDENTITY",
      "PG_DEFAULT_COLLATION_FROM",
   ],
   // The dialect port: every dialect's catalog SQL is reached through it.
   "service/materialization/run/sql/index.ts": ["sqlOf"],
};

/**
 * The functions that run a catalog read: a file that calls one reads the
 * catalog through it, and is listed with the verdict its read takes.
 */
const CATALOG_READ_FUNCTIONS: Record<string, readonly string[]> = {
   "service/materialization/run/database_column_read.ts": [
      "observedDatabaseColumns",
      "readOneTable",
      "readTableColumns",
      "readTableCollations",
   ],
   "service/materialization/run/upstream_schema_read.ts": [
      "readUpstreamSchemas",
   ],
   "service/materialization/run/target_container_read.ts": [
      "readTargetContainers",
      "readTargetContainerOrUnread",
      "readTargetContainer",
   ],
   "service/materialization/run/table_metadata_read.ts": [
      "readColumnCollations",
      "readTableStats",
   ],
   "service/materialization/run/database_native_types.ts": [
      "capturedNativeSchema",
   ],
   "service/materialization/run/table_ownership.ts": [
      "probeAt",
      "probeTableHolder",
      "markedElsewhere",
      "tableExistsAt",
   ],
   "service/extracts/describe_extract.ts": ["describeExtractColumns"],
   "service/connections/db_utils.ts": [
      "getSchemasForConnection",
      "listTablesForSchema",
   ],
};

const ROUTE = "route: runs on the connection's catalog connection";

/**
 * Each file that writes catalog SQL or imports a catalog-SQL helper, and
 * its verdict. `route` reads go through `inMetadataLane` (or a metadata
 * scope), which a brokered connection's facade sends to its catalog
 * connection; `stay` reads keep their session, for the reason given;
 * `unbrokered` reads run on a driver the broker does not hold.
 */
const INVENTORY: Record<string, string> = {
   // Route.
   "service/connections/connection.ts": `${ROUTE} (schema reads, .sql() schema reads through getClient(), connection tests)`,
   "service/connections/types/postgres.ts": `${ROUTE} (schema search and catalog listing, called from db_utils under inMetadataLane); its attached-database test runs in DuckDB`,
   "service/connections/types/sqlserver.ts": `${ROUTE} (schema search and catalog listing, called from db_utils under inMetadataLane)`,
   "service/extracts/postgres_describe.ts": `${ROUTE} (an extract's origin describe, under inMetadataLane in describe_extract.ts)`,
   "service/extracts/sqlserver_describe.ts": `${ROUTE} (an extract's origin describe, under inMetadataLane in describe_extract.ts)`,
   "service/materialization/run/incremental_apply.ts": `${ROUTE} (information_schema probes of committed state, a statement per lease, with the build's deadline through its scope)`,
   "service/materialization/run/table_metadata_read.ts": `${ROUTE} (readTableStats and the other reads of committed tables)`,
   "service/materialization/run/target_container_read.ts": `${ROUTE} (the target-container read)`,
   "service/materialization/run/database_column_read.ts": `${ROUTE} (bind column and collation reads)`,
   "service/materialization/run/database_native_types.ts": `${ROUTE} (native-type capture after a build, on a fresh lease of the committed table; its callers wrap it)`,
   "service/materialization/run/table_ownership.ts": `${ROUTE} (ownership probes, through probeAt; the ownership mark is a write and stays)`,
   "service/materialization/run/reclaimer.ts": `${ROUTE} (the ownership probe before a drop, through probeAt)`,
   "service/materialization/run/orphan_statements.ts": `${ROUTE} (the reads of statements an interrupted run left running, and their cancels, under inMetadataLane)`,
   "service/materialization/run/already_built.ts": `${ROUTE} (a built table's native types, through capturedNativeSchema)`,
   "service/materialization/serve/collation/postgres.ts": `${ROUTE} (collation reads, through catalog_io under the metadata lane)`,
   "service/materialization/serve/source_capability.ts": `${ROUTE} (collation probes, through catalog_io under the metadata lane)`,
   // Route, through a catalog read function that routes itself.
   "controller/connection.controller.ts": `${ROUTE} (an extract origin's describe, through describeExtractColumns)`,
   "service/environment/environment.ts": `${ROUTE} (an extract origin's describe, through describeExtractColumns)`,
   "service/package/package.ts": `${ROUTE} (an extract origin's describe, through describeExtractColumns)`,
   "service/inputs/read_inputs.ts": `${ROUTE} (the columns of a version's inputs, through readTableColumns)`,
   "service/materialization/binding_lifecycle.ts": `${ROUTE} (a bind's column reads, through observedDatabaseColumns)`,
   "service/materialization/index.ts": `${ROUTE} (re-exports readUpstreamSchemas, which routes)`,
   "service/compile/compile_source.ts": `${ROUTE} (hands the load pool readUpstreamSchemas and readTargetContainers, through the materialization facade; each routes itself)`,
   "service/materialization/run/column_contract_capture.ts": `${ROUTE} (a built table's columns and collations, through readOneTable)`,
   "service/materialization/run/database_build_strategy.ts": `${ROUTE} (the native-type capture, through capturedNativeSchema)`,
   "service/materialization/run/incremental_build.ts": `${ROUTE} (the native-type capture, through capturedNativeSchema)`,
   "service/materialization/run/live_upstream_types.ts": `${ROUTE} (the types a refresh compares, through readUpstreamSchemas)`,
   "service/materialization/run/inline_uniqueness.ts": `${ROUTE} (collation reads, through readTableCollations)`,
   "service/materialization/run/upstream_schema_read.ts": `${ROUTE} (upstream table schema reads and describes, under inMetadataLane, and readTableColumns)`,
   "service/materialization/simulated_build.ts": `${ROUTE} (the target-container read, through readTargetContainer)`,
   "service/materialization/simulation_facts.ts": `${ROUTE} (table stats, through readTableStats)`,
   // Stay.
   "service/materialization/run/extract_origin_read.ts":
      "stay: the extract origin's pg_type probe and value read run on the build's own DuckDB attach session, which DuckDB opens itself (unbrokered)",
   "service/connections/real_columns.ts":
      "stay: builds catalog SQL and sends it as its caller says: a bind through catalog_io, a build under inMetadataLane",
   "service/materialization/run/warehouse_sql.ts":
      "stay: builds catalog SQL and runs none; each caller has its own verdict",
   "service/materialization/domain/collation.ts":
      "stay: builds catalog SQL and runs none; each caller has its own verdict",
   "service/materialization/run/sql/port.ts":
      "stay: the dialect port; builds catalog SQL and runs none; each caller has its own verdict",
   "service/materialization/run/sql/bigquery.ts":
      "stay: builds catalog SQL and runs none; each caller has its own verdict",
   "service/materialization/run/sql/mysql.ts":
      "stay: builds catalog SQL and runs none; each caller has its own verdict",
   "service/materialization/run/sql/postgres.ts":
      "stay: builds catalog SQL and runs none; each caller has its own verdict",
   "service/materialization/run/sql/snowflake.ts":
      "stay: builds catalog SQL and runs none; each caller has its own verdict",
   "service/materialization/run/sql/sqlserver.ts":
      "stay: builds catalog SQL and runs none; each caller has its own verdict",
   "service/extracts/extract_binding.ts":
      "unbrokered: an extract destination's DuckLake catalog, on its DuckDB session",
   "storage/duckdb/schema.ts":
      "unbrokered: Publisher's own store, on its DuckDB client",
   "storage/duckdb/VersionContractRepository.ts":
      "unbrokered: Publisher's own store, on its catalog driver's client",
   "storage/migrations/introspect.ts":
      "unbrokered: Publisher's own store, on its catalog driver's client",
   "storage/migrations/runner.ts":
      "unbrokered: Publisher's own store, on its catalog driver's client",
   "storage/postgres/postgres_shape.ts":
      "unbrokered: Publisher's own store, on its catalog driver's Postgres client",
   "service/materialization/run/managed_build.ts":
      "unbrokered: reads a managed DuckLake catalog's information_schema on its DuckDB session",
   "service/materialization/run/materialization_build_session.ts":
      "unbrokered: collation batches read on the build's isolated DuckDB session",
   "service/materialization/run/ducklake_metadata.ts":
      "unbrokered: DuckLake metadata on its DuckDB session",
   "service/connections/same_catalog_tables.ts":
      "unbrokered: the DuckLake current-snapshot listing, on DuckDB",
   "service/admin/catalog_admin.ts":
      "unbrokered: the admin API's catalog database, on its own client (database-sessions.md §9)",
   "service/duckdb/duckdb_introspection.ts": "unbrokered: DuckDB",
   "service/duckdb/duckdb_lockdown.ts": "unbrokered: DuckDB",
   "service/connections/types/duckdb.ts": "unbrokered: DuckDB",
   "service/connections/types/ducklake.ts": "unbrokered: DuckLake on DuckDB",
   "service/connections/types/motherduck.ts": "unbrokered: MotherDuck",
   "service/connections/types/databricks.ts": "unbrokered: Databricks",
   "service/connections/types/mysql.ts": "unbrokered: MySQL",
   "service/connections/types/snowflake.ts": "unbrokered: Snowflake",
   "service/connections/types/trino.ts": "unbrokered: Trino",
   "service/connections/types/types.ts":
      "stay: names catalog schemas a dialect reserves; runs no SQL",
   "service/extracts/mysql_describe.ts": "unbrokered: MySQL",
   "service/extracts/snowflake_describe.ts": "unbrokered: Snowflake",
   "service/materialization/run/passthrough/snowflake.ts":
      "unbrokered: Snowflake",
   "service/materialization/serve/collation/bigquery.ts":
      "unbrokered: BigQuery",
   "service/core/reserved_catalog_names.ts":
      "stay: a list of reserved catalog names; runs no SQL",
   "retrieval/index/row_diff.ts":
      "unbrokered: the retrieval index's own DuckDB store",
};

/** The source with its comments removed, so a word in a comment is not SQL. */
function code(text: string): string {
   return text
      .replace(/\/\*[\s\S]*?\*\//g, "")
      .replace(/(^|[^:])\/\/[^\n]*/g, "$1");
}

function sourceFiles(): string[] {
   const out: string[] = [];
   const walk = (dir: string) => {
      for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
         const full = path.join(dir, entry.name);
         if (entry.isDirectory()) walk(full);
         else if (
            entry.name.endsWith(".ts") &&
            !entry.name.endsWith(".spec.ts") &&
            !entry.name.endsWith(".d.ts")
         ) {
            const rel = path.relative(SRC, full).split(path.sep).join("/");
            if (rel.startsWith("test_helpers/") || rel === "api.ts") continue;
            out.push(rel);
         }
      }
   };
   walk(SRC);
   return out.sort();
}

/** Every name of a module: a namespace import or an `export *` takes them all. */
const ALL = "*";

/**
 * The names `file` imports or re-exports from each relative module, by the
 * module's path: named imports, a default beside them, a namespace import
 * (`import * as`) and re-exports (`export { … } from`, `export * from`).
 */
function importsOf(file: string, text: string): Map<string, Set<string>> {
   const out = new Map<string, Set<string>>();
   const add = (spec: string, names: string[]) => {
      if (!spec.startsWith(".")) return;
      const base = path.posix.normalize(
         path.posix.join(path.posix.dirname(file), spec),
      );
      // A directory import resolves to its index.
      const target = fs.existsSync(path.join(SRC, `${base}.ts`))
         ? `${base}.ts`
         : fs.existsSync(path.join(SRC, base, "index.ts"))
           ? `${base}/index.ts`
           : `${base}.ts`;
      const set = out.get(target) ?? new Set<string>();
      for (const n of names) set.add(n);
      out.set(target, set);
   };
   const named = (list: string) =>
      list
         .split(",")
         .map((n) =>
            n
               .replace(/^\s*type\s+/, "")
               .split(/\s+as\s+/)[0]
               .trim(),
         )
         .filter(Boolean);
   for (const m of text.matchAll(
      /(?:import|export)\s+(type\s+)?([^;]*?)\s+from\s+"([^"]+)"/g,
   )) {
      const clause = m[2];
      const spec = m[3];
      const names: string[] = [];
      if (/\*/.test(clause)) names.push(ALL);
      const braces = /\{([^}]*)\}/.exec(clause);
      if (braces) names.push(...named(braces[1]));
      if (names.length > 0) add(spec, names);
   }
   return out;
}

/** The top-level statement starting at `start`: through its closing line. */
function topLevelStatement(text: string, start: number): string {
   const lines = text.slice(start).split("\n");
   const out = [lines[0]];
   for (const line of lines.slice(1)) {
      if (line && !/\s/.test(line[0])) {
         if ("})]`".includes(line[0])) out.push(line);
         break;
      }
      out.push(line);
   }
   return out.join("\n");
}

/**
 * The catalog names each facade re-exports (`export { … } from`, `export *
 * from`), followed through facades of facades: an import of one through a
 * facade reads the catalog as an import from its home does.
 */
function facades(texts: Map<string, string>): Map<string, readonly string[]> {
   const listed = new Map<string, readonly string[]>([
      ...Object.entries(CATALOG_SQL_HELPERS),
      ...Object.entries(CATALOG_READ_FUNCTIONS),
   ]);
   const out = new Map<string, readonly string[]>();
   for (let changed = true; changed; ) {
      changed = false;
      for (const [file, text] of texts) {
         const reexports = importsOf(
            file,
            [
               ...text.matchAll(
                  /^export\s+(?:type\s+)?[^;]*?\s+from\s+"[^"]+"/gm,
               ),
            ]
               .map((m) => m[0])
               .join(";\n"),
         );
         const names = new Set(out.get(file) ?? []);
         const before = names.size;
         for (const [module, exported] of reexports) {
            const home = listed.get(module) ?? out.get(module);
            if (!home) continue;
            for (const n of home) {
               if (exported.has(ALL) || exported.has(n)) names.add(n);
            }
         }
         if (names.size > before) {
            out.set(file, [...names]);
            changed = true;
         }
      }
   }
   return out;
}

function readsOfTheCatalog(): Map<string, string> {
   const found = new Map<string, string>();
   const texts = new Map(
      sourceFiles().map((file) => [
         file,
         fs.readFileSync(path.join(SRC, file), "utf8"),
      ]),
   );
   const facade = facades(texts);
   for (const [file, text] of texts) {
      if (CATALOG_SQL.test(code(text))) {
         found.set(file, "writes catalog SQL");
      }
      for (const [module, names] of importsOf(file, text)) {
         if (module === file) continue;
         for (const listed of [
            CATALOG_SQL_HELPERS[module],
            CATALOG_READ_FUNCTIONS[module],
            facade.get(module),
         ]) {
            if (!listed) continue;
            const used = names.has(ALL)
               ? [...listed]
               : listed.filter((h) => names.has(h));
            if (used.length > 0 && !found.has(file)) {
               found.set(file, `imports ${used.join(", ")} from ${module}`);
            }
         }
      }
   }
   return found;
}

describe("the catalog-read inventory (k)", () => {
   it("gives every file that reads the catalog a verdict, and lists no file that does not", () => {
      const found = readsOfTheCatalog();
      const unlisted = [...found]
         .filter(([file]) => !(file in INVENTORY))
         .map(([file, why]) => `${file} (${why})`);
      const stale = Object.keys(INVENTORY).filter((file) => !found.has(file));
      expect({ unlisted, stale }).toEqual({ unlisted: [], stale: [] });
   });

   it("lists every export of a catalog-SQL helper that writes catalog SQL", () => {
      const missing: string[] = [];
      for (const [module, listed] of Object.entries(CATALOG_SQL_HELPERS)) {
         const text = code(fs.readFileSync(path.join(SRC, module), "utf8"));
         for (const name of listed) {
            // Defined here, or re-exported from the dialect port.
            expect(text).toMatch(
               new RegExp(
                  `^export (?:async )?(?:function|const) ${name}\\b|^export \\{[^}]*\\b${name}\\b[^}]*\\} from`,
                  "m",
               ),
            );
         }
         for (const m of text.matchAll(
            /^export (?:async )?(?:function|const) (\w+)/gm,
         )) {
            const body = topLevelStatement(text, m.index ?? 0);
            if (CATALOG_SQL.test(body) && !listed.includes(m[1])) {
               missing.push(`${module}: ${m[1]}`);
            }
         }
      }
      expect(missing).toEqual([]);
   });

   it("names each listed catalog read function as an export of its module", () => {
      for (const [module, names] of Object.entries(CATALOG_READ_FUNCTIONS)) {
         const text = code(fs.readFileSync(path.join(SRC, module), "utf8"));
         for (const name of names) {
            expect(text).toMatch(
               new RegExp(`^export (?:async )?function ${name}\\b`, "m"),
            );
         }
      }
   });

   it("reads namespace imports, a default beside named ones, and re-exports", () => {
      const file = "service/materialization/run/new_reader.ts";
      const module = "service/materialization/run/warehouse_sql.ts";
      for (const line of [
         'import * as sql from "./warehouse_sql";',
         'import thing, { ownedTableProbeSql } from "./warehouse_sql";',
         'export { ownedTableProbeSql } from "./warehouse_sql";',
         'export * from "./warehouse_sql";',
      ]) {
         const names = importsOf(file, line).get(module);
         expect(names?.has(ALL) || names?.has("ownedTableProbeSql")).toBe(true);
      }
   });

   it("catches a new direct importer of the dialect port with no verdict", () => {
      const file = "service/materialization/run/new_reader.ts";
      const module = "service/materialization/run/sql/index.ts";
      // `./sql` resolves to the directory's index.
      const names = importsOf(file, 'import { sqlOf } from "./sql";').get(
         module,
      );
      expect(CATALOG_SQL_HELPERS[module]?.some((h) => names?.has(h))).toBe(
         true,
      );
      expect(file in INVENTORY).toBe(false);
   });

   it("catches a new importer of a catalog-SQL helper with no verdict", () => {
      const imports = importsOf(
         "service/materialization/run/new_reader.ts",
         'import { ownedTableProbeSql } from "./warehouse_sql";',
      );
      const module = "service/materialization/run/warehouse_sql.ts";
      expect(
         CATALOG_SQL_HELPERS[module].some((h) => imports.get(module)?.has(h)),
      ).toBe(true);
      expect("service/materialization/run/new_reader.ts" in INVENTORY).toBe(
         false,
      );
   });
});
