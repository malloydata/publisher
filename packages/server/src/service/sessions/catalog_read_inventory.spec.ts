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
      "relationProbeSql",
      "snowflakeCostSQL",
      "tableCommentSql",
      "targetColumnsProbeSql",
   ],
   "service/materialization/domain/collation.ts": [
      "PG_COLLATION_IDENTITY",
      "PG_DEFAULT_COLLATION_FROM",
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
   "service/connection.ts": `${ROUTE} (schema reads, .sql() schema reads through getClient(), connection tests)`,
   "service/dialects/postgres.ts": `${ROUTE} (schema search and catalog listing, called from db_utils under inMetadataLane); its attached-database test runs in DuckDB`,
   "service/dialects/sqlserver.ts": `${ROUTE} (schema search and catalog listing, called from db_utils under inMetadataLane)`,
   "service/extracts/postgres_describe.ts": `${ROUTE} (an extract's origin describe, under inMetadataLane in describe_extract.ts)`,
   "service/extracts/sqlserver_describe.ts": `${ROUTE} (an extract's origin describe, under inMetadataLane in describe_extract.ts)`,
   "service/materialization/run/incremental_apply.ts": `${ROUTE} (information_schema probes of committed state, a statement per lease, with the build's deadline through its scope)`,
   "service/materialization/run/table_metadata_read.ts": `${ROUTE} (readTableStats and the other reads of committed tables)`,
   "service/materialization/run/target_container_read.ts": `${ROUTE} (the target-container read)`,
   "service/materialization/run/database_column_read.ts": `${ROUTE} (bind column and collation reads)`,
   "service/materialization/run/database_native_types.ts": `${ROUTE} (native-type capture after a build, on a fresh lease of the committed table; its callers wrap it)`,
   "service/materialization/run/table_ownership.ts": `${ROUTE} (ownership probes, through probeAt; the ownership mark is a write and stays)`,
   "service/materialization/run/reclaimer.ts": `${ROUTE} (the ownership probe before a drop, through probeAt)`,
   "service/materialization/serve/collation/postgres.ts": `${ROUTE} (collation reads, through catalog_io under the metadata lane)`,
   "service/materialization/serve/source_capability.ts": `${ROUTE} (collation probes, through catalog_io under the metadata lane)`,
   // Stay.
   "service/materialization/run/extract_origin_read.ts":
      "stay: the extract origin's pg_type probe and value read run on the build's own DuckDB attach session, which DuckDB opens itself (unbrokered)",
   "service/materialization/run/warehouse_sql.ts":
      "stay: builds catalog SQL and runs none; each caller has its own verdict",
   "service/materialization/domain/collation.ts":
      "stay: builds catalog SQL and runs none; each caller has its own verdict",
   "service/materialization/run/managed_build.ts":
      "unbrokered: reads a managed DuckLake catalog's information_schema on its DuckDB session",
   "service/materialization/run/materialization_build_session.ts":
      "unbrokered: collation batches read on the build's isolated DuckDB session",
   "service/materialization/run/ducklake_metadata.ts":
      "unbrokered: DuckLake metadata on its DuckDB session",
   "service/same_catalog_tables.ts":
      "unbrokered: the DuckLake current-snapshot listing, on DuckDB",
   "service/catalog_admin.ts":
      "unbrokered: the admin API's catalog database, on its own client (database-sessions.md §9)",
   "service/duckdb_introspection.ts": "unbrokered: DuckDB",
   "service/duckdb_lockdown.ts": "unbrokered: DuckDB",
   "service/dialects/duckdb.ts": "unbrokered: DuckDB",
   "service/dialects/ducklake.ts": "unbrokered: DuckLake on DuckDB",
   "service/dialects/motherduck.ts": "unbrokered: MotherDuck",
   "service/dialects/databricks.ts": "unbrokered: Databricks",
   "service/dialects/mysql.ts": "unbrokered: MySQL",
   "service/dialects/snowflake.ts": "unbrokered: Snowflake",
   "service/dialects/trino.ts": "unbrokered: Trino",
   "service/dialects/types.ts":
      "stay: names catalog schemas a dialect reserves; runs no SQL",
   "service/extracts/mysql_describe.ts": "unbrokered: MySQL",
   "service/extracts/snowflake_describe.ts": "unbrokered: Snowflake",
   "service/materialization/run/passthrough/snowflake.ts":
      "unbrokered: Snowflake",
   "service/materialization/serve/collation/bigquery.ts":
      "unbrokered: BigQuery",
   "service/reserved_catalog_names.ts":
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

/** The names `file` imports from each relative module, by the module's path. */
function importsOf(file: string, text: string): Map<string, Set<string>> {
   const out = new Map<string, Set<string>>();
   for (const m of text.matchAll(
      /import\s*(?:type\s*)?\{([^}]*)\}\s*from\s*"([^"]+)"/g,
   )) {
      const spec = m[2];
      if (!spec.startsWith(".")) continue;
      const target = path.posix.normalize(
         path.posix.join(path.posix.dirname(file), spec) + ".ts",
      );
      const names = m[1]
         .split(",")
         .map((n) =>
            n
               .replace(/^\s*type\s+/, "")
               .split(/\s+as\s+/)[0]
               .trim(),
         )
         .filter(Boolean);
      const set = out.get(target) ?? new Set<string>();
      for (const n of names) set.add(n);
      out.set(target, set);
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

function readsOfTheCatalog(): Map<string, string> {
   const found = new Map<string, string>();
   for (const file of sourceFiles()) {
      const text = fs.readFileSync(path.join(SRC, file), "utf8");
      if (CATALOG_SQL.test(code(text))) {
         found.set(file, "writes catalog SQL");
      }
      for (const [module, names] of importsOf(file, text)) {
         const helpers = CATALOG_SQL_HELPERS[module];
         if (!helpers || module === file) continue;
         const used = helpers.filter((h) => names.has(h));
         if (used.length > 0 && !found.has(file)) {
            found.set(file, `imports ${used.join(", ")} from ${module}`);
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
            expect(text).toMatch(
               new RegExp(
                  `^export (?:async )?(?:function|const) ${name}\\b`,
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
