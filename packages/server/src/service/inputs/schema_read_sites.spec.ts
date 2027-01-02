// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Who may compile a model, ask a connection for a schema, or write catalog SQL.
 *
 * A version compiles from its contract alone (docs/inputs.md), so each place
 * that makes a Malloy runtime, calls a schema method or reads a database's
 * catalog is listed here, by file and enclosing symbol. A new place fails this
 * test: use the ones there are, or add it here with its reason. A schema is
 * asked for only in service/inputs/, which the lint rule in eslint.config.mjs
 * (`SCHEMA_READ`) says too, and who calls its readers is listed. Catalog SQL
 * still stands in the files listed.
 *
 * Limits: a schema method is matched by its name, a runtime by the class
 * `@malloydata/malloy` declares, catalog SQL by the words in a string literal.
 * SQL put together from parts that hold none of those words is not seen. A
 * site is a function: a second read or runtime in a listed one adds no entry.
 */

import { beforeAll, expect, it, setDefaultTimeout } from "bun:test";
import * as ts from "typescript";
import * as path from "path";
import {
   probeProgram,
   resolved,
   serverProgram,
   SRC,
   srcRel as rel,
} from "../../test_helpers/server_program";

setDefaultTimeout(120_000);

const RUNTIMES = new Set([
   "Runtime",
   "ConnectionRuntime",
   "SingleConnectionRuntime",
]);
const SCHEMA_METHODS = new Set([
   "fetchSchemaForTables",
   "fetchSchemaForSQLStruct",
   "fetchTableSchema",
   "fetchSelectSchema",
]);
/** The functions of schema_reader.ts and uncached_schema_read.ts that read a schema. */
const READERS = new Set([
   "readTableSchemas",
   "readSqlSchema",
   "describeTable",
   "describeSelect",
   "uncachedReader",
   "readTablesOn",
   "readSqlOn",
]);
/** A connection's own fresh reads, called as its methods. */
const FRESH_READS = new Set(["uncachedSchemaRead", "uncachedSqlRead"]);
/** Catalog names in any case; the statements in upper case, since prose says "describe" too. */
const CATALOG_NAMES =
   /\binformation_schema\b|\bpg_catalog\b|\bpg_attribute\b|\bsys\.(columns|tables|objects|sp_describe)|\bduckdb_(columns|tables|views)\b/i;
const CATALOG_STATEMENTS = /\bDESCRIBE\s|\bSHOW\s+(COLUMNS|TABLES|SCHEMAS)\b/;

/**
 * Every place that compiles a model, and what. `saves`: the maker of saved
 * models, over schemas already read. `extends`: only adds to a compiled model.
 * `compiles`: a whole text, beside the maker, so its connections are asked for
 * schemas. Never add one of these: ask for the save. Each goes when what it is
 * for is served from saved models.
 */
const COMPILE_SITES: Record<
   string,
   readonly ["saves" | "compiles" | "extends", string]
> = {
   "service/compile/compile_restriction.ts#assertNoRestrictedConstructs Malloy.compile":
      ["extends", "a caller's text, checked for forbidden constructs"],
   "service/compile/compile_source.ts#openCompileContext new Runtime": [
      "compiles",
      "compile_model, at file and package scope an author's whole file",
   ],
   "service/compile/compile_source.ts#loadAppendBase _loadModelFromModelDef": [
      "extends",
      "a version's own model, for compile_model at append scope",
   ],
   "service/compile/saves/model_entry.ts#QueryableModel.over _loadModelFromModelDef":
      ["extends", "a saved model, for a query"],
   "service/compile/saves/make_saves.ts#modelOf Malloy.compile": [
      "saves",
      "the one compile of a model file, from its parse",
   ],
   "service/compile/saves/make_saves.ts#modelOf _loadModelFromModelDef": [
      "saves",
      "that model, compiled no more",
   ],
   "service/compile/saves/make_saves.ts#Maker.make new Runtime": [
      "saves",
      "a model file, over the saves of its imports",
   ],
   "service/compile/saves/make_saves.ts#Maker.plannedFile new Runtime": [
      "saves",
      "the runtime of a saved model, for the plan of its stored tables",
   ],
   "service/compile/saves/make_saves.ts#Maker.plannedFile _loadModelFromModelDef":
      ["saves", "that model, compiled no more"],
   "service/compile/saves/make_saves.ts#Maker.plannedFile.getRuntime new Runtime":
      [
         "saves",
         "the texts the planner writes, over the saves of their imports",
      ],
   "service/entities/plan.ts#buildDimIndexFingerprintLookup Malloy.compile": [
      "extends",
      "the index's own query for one dimension",
   ],
   "service/extracts/extract_binding.ts#ExtractBinder.refinementCompileProblem new Runtime":
      ["compiles", "a refinement over an extract's copy"],
   "service/extracts/extract_binding.ts#ExtractBinder.storageRewriteContext.sourceRoots new Runtime":
      ["compiles", "each file as written, to rewrite storage="],
   "service/extracts/extract_binding.ts#ExtractBinder.writtenFiles new Runtime":
      [
         "compiles",
         "the files as written: an extract's outputs, and its live query",
      ],
   "service/extracts/own_query.ts#compiledModel _loadModelFromModelDef": [
      "extends",
      "the definitions that extracts share, or a file as written, with one extract's query",
   ],
   "service/extracts/own_query.ts#ownTextRuntime new Runtime": [
      "compiles",
      "an extract's own query: for its target's columns in the job, and for the texts written",
   ],
   "service/extracts/own_query.ts#writtenFile new Runtime": [
      "compiles",
      "a file as written, for an extract's live query: the compile of ExtractBinder.writtenFiles, moved into the worker's job, over its inputs and with no connection. A save holds the file as rewritten",
   ],
   "service/governance/query_governor.ts#QueryGovernor.buildGraftedMaterializer _loadModelFromModelDef":
      ["extends", "a model with access conditions put in"],
   "service/governance/surface_view.ts#surfaceMaterializer _loadModelFromModelDef":
      ["extends", "a model cut to its published surface"],
   "service/materialization/plan/build_models.ts#openModels _loadModelFromModelDef":
      ["extends", "a saved model, for the SQL that builds its stored tables"],
   "service/materialization/serve/saved_copy.ts#openedModel _loadModelFromModelDef":
      ["extends", "a saved model over stored tables, for a query"],
   "service/materialization/serve/served_copy_serve.ts#ServedCopyServe.passLoader _loadModelFromModelDef":
      ["extends", "a served copy just compiled"],
   "service/model/file_imports.ts#FileImports.compiled Malloy.compile": [
      "compiles",
      "an import of a file that one of these compiles, which Malloy would compile there",
   ],
   "service/model/model_runtime.ts#createModelRuntime new Runtime": [
      "compiles",
      "a model file on the main thread",
   ],
   "service/model/model_runtime.ts#hydrateNotebookCells _loadModelFromModelDef":
      ["extends", "a notebook cell's saved model"],
   "service/model/model_runtime.ts#makeHydrationRuntime new Runtime": [
      "extends",
      "the runtime of every saved model",
   ],
   "service/model/translator_warm_up.ts#warmUpTranslator _loadModelFromModelDef":
      ["extends", "a made-up table, once before the server is ready"],
   "service/package/load/package_load_worker.ts#jobRuntime new Runtime": [
      "compiles",
      "a package's load",
   ],
   "service/package/model.ts#Model.fromSerialized _loadModelFromModelDef": [
      "extends",
      "a model the load worker compiled",
   ],
};

/**
 * The connection drivers' own schema methods: what answers a schema read.
 * Every other place reads through service/inputs/ (schema_reader.ts), whose
 * own files are not listed. This list only shrinks.
 */
const DRIVER_SCHEMA_METHODS = [
   "service/connections/connection.ts#AzureDuckDBConnection.fetchTableSchema fetchTableSchema",
   'service/connections/connection.ts#DuckLakeConnection.fetchSelectSchema "fetchSelectSchema"',
   "service/connections/connection.ts#DuckLakeConnection.fetchSelectSchema fetchSelectSchema",
   "service/connections/connection.ts#DuckLakeConnection.fetchTableSchema fetchTableSchema",
   'service/connections/connection.ts#EnvironmentPooledPostgresConnection.fetchSelectSchema "fetchSelectSchema"',
   "service/connections/connection.ts#EnvironmentPooledPostgresConnection.fetchSelectSchema fetchSelectSchema",
   'service/connections/connection.ts#EnvironmentPooledPostgresConnection.fetchTableSchema "fetchTableSchema"',
   "service/connections/connection.ts#EnvironmentPooledPostgresConnection.fetchTableSchema fetchTableSchema",
   "service/connections/snowflake_connection.ts#PublisherSnowflakeConnection.fetchSelectSchema fetchSelectSchema",
   'service/connections/sqlserver_connection.ts#EnvironmentSQLServerConnection.fetchSelectSchema "fetchSelectSchema"',
   "service/connections/sqlserver_connection.ts#EnvironmentSQLServerConnection.fetchSelectSchema fetchSelectSchema",
   'service/connections/sqlserver_connection.ts#EnvironmentSQLServerConnection.fetchTableSchema "fetchTableSchema"',
   "service/connections/sqlserver_connection.ts#EnvironmentSQLServerConnection.fetchTableSchema fetchTableSchema",
   'service/duckdb/duckdb_hard_close.ts#<module> "fetchSelectSchema"',
   'service/duckdb/duckdb_hard_close.ts#<module> "fetchTableSchema"',
   "service/duckdb/duckdb_lockdown.ts#installDuckDBStatementLockdown fetchSelectSchema",
];

/**
 * The compiles that read the database for what their contract lacks, and
 * record nothing (READ_LIVE_UNRECORDED). Never add one: say "error" or
 * capture. The name goes with the last of them.
 */
const LIVE_UNRECORDED_SITES = [
   "service/package/load/package_load_worker.ts#loadPackage READ_LIVE_UNRECORDED",
   "service/package/model.ts#Model.newServedCopy.contractConfig READ_LIVE_UNRECORDED",
   "service/package/package.ts#Package.getCompileConfig READ_LIVE_UNRECORDED",
   "service/package/package.ts#withVersionExtracts READ_LIVE_UNRECORDED",
];

/** Every file of the service with a string that reads a database's catalog. */
const CATALOG_SQL_FILES = [
   "service/admin/catalog_admin.ts",
   "service/admin/storage_table_load.ts",
   "service/connections/azure_introspection.ts",
   "service/connections/connection.ts",
   "service/connections/gcs_s3_utils.ts",
   "service/connections/real_columns.ts",
   "service/connections/same_catalog_tables.ts",
   "service/connections/types/databricks.ts",
   "service/connections/types/duckdb.ts",
   "service/connections/types/ducklake.ts",
   "service/connections/types/motherduck.ts",
   "service/connections/types/mysql.ts",
   "service/connections/types/postgres.ts",
   "service/connections/types/snowflake.ts",
   "service/connections/types/sqlserver.ts",
   "service/connections/types/trino.ts",
   "service/core/reserved_catalog_names.ts",
   "service/duckdb/duckdb_introspection.ts",
   "service/duckdb/duckdb_lockdown.ts",
   "service/extracts/databricks_describe.ts",
   "service/extracts/duckdb_describe.ts",
   "service/extracts/extract_binding.ts",
   "service/extracts/mysql_describe.ts",
   "service/extracts/postgres_describe.ts",
   "service/extracts/snowflake_describe.ts",
   "service/extracts/sqlserver_describe.ts",
   "service/extracts/trino_describe.ts",
   "service/materialization/domain/collation.ts",
   "service/materialization/run/database_build_strategy.ts",
   "service/materialization/run/ducklake_metadata.ts",
   "service/materialization/run/ducklake_table_stats.ts",
   "service/materialization/run/extract_auto_orders.ts",
   "service/materialization/run/extract_catalog.ts",
   "service/materialization/run/extract_delta.ts",
   "service/materialization/run/extract_origin_read.ts",
   "service/materialization/run/incremental_apply.ts",
   "service/materialization/run/key_type_probe.ts",
   "service/materialization/run/managed_build.ts",
   "service/materialization/run/materialization_build_session.ts",
   "service/materialization/run/orphan_statements.ts",
   "service/materialization/run/passthrough/postgres.ts",
   "service/materialization/run/sql/bigquery.ts",
   "service/materialization/run/sql/duckdb.ts",
   "service/materialization/run/sql/mysql.ts",
   "service/materialization/run/sql/port.ts",
   "service/materialization/run/sql/postgres.ts",
   "service/materialization/run/sql/snowflake.ts",
   "service/materialization/run/sql/sqlserver.ts",
   "service/materialization/run/storage_admin.ts",
   "service/materialization/run/table_metadata_read.ts",
   "service/materialization/run/target_container_read.ts",
   "service/materialization/run/warehouse_sql.ts",
   "service/materialization/serve/collation/bigquery.ts",
   "service/materialization/serve/collation/duckdb.ts",
   "service/materialization/serve/collation/postgres.ts",
];

/**
 * Every place outside service/inputs/ that calls one of its readers. Those in
 * package_load_pool.ts answer the load worker's compiles; those in
 * extract_binding.ts answer whatever compiles on an extract's connection.
 */
const READER_SITES: readonly string[] = [
   "controller/connection.controller.ts#ConnectionController.fetchTable describeTable",
   "controller/connection.controller.ts#ConnectionController.getConnectionSqlSource describeSelect",
   "service/connections/db_utils.ts#withRecordMembers.readFresh readTableSchemas",
   "service/connections/types/bigquery.ts#listTablesForBigQuery describeTable",
   // A file as written, over the contract; an extract's target, which it does not hold, from its bound connection.
   "service/extracts/extract_binding.ts#ExtractBinder.answeredFile.sql readSqlSchema",
   "service/extracts/extract_binding.ts#ExtractBinder.answeredFile.tables readTableSchemas",
   "service/extracts/extract_binding.ts#ExtractBoundConnection.copySchema readSqlOn",
   "service/extracts/extract_binding.ts#ExtractBoundConnection.readSqlSchema readSqlOn",
   "service/extracts/extract_binding.ts#ExtractBoundConnection.readTableSchemas readTablesOn",
   "service/extracts/extract_binding.ts#ExtractBoundConnection.predictedTarget readSqlSchema",
   "service/extracts/extract_binding.ts#readsRecorded.sql readSqlSchema",
   "service/extracts/extract_binding.ts#readsRecorded.tables readTableSchemas",
   // The same reads as before, each with a limit: a load's or a check's, for its extracts.
   "service/extracts/extract_schema_waits.ts#SchemaWaits.reading.sql readSqlSchema",
   "service/extracts/extract_schema_waits.ts#SchemaWaits.reading.tables readTableSchemas",
   "service/materialization/run/database_schema_capture.ts#capturedDatabaseSchema readTableSchemas",
   "service/materialization/run/live_upstream_types.ts#liveSqlOutput readSqlSchema",
   "service/materialization/run/live_upstream_types.ts#liveSqlOutput uncachedReader",
   "service/materialization/run/live_upstream_types.ts#liveSqlOutput uncachedSqlRead",
   "service/materialization/simulated_build.ts#describedFields readSqlSchema",
   "service/package/load/package_load_pool.ts#PackageLoadPool.handleSchemaForSql.readSql readSqlSchema",
   "service/package/load/package_load_pool.ts#PackageLoadPool.handleSchemaForTables readTableSchemas",
   "service/package/load/package_load_pool.ts#PackageLoadPool.refetchTables readTableSchemas",
   // A data file of a package, for its listing.
   "service/package/raw_table_facts.ts#rawTableFacts readTableSchemas",
];

beforeAll(() => {
   serverProgram();
}, 180_000);

type Match = (node: ts.Node, checker: ts.TypeChecker) => string | undefined;

const fromMalloy = (symbol: ts.Symbol | undefined) =>
   (symbol?.declarations ?? []).some((d) =>
      /[\\/]@malloydata[\\/]malloy[\\/]/.test(d.getSourceFile().fileName),
   );

/** The named class, function or method `node` sits in, dotted. */
function enclosingOf(node: ts.Node): string {
   const names: string[] = [];
   for (let p: ts.Node | undefined = node.parent; p; p = p.parent) {
      if (
         (ts.isFunctionDeclaration(p) ||
            ts.isMethodDeclaration(p) ||
            ts.isClassDeclaration(p)) &&
         p.name
      ) {
         names.unshift(p.name.getText());
      } else if (
         (ts.isArrowFunction(p) || ts.isFunctionExpression(p)) &&
         (ts.isVariableDeclaration(p.parent) ||
            ts.isPropertyAssignment(p.parent) ||
            ts.isPropertyDeclaration(p.parent))
      ) {
         names.unshift(p.parent.name.getText());
      }
   }
   return names.join(".") || "<module>";
}

/** Every place `matches` names, as `file#symbol what`, once each, sorted. */
function sitesOf(
   matches: Match,
   {
      checker,
      files,
   }: Pick<
      ReturnType<typeof serverProgram>,
      "checker" | "files"
   > = serverProgram(),
): string[] {
   const sites = new Set<string>();
   for (const sf of files) {
      const visit = (node: ts.Node): void => {
         const what = matches(node, checker);
         if (what)
            sites.add(`${rel(sf.fileName)}#${enclosingOf(node)} ${what}`);
         ts.forEachChild(node, visit);
      };
      visit(sf);
   }
   return [...sites].sort();
}

const compiles: Match = (node, checker) => {
   if (
      ts.isExpressionWithTypeArguments(node) &&
      ts.isHeritageClause(node.parent) &&
      node.parent.token === ts.SyntaxKind.ExtendsKeyword &&
      ts.isClassLike(node.parent.parent)
   ) {
      const base = resolved(
         checker,
         checker.getSymbolAtLocation(node.expression),
      );
      return base && RUNTIMES.has(base.name) && fromMalloy(base)
         ? `extends ${base.name}`
         : undefined;
   }
   if (ts.isNewExpression(node)) {
      const symbol = checker.getTypeAtLocation(node).getSymbol();
      return symbol && RUNTIMES.has(symbol.name) && fromMalloy(symbol)
         ? `new ${symbol.name}`
         : undefined;
   }
   if (!ts.isCallExpression(node)) return undefined;
   const callee = node.expression;
   if (!ts.isPropertyAccessExpression(callee)) return undefined;
   if (callee.name.text === "_loadModelFromModelDef") return callee.name.text;
   return callee.name.text === "compile" &&
      fromMalloy(checker.getSymbolAtLocation(callee.name))
      ? "Malloy.compile"
      : undefined;
};

const readsSchema: Match = (node) => {
   if (ts.isBindingElement(node)) {
      const name = (node.propertyName ?? node.name).getText();
      return SCHEMA_METHODS.has(name) ? name : undefined;
   }
   if (
      ts.isPropertyAccessExpression(node) &&
      SCHEMA_METHODS.has(node.name.text)
   )
      return node.name.text;
   if (ts.isStringLiteralLike(node) && SCHEMA_METHODS.has(node.text))
      return `"${node.text}"`;
   return undefined;
};

/** A use of a reader, by the function it resolves to: other modules share the names. */
const usesReader: Match = (node, checker) => {
   if (!ts.isIdentifier(node)) return undefined;
   if (ts.isPropertyAccessExpression(node.parent) && FRESH_READS.has(node.text))
      return node.text;
   if (ts.isImportSpecifier(node.parent) || ts.isExportSpecifier(node.parent))
      return undefined;
   const symbol = resolved(
      checker,
      ts.isShorthandPropertyAssignment(node.parent)
         ? checker.getShorthandAssignmentValueSymbol(node.parent)
         : checker.getSymbolAtLocation(node),
   );
   return symbol &&
      READERS.has(symbol.name) &&
      symbol.declarations?.some((d) =>
         rel(d.getSourceFile().fileName).startsWith("service/inputs/"),
      )
      ? symbol.name
      : undefined;
};

const writesCatalogSql: Match = (node) =>
   (ts.isStringLiteralLike(node) ||
      ts.isTemplateHead(node) ||
      ts.isTemplateMiddleOrTemplateTail(node)) &&
   (CATALOG_NAMES.test(node.text) || CATALOG_STATEMENTS.test(node.text))
      ? "catalog SQL"
      : undefined;

it("only the listed places compile a model", () => {
   expect(sitesOf(compiles)).toEqual(Object.keys(COMPILE_SITES).sort());
   const saves = Object.entries(COMPILE_SITES).filter(
      ([, [kind]]) => kind === "saves",
   );
   expect([...new Set(saves.map(([site]) => site.split("#")[0]))]).toEqual([
      "service/compile/saves/make_saves.ts",
   ]);
});

it("only service/inputs/ and the drivers ask a connection for a schema", () => {
   const found = sitesOf(readsSchema);
   const inputs = found.filter((site) => site.startsWith("service/inputs/"));
   expect(inputs.length).toBeGreaterThan(0);
   expect(found.filter((site) => !inputs.includes(site))).toEqual(
      [...DRIVER_SCHEMA_METHODS].sort(),
   );
});

it("only the listed places read a schema through service/inputs/", () => {
   expect(
      sitesOf(usesReader).filter((site) => !site.startsWith("service/inputs/")),
   ).toEqual([...READER_SITES].sort());
});

it("only the listed compiles read what their contract lacks unrecorded", () => {
   const found = sitesOf((node) =>
      ts.isIdentifier(node) &&
      node.text === "READ_LIVE_UNRECORDED" &&
      !ts.isImportSpecifier(node.parent) &&
      !ts.isTypeQueryNode(node.parent)
         ? node.text
         : undefined,
   ).filter((site) => !site.startsWith("service/inputs/schema_source.ts#"));
   expect(found).toEqual([...LIVE_UNRECORDED_SITES].sort());
});

it("only the listed places write catalog SQL", () => {
   const found = sitesOf(writesCatalogSql)
      .map((site) => site.split("#")[0])
      .filter((file) => file.startsWith("service/"));
   expect([...new Set(found)]).toEqual([...CATALOG_SQL_FILES].sort());
});

it("sees each of these in a file that is not listed", () => {
   const { checker, sourceFile } = probeProgram(
      path.join(SRC, "service", "query", "schema_read_probe.ts"),
      `
import { Runtime, type InfoConnection } from "@malloydata/malloy";
import { describeTable as described } from "../inputs/schema_reader";
export class Own extends Runtime {}
export const reads = (c: InfoConnection) => described(c, "t");
export function taken(c: InfoConnection) {
   const { fetchSchemaForTables: fetch } = c;
   return fetch;
}
export const listed = () => "SELECT * FROM INFORMATION_SCHEMA.COLUMNS";
export const prose = () => "describe the table";
export function describeTable() {}
export const namesake = () => describeTable();
`,
   );
   const probe = { checker, files: [sourceFile] };
   const at = "service/query/schema_read_probe.ts#";
   expect(sitesOf(compiles, probe)).toEqual([`${at}Own extends Runtime`]);
   expect(sitesOf(usesReader, probe)).toEqual([`${at}reads describeTable`]);
   expect(sitesOf(readsSchema, probe)).toEqual([
      `${at}taken fetchSchemaForTables`,
   ]);
   expect(sitesOf(writesCatalogSql, probe)).toEqual([
      `${at}listed catalog SQL`,
   ]);
});
