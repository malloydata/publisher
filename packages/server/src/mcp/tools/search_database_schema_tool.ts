// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { McpServer } from "@modelcontextprotocol/server";
import { getDialect } from "@malloydata/malloy";
import { z } from "zod/v3";
import type { ConnectionController } from "../../controller/connection.controller";
import type { EnvironmentCatalog } from "../../service/server_root/environment_ports";
import { schemaEmbeddingEnabled } from "../../config";
import { getEmbeddingProvider } from "../../retrieval/llm/embedding_provider";
import { buildMalloyUri } from "../handler_utils";
import { registerGuardedTool } from "../register_tool";
import { jsonResource, jsonToolError } from "../tool_response";
import { logger } from "../../logger";
import {
   quotedIdentifier,
   stringLiteral,
} from "../../service/core/malloy_text";
import {
   capColumns,
   type RankingMode,
   type SchemaTableEntity,
} from "../../retrieval/index/schema_index";
import type { RetrievalService } from "../../retrieval/service";
import { parseEnvironmentName } from "../../service/core/identity";
import {
   BadRequestError,
   isRaisedRefusal,
   TableNotFoundError,
} from "../../errors";
import type {
   QuerySlotHandle,
   QuerySlots,
} from "../../service/query/query_concurrency";
import { withoutCatalogSuggestions } from "../../service/connections/managed_catalog_scope";
import type { components } from "../../api";

type ApiTable = components["schemas"]["Table"];

/** Tables returned when the caller does not ask for a specific number. */
const DEFAULT_LIMIT = 20;
const MAX_LIMIT = 100;

/**
 * Columns included per table when listing or searching a schema. A wide fact
 * table would otherwise dominate the response. Ask for a single `tableName` to
 * get all of its columns.
 */
const MAX_COLUMNS_PER_TABLE = 80;

/**
 * Length cap on the identifier-ish string arguments. They are echoed into
 * warning and error prose an agent reads as server-authored, so an unbounded
 * argument is an unbounded injection surface.
 */
const MAX_ARG_CHARS = 256;

const searchDatabaseSchemaShape = {
   environmentName: z
      .string()
      .max(MAX_ARG_CHARS)
      .optional()
      .describe(
         "Environment to look in. Omit to list the environments and their connections.",
      ),
   connectionName: z
      .string()
      .max(MAX_ARG_CHARS)
      .optional()
      .describe(
         "Connection to introspect. Omit to list the connections in the environment.",
      ),
   packageName: z
      .string()
      .max(MAX_ARG_CHARS)
      .optional()
      .describe(
         'Required for the per-package "duckdb" sandbox connection, which exists once per package. On a managed database a package extracts into, it scopes the read to that package: its declared extract targets are left out, and reading one is refused.',
      ),
   schemaName: z
      .string()
      .max(MAX_ARG_CHARS)
      .optional()
      .describe(
         'Schema (or dataset/database) to list tables from. Omit to list the connection\'s schemas and use one of those names verbatim: DuckDB qualifies them as "catalog.schema" (for example "memory.main"), so a bare "main" is rejected.',
      ),
   tableName: z
      .string()
      .max(MAX_ARG_CHARS)
      .optional()
      .describe(
         "A single table to return in full, with every column. Requires schemaName.",
      ),
   searchQuery: z
      .string()
      .max(500)
      .optional()
      .describe(
         'Plain-English description of the data you are looking for, e.g. "customer orders and shipping addresses". Requires schemaName. Omit to list the schema\'s tables in order.',
      ),
   limit: z
      .number()
      .int()
      .positive()
      .max(MAX_LIMIT)
      .optional()
      .describe(`Maximum tables to return. Default ${DEFAULT_LIMIT}.`),
   offset: z
      .number()
      .int()
      .min(0)
      .optional()
      .describe(
         "Tables to skip, for paging a long table listing. Pass back the nextOffset from a previous response. Ignored when searchQuery is set, because ranked results cannot be paged.",
      ),
};
type SearchDatabaseSchemaParams = z.infer<
   z.ZodObject<typeof searchDatabaseSchemaShape>
>;

/**
 * The ready-to-paste `source:` line for a table. `resource` keeps its
 * qualification exactly as introspection produced it; only quoting is added.
 */
export function malloySourceSnippet(
   connectionName: string,
   resource: string,
   tableName: string,
): string {
   const alias = quotedIdentifier(tableName);
   const connection = quotedIdentifier(connectionName);
   return `source: ${alias} is ${connection}.table(${stringLiteral(resource)}) extend { }`;
}

/** How a connection's listing writes a table's path ({@link ConnectionController.listedTablePathShape}). */
export interface TablePathShape {
   dialectName: string;
   /** Identifiers in a listed path; undefined when the listing is not known. */
   depth: number | undefined;
}

/**
 * A listed table's identifiers. When the path has as many dot-separated
 * parts as the listing writes identifiers, each part is one. When it has
 * more, a name holds a dot, and the table is everything after the schema,
 * read only when `schemaName` starts at exactly one segment boundary with as
 * many parts before it as the listing puts there. Undefined otherwise, and
 * for a schema name of more than two parts: then the boundaries are not
 * known.
 */
function identifierSegments(
   resource: string,
   schemaName: string,
   depth: number | undefined,
): string[] | undefined {
   // A listing names a schema as at most `<catalog>.<schema>`, so a schema
   // name of more parts holds a dot in a name (DuckDB `memory.my.schema`),
   // and where it splits is not known.
   if (schemaName.split(".").length > 2) return undefined;
   const parts = resource.split(".");
   if (depth !== undefined && parts.length === depth) return parts;
   if (depth !== undefined && parts.length < depth) return undefined;
   if (!schemaName) return undefined;
   const marker = `${schemaName}.`;
   const starts: number[] = [];
   for (let at = 0; at < resource.length; at++) {
      if (
         (at === 0 || resource[at - 1] === ".") &&
         resource.startsWith(marker, at)
      ) {
         starts.push(at);
      }
   }
   if (starts.length !== 1) return undefined;
   const [at] = starts;
   const table = resource.slice(at + marker.length);
   if (!table) return undefined;
   const catalog = at > 0 ? resource.slice(0, at - 1).split(".") : [];
   const schema = schemaName.split(".");
   if (depth !== undefined && catalog.length + schema.length + 1 !== depth) {
      return undefined;
   }
   return [...catalog, ...schema, table];
}

/**
 * The table path to paste into `table('...')` on a connection whose listing
 * has `shape`, or undefined when there is none. A file path (it holds a
 * `/`) is taken as written when the dialect accepts it, or not at all. A
 * path of identifiers is written as it was listed when every segment is a
 * bare identifier of the dialect, and otherwise with each segment quoted:
 * DuckDB also accepts a file path without a `/` (`main.my-table`), which it
 * then cannot read as a table. Either form needs the segments' boundaries
 * (a table name may hold a dot), so a path whose boundaries are not known
 * gets none. A bare data-file name (`orders.parquet`) gets none, since
 * DuckDB reads it as schema `orders`, table `parquet`.
 */
export function pasteableTablePath(
   resource: string,
   schemaName: string,
   shape: TablePathShape,
): string | undefined {
   if (!resource) return undefined;
   try {
      const dialect = getDialect(shape.dialectName);
      if (resource.includes("/")) {
         return dialect.sqlValidateTableName(resource).ok
            ? resource
            : undefined;
      }
      if (DATA_FILE_EXTENSION.test(resource)) return undefined;
      const bare = (segment: string, index: number) =>
         dialect.tablePathBareIdentRegex.exec(segment)?.[0] === segment &&
         // MySQL takes a digit-led name bare, but not as a path's first
         // segment, where `2024e10` reads as a number.
         (index > 0 || !/^[0-9]/.test(segment)) &&
         // BigQuery takes a dash bare only in a path's first segment (a
         // project); `proj.ds.my-table` must quote the table.
         (index === 0 || !segment.includes("-"));
      const segments = identifierSegments(resource, schemaName, shape.depth);
      if (!segments) return undefined;
      if (segments.every(bare)) {
         return dialect.sqlValidateTableName(resource).ok
            ? resource
            : undefined;
      }
      // Snowflake reads an unquoted name as upper case, and its listing
      // reads the database it was given unquoted (`mydb` is `MYDB`). Quoted,
      // a bare segment that is not upper case may name another object.
      if (
         shape.dialectName === "snowflake" &&
         segments.some(
            (segment, index) =>
               bare(segment, index) && segment !== segment.toUpperCase(),
         )
      ) {
         return undefined;
      }
      const path = segments
         .map((segment) => dialect.sqlQuoteIdentifier(segment))
         .join(".");
      return dialect.sqlValidateTableName(path).ok ? path : undefined;
   } catch {
      // An unknown dialect, or a segment the dialect cannot quote.
      return undefined;
   }
}

/**
 * The path this table's `malloySource` reads, or undefined when it gets
 * none. Shared by the field and the warning explaining its absence, so the
 * two cannot disagree.
 */
export function sourcePathOf(
   entity: { tableName: string; schemaName: string; resource: string },
   shape: TablePathShape,
): string | undefined {
   return entity.tableName
      ? pasteableTablePath(entity.resource, entity.schemaName, shape)
      : undefined;
}

/** Data-file suffixes DuckDB addresses directly, as whole file paths. */
const DATA_FILE_EXTENSION = /\.(parquet|csv|tsv|json|jsonl|ndjson|xlsx)$/i;

/**
 * The human-facing name of a table: the last segment of a dotted path
 * (`sales.orders` -> `orders`), or the file name without extension for a
 * DuckDB file path, where splitting on the last dot would yield the extension.
 */
export function bareTableName(resource: string): string {
   const lastSlash = resource.lastIndexOf("/");
   if (lastSlash >= 0) {
      return resource.slice(lastSlash + 1).replace(DATA_FILE_EXTENSION, "");
   }
   if (DATA_FILE_EXTENSION.test(resource)) {
      return resource.replace(DATA_FILE_EXTENSION, "");
   }
   return resource.slice(resource.lastIndexOf(".") + 1);
}

/** The per-package DuckDB sandbox's reserved name. */
const SANDBOX_CONNECTION = "duckdb";

interface ResponseConnection {
   name: string;
   type: string;
   /** Present only on the per-package sandbox, which needs a packageName. */
   scope?: "package";
   packages?: string[];
}

/**
 * The connections an agent can introspect in this environment: the configured
 * ones, plus the per-package `duckdb` sandbox (synthesized on demand, so in no
 * listing) with the packages it can be used against.
 *
 * Projected to name and type: an ApiConnection carries credentials
 * (service-account JSON, passwords) that must never reach a response.
 */
async function listConnectionsFor(environment: {
   listApiConnections: () => { name?: string; type?: string }[];
   listPackages: () => Promise<{ name?: string }[]>;
}): Promise<ResponseConnection[]> {
   const connections: ResponseConnection[] = environment
      .listApiConnections()
      .map((c) => ({ name: c.name ?? "", type: c.type ?? "" }));

   let packages: string[] = [];
   try {
      packages = (await environment.listPackages())
         .map((p) => p.name)
         .filter((n): n is string => Boolean(n));
   } catch {
      // A package listing failure must not hide the environment's real
      // connections; the sandbox entry is simply omitted.
      packages = [];
   }
   if (packages.length > 0) {
      connections.push({
         name: SANDBOX_CONNECTION,
         type: "duckdb",
         scope: "package",
         packages,
      });
   }
   return connections;
}

interface ResponseTable {
   connectionName: string;
   schemaName: string;
   tableName: string;
   tablePath: string;
   malloySource?: string;
   columns: {
      name: string;
      type?: string;
      nativeType?: string;
      collation?: string | null;
   }[];
   columnCount: number;
   score?: number;
   defaultCollation?: string | null;
   collationUnsupported?: string;
}

function toResponseTable(
   entity: SchemaTableEntity,
   shape: TablePathShape,
   options: { maxColumns: number; score?: number },
): ResponseTable {
   const sourcePath = sourcePathOf(entity, shape);
   return {
      connectionName: entity.connectionName,
      schemaName: entity.schemaName,
      tableName: entity.tableName,
      tablePath: entity.resource,
      ...(sourcePath !== undefined
         ? {
              malloySource: malloySourceSnippet(
                 entity.connectionName,
                 sourcePath,
                 entity.tableName,
              ),
           }
         : {}),
      columns: capColumns(entity.columns, options.maxColumns),
      columnCount: entity.columns.length,
      ...(options.score !== undefined ? { score: options.score } : {}),
   };
}

const SEARCH_DATABASE_SCHEMA_DESCRIPTION = `Find the tables in a database connection, by plain-English description. Use it to model a database, or to check schema, table and column names. To search an existing model, use get_context.

## Drill down, one level at a time
Supply what you know, omit the rest. No arguments lists the environments and their connections; + connectionName lists its schemas; + schemaName lists its tables (up to ${MAX_COLUMNS_PER_TABLE} columns each; add searchQuery to rank them); + tableName returns that one table with every column (its nativeType and collation too) and its stats (rows, bytes).

## Contract rules
- Use connectionName, tablePath and column names exactly as returned.
- A connection with scope "package" (the "duckdb" sandbox) is per package: pass packageName too, from those it lists.\n- Schemas marked isHidden are system schemas; your tables are in the others.
- malloySource is the ready-to-use \`source:\` line; its identifiers are already quoted, so paste it as-is.
- Metadata only: no row value is returned. rowCountBand marks an estimated row count; status "unsupported" gives a reason. For a column's values, run execute_query against a model using this connection: \`run: c.table('s.t') -> { group_by: col }\`.
- No tables for a searchQuery means nothing matched, not an empty schema. Broaden it, or list without one.
- An empty schema may still hold data: DuckDB over CSV or Parquet addresses files by path, registering none.
- Read warnings: they name anything omitted or ignored.

## Response
JSON: tables (connectionName, schemaName, tableName, tablePath, malloySource, columns (a record's members follow it as delivery.city), columnCount, and score on a search), plus totalAvailable and returned. A search adds matched and retrieval; a listing adds nextOffset when more remain, to pass back as offset.

## Worked example
Start with no arguments and follow what it names. For connection "warehouse", schema "sales":
{ "environmentName": "examples", "connectionName": "warehouse", "schemaName": "sales", "searchQuery": "customer orders" }
Then paste that table's malloySource verbatim, e.g. source: \`orders\` is \`warehouse\`.table('sales.orders') extend { }`;

/**
 * Registers search_database_schema: natural-language search over a
 * configured connection's schema.
 *
 * Ranking is lexical (lunr/BM25) unless both EMBEDDING_API_KEY and
 * EMBEDDING_INDEX_CONNECTION_SCHEMA are set, because embedding sends table and
 * column names to a third party (see config.schemaEmbeddingEnabled).
 */
export function registerSearchDatabaseSchemaTool(
   mcpServer: McpServer,
   environmentStore: EnvironmentCatalog,
   connectionController: ConnectionController,
   retrieval: RetrievalService,
   querySlots?: QuerySlots,
): void {
   const deps: TierDeps = {
      environmentStore,
      connectionController,
      retrieval,
      ...(querySlots ? { querySlots } : {}),
   };

   registerGuardedTool(mcpServer, {
      name: "search_database_schema",
      description: SEARCH_DATABASE_SCHEMA_DESCRIPTION,
      inputSchema: searchDatabaseSchemaShape,
      op: "searchDatabaseSchema",
      failed: "search failed",
      uri: ({ environmentName, packageName }) =>
         buildMalloyUri(
            { environment: environmentName, package: packageName },
            "search-database-schema",
         ),
      identifier: ({ environmentName, connectionName, schemaName }) =>
         [environmentName, connectionName, schemaName]
            .filter(Boolean)
            .join("/"),
      logFields: ({ environmentName, connectionName, schemaName }) => ({
         environmentName,
         connectionName,
         schemaName,
      }),
      errorPayload: { tables: [] },
      run: async (params: SearchDatabaseSchemaParams, uri) => {
         const {
            environmentName,
            connectionName,
            packageName,
            schemaName,
            tableName,
            searchQuery,
            limit,
            offset,
         } = params;

         logger.debug("[MCP Tool searchDatabaseSchema] Searching schema", {
            environmentName,
            connectionName,
            packageName,
            schemaName,
            tableName,
            searchQuery,
            limit,
            offset,
         });

         const tier = resolveTier(params);
         const warnings = ignoredArgsWarning(
            params,
            tier.tier,
            await isManagedDatabase(deps.environmentStore, params),
         );
         switch (tier.tier) {
            case "environments":
               return await listEnvironmentsTier(deps, uri, warnings);
            case "connections":
               return await listConnectionsTier(deps, uri, tier, warnings);
            case "schemas":
               return await listSchemasTier(
                  deps,
                  uri,
                  tier,
                  packageName,
                  warnings,
               );
            case "table":
               return await describeTableTier(
                  deps,
                  uri,
                  tier,
                  packageName,
                  warnings,
               );
            case "tables":
               return await listTablesTier(deps, uri, tier, params, warnings);
         }
      },
   });
}

/** What the tiers that reach a store or a warehouse need. */
interface TierDeps {
   environmentStore: EnvironmentCatalog;
   connectionController: ConnectionController;
   /** Ranks a schema's tables, through the process's schema caches. */
   retrieval: RetrievalService;
   /** The query slots a table tier's metadata reads hold. */
   querySlots?: QuerySlots;
}

/**
 * Which level of the drill-down a call reaches. Each tier is reached by the
 * first argument that is MISSING, so the arguments a tier needs are known to be
 * present once it is chosen.
 */
type Tier =
   | { tier: "environments" }
   | { tier: "connections"; environmentName: string }
   | { tier: "schemas"; environmentName: string; connectionName: string }
   | {
        tier: "table";
        environmentName: string;
        connectionName: string;
        schemaName: string;
        tableName: string;
     }
   | {
        tier: "tables";
        environmentName: string;
        connectionName: string;
        schemaName: string;
     };

function resolveTier(params: SearchDatabaseSchemaParams): Tier {
   const { environmentName, connectionName, schemaName, tableName } = params;
   if (!environmentName) return { tier: "environments" };
   if (!connectionName) return { tier: "connections", environmentName };
   if (!schemaName) {
      return { tier: "schemas", environmentName, connectionName };
   }
   // Tier 5 (one named table) is checked before tier 4 and wins over it.
   if (tableName) {
      return {
         tier: "table",
         environmentName,
         connectionName,
         schemaName,
         tableName,
      };
   }
   return { tier: "tables", environmentName, connectionName, schemaName };
}

/**
 * The warning naming the arguments the reached tier does not read, or [].
 * Without it, tableName without schemaName silently returns the schema list
 * and reads as "the table is not there".
 */
function ignoredArgsWarning(
   params: SearchDatabaseSchemaParams,
   tier: Tier["tier"],
   managedDatabase = false,
): string[] {
   const {
      connectionName,
      packageName,
      schemaName,
      tableName,
      searchQuery,
      limit,
      offset,
   } = params;
   const ignored: string[] = [];
   const noteIgnored = (entries: readonly (readonly [string, unknown])[]) => {
      for (const [name, value] of entries) {
         // Deduped: two rules can name the same argument (e.g. packageName
         // via the tier rule and the sandbox rule below).
         if (value !== undefined && value !== "" && !ignored.includes(name)) {
            ignored.push(name);
         }
      }
   };
   // Paging arguments only mean something on a table listing, so they
   // are ignored by every other tier and by a ranked search.
   const pagingArgs = [
      ["limit", limit],
      ["offset", offset],
   ] as const;
   switch (tier) {
      case "environments":
         noteIgnored([
            ["connectionName", connectionName],
            ["packageName", packageName],
            ["schemaName", schemaName],
            ["tableName", tableName],
            ["searchQuery", searchQuery],
            ...pagingArgs,
         ]);
         break;
      case "connections":
         noteIgnored([
            ["packageName", packageName],
            ["schemaName", schemaName],
            ["tableName", tableName],
            ["searchQuery", searchQuery],
            ...pagingArgs,
         ]);
         break;
      case "schemas":
         noteIgnored([
            ["tableName", tableName],
            ["searchQuery", searchQuery],
            ...pagingArgs,
         ]);
         break;
      case "table":
         // Tier 5 wins over tier 4; say so rather than dropping the rest.
         noteIgnored([["searchQuery", searchQuery], ...pagingArgs]);
         break;
      case "tables":
         // Ranked results cannot be paged; unwarned, an agent paging them
         // gets the same top hits forever.
         if (searchQuery !== undefined) noteIgnored([["offset", offset]]);
         break;
   }
   // packageName selects the per-package sandbox, and scopes a managed
   // database to the package's extracts (extracts/extract_route_policy.ts);
   // on any other connection the controller drops it.
   if (
      connectionName &&
      connectionName !== SANDBOX_CONNECTION &&
      !managedDatabase
   ) {
      noteIgnored([["packageName", packageName]]);
   }
   return ignored.length > 0
      ? [
           `Ignored ${ignored.join(", ")}. Each level needs the one above it: environmentName, then connectionName (with packageName for the per-package "duckdb" sandbox), then schemaName, then either tableName or searchQuery. limit and offset apply only to a plain table listing, and offset does nothing on a ranked search because ranked results cannot be paged.`,
        ]
      : [];
}

/** Spread into a payload: `warnings` when there are any, nothing otherwise. */
function withWarnings(warnings: string[]): { warnings?: string[] } {
   return warnings.length > 0 ? { warnings } : {};
}

/**
 * Shed load before querying the warehouse, as getModelForQuery does for the
 * other MCP tools. Every warehouse-reaching tier calls this: introspection can
 * pull 100k rows, and the memory governor otherwise cannot see this traffic.
 */
/** Whether the call names a managed database, where packageName scopes the read; false when it cannot tell. */
async function isManagedDatabase(
   environmentStore: EnvironmentCatalog,
   { environmentName, connectionName }: SearchDatabaseSchemaParams,
): Promise<boolean> {
   if (!environmentName || !connectionName) return false;
   try {
      const environment = await environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      return environment.getApiConnection(connectionName).managed === true;
   } catch {
      return false;
   }
}

async function assertCanAdmit(
   environmentStore: EnvironmentCatalog,
   environmentName: string,
): Promise<void> {
   (
      await environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      )
   ).assertCanAdmitQuery();
}

/**
 * The warning for tables with no `malloySource`, or [] if all have one. Shared
 * by both table tiers so neither omits the field unexplained.
 */
function unpastableWarning(
   entities: SchemaTableEntity[],
   shape: TablePathShape,
): string[] {
   const n = entities.filter(
      (e) => sourcePathOf(e, shape) === undefined,
   ).length;
   if (n === 0) return [];
   return [
      `${n} table(s) have no name, or a path this connection's dialect does not accept even with each segment quoted, so malloySource is omitted for them rather than risk a line that does not compile. Build it from tablePath if you can address the table another way.`,
   ];
}

/** The not-found error for a named table, with a first suggestion that fits the case. */
function tableNotFound(
   uri: string,
   tier: Extract<Tier, { tier: "table" }>,
   listSuggestion: string,
) {
   return jsonToolError(
      uri,
      {
         message: `Table "${tier.tableName}" not found in schema "${tier.schemaName}" of connection "${tier.connectionName}".`,
         suggestions: [
            listSuggestion,
            "Check the table name's spelling and case; some warehouses are case-sensitive.",
         ],
      },
      { tables: [] },
   );
}

/**
 * Tier 1: no environment -> what environments exist, and what connections
 * each has, so an agent with no prior knowledge starts here.
 */
async function listEnvironmentsTier(
   { environmentStore }: TierDeps,
   uri: string,
   warnings: string[],
) {
   const environments = await environmentStore.listEnvironments();
   const results = await Promise.all(
      environments.map(async (env) => {
         const name = env.name ?? "";
         let connections: ResponseConnection[] = [];
         try {
            const environment = await environmentStore.getEnvironment(
               parseEnvironmentName(name),
               false,
            );
            connections = await listConnectionsFor(environment);
         } catch (error) {
            logger.debug(
               "[MCP Tool searchDatabaseSchema] Could not list connections",
               {
                  environmentName: name,
                  error: error instanceof Error ? error.message : String(error),
               },
            );
         }
         return { name, connections };
      }),
   );
   return jsonResource(uri, {
      environments: results,
      ...withWarnings(warnings),
   });
}

/** Tier 2: environment only -> its connections. */
async function listConnectionsTier(
   { environmentStore }: TierDeps,
   uri: string,
   { environmentName }: Extract<Tier, { tier: "connections" }>,
   warnings: string[],
) {
   const environment = await environmentStore.getEnvironment(
      parseEnvironmentName(environmentName),
      false,
   );
   const connections = await listConnectionsFor(environment);
   return jsonResource(uri, {
      environmentName,
      connections,
      ...withWarnings(warnings),
   });
}

/**
 * Tier 3: connection only -> its schemas. Shed load first: this queries the
 * warehouse too, and on DuckDB it can list cloud directories.
 */
async function listSchemasTier(
   { environmentStore, connectionController }: TierDeps,
   uri: string,
   { environmentName, connectionName }: Extract<Tier, { tier: "schemas" }>,
   packageName: string | undefined,
   warnings: string[],
) {
   await assertCanAdmit(environmentStore, environmentName);
   const schemas = await connectionController.listSchemas(
      environmentName,
      connectionName,
      packageName,
   );
   return jsonResource(uri, {
      environmentName,
      connectionName,
      schemas: schemas.map((s) => ({
         name: s.name ?? "",
         isDefault: s.isDefault ?? false,
         isHidden: s.isHidden ?? false,
      })),
      ...withWarnings(warnings),
   });
}

/**
 * Tier 5 (checked before 4): one named table, in full. The most expensive
 * tier, since it waives the column cap and can fan out one DESCRIBE per file
 * on the cloud branches.
 */
async function describeTableTier(
   deps: TierDeps,
   uri: string,
   tier: Extract<Tier, { tier: "table" }>,
   packageName: string | undefined,
   warnings: string[],
) {
   const { environmentStore, connectionController } = deps;
   const { environmentName, connectionName, schemaName, tableName } = tier;
   await assertCanAdmit(environmentStore, environmentName);
   // Resolved before the listing, so a connection that cannot be resolved
   // fails the call as the listing would, never after it succeeded.
   const shape = await connectionController.listedTablePathShape(
      environmentName,
      connectionName,
      schemaName,
      packageName,
   );
   const tables = await connectionController.listTables(
      environmentName,
      connectionName,
      schemaName,
      [tableName],
      packageName,
   );
   if (tables.length === 0) {
      return tableNotFound(
         uri,
         tier,
         `List the schema's tables by calling this tool with schemaName "${schemaName}" and no tableName.`,
      );
   }
   // Some branches (DuckDB cloud, Azure) ignore the tableNames filter and
   // list a whole directory; filter here, since this tier waives the column
   // cap on the assumption that one table was returned.
   const exact = tables.filter(
      (t) => bareTableName(t.resource ?? "") === tableName,
   );
   // Case-insensitive only when nothing matched exactly, so `Orders` and
   // `orders` side by side still resolve to the one asked for.
   const matching =
      exact.length > 0
         ? exact
         : tables.filter(
              (t) =>
                 bareTableName(t.resource ?? "").toLowerCase() ===
                 tableName.toLowerCase(),
           );
   if (matching.length === 0) {
      return tableNotFound(
         uri,
         tier,
         `This schema lists ${tables.length} table(s). Call this tool with schemaName "${schemaName}" and no tableName to see them.`,
      );
   }
   const entities = matching.map((t) =>
      toEntity(t, connectionName, schemaName),
   );
   const metadataWarnings: string[] = [];
   const described = [];
   // One after the other: one connection runs one statement at a time.
   for (const e of entities) {
      described.push(
         await describedTable(
            deps,
            tier,
            // No column cap: asking for one table is how you get all its columns.
            toResponseTable(e, shape, {
               maxColumns: Number.MAX_SAFE_INTEGER,
            }),
            packageName,
            metadataWarnings,
         ),
      );
   }
   return jsonResource(uri, {
      environmentName,
      connectionName,
      schemaName,
      tables: described,
      totalAvailable: entities.length,
      returned: entities.length,
      ...withWarnings([
         ...warnings,
         ...unreadMembersWarning(matching),
         ...unpastableWarning(entities, shape),
         ...metadataWarnings,
      ]),
   });
}

/**
 * One table, described in full: its columns with their native types and
 * collations and its default collation (a table read with
 * `include=collations`), and its stats, each read holding a query slot as
 * the HTTP routes do. Rows are never counted here: a DuckDB or MotherDuck
 * table answers DuckDB's row-group estimate, banded, and the stats route
 * counts on request. Each read
 * that fails is left out and named in `warnings`, by a caller-safe reason
 * only; the table's listed names and types still answer.
 */
async function describedTable(
   { connectionController, querySlots }: TierDeps,
   {
      environmentName,
      connectionName,
      schemaName,
   }: Extract<Tier, { tier: "table" }>,
   table: ResponseTable,
   packageName: string | undefined,
   warnings: string[],
): Promise<ResponseTable & { stats?: unknown }> {
   const withSlot = async <T>(
      label: string,
      read: () => Promise<T>,
   ): Promise<T | undefined> => {
      let slot: QuerySlotHandle | undefined;
      try {
         slot = querySlots?.tryAcquire("mcp:searchDatabaseSchema");
         return await read();
      } catch (error) {
         warnings.push(
            `The ${label} of ${table.tablePath} did not read: ${metadataFailure(error)}`,
         );
         return undefined;
      } finally {
         slot?.release();
      }
   };
   // One after the other: one connection runs one statement at a time.
   const read = await withSlot("columns' collations", () =>
      connectionController.getTable(
         environmentName,
         connectionName,
         schemaName,
         table.tablePath,
         packageName,
         undefined,
         { include: new Set(["collations"] as const) },
      ),
   );
   const stats = await withSlot("stats", () =>
      connectionController.getTableStats(
         environmentName,
         connectionName,
         schemaName,
         table.tablePath,
         packageName,
         undefined,
         { countRows: false },
      ),
   );
   return {
      ...(read ? withCollationsOf(table, read) : table),
      ...(stats !== undefined ? { stats } : {}),
   };
}

/**
 * `table` with a table read's collation fields: each listed column the read
 * names gains its `nativeType` and `collation`; the table gains
 * `defaultCollation` or `collationUnsupported`.
 */
function withCollationsOf(table: ResponseTable, read: ApiTable): ResponseTable {
   const readColumns = read.columns ?? [];
   return {
      ...table,
      columns: table.columns.map((c) => {
         const own = readColumns.find((r) => r.name === c.name);
         return own?.nativeType === undefined
            ? c
            : {
                 ...c,
                 nativeType: own.nativeType,
                 ...(own.collation !== undefined
                    ? { collation: own.collation }
                    : {}),
              };
      }),
      ...(read.collationUnsupported !== undefined
         ? { collationUnsupported: read.collationUnsupported }
         : read.defaultCollation !== undefined
           ? { defaultCollation: read.defaultCollation }
           : {}),
   };
}

/** Most characters of a failure's reason a warning carries. */
const MAX_FAILURE_CHARS = 160;

/**
 * Why a metadata read failed, in words a caller may see: the message of a
 * refusal or a not-found Publisher wrote, its first line, near-name
 * suggestions taken out and cut short; any other failure by its class only.
 */
export function metadataFailure(error: unknown): string {
   const callerSafe =
      error instanceof BadRequestError ||
      error instanceof TableNotFoundError ||
      isRaisedRefusal(error);
   if (!callerSafe) return "the catalog read failed";
   const firstLine = withoutCatalogSuggestions(error.message).split("\n")[0];
   return firstLine.length > MAX_FAILURE_CHARS
      ? `${firstLine.slice(0, MAX_FAILURE_CHARS)}…`
      : firstLine;
}

/** Tier 4: a schema's tables, listed or ranked. */
async function listTablesTier(
   { environmentStore, connectionController, retrieval }: TierDeps,
   uri: string,
   {
      environmentName,
      connectionName,
      schemaName,
   }: Extract<Tier, { tier: "tables" }>,
   params: SearchDatabaseSchemaParams,
   ignoredWarning: string[],
) {
   const { packageName, searchQuery, limit, offset } = params;
   const max = limit ?? DEFAULT_LIMIT;
   const skip = offset ?? 0;
   await assertCanAdmit(environmentStore, environmentName);
   // Resolved before the listing, so a connection that cannot be resolved
   // fails the call as the listing would, never after it succeeded.
   const shape = await connectionController.listedTablePathShape(
      environmentName,
      connectionName,
      schemaName,
      packageName,
   );
   const allTables = await connectionController.listTables(
      environmentName,
      connectionName,
      schemaName,
      undefined,
      packageName,
   );
   const entities = allTables.map((t) =>
      toEntity(t, connectionName, schemaName),
   );
   const warnings: string[] = [
      ...ignoredWarning,
      ...unreadMembersWarning(allTables),
   ];

   // An empty schema is not necessarily an empty database: DuckDB over data
   // files addresses them by path, registering none. Say so.
   if (entities.length === 0) {
      warnings.push(
         `No tables are registered in schema "${schemaName}". If this connection reads data files directly (DuckDB over CSV or Parquet), those files are not listed in a schema; reference them by path instead, for example ${connectionName}.table('data/orders.parquet'). Otherwise check the schema name against the schema list for this connection.`,
      );
   }

   let page: { entity: SchemaTableEntity; score?: number }[];
   let ranking: RankingMode | undefined;
   let nextOffset: number | undefined;
   let matched: number | undefined;

   if (searchQuery !== undefined) {
      const provider = resolveProvider();
      const ranked = await retrieval.rankSchemaTables({
         tables: entities,
         query: searchQuery,
         limit: max,
         provider,
         // packageName is in the key only for the per-package sandbox, the
         // one connection where it changes what is introspected. Elsewhere it
         // would let a caller mint unlimited keys, each a full re-embed.
         cacheKey: [
            environmentName,
            connectionName === SANDBOX_CONNECTION ? (packageName ?? "") : "",
            connectionName,
            schemaName,
         ].join("\x00"),
      });
      // An empty query ran no ranking, so no mode is reported.
      ranking = ranked.emptyQuery ? undefined : ranked.ranking;
      matched = ranked.emptyQuery ? undefined : ranked.matched;
      page = ranked.hits.map((hit) => ({
         entity: hit,
         score: hit.score,
      }));
      if (ranked.emptyQuery) {
         // Not "nothing matched": nothing was asked.
         warnings.push(
            `searchQuery carried no searchable content, so no ranking was run. Provide words to search for, or omit searchQuery to list the schema's tables.`,
         );
      } else if (ranked.hits.length === 0 && entities.length > 0) {
         warnings.push(
            `No table in "${schemaName}" matched "${searchQuery}". List the schema without a searchQuery to see everything in it.`,
         );
      }
      // Ranked results cannot be paged, so a cut must be stated
      // (totalAvailable counts the whole schema, not the matches).
      if (ranked.matched > page.length) {
         // Worded per mode: a lexical match count is an OR over terms and
         // routinely the whole schema, so narrowing is the useful advice.
         warnings.push(
            ranked.ranking === "lexical"
               ? `${ranked.matched} tables share at least one term with "${searchQuery}"; the top ${page.length} by relevance are shown. Term-matching counts loosely, so a large number here is normal and does not mean that many tables are relevant. Ranked results cannot be paged: make searchQuery more specific, or raise limit (max ${MAX_LIMIT}) if you want more of this ranking.`
               : `${ranked.matched} tables scored above the relevance floor for "${searchQuery}"; the top ${page.length} are shown. Ranked results cannot be paged: make searchQuery more specific, or raise limit (max ${MAX_LIMIT}).`,
         );
      }
   } else {
      page = entities.slice(skip, skip + max).map((entity) => ({ entity }));
      if (skip + max < entities.length) {
         nextOffset = skip + max;
         warnings.push(
            `Showing ${page.length} of ${entities.length} tables. Pass offset ${nextOffset} for the next page, or add a searchQuery to narrow.`,
         );
      } else if (page.length === 0 && entities.length > 0) {
         // Distinguishes "paged past the end" from "empty schema".
         warnings.push(
            `offset ${skip} is past the end of this schema, which has ${entities.length} tables. Use an offset below ${entities.length}, or omit it to start from the beginning.`,
         );
      }
   }

   warnings.push(
      ...unpastableWarning(
         page.map(({ entity }) => entity),
         shape,
      ),
   );

   const capped = page.filter(
      ({ entity }) => entity.columns.length > MAX_COLUMNS_PER_TABLE,
   ).length;
   if (capped > 0) {
      warnings.push(
         `${capped} table(s) have more than ${MAX_COLUMNS_PER_TABLE} columns; ${MAX_COLUMNS_PER_TABLE} are shown, the table's own columns before record members such as delivery.city. Pass tableName to see all columns of one table.`,
      );
   }

   return jsonResource(uri, {
      environmentName,
      connectionName,
      schemaName,
      tables: page.map(({ entity, score }) =>
         toResponseTable(entity, shape, {
            maxColumns: MAX_COLUMNS_PER_TABLE,
            score,
         }),
      ),
      totalAvailable: entities.length,
      returned: page.length,
      ...(matched !== undefined ? { matched } : {}),
      ...(nextOffset !== undefined ? { nextOffset } : {}),
      ...(ranking ? { retrieval: ranking } : {}),
      ...withWarnings(warnings),
   });
}

/**
 * The embedding provider to rank with, or null to stay lexical (unless both
 * switches are set). Both lookups sit inside the try because both throw on a
 * malformed value, which must degrade to lexical ranking, not an error.
 */
function resolveProvider() {
   try {
      if (!schemaEmbeddingEnabled()) return null;
      return getEmbeddingProvider();
   } catch (error) {
      logger.warn(
         "[MCP Tool searchDatabaseSchema] Embedding config invalid; ranking lexically",
         { error: error instanceof Error ? error.message : String(error) },
      );
      return null;
   }
}

/**
 * Says how many tables have record columns whose members this listing could
 * not read (`membersUnread`), so a member name that matches nothing is not
 * taken to mean the table lacks it.
 */
function unreadMembersWarning(tables: { membersUnread?: boolean }[]): string[] {
   const unread = tables.filter((t) => t.membersUnread).length;
   return unread > 0
      ? [
           `${unread} table(s) have record columns whose members could not be read this time, so their columns list only the top-level ones and a member name such as delivery.city may not match. Calling again may read them.`,
        ]
      : [];
}

/** Map an introspected ApiTable onto the entity the ranking layer indexes. */
function toEntity(
   table: { resource?: string; columns?: { name?: string; type?: string }[] },
   connectionName: string,
   schemaName: string,
): SchemaTableEntity {
   const resource = table.resource ?? "";
   return {
      connectionName,
      schemaName,
      tableName: bareTableName(resource),
      resource,
      columns: (table.columns ?? []).map((c) => ({
         name: c.name ?? "",
         ...(c.type ? { type: c.type } : {}),
      })),
   };
}
