// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { SingleConnectionRuntime } from "@malloydata/malloy";

// Tiers 3, 4 and 5 go through ConnectionController, so they were never driven
// through the handler at all: the tier-5 defect (returning a DIFFERENT table as
// a success) and the missing load-shedding both got through review green
// because nothing exercised these paths.
const controllerCalls: string[] = [];
let schemasResult: unknown[] = [];
let tablesResult: unknown[] = [];
/** The dialect the controller resolves every connection to. */
const dialectResult = "standardsql";
const fakeController = {
   async listedTablePathShape(_env: string, _conn: string, schemaName: string) {
      return {
         dialectName: dialectResult,
         depth: schemaName.split(".").length + 1,
      };
   },
   async listSchemas() {
      controllerCalls.push("listSchemas");
      return schemasResult;
   },
   async listTables() {
      controllerCalls.push("listTables");
      return tablesResult;
   },
   async getTable(...args: unknown[]) {
      controllerCalls.push("getTable");
      metadataArgs.push(args);
      if (metadataResult instanceof Error) throw metadataResult;
      return metadataResult;
   },
   async getTableStats(...args: unknown[]) {
      controllerCalls.push("getTableStats");
      statsArgs.push(args);
      return statsResult;
   },
} as unknown as ConnectionController;
const metadataArgs: unknown[][] = [];
const statsArgs: unknown[][] = [];
let metadataResult: unknown = {
   resource: "sales.customers",
   source: "{}",
   method: "catalog",
   asOf: "2026-11-28T00:00:00.000Z",
   columns: [
      { name: "x", type: "int", nativeType: "integer", collation: null },
   ],
   defaultCollation: "binary",
};
const statsResult = {
   status: "answered",
   resource: "sales.customers",
   method: "catalog",
   asOf: "2026-11-28T00:00:00.000Z",
   rowCount: 12,
   rowCountBand: { low: 10, high: 12 },
   bytes: 8192,
   lastModified: null,
};
import {
   type ConnectionController,
   listedPathDepth,
} from "../../controller/connection.controller";
import type { EnvironmentStore } from "../../service/server_root/environment_store";
import {
   ConnectionError,
   ConnectionPoolExhaustedError,
   DuckDBInstanceReplacingError,
   EnvironmentNotFoundError,
} from "../../errors";
import {
   bareTableName,
   malloySourceSnippet,
   metadataFailure,
   pasteableTablePath,
   registerSearchDatabaseSchemaTool,
   sourcePathOf,
} from "./search_database_schema_tool";
import { testRetrieval } from "../../test_helpers/test_retrieval";
import type { QuerySlots } from "../../service/query/query_concurrency";

type Handler = (params: Record<string, unknown>) => Promise<{
   isError?: boolean;
   content: Array<{ resource: { text: string } }>;
}>;

function captureHandler(
   store: Partial<EnvironmentStore>,
   querySlots?: QuerySlots,
): Handler {
   let handler: Handler | undefined;
   const fakeServer = {
      registerTool: (_name: string, _config: unknown, h: Handler) => {
         handler = h;
      },
   };
   registerSearchDatabaseSchemaTool(
      fakeServer as never,
      store as EnvironmentStore,
      fakeController,
      testRetrieval(store as EnvironmentStore),
      querySlots,
   );
   if (!handler) throw new Error("handler was not registered");
   return handler;
}

function parse(result: { content: Array<{ resource: { text: string } }> }) {
   return JSON.parse(result.content[0].resource.text);
}

/**
 * A connection as the config actually holds it: secrets included. The tool must
 * project this down to name and type, so the spec passes the dangerous shape
 * rather than a convenient one.
 */
const SECRET = "-----BEGIN PRIVATE KEY-----AAAABBBBCCCC";
const CONNECTIONS = [
   {
      name: "warehouse",
      type: "bigquery",
      bigqueryConnection: {
         defaultProjectId: "proj",
         serviceAccountKeyJson: `{"private_key":"${SECRET}"}`,
      },
   },
   {
      name: "analytics",
      type: "postgres",
      postgresConnection: {
         host: "db.internal",
         password: "hunter2-should-never-appear",
      },
   },
];

function storeWithConnections(
   packages: { name: string }[] = [],
): Partial<EnvironmentStore> {
   return {
      listEnvironments: async () => [{ name: "examples" }] as never,
      getEnvironment: async () =>
         ({
            listApiConnections: () => CONNECTIONS,
            listPackages: async () => packages,
         }) as never,
   };
}

describe("malloySourceSnippet", () => {
   it("builds a source line from the connection and the qualified path", () => {
      // Identifiers are ALWAYS quoted: a table named `table` or `source` is a
      // Malloy reserved word, and a bare alias there does not compile.
      expect(malloySourceSnippet("duckdb", "main.orders", "orders")).toBe(
         "source: `orders` is `duckdb`.table('main.orders') extend { }",
      );
   });

   it("keeps a three-part path verbatim rather than re-deriving it", () => {
      expect(
         malloySourceSnippet("snow", "DB.PUBLIC.ORDERS", "ORDERS"),
      ).toContain("table('DB.PUBLIC.ORDERS')");
   });

   it("backticks a table name that is not a bare identifier", () => {
      expect(
         malloySourceSnippet("c", "s.order items", "order items"),
      ).toContain("source: `order items` is");
   });

   it("backticks a connection name that is not a bare identifier", () => {
      expect(malloySourceSnippet("my-conn", "s.t", "t")).toContain(
         "is `my-conn`.table(",
      );
   });

   // CodeQL caught this class: escaping the delimiter but not the escape
   // character itself. A name ending in a backslash would consume the closing
   // backtick and swallow the rest of the line.
   it("escapes backslashes in a quoted identifier, not just backticks", () => {
      const snippet = malloySourceSnippet("c", "s.t", "odd\\name");
      expect(snippet).toContain("source: `odd\\\\name` is");
      // The identifier must terminate: exactly one unescaped closing backtick.
      expect(snippet).toContain("` is `c`.table(");
   });

   it("escapes a backtick inside an identifier", () => {
      expect(malloySourceSnippet("c", "s.t", "we`ird")).toContain(
         "source: `we\\`ird` is",
      );
   });

   // Malloy escapes string literals with a backslash, NOT by doubling the
   // quote as SQL does, so a warehouse path with an apostrophe needs \'.
   it("escapes quotes and backslashes in the table path", () => {
      expect(
         malloySourceSnippet(
            "c",
            "s3://bucket/o'brien/orders.parquet",
            "orders",
         ),
      ).toContain("table('s3://bucket/o\\'brien/orders.parquet')");
      expect(malloySourceSnippet("c", "a\\b", "t")).toContain(
         "table('a\\\\b')",
      );
   });
});

describe("bareTableName", () => {
   it("takes the last segment of a dotted path", () => {
      expect(bareTableName("sales.orders")).toBe("orders");
      expect(bareTableName("memory.main.orders")).toBe("orders");
   });

   it("names a file-path table after the file, not its extension", () => {
      expect(bareTableName("s3://bucket/data/customers.parquet")).toBe(
         "customers",
      );
      expect(bareTableName("data/regions.csv")).toBe("regions");
   });

   it("strips a data-file extension with no directory part", () => {
      expect(bareTableName("customers.parquet")).toBe("customers");
   });

   it("leaves an unqualified name alone", () => {
      expect(bareTableName("orders")).toBe("orders");
   });
});

describe("search_database_schema tiers", () => {
   it("lists environments with their connections when given no arguments", async () => {
      const handler = captureHandler(storeWithConnections());
      const payload = parse(await handler({}));
      expect(payload.environments).toHaveLength(1);
      expect(payload.environments[0].name).toBe("examples");
      expect(payload.environments[0].connections).toEqual([
         { name: "warehouse", type: "bigquery" },
         { name: "analytics", type: "postgres" },
      ]);
   });

   it("lists an environment's connections when given only the environment", async () => {
      const handler = captureHandler(storeWithConnections());
      const payload = parse(await handler({ environmentName: "examples" }));
      expect(payload.environmentName).toBe("examples");
      expect(payload.connections).toEqual([
         { name: "warehouse", type: "bigquery" },
         { name: "analytics", type: "postgres" },
      ]);
   });

   // The credential-leak rule in CLAUDE.md, pinned as a test rather than a
   // convention: an ApiConnection carries service-account JSON and passwords,
   // and this tool is the newest thing that touches one.
   it("never emits connection credentials in any tier", async () => {
      const handler = captureHandler(storeWithConnections());
      for (const params of [{}, { environmentName: "examples" }]) {
         const raw = JSON.stringify(await handler(params));
         expect(raw).not.toContain(SECRET);
         expect(raw).not.toContain("hunter2-should-never-appear");
         expect(raw).not.toContain("serviceAccountKeyJson");
         expect(raw).not.toContain("password");
         expect(raw).not.toContain("db.internal");
      }
   });

   // The per-package "duckdb" sandbox is synthesized on demand by
   // ConnectionController and appears in no config listing. Without this the
   // drill-down reports "no connections" on the setup the bundled examples
   // ship with, which is the first thing a new user runs.
   it("advertises the per-package duckdb sandbox when the environment has packages", async () => {
      const handler = captureHandler(
         storeWithConnections([
            { name: "storefront" },
            { name: "html-data-app" },
         ]),
      );
      const payload = parse(await handler({ environmentName: "examples" }));
      const sandbox = payload.connections.find(
         (c: { name: string }) => c.name === "duckdb",
      );
      expect(sandbox).toEqual({
         name: "duckdb",
         type: "duckdb",
         scope: "package",
         packages: ["storefront", "html-data-app"],
      });
   });

   it("omits the sandbox connection when the environment has no packages", async () => {
      const handler = captureHandler(storeWithConnections([]));
      const payload = parse(await handler({ environmentName: "examples" }));
      expect(
         payload.connections.some((c: { name: string }) => c.name === "duckdb"),
      ).toBe(false);
   });

   it("still lists an environment whose connections cannot be read", async () => {
      const handler = captureHandler({
         listEnvironments: async () => [{ name: "broken" }] as never,
         getEnvironment: async () => {
            throw new Error("environment failed to load");
         },
      });
      const payload = parse(await handler({}));
      expect(payload.environments).toEqual([
         { name: "broken", connections: [] },
      ]);
   });

   it("returns a tool error when the environment lookup fails for another reason", async () => {
      const handler = captureHandler({
         getEnvironment: async () => {
            throw new Error("storage unavailable");
         },
      });
      const result = await handler({
         environmentName: "nope",
         connectionName: "c",
      });
      expect(result.isError).toBe(true);
      expect(parse(result).tables).toEqual([]);
   });

   it("names the unknown environment and the ones that exist", async () => {
      const handler = captureHandler({
         getEnvironment: async () => {
            throw new EnvironmentNotFoundError(
               'Environment "analytics" could not be resolved to a path.',
               {
                  environmentName: "analytics",
                  availableEnvironments: ["default"],
               },
            );
         },
      });
      const result = await handler({
         environmentName: "analytics",
         connectionName: "bq_demo",
      });
      expect(result.isError).toBe(true);
      const parsed = parse(result);
      expect(parsed.tables).toEqual([]);
      expect(parsed.error).toBe(
         "Environment 'analytics' not found. Available environments: default. Use a name from list_packages.",
      );
   });
});

describe("reserved words in the emitted source line", () => {
   // Verified against the compiler: `source: table is ...` fails with
   // "'table' is a reserved word", while the backticked form compiles. The
   // field is described as ready to use, so it has to be.
   it("quotes a table named after a Malloy reserved word", () => {
      expect(malloySourceSnippet("duckdb", "main.table", "table")).toBe(
         "source: `table` is `duckdb`.table('main.table') extend { }",
      );
      expect(malloySourceSnippet("duckdb", "main.source", "source")).toContain(
         "source: `source` is",
      );
   });
});

describe("tiers 3, 4 and 5 through the handler", () => {
   const admitted: string[] = [];
   function store(): Partial<EnvironmentStore> {
      return {
         getEnvironment: async (name: string) =>
            ({
               assertCanAdmitQuery: () => admitted.push(name),
               listApiConnections: () => CONNECTIONS,
               listPackages: async () => [{ name: "p" }],
            }) as never,
      };
   }
   const base = { environmentName: "examples", connectionName: "warehouse" };

   it("tier 3 lists schemas and sheds load first", async () => {
      admitted.length = 0;
      schemasResult = [{ name: "sales", isDefault: false, isHidden: false }];
      const payload = parse(await captureHandler(store())(base));
      expect(payload.schemas).toEqual([
         { name: "sales", isDefault: false, isHidden: false },
      ]);
      expect(admitted).toEqual(["examples"]);
   });

   it("tier 4 pages, and sheds load first", async () => {
      admitted.length = 0;
      tablesResult = [
         { resource: "sales.a", columns: [{ name: "x", type: "int" }] },
         { resource: "sales.b", columns: [{ name: "y", type: "int" }] },
      ];
      const payload = parse(
         await captureHandler(store())({
            ...base,
            schemaName: "sales",
            limit: 1,
         }),
      );
      expect(payload.returned).toBe(1);
      expect(payload.totalAvailable).toBe(2);
      expect(payload.nextOffset).toBe(1);
      expect(admitted).toEqual(["examples"]);
   });

   // The defect: when the dialect ignores the table filter and the schema holds
   // exactly ONE table, the tool used to return that unrelated table as a
   // success, with the column cap waived, as though it were the one asked for.
   it("tier 5 errors rather than returning a different table", async () => {
      tablesResult = [
         { resource: "sales.orders", columns: [{ name: "x", type: "int" }] },
      ];
      const result = await captureHandler(store())({
         ...base,
         schemaName: "sales",
         tableName: "customers",
      });
      expect(result.isError).toBe(true);
      expect(parse(result).tables).toEqual([]);
   });

   it("tier 5 returns the requested table when it is present", async () => {
      admitted.length = 0;
      tablesResult = [
         { resource: "sales.customers", columns: [{ name: "x", type: "int" }] },
      ];
      const payload = parse(
         await captureHandler(store())({
            ...base,
            schemaName: "sales",
            tableName: "customers",
         }),
      );
      expect(payload.tables[0].tableName).toBe("customers");
      expect(admitted).toEqual(["examples"]);
   });

   it("tier 5 adds the columns' collations and the table's stats", async () => {
      tablesResult = [
         { resource: "sales.customers", columns: [{ name: "x", type: "int" }] },
      ];
      metadataArgs.length = 0;
      const payload = parse(
         await captureHandler(store())({
            ...base,
            schemaName: "sales",
            tableName: "customers",
         }),
      );
      expect(payload.tables[0].columns[0]).toEqual({
         name: "x",
         type: "int",
         nativeType: "integer",
         collation: null,
      });
      expect(payload.tables[0].defaultCollation).toBe("binary");
      expect(payload.tables[0].stats).toMatchObject({
         method: "catalog",
         rowCount: 12,
         rowCountBand: { low: 10, high: 12 },
      });
      // Read for the table the listing resolved, by its resource.
      expect(metadataArgs[0].slice(1, 4)).toEqual([
         base.connectionName,
         "sales",
         "sales.customers",
      ]);
      // Read with the collations included.
      expect(metadataArgs[0][6]).toEqual({ include: new Set(["collations"]) });
      // Never counts rows here: the stats route counts on request.
      expect(statsArgs.at(-1)?.[6]).toEqual({ countRows: false });
   });

   it("tier 5 holds a query slot for each metadata read", async () => {
      tablesResult = [
         { resource: "sales.customers", columns: [{ name: "x", type: "int" }] },
      ];
      const events: string[] = [];
      const slots = {
         tryAcquire: (label: string) => {
            events.push(`acquire ${label}`);
            return { release: () => events.push("release") };
         },
      } as unknown as QuerySlots;
      await captureHandler(
         store(),
         slots,
      )({
         ...base,
         schemaName: "sales",
         tableName: "customers",
      });
      expect(events).toEqual([
         "acquire mcp:searchDatabaseSchema",
         "release",
         "acquire mcp:searchDatabaseSchema",
         "release",
      ]);
   });

   it("tier 5 still answers when the metadata read fails, and says so", async () => {
      tablesResult = [
         { resource: "sales.customers", columns: [{ name: "x", type: "int" }] },
      ];
      const saved = metadataResult;
      metadataResult = new Error("catalog unreachable at 10.0.0.5");
      try {
         const payload = parse(
            await captureHandler(store())({
               ...base,
               schemaName: "sales",
               tableName: "customers",
            }),
         );
         expect(payload.tables[0].tableName).toBe("customers");
         expect(payload.tables[0].columns[0]).toEqual({
            name: "x",
            type: "int",
         });
         expect(payload.tables[0].defaultCollation).toBeUndefined();
         expect(payload.tables[0].stats.rowCount).toBe(12);
         expect(payload.warnings.join(" ")).toContain(
            "columns' collations of sales.customers did not read",
         );
         // A driver's text never reaches the warning.
         expect(payload.warnings.join(" ")).not.toContain("10.0.0.5");
      } finally {
         metadataResult = saved;
      }
   });

   // The filter runs client-side over a listing, so its case sensitivity is
   // ours, not the warehouse's. Asking for `orders` against `Orders.parquet`
   // used to 404 on precisely the dialects that ignore the tableNames filter,
   // which is the branch this filter exists to protect.
   it("tier 5 matches a table whose name differs only in case", async () => {
      tablesResult = [
         {
            resource: "sales/Orders.parquet",
            columns: [{ name: "x", type: "int" }],
         },
      ];
      const payload = parse(
         await captureHandler(store())({
            ...base,
            schemaName: "sales",
            tableName: "orders",
         }),
      );
      expect(payload.tables[0].tableName).toBe("Orders");
   });

   it("tier 5 prefers the exact match over the case-insensitive one", async () => {
      tablesResult = [
         { resource: "sales.Orders", columns: [{ name: "x", type: "int" }] },
         { resource: "sales.orders", columns: [{ name: "y", type: "int" }] },
      ];
      const payload = parse(
         await captureHandler(store())({
            ...base,
            schemaName: "sales",
            tableName: "orders",
         }),
      );
      expect(payload.tables).toHaveLength(1);
      expect(payload.tables[0].columns[0].name).toBe("y");
   });
});

// Much of this tool's value is in what it tells an agent when the call was not
// the one it thought it made, and that path had no coverage at all.
describe("the ignored-argument warning", () => {
   function store(): Partial<EnvironmentStore> {
      return {
         listEnvironments: () => [{ name: "examples" }] as never,
         getEnvironment: async () =>
            ({
               assertCanAdmitQuery: () => {},
               listApiConnections: () => CONNECTIONS,
               listPackages: async () => [{ name: "p" }],
            }) as never,
      };
   }

   it("names each ignored argument exactly once", async () => {
      // The duplicate: with no environmentName the tier-1 rule reports
      // packageName, and the sandbox rule reported it a second time.
      const payload = parse(
         await captureHandler(store())({
            connectionName: "warehouse",
            packageName: "p",
         }),
      );
      const warning = (payload.warnings ?? []).join(" ");
      expect(warning).toContain("Ignored");
      const named = warning
         .slice(warning.indexOf("Ignored"), warning.indexOf("."))
         .split(/,\s*/);
      expect(named).toEqual([...new Set(named)]);
      expect(
         named.filter((n: string) => n.includes("packageName")),
      ).toHaveLength(1);
   });

   it("stays silent when every argument was used", async () => {
      const payload = parse(
         await captureHandler(store())({ environmentName: "examples" }),
      );
      expect(
         (payload.warnings ?? []).some((w: string) => w.includes("Ignored")),
      ).toBe(false);
   });

   it("reports packageName on a connection that is not the sandbox", async () => {
      const payload = parse(
         await captureHandler(store())({
            environmentName: "examples",
            connectionName: "warehouse",
            packageName: "p",
         }),
      );
      expect((payload.warnings ?? []).join(" ")).toContain("packageName");
   });
});

/** The schema a listing gives a dotted path: all but its last segment. */
const schemaOf = (resource: string) =>
   resource.includes("/") || !resource.includes(".")
      ? ""
      : resource.slice(0, resource.lastIndexOf("."));

describe("a listing's path depth", () => {
   it("counts the identifiers each listing writes", () => {
      const depth = (connection: object, schema: string) =>
         listedPathDepth(connection as never, schema);
      expect(depth({ type: "postgres" }, "public")).toBe(2);
      expect(depth({ type: "duckdb" }, "memory.main")).toBe(3);
      expect(depth({ type: "bigquery" }, "sales")).toBe(2);
      // Snowflake puts the connection's database in front of a bare schema.
      expect(depth({ type: "snowflake" }, "SALES")).toBe(3);
      expect(depth({ type: "snowflake" }, "SALES.SALES")).toBe(3);
      // Trino and Databricks put a configured catalog in front.
      expect(
         depth({ type: "trino", trinoConnection: { catalog: "hive" } }, "hive"),
      ).toBe(3);
      expect(depth({ type: "trino" }, "hive")).toBe(2);
      expect(depth({ type: "trino" }, "hive.hive")).toBe(3);
      expect(
         depth(
            {
               type: "databricks",
               databricksConnection: { defaultCatalog: "main" },
            },
            "s",
         ),
      ).toBe(3);
      // DuckLake lists a bare schema under the connection's name.
      expect(depth({ type: "ducklake" }, "sch")).toBe(3);
      expect(depth({ type: "ducklake" }, "lake.sch")).toBe(3);
      expect(depth({ type: "motherduck" }, "main")).toBe(2);
      // A proxied connection relays its remote's listing.
      expect(depth({ type: "publisher" }, "s")).toBeUndefined();
   });
});

describe("a table path is pasted as its dialect reads it", () => {
   it("takes a path the dialect accepts as written", () => {
      expect(
         pasteableTablePath("main.orders", "main", {
            dialectName: "duckdb",
            depth: 2,
         }),
      ).toBe("main.orders");
      expect(
         pasteableTablePath("memory.main.orders", "memory.main", {
            dialectName: "duckdb",
            depth: 3,
         }),
      ).toBe("memory.main.orders");
      expect(
         pasteableTablePath("data/customers.parquet", "", {
            dialectName: "duckdb",
            depth: undefined,
         }),
      ).toBe("data/customers.parquet");
      expect(
         pasteableTablePath("s3://bucket/data/x.parquet", "", {
            dialectName: "duckdb",
            depth: undefined,
         }),
      ).toBe("s3://bucket/data/x.parquet");
      // A leading digit is bare on MySQL; a hyphenated project on BigQuery.
      expect(
         pasteableTablePath("mydb.2024_orders", "mydb", {
            dialectName: "mysql",
            depth: 2,
         }),
      ).toBe("mydb.2024_orders");
      expect(
         pasteableTablePath("proj-1.ds.t", "proj-1.ds", {
            dialectName: "standardsql",
            depth: 3,
         }),
      ).toBe("proj-1.ds.t");
   });

   // These were omitted, though quoting each segment for the dialect gives a
   // path Malloy's own table-path validator accepts.
   it("quotes each segment when the path needs it", () => {
      // MySQL: as a path's first segment, a digit-led name reads as a number.
      expect(
         pasteableTablePath("2024e10.orders", "2024e10", {
            dialectName: "mysql",
            depth: 2,
         }),
      ).toBe("`2024e10`.`orders`");
      expect(
         pasteableTablePath("2024_db.orders", "2024_db", {
            dialectName: "mysql",
            depth: 2,
         }),
      ).toBe("`2024_db`.`orders`");
      // BigQuery: a dash after the first segment is not bare on BigQuery.
      expect(
         pasteableTablePath("proj.ds.my-table", "proj.ds", {
            dialectName: "standardsql",
            depth: 3,
         }),
      ).toBe("`proj`.`ds`.`my-table`");
      expect(
         pasteableTablePath("proj-1.ds.my-table", "proj-1.ds", {
            dialectName: "standardsql",
            depth: 3,
         }),
      ).toBe("`proj-1`.`ds`.`my-table`");
      expect(
         pasteableTablePath("main.awkward name", "main", {
            dialectName: "duckdb",
            depth: 2,
         }),
      ).toBe('"main"."awkward name"');
      expect(
         pasteableTablePath("main.o'brien", "main", {
            dialectName: "duckdb",
            depth: 2,
         }),
      ).toBe('"main"."o\'brien"');
      expect(
         pasteableTablePath("public.my-table", "public", {
            dialectName: "postgres",
            depth: 2,
         }),
      ).toBe('"public"."my-table"');
      expect(
         pasteableTablePath("sales.Order Items", "sales", {
            dialectName: "standardsql",
            depth: 2,
         }),
      ).toBe("`sales`.`Order Items`");
      expect(
         pasteableTablePath("DB.PUBLIC.Order Items", "DB.PUBLIC", {
            dialectName: "snowflake",
            depth: 3,
         }),
      ).toBe('"DB"."PUBLIC"."Order Items"');
   });

   // Snowflake's listing reads a configured database unquoted, so `mydb` is
   // MYDB, and quoting it as "mydb" would name another database.
   it("gives none for a Snowflake path whose quoting would change a bare segment's case", () => {
      expect(
         pasteableTablePath("mydb.PUBLIC.Order Items", "PUBLIC", {
            dialectName: "snowflake",
            depth: 3,
         }),
      ).toBeUndefined();
      // A path that needs no quoting is still written as listed.
      expect(
         pasteableTablePath("mydb.PUBLIC.ORDERS", "PUBLIC", {
            dialectName: "snowflake",
            depth: 3,
         }),
      ).toBe("mydb.PUBLIC.ORDERS");
   });

   it("gives none for a path the dialect cannot take, even quoted", () => {
      for (const [bad, dialect] of [
         ["", "duckdb"],
         // DuckDB's file-path grammar excludes a space, an apostrophe and a
         // parenthesis, and a file path is never quoted.
         ["s3://bucket/o'brien/x.parquet", "duckdb"],
         ["gs://b/sales data/o.csv", "duckdb"],
         ["reports/Q1 report.parquet", "duckdb"],
         ["data/file(1).csv", "duckdb"],
         ["data/x.parquet", "postgres"],
         // BigQuery cannot quote a backtick inside an identifier.
         ["sales.odd`name", "standardsql"],
         ["main.orders", "no_such_dialect"],
      ]) {
         expect(
            pasteableTablePath(bad, schemaOf(bad), {
               dialectName: dialect,
               depth: schemaOf(bad).split(".").length + 1,
            }),
         ).toBeUndefined();
      }
   });

   // DuckDB's validator also takes its file-path grammar without a `/`, so
   // these pass as written, but DuckDB cannot read them as a table.
   it("quotes a DuckDB segment that is not a bare identifier, though the file grammar takes it", () => {
      expect(
         pasteableTablePath("main.my-table", "main", {
            dialectName: "duckdb",
            depth: 2,
         }),
      ).toBe('"main"."my-table"');
      expect(
         pasteableTablePath("main.1abc", "main", {
            dialectName: "duckdb",
            depth: 2,
         }),
      ).toBe('"main"."1abc"');
      expect(
         pasteableTablePath("main.$x", "main", {
            dialectName: "duckdb",
            depth: 2,
         }),
      ).toBe('"main"."$x"');
   });

   // A path with as many parts as the listing writes identifiers is one
   // identifier a part, whatever names repeat: a Snowflake database and
   // schema of one name, a Trino catalog and schema of one name.
   it("reads a path of the listing's depth one identifier a part", () => {
      expect(
         pasteableTablePath("SALES.SALES.ORDERS", "SALES", {
            dialectName: "snowflake",
            depth: 3,
         }),
      ).toBe("SALES.SALES.ORDERS");
      expect(
         pasteableTablePath("hive.hive.orders", "hive", {
            dialectName: "trino",
            depth: 3,
         }),
      ).toBe("hive.hive.orders");
      expect(
         pasteableTablePath("SALES.SALES.Order Items", "SALES", {
            dialectName: "snowflake",
            depth: 3,
         }),
      ).toBe('"SALES"."SALES"."Order Items"');
      expect(
         pasteableTablePath("hive.hive.my-table", "hive", {
            dialectName: "trino",
            depth: 3,
         }),
      ).toBe('"hive"."hive"."my-table"');
      // DuckLake's `<connection>.<schema>.<table>` for a bare schema.
      expect(
         pasteableTablePath("lake.sch.t", "sch", {
            dialectName: "duckdb",
            depth: listedPathDepth({ type: "ducklake" } as never, "sch"),
         }),
      ).toBe("lake.sch.t");
      // A schema name of more than `<catalog>.<schema>` holds a dot in a
      // name, so where it splits is not known.
      for (const resource of [
         "memory.my.schema.odd name",
         "memory.my.schema.t",
      ]) {
         expect(
            pasteableTablePath(resource, "memory.my.schema", {
               dialectName: "duckdb",
               depth: listedPathDepth(
                  { type: "duckdb" } as never,
                  "memory.my.schema",
               ),
            }),
         ).toBeUndefined();
      }
      // Fewer parts than the listing writes: not one of its paths.
      expect(
         pasteableTablePath("ORDERS", "SALES", {
            dialectName: "snowflake",
            depth: 3,
         }),
      ).toBeUndefined();
   });

   // More parts than the listing writes: a name holds a dot, and the table is
   // everything after the schema, when that is found exactly once.
   it("keeps a dot inside a table name as one quoted segment", () => {
      expect(
         pasteableTablePath("memory.main.Order.Items X", "memory.main", {
            dialectName: "duckdb",
            depth: 3,
         }),
      ).toBe('"memory"."main"."Order.Items X"');
      expect(
         pasteableTablePath("proj.sales.Order.Items", "proj.sales", {
            dialectName: "standardsql",
            depth: 3,
         }),
      ).toBe("`proj`.`sales`.`Order.Items`");
      // The schema's name at two boundaries leaves them unknown: no line
      // rather than a wrong one, bare parts or not.
      expect(
         pasteableTablePath("SALES.SALES.A.B", "SALES", {
            dialectName: "snowflake",
            depth: 3,
         }),
      ).toBeUndefined();
      expect(
         pasteableTablePath("main.main.x", "main", {
            dialectName: "duckdb",
            depth: 2,
         }),
      ).toBeUndefined();
      expect(
         pasteableTablePath("main.Order.main.x y", "main", {
            dialectName: "duckdb",
            depth: 2,
         }),
      ).toBeUndefined();
      // Found once, but with a prefix the listing does not write.
      expect(
         pasteableTablePath("x.y.sales.a.b", "sales", {
            dialectName: "postgres",
            depth: 2,
         }),
      ).toBeUndefined();
      // A schema the path does not hold leaves the boundaries unknown.
      expect(
         pasteableTablePath("main.Order.Items X", "other", {
            dialectName: "duckdb",
            depth: 2,
         }),
      ).toBeUndefined();
   });

   // DuckDB resolves `orders.parquet` as schema `orders`, table `parquet`,
   // because its validator tries identifiers before file paths.
   it("gives none for a bare data-file name, which DuckDB reads as schema.table", () => {
      expect(
         pasteableTablePath("orders.parquet", "orders", {
            dialectName: "duckdb",
            depth: 2,
         }),
      ).toBeUndefined();
      expect(
         pasteableTablePath("customers.csv", "customers", {
            dialectName: "duckdb",
            depth: 2,
         }),
      ).toBeUndefined();
      expect(
         pasteableTablePath("data/orders.parquet", "", {
            dialectName: "duckdb",
            depth: undefined,
         }),
      ).toBe("data/orders.parquet");
   });

   // The field and the warning explaining its absence must share a predicate,
   // or one reason for omitting it goes unexplained.
   it("treats a nameless table as unpastable, not just an odd path", () => {
      expect(
         sourcePathOf(
            { tableName: "", schemaName: "", resource: "a/b/" },
            { dialectName: "duckdb", depth: undefined },
         ),
      ).toBeUndefined();
      expect(
         sourcePathOf(
            { tableName: "t", schemaName: "main", resource: "main.t" },
            { dialectName: "duckdb", depth: 2 },
         ),
      ).toBe("main.t");
   });
});

describe("the unpastable warning actually reaches both tiers", () => {
   // Nothing pinned this firing: the tests covered the predicate in isolation,
   // so the tier-5 gap would not have been caught by a regression.
   function storeFor(): Partial<EnvironmentStore> {
      return {
         getEnvironment: async () =>
            ({
               assertCanAdmitQuery: () => {},
               listApiConnections: () => CONNECTIONS,
               listPackages: async () => [{ name: "p" }],
            }) as never,
      };
   }
   const base = { environmentName: "e", connectionName: "warehouse" };

   it("warns on the listing tier", async () => {
      tablesResult = [
         { resource: "sales.odd`name", columns: [{ name: "x", type: "int" }] },
      ];
      const payload = parse(
         await captureHandler(storeFor())({ ...base, schemaName: "sales" }),
      );
      expect(payload.tables[0].malloySource).toBeUndefined();
      expect(payload.warnings?.join(" ")).toContain("malloySource is omitted");
   });

   it("warns on the single-table tier too", async () => {
      tablesResult = [
         { resource: "sales.odd`name", columns: [{ name: "x", type: "int" }] },
      ];
      const payload = parse(
         await captureHandler(storeFor())({
            ...base,
            schemaName: "sales",
            tableName: "odd`name",
         }),
      );
      expect(payload.tables[0].malloySource).toBeUndefined();
      expect(payload.warnings?.join(" ")).toContain("malloySource is omitted");
   });
});

describe("a DuckDB source line reads its table", () => {
   let connection: DuckDBConnection;
   beforeAll(async () => {
      connection = new DuckDBConnection("duckdb", ":memory:");
      // Malloy shares one in-memory DuckDB per process, so another spec
      // (record_columns.spec.ts) may already hold main.orders with other
      // columns. Replace it, so every table here is this spec's own one row.
      for (const name of [
         "orders",
         "my-table",
         "1abc",
         "$x",
         "awkward name",
         "Order.Items X",
      ]) {
         await connection.runSQL(
            `create or replace table main."${name}" as select 1 as id`,
         );
      }
   });
   afterAll(async () => {
      await connection.close();
   });

   it.each([
      ["memory.main.orders", "orders", "memory.main.orders"],
      ["memory.main.my-table", "my-table", '"memory"."main"."my-table"'],
      ["memory.main.1abc", "1abc", '"memory"."main"."1abc"'],
      ["memory.main.$x", "$x", '"memory"."main"."$x"'],
      [
         "memory.main.awkward name",
         "awkward name",
         '"memory"."main"."awkward name"',
      ],
      [
         "memory.main.Order.Items X",
         "Items X",
         '"memory"."main"."Order.Items X"',
      ],
   ])("%p", async (resource, tableName, path) => {
      const sourcePath = sourcePathOf(
         { tableName, schemaName: "memory.main", resource },
         { dialectName: "duckdb", depth: 3 },
      );
      expect(sourcePath).toBe(path);
      const line = malloySourceSnippet("duckdb", sourcePath!, tableName);
      const runtime = new SingleConnectionRuntime({ connection });
      const rows = await runtime
         .loadQuery(`${line}\nrun: \`${tableName}\` -> { select: id }`)
         .run();
      expect(rows.data.toObject()).toEqual([{ id: 1 }]);
   });
});

describe("a quoted path reaches the listing", () => {
   it("gives a table whose name needs quoting a source line, with no warning", async () => {
      tablesResult = [
         { resource: "sales.odd name", columns: [{ name: "x", type: "int" }] },
      ];
      const payload = parse(
         await captureHandler({
            getEnvironment: async () =>
               ({
                  assertCanAdmitQuery: () => {},
                  listApiConnections: () => CONNECTIONS,
                  listPackages: async () => [{ name: "p" }],
               }) as never,
         })({
            environmentName: "e",
            connectionName: "warehouse",
            schemaName: "sales",
         }),
      );
      expect(payload.tables[0].tablePath).toBe("sales.odd name");
      expect(payload.tables[0].malloySource).toBe(
         "source: `odd name` is `warehouse`.table('`sales`.`odd name`') extend { }",
      );
      expect(payload.warnings ?? []).toEqual([]);
   });
});

describe("the warning covers BOTH reasons malloySource is withheld", () => {
   // The field is withheld for an unusable path OR an empty name. The warning
   // counted only the first, so a directory URL matching zero blobs lost the
   // field with no explanation. This fails if the filter reverts to the
   // narrower predicate.
   function storeFor(): Partial<EnvironmentStore> {
      return {
         getEnvironment: async () =>
            ({
               assertCanAdmitQuery: () => {},
               listApiConnections: () => CONNECTIONS,
               listPackages: async () => [{ name: "p" }],
            }) as never,
      };
   }

   it("warns when the path is fine but the table has no usable name", async () => {
      // A directory-shaped URL: pastable charset, but bareTableName is "".
      tablesResult = [
         { resource: "https://acct.blob.core.windows.net/c/dir/", columns: [] },
      ];
      const payload = parse(
         await captureHandler(storeFor())({
            environmentName: "e",
            connectionName: "warehouse",
            schemaName: "s",
         }),
      );
      expect(payload.tables[0].malloySource).toBeUndefined();
      expect(payload.warnings?.join(" ")).toContain("malloySource is omitted");
   });
});

describe("metadataFailure", () => {
   it("quotes a caller-safe connection error, and generalizes one that is not", () => {
      expect(
         metadataFailure(
            new ConnectionPoolExhaustedError("The pool has no free session."),
         ),
      ).toBe("The pool has no free session.");
      const draining = new DuckDBInstanceReplacingError();
      expect(metadataFailure(draining)).toBe(draining.message);
      expect(
         metadataFailure(new ConnectionError("host db.internal:5432")),
      ).toBe("the catalog read failed");
   });
});
