// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { BigQuery } from "@google-cloud/bigquery";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { Connection } from "@malloydata/malloy";
import { BadRequestError } from "../errors";
import { logger } from "../logger";
import { normalizeQueryArray } from "../query_param_utils";
import {
   extractErrorDataFromError,
   forwardedTableCollations,
   forwardedTableStats,
   forwardsTableReads,
   getSchemasForConnection,
   listTablesForSchema,
   sqlInFilter,
   validateAzureUrl,
} from "./db_utils";
import { components } from "../api";
import { CONNECTION_DIALECTS } from "./dialects";
import { RELAYED_COLUMNS_CUT } from "./dialects/types";
import { hostCollated } from "./materialization/serve/collation/bigquery";

type ApiConnection = components["schemas"]["Connection"];

/**
 * Minimal mock Connection whose runSQL captures the SQL string
 * and returns configurable rows.
 */
function mockConnection(rows: unknown[] = []) {
   let lastSQL = "";
   return {
      get lastSQL() {
         return lastSQL;
      },
      conn: {
         runSQL: async (sql: string) => {
            lastSQL = sql;
            return { rows };
         },
      } as unknown as Connection,
   };
}

// ---------------------------------------------------------------------------
// sqlInFilter
// ---------------------------------------------------------------------------
describe("sqlInFilter", () => {
   it("returns empty string for undefined", () => {
      expect(sqlInFilter("col", undefined)).toBe("");
   });

   it("returns empty string for empty array", () => {
      expect(sqlInFilter("col", [])).toBe("");
   });

   it("builds single-value IN clause", () => {
      expect(sqlInFilter("TABLE_NAME", ["orders"])).toBe(
         "AND TABLE_NAME IN ('orders')",
      );
   });

   it("builds multi-value IN clause", () => {
      expect(sqlInFilter("t", ["a", "b", "c"])).toBe(
         "AND t IN ('a', 'b', 'c')",
      );
   });

   it("escapes single quotes in values", () => {
      expect(sqlInFilter("t", ["it's", "a'b"])).toBe(
         "AND t IN ('it''s', 'a''b')",
      );
   });
});

// ---------------------------------------------------------------------------
// normalizeQueryArray
// ---------------------------------------------------------------------------
describe("normalizeQueryArray", () => {
   it("returns undefined for undefined", () => {
      expect(normalizeQueryArray(undefined)).toBeUndefined();
   });

   it("returns undefined for null", () => {
      expect(normalizeQueryArray(null)).toBeUndefined();
   });

   it("wraps a single string in an array", () => {
      expect(normalizeQueryArray("table1")).toEqual(["table1"]);
   });

   it("passes through an array of strings", () => {
      expect(normalizeQueryArray(["a", "b"])).toEqual(["a", "b"]);
   });

   it("converts non-string array elements to strings", () => {
      expect(normalizeQueryArray([1, true])).toEqual(["1", "true"]);
   });

   it("converts a numeric value to a string array", () => {
      expect(normalizeQueryArray(42)).toEqual(["42"]);
   });
});

// ---------------------------------------------------------------------------
// listTablesForSchema – SQL generation & result grouping
// ---------------------------------------------------------------------------
describe("listTablesForSchema", () => {
   const columnRows = [
      { TABLE_NAME: "orders", COLUMN_NAME: "id", DATA_TYPE: "INTEGER" },
      { TABLE_NAME: "orders", COLUMN_NAME: "total", DATA_TYPE: "DECIMAL" },
      { TABLE_NAME: "customers", COLUMN_NAME: "id", DATA_TYPE: "INTEGER" },
      { TABLE_NAME: "customers", COLUMN_NAME: "name", DATA_TYPE: "VARCHAR" },
   ];

   describe("mysql", () => {
      const conn: ApiConnection = {
         name: "test",
         type: "mysql",
         mysqlConnection: {
            host: "localhost",
            port: 3306,
            user: "root",
            password: "",
            database: "testdb",
         },
      };

      it("queries INFORMATION_SCHEMA.COLUMNS and groups into ApiTable[]", async () => {
         const m = mockConnection(columnRows);
         const tables = await listTablesForSchema(conn, "testdb", m.conn);

         expect(m.lastSQL).toContain("information_schema.columns");
         expect(m.lastSQL).toContain("table_schema = 'testdb'");
         expect(tables).toHaveLength(2);
         expect(tables[0].resource).toBe("testdb.orders");
         expect(tables[0].columns).toEqual([
            { name: "id", type: "integer" },
            { name: "total", type: "decimal" },
         ]);
         expect(tables[1].resource).toBe("testdb.customers");
      });

      it("includes IN filter when tableNames provided", async () => {
         const m = mockConnection(columnRows.slice(0, 2));
         await listTablesForSchema(conn, "testdb", m.conn, ["orders"]);
         expect(m.lastSQL).toContain("AND TABLE_NAME IN ('orders')");
      });

      it("omits IN filter when tableNames is undefined", async () => {
         const m = mockConnection(columnRows);
         await listTablesForSchema(conn, "testdb", m.conn);
         expect(m.lastSQL).not.toContain("IN (");
      });
   });

   describe("postgres", () => {
      const conn: ApiConnection = {
         name: "test",
         type: "postgres",
         postgresConnection: {
            host: "localhost",
            port: 5432,
            userName: "postgres",
            password: "",
            databaseName: "testdb",
         },
      };

      it("queries information_schema.columns wrapped in row_to_json", async () => {
         const m = mockConnection(columnRows);
         const tables = await listTablesForSchema(conn, "public", m.conn);

         expect(m.lastSQL).toContain("row_to_json");
         expect(m.lastSQL).toContain("information_schema.columns");
         expect(m.lastSQL).toContain("table_schema = 'public'");
         expect(tables).toHaveLength(2);
         expect(tables[0].resource).toBe("public.orders");
      });

      it("includes IN filter when tableNames provided", async () => {
         const m = mockConnection([]);
         await listTablesForSchema(conn, "public", m.conn, ["orders"]);
         expect(m.lastSQL).toContain("AND table_name IN ('orders')");
      });
   });

   describe("snowflake", () => {
      const conn: ApiConnection = {
         name: "test",
         type: "snowflake",
         snowflakeConnection: {
            account: "test_account",
            username: "user",
            password: "pass",
            database: "MY_DB",
            schema: "PUBLIC",
         },
      };

      it("queries DATABASE.INFORMATION_SCHEMA.COLUMNS", async () => {
         const m = mockConnection(columnRows);
         const tables = await listTablesForSchema(conn, "MY_DB.PUBLIC", m.conn);

         expect(m.lastSQL).toContain("MY_DB.INFORMATION_SCHEMA.COLUMNS");
         expect(m.lastSQL).toContain("TABLE_SCHEMA = 'PUBLIC'");
         expect(tables).toHaveLength(2);
         expect(tables[0].resource).toBe("MY_DB.PUBLIC.orders");
      });

      it("falls back to connection database when schema is unqualified", async () => {
         const m = mockConnection(columnRows);
         const tables = await listTablesForSchema(conn, "PUBLIC", m.conn);

         expect(m.lastSQL).toContain("MY_DB.INFORMATION_SCHEMA.COLUMNS");
         expect(tables[0].resource).toBe("MY_DB.PUBLIC.orders");
      });

      it("includes IN filter when tableNames provided", async () => {
         const m = mockConnection([]);
         await listTablesForSchema(conn, "MY_DB.PUBLIC", m.conn, [
            "orders",
            "customers",
         ]);
         expect(m.lastSQL).toContain(
            "AND TABLE_NAME IN ('orders', 'customers')",
         );
      });
   });

   describe("trino", () => {
      it("uses catalog-prefixed information_schema.columns", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "trino",
            trinoConnection: {
               server: "localhost",
               port: 8080,
               catalog: "hive",
            },
         };
         const m = mockConnection(columnRows);
         const tables = await listTablesForSchema(conn, "default", m.conn);

         expect(m.lastSQL).toContain("hive.information_schema.columns");
         expect(m.lastSQL).toContain("table_schema = 'default'");
         expect(tables[0].resource).toBe("hive.default.orders");
      });

      it("extracts catalog from schemaName when no explicit catalog", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "trino",
            trinoConnection: { server: "localhost", port: 8080 },
         };
         const m = mockConnection(columnRows);
         const tables = await listTablesForSchema(conn, "hive.default", m.conn);

         expect(m.lastSQL).toContain("hive.information_schema.columns");
         expect(m.lastSQL).toContain("table_schema = 'default'");
         expect(tables[0].resource).toBe("hive.default.orders");
      });
   });

   describe("databricks", () => {
      it("uses defaultCatalog-prefixed information_schema.columns", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "databricks",
            databricksConnection: {
               host: "dbc.cloud.databricks.com",
               path: "/sql/1.0/warehouses/abc",
               token: "dapi",
               defaultCatalog: "main",
            },
         };
         const m = mockConnection(columnRows);
         const tables = await listTablesForSchema(conn, "default", m.conn);

         expect(m.lastSQL).toContain("main.information_schema.columns");
         expect(m.lastSQL).toContain("table_schema = 'default'");
         expect(tables[0].resource).toBe("main.default.orders");
      });

      it("extracts catalog from schemaName when no defaultCatalog", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "databricks",
            databricksConnection: {
               host: "dbc.cloud.databricks.com",
               path: "/sql/1.0/warehouses/abc",
               token: "dapi",
            },
         };
         const m = mockConnection(columnRows);
         const tables = await listTablesForSchema(conn, "main.default", m.conn);

         expect(m.lastSQL).toContain("main.information_schema.columns");
         expect(m.lastSQL).toContain("table_schema = 'default'");
         expect(tables[0].resource).toBe("main.default.orders");
      });

      it("includes IN filter when tableNames provided", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "databricks",
            databricksConnection: {
               host: "dbc.cloud.databricks.com",
               path: "/sql/1.0/warehouses/abc",
               token: "dapi",
               defaultCatalog: "main",
            },
         };
         const m = mockConnection(columnRows);
         await listTablesForSchema(conn, "default", m.conn, ["orders"]);
         expect(m.lastSQL).toContain("table_name IN ('orders')");
      });
   });

   describe("duckdb", () => {
      const conn: ApiConnection = {
         name: "test",
         type: "duckdb",
         duckdbConnection: {},
      };

      it("queries information_schema.columns with catalog and schema", async () => {
         const rows = columnRows.map((r) => ({
            table_name: r.TABLE_NAME,
            column_name: r.COLUMN_NAME,
            data_type: r.DATA_TYPE,
         }));
         const m = mockConnection(rows);
         const tables = await listTablesForSchema(conn, "memory.main", m.conn);

         expect(m.lastSQL).toContain("information_schema.columns");
         expect(m.lastSQL).toContain("table_schema = 'main'");
         expect(m.lastSQL).toContain("table_catalog = 'memory'");
         expect(tables).toHaveLength(2);
         expect(tables[0].resource).toBe("memory.main.orders");
      });
   });

   describe("motherduck", () => {
      const conn: ApiConnection = {
         name: "test",
         type: "motherduck",
         motherduckConnection: { accessToken: "fake" },
      };

      it("queries information_schema.columns", async () => {
         const m = mockConnection(columnRows);
         const tables = await listTablesForSchema(conn, "main", m.conn);

         expect(m.lastSQL).toContain("information_schema.columns");
         expect(m.lastSQL).toContain("table_schema = 'main'");
         expect(tables).toHaveLength(2);
         expect(tables[0].resource).toBe("main.orders");
      });
   });

   describe("ducklake", () => {
      const conn: ApiConnection = {
         name: "test",
         type: "ducklake",
         ducklakeConnection: {
            catalog: {
               postgresConnection: {
                  host: "localhost",
                  port: 5432,
                  userName: "postgres",
                  password: "",
                  databaseName: "testdb",
               },
            },
            storage: { bucketUrl: "s3://bucket" },
         },
      };

      it("queries information_schema.columns with catalog and schema", async () => {
         const m = mockConnection(columnRows);
         const tables = await listTablesForSchema(
            conn,
            "mycat.myschema",
            m.conn,
         );

         expect(m.lastSQL).toContain("information_schema.columns");
         expect(m.lastSQL).toContain("table_schema = 'myschema'");
         expect(m.lastSQL).toContain("table_catalog = 'mycat'");
         expect(tables[0].resource).toBe("mycat.myschema.orders");
      });
   });

   describe("sqlserver", () => {
      const conn: ApiConnection = {
         name: "test",
         type: "sqlserver",
         sqlserverConnection: {
            server: "localhost",
            port: 1433,
            user: "sa",
            password: "",
            database: "testdb",
         },
      };

      it("queries INFORMATION_SCHEMA.COLUMNS in capitals and groups into ApiTable[]", async () => {
         const m = mockConnection(columnRows);
         const tables = await listTablesForSchema(conn, "dbo", m.conn);

         // Capitals, so the view resolves under a case-sensitive collation
         // (Microsoft Fabric), where `information_schema.columns` does not.
         expect(m.lastSQL).toContain("FROM INFORMATION_SCHEMA.COLUMNS");
         expect(m.lastSQL).toContain("TABLE_SCHEMA = N'dbo'");
         // Plain rows, not the row_to_json wrapping Postgres needs.
         expect(m.lastSQL).not.toContain("row_to_json");
         expect(tables).toHaveLength(2);
         expect(tables[0].resource).toBe("dbo.orders");
         expect(tables[1].resource).toBe("dbo.customers");
      });

      it("includes IN filter when tableNames provided, quote-doubled", async () => {
         const m = mockConnection(columnRows.slice(0, 2));
         await listTablesForSchema(conn, "dbo", m.conn, ["orders", "o'b"]);
         expect(m.lastSQL).toContain("AND TABLE_NAME IN (N'orders', N'o''b')");
      });

      it("writes a non-ASCII schema and table name as Unicode literals", async () => {
         // Without the N prefix, SQL Server converts the literal to the
         // database's code page first; under a Latin1 collation `Продажи`
         // becomes question marks and the listing comes back empty.
         const m = mockConnection([]);
         await listTablesForSchema(conn, "Продажи", m.conn, ["Заказы"]);
         expect(m.lastSQL).toContain("TABLE_SCHEMA = N'Продажи'");
         expect(m.lastSQL).toContain("AND TABLE_NAME IN (N'Заказы')");
      });
   });

   describe("column grouping", () => {
      it("lowercases data types", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "mysql",
            mysqlConnection: {
               host: "localhost",
               port: 3306,
               user: "root",
               password: "",
               database: "testdb",
            },
         };
         const m = mockConnection([
            {
               TABLE_NAME: "t",
               COLUMN_NAME: "col",
               DATA_TYPE: "VARCHAR(255)",
            },
         ]);
         const tables = await listTablesForSchema(conn, "testdb", m.conn);
         expect(tables[0]?.columns?.[0]?.type).toBe("varchar(255)");
      });

      it("returns empty array when no rows", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "postgres",
            postgresConnection: {
               host: "localhost",
               port: 5432,
               userName: "postgres",
               password: "",
               databaseName: "testdb",
            },
         };
         const m = mockConnection([]);
         const tables = await listTablesForSchema(conn, "public", m.conn);
         expect(tables).toEqual([]);
      });
   });

   describe("error handling", () => {
      it("throws for unsupported connection type", async () => {
         const conn = {
            name: "test",
            type: "unsupported",
         } as unknown as ApiConnection;
         const m = mockConnection();
         await expect(
            listTablesForSchema(conn, "schema", m.conn),
         ).rejects.toThrow("Unsupported connection type");
      });

      it("throws when duckdb schema is not qualified", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "duckdb",
            duckdbConnection: {},
         };
         const m = mockConnection();
         await expect(
            listTablesForSchema(conn, "main", m.conn),
         ).rejects.toThrow('must be qualified as "catalog.schema"');
      });

      it("throws when snowflake schema is unqualified and no database configured", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "snowflake",
            snowflakeConnection: {
               account: "test_account",
               username: "user",
               password: "pass",
            },
         };
         const m = mockConnection();
         await expect(
            listTablesForSchema(conn, "PUBLIC", m.conn),
         ).rejects.toThrow("Cannot resolve database");
      });
   });

   describe("ducklake schema prefixing", () => {
      const conn: ApiConnection = {
         name: "myconn",
         type: "ducklake",
         ducklakeConnection: {
            catalog: {
               postgresConnection: {
                  host: "localhost",
                  port: 5432,
                  userName: "postgres",
                  password: "",
                  databaseName: "testdb",
               },
            },
            storage: { bucketUrl: "s3://bucket" },
         },
      };

      it("prefixes bare schema name with connection name", async () => {
         const m = mockConnection([]);
         await listTablesForSchema(conn, "main", m.conn);
         expect(m.lastSQL).toContain("table_catalog = 'myconn'");
         expect(m.lastSQL).toContain("table_schema = 'main'");
      });

      it("uses provided catalog when schema is already qualified", async () => {
         const m = mockConnection([]);
         await listTablesForSchema(conn, "othercat.myschema", m.conn);
         expect(m.lastSQL).toContain("table_catalog = 'othercat'");
         expect(m.lastSQL).toContain("table_schema = 'myschema'");
      });
   });
});

// ---------------------------------------------------------------------------
// getSchemasForConnection – schema listing
// ---------------------------------------------------------------------------
describe("getSchemasForConnection", () => {
   describe("postgres", () => {
      const conn: ApiConnection = {
         name: "test",
         type: "postgres",
         postgresConnection: {
            host: "localhost",
            port: 5432,
            userName: "postgres",
            password: "",
            databaseName: "testdb",
         },
      };

      it("queries information_schema.schemata wrapped in row_to_json", async () => {
         const rows = [
            { schema_name: "public" },
            { schema_name: "information_schema" },
            { schema_name: "pg_catalog" },
            { schema_name: "app" },
         ];
         const m = mockConnection(rows);
         const schemas = await getSchemasForConnection(conn, m.conn);

         expect(m.lastSQL).toContain("row_to_json");
         expect(m.lastSQL).toContain("information_schema.schemata");
         expect(schemas).toHaveLength(4);
         expect(schemas.find((s) => s.name === "public")?.isDefault).toBe(true);
         expect(
            schemas.find((s) => s.name === "information_schema")?.isHidden,
         ).toBe(true);
         expect(schemas.find((s) => s.name === "pg_catalog")?.isHidden).toBe(
            true,
         );
         expect(schemas.find((s) => s.name === "app")?.isHidden).toBe(false);
      });
   });

   describe("mysql", () => {
      it("returns a single schema from the connection database", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "mysql",
            mysqlConnection: {
               host: "localhost",
               port: 3306,
               user: "root",
               password: "",
               database: "mydb",
            },
         };
         const m = mockConnection();
         const schemas = await getSchemasForConnection(conn, m.conn);

         expect(schemas).toHaveLength(1);
         expect(schemas[0].name).toBe("mydb");
         expect(schemas[0].isDefault).toBe(true);
      });
   });

   describe("sqlserver", () => {
      it("lists the schemas that own a table or view, dbo as the default", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "sqlserver",
            sqlserverConnection: {
               server: "localhost",
               port: 1433,
               user: "sa",
               password: "",
               database: "mydb",
            },
         };
         const m = mockConnection([
            { schema_name: "dbo" },
            { schema_name: "malloytest" },
         ]);
         const schemas = await getSchemasForConnection(conn, m.conn);

         expect(m.lastSQL).toContain("FROM INFORMATION_SCHEMA.TABLES");
         expect(schemas).toEqual([
            { name: "dbo", isHidden: false, isDefault: true },
            { name: "malloytest", isHidden: false, isDefault: false },
         ]);
      });
   });

   describe("snowflake - database-less account listing", () => {
      function snowflakeConn(
         database?: string,
         schema?: string,
      ): ApiConnection {
         return {
            name: "test",
            type: "snowflake",
            snowflakeConnection: {
               account: "acct",
               username: "user",
               password: "pw",
               warehouse: "wh",
               database,
               schema,
            },
         };
      }

      it("scopes the query to the configured database", async () => {
         const rows = [
            {
               CATALOG_NAME: "MYDB",
               SCHEMA_NAME: "TEST_SCHEMA",
               SCHEMA_OWNER: "SYSADMIN",
            },
         ];
         const m = mockConnection(rows);
         const schemas = await getSchemasForConnection(
            snowflakeConn("MYDB", "TEST_SCHEMA"),
            m.conn,
         );

         // Qualified, because an unqualified INFORMATION_SCHEMA resolves
         // against the session's current database.
         expect(m.lastSQL).toContain("MYDB.INFORMATION_SCHEMA.SCHEMATA");
         expect(m.lastSQL).toContain("CATALOG_NAME = 'MYDB'");
         expect(m.lastSQL).toContain("SCHEMA_NAME = 'TEST_SCHEMA'");
         expect(schemas).toHaveLength(1);
         expect(schemas[0].name).toBe("MYDB.TEST_SCHEMA");
         expect(schemas[0].isDefault).toBe(true);
         expect(schemas[0].isHidden).toBe(false);
      });

      it("lists schemas across every database when none is configured", async () => {
         // SHOW output is lower-case, unlike INFORMATION_SCHEMA's.
         const rows = [
            { database_name: "DB_B", name: "PUBLIC", owner: "SYSADMIN" },
            { database_name: "DB_A", name: "SALES", owner: "SYSADMIN" },
         ];
         const m = mockConnection(rows);
         const schemas = await getSchemasForConnection(
            snowflakeConn(undefined, undefined),
            m.conn,
         );

         // The LIMIT is stated rather than left to the server's implicit
         // default, so that landing on the cap is detectable.
         expect(m.lastSQL).toBe("SHOW SCHEMAS IN ACCOUNT LIMIT 10000");
         expect(schemas.map((s) => s.name)).toEqual([
            "DB_A.SALES",
            "DB_B.PUBLIC",
         ]);
         expect(schemas.every((s) => s.isHidden === false)).toBe(true);
      });

      it("warns that the schema list is incomplete when SHOW hits its row cap", async () => {
         // Passing the LIMIT trades Snowflake's above-10k error for a capped
         // result, so truncation becomes possible where it previously was not.
         // Landing on the cap is the only evidence available that schemas are
         // missing, so silence here would present a partial list as complete.
         const rows = Array.from({ length: 10_000 }, (_unused, i) => ({
            database_name: "DB_A",
            name: `SCHEMA_${i}`,
            owner: "SYSADMIN",
         }));
         const m = mockConnection(rows);
         const warnSpy = spyOn(logger, "warn");
         try {
            await getSchemasForConnection(
               snowflakeConn(undefined, undefined),
               m.conn,
            );
            const warnings = warnSpy.mock.calls.map((c) => String(c[0]));
            expect(
               warnings.some((message) =>
                  message.includes("hit the SHOW row limit"),
               ),
            ).toBe(true);
         } finally {
            warnSpy.mockRestore();
         }
      });

      it("does not warn when the schema list is below the SHOW row cap", async () => {
         const rows = [
            { database_name: "DB_A", name: "PUBLIC", owner: "SYSADMIN" },
         ];
         const m = mockConnection(rows);
         const warnSpy = spyOn(logger, "warn");
         try {
            await getSchemasForConnection(
               snowflakeConn(undefined, undefined),
               m.conn,
            );
            const warnings = warnSpy.mock.calls.map((c) => String(c[0]));
            expect(
               warnings.some((message) =>
                  message.includes("hit the SHOW row limit"),
               ),
            ).toBe(false);
         } finally {
            warnSpy.mockRestore();
         }
      });

      it("shows a shared database's schemas even though SHOW reports no owner", async () => {
         // SHOW SCHEMAS reports a blank owner for any schema not local to the
         // account, so every schema of an IMPORTED DATABASE (a Marketplace or
         // partner share) looks system-owned. Hiding those drops a deliberately
         // subscribed dataset from the picker.
         const rows = [
            { database_name: "SEC_FILINGS", name: "CYBERSYN", owner: "" },
            { database_name: "SNOWFLAKE", name: "ACCOUNT_USAGE", owner: "" },
            {
               database_name: "SEC_FILINGS",
               name: "INFORMATION_SCHEMA",
               owner: "",
            },
         ];
         const m = mockConnection(rows);
         const schemas = await getSchemasForConnection(
            snowflakeConn(undefined, undefined),
            m.conn,
         );

         const visible = schemas.filter((s) => !s.isHidden).map((s) => s.name);
         expect(visible).toEqual(["SEC_FILINGS.CYBERSYN"]);
         // The system database and INFORMATION_SCHEMA stay hidden on their own
         // rules, so dropping the blank-owner test leaks no system noise.
         expect(
            schemas.find((s) => s.name === "SNOWFLAKE.ACCOUNT_USAGE")?.isHidden,
         ).toBe(true);
         expect(
            schemas.find((s) => s.name === "SEC_FILINGS.INFORMATION_SCHEMA")
               ?.isHidden,
         ).toBe(true);
      });

      it("surfaces an unusable database name as a bad request, not an internal error", async () => {
         // A rejected identifier is deterministically invalid, so classifying it
         // as an internal fault tells the caller to retry a value that can never
         // succeed. Matches the guard in getSchemasForTrino / Databricks.
         const m = mockConnection([]);
         await expect(
            getSchemasForConnection(
               snowflakeConn("bad-name", undefined),
               m.conn,
            ),
         ).rejects.toBeInstanceOf(BadRequestError);
      });

      it("warns rather than silently returning nothing when no row parses", async () => {
         // A SHOW output whose columns we no longer recognise returns rows and
         // yields no schemas, which is indistinguishable from an account with no
         // schemas unless it is reported. This is the collapsed-signal case: the
         // empty result carries evidence, the silent one does not.
         const rows = [
            { unexpected_column: "DB_A", another: "PUBLIC" },
            { unexpected_column: "DB_B", another: "SALES" },
         ];
         const m = mockConnection(rows);
         const warnSpy = spyOn(logger, "warn");
         try {
            const schemas = await getSchemasForConnection(
               snowflakeConn(undefined, undefined),
               m.conn,
            );
            expect(schemas).toHaveLength(0);
            const warnings = warnSpy.mock.calls.map((c) => String(c[0]));
            expect(
               warnings.some((message) =>
                  message.includes("missing a database or schema name"),
               ),
            ).toBe(true);
         } finally {
            warnSpy.mockRestore();
         }
      });

      it("ignores a configured schema when no database is set", async () => {
         // The schema is a default for queries, not a filter: honoring it
         // account-wide would return a same-named schema from every database
         // and hide the rest.
         const rows = [
            { database_name: "DB_A", name: "PUBLIC", owner: "SYSADMIN" },
            { database_name: "DB_A", name: "OTHER", owner: "SYSADMIN" },
         ];
         const m = mockConnection(rows);
         const schemas = await getSchemasForConnection(
            snowflakeConn(undefined, "PUBLIC"),
            m.conn,
         );

         expect(schemas).toHaveLength(2);
         // No single schema can be the default without a database to scope it.
         expect(schemas.every((s) => s.isDefault === false)).toBe(true);
      });

      it("hides system databases and INFORMATION_SCHEMA account-wide", async () => {
         const rows = [
            { database_name: "SNOWFLAKE", name: "ACCOUNT_USAGE", owner: "" },
            {
               database_name: "SNOWFLAKE_SAMPLE_DATA",
               name: "TPCH_SF1",
               owner: "SYSADMIN",
            },
            {
               database_name: "DB_A",
               name: "INFORMATION_SCHEMA",
               owner: "SYSADMIN",
            },
            { database_name: "DB_A", name: "SALES", owner: "SYSADMIN" },
         ];
         const m = mockConnection(rows);
         const schemas = await getSchemasForConnection(
            snowflakeConn(undefined, undefined),
            m.conn,
         );

         const visible = schemas.filter((s) => !s.isHidden);
         expect(visible.map((s) => s.name)).toEqual(["DB_A.SALES"]);
      });

      it("drops rows that cannot form a DATABASE.SCHEMA name", async () => {
         // A half-populated row would otherwise yield ".FOO" or "DB.", which
         // listTablesForSchema parses into a database that does not exist.
         const rows = [
            { database_name: "", name: "ORPHAN", owner: "SYSADMIN" },
            { database_name: "DB_A", name: "", owner: "SYSADMIN" },
            { database_name: "DB_A", name: "SALES", owner: "SYSADMIN" },
         ];
         const m = mockConnection(rows);
         const schemas = await getSchemasForConnection(
            snowflakeConn(undefined, undefined),
            m.conn,
         );

         expect(schemas.map((s) => s.name)).toEqual(["DB_A.SALES"]);
      });
   });

   describe("snowflake", () => {
      it("compares a lower-case configured name as the catalog stores it", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "snowflake",
            snowflakeConnection: {
               account: "test_account",
               username: "user",
               password: "pass",
               database: "analytics",
               schema: "public",
            },
         };
         const m = mockConnection([
            {
               CATALOG_NAME: "ANALYTICS",
               SCHEMA_NAME: "PUBLIC",
               SCHEMA_OWNER: "SYSADMIN",
            },
         ]);
         const schemas = await getSchemasForConnection(conn, m.conn);

         expect(m.lastSQL).toContain("FROM analytics.INFORMATION_SCHEMA");
         expect(m.lastSQL).toContain("CATALOG_NAME = 'ANALYTICS'");
         expect(m.lastSQL).toContain("SCHEMA_NAME = 'PUBLIC'");
         expect(schemas[0].isDefault).toBe(true);
      });

      it("queries INFORMATION_SCHEMA.SCHEMATA with database filter", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "snowflake",
            snowflakeConnection: {
               account: "test_account",
               username: "user",
               password: "pass",
               database: "MY_DB",
               schema: "PUBLIC",
            },
         };
         const rows = [
            {
               CATALOG_NAME: "MY_DB",
               SCHEMA_NAME: "PUBLIC",
               SCHEMA_OWNER: "SYSADMIN",
            },
            {
               CATALOG_NAME: "MY_DB",
               SCHEMA_NAME: "INFORMATION_SCHEMA",
               SCHEMA_OWNER: "",
            },
         ];
         const m = mockConnection(rows);
         const schemas = await getSchemasForConnection(conn, m.conn);

         expect(m.lastSQL).toContain("INFORMATION_SCHEMA.SCHEMATA");
         expect(m.lastSQL).toContain("CATALOG_NAME = 'MY_DB'");
         expect(schemas).toHaveLength(2);
         expect(schemas.find((s) => s.name === "MY_DB.PUBLIC")?.isDefault).toBe(
            true,
         );
         expect(
            schemas.find((s) => s.name === "MY_DB.INFORMATION_SCHEMA")
               ?.isHidden,
         ).toBe(true);
      });
   });

   describe("duckdb", () => {
      it("queries information_schema.schemata and hides system schemas", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "duckdb",
            duckdbConnection: {},
         };
         const rows = [
            { catalog_name: "main", schema_name: "main" },
            { catalog_name: "main", schema_name: "information_schema" },
            { catalog_name: "system", schema_name: "main" },
         ];
         const m = mockConnection(rows);
         const schemas = await getSchemasForConnection(conn, m.conn);

         expect(schemas).toHaveLength(3);
         const mainMain = schemas.find((s) => s.name === "main.main");
         expect(mainMain?.isDefault).toBe(true);
         expect(mainMain?.isHidden).toBe(false);
         expect(
            schemas.find((s) => s.name === "main.information_schema")?.isHidden,
         ).toBe(true);
         expect(schemas.find((s) => s.name === "system.main")?.isHidden).toBe(
            true,
         );
      });
   });

   describe("motherduck", () => {
      it("queries information_schema.schemata with optional database filter", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "motherduck",
            motherduckConnection: { accessToken: "fake", database: "mydb" },
         };
         const rows = [
            { schema_name: "main" },
            { schema_name: "information_schema" },
         ];
         const m = mockConnection(rows);
         const schemas = await getSchemasForConnection(conn, m.conn);

         expect(m.lastSQL).toContain("catalog_name = 'mydb'");
         expect(schemas).toHaveLength(2);
         expect(schemas.find((s) => s.name === "main")?.isDefault).toBe(true);
         expect(
            schemas.find((s) => s.name === "information_schema")?.isHidden,
         ).toBe(true);
      });
   });

   describe("ducklake", () => {
      it("queries information_schema.schemata filtered by connection name", async () => {
         const conn: ApiConnection = {
            name: "myconn",
            type: "ducklake",
            ducklakeConnection: {
               catalog: {
                  postgresConnection: {
                     host: "localhost",
                     port: 5432,
                     userName: "postgres",
                     password: "",
                     databaseName: "testdb",
                  },
               },
               storage: { bucketUrl: "s3://bucket" },
            },
         };
         const rows = [
            { schema_name: "main" },
            { schema_name: "public" },
            { schema_name: "internal" },
         ];
         const m = mockConnection(rows);
         const schemas = await getSchemasForConnection(conn, m.conn);

         expect(m.lastSQL).toContain("catalog_name = 'myconn'");
         expect(schemas).toHaveLength(3);
         expect(schemas.find((s) => s.name === "main")?.isHidden).toBe(false);
         expect(schemas.find((s) => s.name === "public")?.isHidden).toBe(false);
         expect(schemas.find((s) => s.name === "internal")?.isHidden).toBe(
            true,
         );
      });
   });

   describe("trino", () => {
      it("queries catalog.information_schema.schemata when catalog is set", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "trino",
            trinoConnection: {
               server: "localhost",
               port: 8080,
               catalog: "hive",
            },
         };
         const rows = [
            { schema_name: "default" },
            { schema_name: "information_schema" },
         ];
         const m = mockConnection(rows);
         const schemas = await getSchemasForConnection(conn, m.conn);

         expect(m.lastSQL).toContain("hive.information_schema.schemata");
         expect(schemas).toHaveLength(2);
         expect(schemas.find((s) => s.name === "default")?.isHidden).toBe(
            false,
         );
         expect(
            schemas.find((s) => s.name === "information_schema")?.isHidden,
         ).toBe(true);
      });
   });

   describe("databricks", () => {
      it("queries catalog.information_schema.schemata when defaultCatalog is set", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "databricks",
            databricksConnection: {
               host: "dbc.cloud.databricks.com",
               path: "/sql/1.0/warehouses/abc",
               token: "dapi",
               defaultCatalog: "main",
               defaultSchema: "default",
            },
         };
         const rows = [
            { schema_name: "default" },
            { schema_name: "information_schema" },
         ];
         const m = mockConnection(rows);
         const schemas = await getSchemasForConnection(conn, m.conn);

         expect(m.lastSQL).toContain("main.information_schema.schemata");
         expect(schemas).toHaveLength(2);
         expect(schemas.find((s) => s.name === "default")?.isDefault).toBe(
            true,
         );
         expect(
            schemas.find((s) => s.name === "information_schema")?.isHidden,
         ).toBe(true);
      });

      it("falls back to SHOW CATALOGS when defaultCatalog is unset", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "databricks",
            databricksConnection: {
               host: "dbc.cloud.databricks.com",
               path: "/sql/1.0/warehouses/abc",
               token: "dapi",
            },
         };
         // First runSQL returns catalog list; subsequent runSQL calls (one
         // per catalog) return schema rows. We use a dedicated mock so we
         // can switch behavior across calls.
         let callIndex = 0;
         const calls: string[] = [];
         const fakeConn = {
            runSQL: async (sql: string) => {
               calls.push(sql);
               if (callIndex++ === 0) {
                  return {
                     rows: [{ catalog: "main" }, { catalog: "samples" }],
                  };
               }
               return { rows: [{ schema_name: "default" }] };
            },
         } as unknown as Connection;

         const schemas = await getSchemasForConnection(conn, fakeConn);

         expect(calls[0]).toContain("SHOW CATALOGS");
         expect(
            calls.some((c) => c.includes("main.information_schema.schemata")),
         ).toBe(true);
         expect(
            calls.some((c) =>
               c.includes("samples.information_schema.schemata"),
            ),
         ).toBe(true);
         // Two catalogs each contribute one schema → catalog-qualified names.
         expect(schemas.map((s) => s.name)).toEqual([
            "main.default",
            "samples.default",
         ]);
      });

      it("warns and continues when a catalog rejects information_schema", async () => {
         const conn: ApiConnection = {
            name: "test",
            type: "databricks",
            databricksConnection: {
               host: "dbc.cloud.databricks.com",
               path: "/sql/1.0/warehouses/abc",
               token: "dapi",
            },
         };
         let callIndex = 0;
         const fakeConn = {
            runSQL: async (sql: string) => {
               if (callIndex++ === 0) {
                  return { rows: [{ catalog: "denied" }, { catalog: "ok" }] };
               }
               if (sql.includes("denied")) {
                  throw new Error("USE CATALOG denied");
               }
               return { rows: [{ schema_name: "default" }] };
            },
         } as unknown as Connection;

         const schemas = await getSchemasForConnection(conn, fakeConn);

         // Denied catalog is skipped, ok catalog contributes its schema.
         expect(schemas).toHaveLength(1);
         expect(schemas[0].name).toBe("ok.default");
      });
   });

   it("throws for unsupported connection type", async () => {
      const conn = {
         name: "test",
         type: "unsupported",
      } as unknown as ApiConnection;
      const m = mockConnection();
      await expect(getSchemasForConnection(conn, m.conn)).rejects.toThrow(
         "Unsupported connection type",
      );
   });
});

// ---------------------------------------------------------------------------
// extractErrorDataFromError
// ---------------------------------------------------------------------------
describe("extractErrorDataFromError", () => {
   it("extracts message from Error instance", () => {
      const result = extractErrorDataFromError(new Error("boom"));
      expect(result.error).toBe("boom");
   });

   it("converts string errors", () => {
      const result = extractErrorDataFromError("something went wrong");
      expect(result.error).toBe("something went wrong");
   });

   it("converts non-string non-Error values", () => {
      const result = extractErrorDataFromError(42);
      expect(result.error).toBe("42");
   });

   it("extracts task property when present", () => {
      const err = Object.assign(new Error("fail"), { task: { id: 1 } });
      const result = extractErrorDataFromError(err);
      expect(result.error).toBe("fail");
      expect(result.task).toEqual({ id: 1 });
   });
});

// ---------------------------------------------------------------------------
// publisher proxy introspection
//
// The remote dataplane is the oracle for introspection correctness and is not
// simulated here. These tests cover only this server's own logic: the request
// URL it builds, the auth header, the bare-name table filter, and how it
// surfaces a non-ok / unreachable dataplane (credentials redacted from errors).
// ---------------------------------------------------------------------------
describe("publisher proxy introspection", () => {
   const realFetch = globalThis.fetch;
   let lastRequest:
      | { url: string; headers: Record<string, string> }
      | undefined;

   function stubFetch(
      payload: unknown,
      init: { ok?: boolean; status?: number; body?: string } = {},
   ) {
      lastRequest = undefined;
      const ok = init.ok ?? true;
      globalThis.fetch = (async (url: unknown, opts?: RequestInit) => {
         lastRequest = {
            url: String(url),
            headers: (opts?.headers as Record<string, string>) ?? {},
         };
         return {
            ok,
            status: init.status ?? (ok ? 200 : 500),
            json: async () => payload,
            text: async () => init.body ?? "",
         } as Response;
      }) as typeof fetch;
   }

   afterEach(() => {
      globalThis.fetch = realFetch;
   });

   const conn: ApiConnection = {
      name: "analytics",
      type: "publisher",
      publisherConnection: {
         connectionUri:
            "https://org.data.example.com/api/v0/environments/proj/connections/analytics",
         accessToken: "jwt-token",
      },
   };
   // No malloyConnection is used for the publisher path.
   const noConn = undefined as unknown as Connection;

   it("forwards GET /schemas to the connectionUri with a bearer token", async () => {
      const schemas = [{ name: "main", isHidden: false, isDefault: true }];
      stubFetch(schemas);
      const result = await getSchemasForConnection(conn, noConn);

      expect(lastRequest?.url).toBe(
         "https://org.data.example.com/api/v0/environments/proj/connections/analytics/schemas",
      );
      expect(lastRequest?.headers["Authorization"]).toBe("Bearer jwt-token");
      expect(result).toEqual(schemas);
   });

   it("reads the remote's table with include=collations, relaying only its collation fields as host", async () => {
      stubFetch({
         resource: "sales.orders",
         source: '{"fields":[]}',
         asOf: "2026-11-28T00:00:00.000Z",
         columns: [
            {
               name: "email",
               type: "string",
               nativeType: "STRING",
               collation: "bigquery:und:ci",
               sample: "a-row-value",
            },
         ],
         defaultCollation: "binary",
         rows: [{ email: "a-row-value" }],
      });
      const collations = await forwardedTableCollations(
         conn,
         "sales",
         "sales.orders",
      );
      expect(lastRequest?.url).toBe(
         "https://org.data.example.com/api/v0/environments/proj/connections/analytics/schemas/sales/tables/sales.orders?include=collations",
      );
      expect(lastRequest?.headers["Authorization"]).toBe("Bearer jwt-token");
      // The remote's collation fields, and nothing else it sends.
      expect(collations).toEqual({
         method: "host",
         asOf: "2026-11-28T00:00:00.000Z",
         columns: [
            {
               name: "email",
               nativeType: "STRING",
               collation: "bigquery:und:ci",
            },
         ],
         defaultCollation: "binary",
      });
   });

   it("relays the remote's relationKind only when it is a documented kind", async () => {
      for (const [sent, relayed] of [
         ["table", "table"],
         ["view", "view"],
         ["materialized_view", "materialized_view"],
         // A spelling no release shipped is not a kind.
         ["materialized view", undefined],
         ["a-row-value", undefined],
         [7, undefined],
      ] as const) {
         stubFetch({
            resource: "s.t",
            asOf: "2026-11-28T00:00:00.000Z",
            relationKind: sent,
            defaultCollation: "binary",
         });
         const collations = await forwardedTableCollations(conn, "s", "s.t");
         expect(collations?.relationKind).toBe(relayed);
      }
   });

   it("relays the remote's collationRead only when it is a documented one", async () => {
      for (const [sent, relayed] of [
         ["information_schema", "information_schema"],
         ["table_metadata", "table_metadata"],
         // A spelling no release shipped is not a read.
         ["catalog", undefined],
         ["tables.get", undefined],
         ["a-row-value", undefined],
      ] as const) {
         stubFetch({
            resource: "s.t",
            asOf: "2026-11-28T00:00:00.000Z",
            collationRead: sent,
            defaultCollation: "binary",
         });
         const collations = await forwardedTableCollations(conn, "s", "s.t");
         expect(collations?.collationRead).toBe(relayed);
      }
   });

   it("reads a remote table answer with no collation fields as collationUnsupported", async () => {
      stubFetch({ resource: "s.t", columns: [{ name: "a", type: "int" }] });
      expect(await forwardedTableCollations(conn, "s", "s.t")).toMatchObject({
         method: "host",
         collationUnsupported:
            "The remote connection does not report collations",
      });
   });

   it("proves no table from an answer whose column list it cut or could not relay whole", async () => {
      const collated = {
         name: "email",
         nativeType: "STRING",
         collation: "bigquery:und:ci",
      };
      const binaryColumns = (n: number) =>
         Array.from({ length: n }, (_, i) => ({
            name: `c${i}`,
            nativeType: "STRING",
            collation: "binary",
         }));
      for (const columns of [
         // Past the relay's 10,000 entries: the collated one is cut.
         [...binaryColumns(10_000), collated],
         // A column with no native type is dropped: here the collated one.
         [...binaryColumns(2), { name: "email", collation: "bigquery:und:ci" }],
      ]) {
         stubFetch({
            asOf: "2026-11-28T00:00:00.000Z",
            relationKind: "table",
            collationRead: "information_schema",
            defaultCollation: "binary",
            columns,
         });
         const relayed = await forwardedTableCollations(conn, "s", "s.t");
         expect(relayed?.collationUnsupported).toBe(RELAYED_COLUMNS_CUT);
         expect(relayed?.defaultCollation).toBeUndefined();
         expect(relayed?.columns?.some((c) => "collation" in c)).toBe(false);
         // Before, the list relayed as complete and every string binary.
         expect(hostCollated(relayed)).toBeUndefined();
         // With no default collation the answer never claimed one, so it
         // reads as a host that does not report collations: still unproved.
         stubFetch({
            asOf: "2026-11-28T00:00:00.000Z",
            relationKind: "table",
            collationRead: "information_schema",
            columns,
         });
         const bare = await forwardedTableCollations(conn, "s", "s.t");
         expect(bare?.collationUnsupported).toBe(
            "The remote connection does not report collations",
         );
         expect(hostCollated(bare)).toBeUndefined();
      }
      // The same answer with nothing cut still proves.
      stubFetch({
         asOf: "2026-11-28T00:00:00.000Z",
         relationKind: "table",
         collationRead: "information_schema",
         defaultCollation: "binary",
         columns: [...binaryColumns(2), collated],
      });
      const whole = await forwardedTableCollations(conn, "s", "s.t");
      expect(whole?.collationUnsupported).toBeUndefined();
      expect(hostCollated(whole)).toEqual(new Map([["email", "und:ci"]]));
   });

   it("forwards stats on the same path shape, relayed as host", async () => {
      stubFetch({
         status: "answered",
         resource: "sales.orders",
         method: "catalog",
         asOf: "2026-11-28T00:00:00.000Z",
         rowCount: 5,
         bytes: 100,
         lastModified: null,
      });
      const stats = await forwardedTableStats(conn, "sales", "sales.orders");
      expect(lastRequest?.url).toEndWith("/tables/sales.orders/stats");
      expect(stats).toMatchObject({ method: "host", rowCount: 5, bytes: 100 });
   });

   it("relays only documented values of documented types, bounded", async () => {
      stubFetch({
         status: "answered",
         rowCount: [{ ssn: "123-45-6789", name: "alice" }],
         rowCountBand: { low: 1, high: 2, rows: [{ ssn: "987" }] },
         bytes: { rows: [[1, 2, 3]] },
         lastModified: { nested: true },
         defaultCollation: { rows: ["x"] },
         columns: [
            { name: "a", nativeType: "INT", rows: ["alice"] },
            { name: { ssn: "1" }, nativeType: "INT" },
            "alice",
         ],
         reason: "R".repeat(5_000),
         collationUnsupported: "not read here",
         extra: "dropped",
      });
      const out = (await forwardedTableStats(conn, "s", "t")) as Record<
         string,
         unknown
      >;
      expect(out.rowCount).toBeUndefined();
      expect(out.bytes).toBeUndefined();
      expect(out.lastModified).toBeUndefined();
      expect(out.extra).toBeUndefined();
      expect(out.columns).toBeUndefined();
      expect(out.rowCountBand).toEqual({ low: 1, high: 2 });
      expect(String(out.reason).length).toBeLessThanOrEqual(1_000);
      expect(JSON.stringify(out)).not.toContain("alice");
      expect(out.method).toBe("host");
      const collations = (await forwardedTableCollations(
         conn,
         "s",
         "t",
      )) as unknown as Record<string, unknown>;
      expect(collations.defaultCollation).toBeUndefined();
      expect(collations.columns).toEqual([{ name: "a", nativeType: "INT" }]);
      expect(JSON.stringify(collations)).not.toContain("alice");
   });

   it("refuses a remote answer larger than a metadata answer can be", async () => {
      globalThis.fetch = (async () =>
         new Response(JSON.stringify({ reason: "x".repeat(2_000_000) }), {
            status: 200,
            headers: { "Content-Type": "application/json" },
         })) as unknown as typeof fetch;
      await expect(forwardedTableStats(conn, "s", "t")).rejects.toThrow(
         "larger than",
      );
   });

   it("reads only the first bytes of a remote's error answer", async () => {
      let pulled = 0;
      const chunk = new TextEncoder().encode("e".repeat(64 * 1024));
      const body = new ReadableStream<Uint8Array>({
         pull(controller) {
            pulled += chunk.byteLength;
            if (pulled > 50 * 1024 * 1024) controller.close();
            else controller.enqueue(chunk);
         },
      });
      globalThis.fetch = (async () =>
         new Response(body, { status: 500 })) as unknown as typeof fetch;
      await expect(forwardedTableStats(conn, "s", "t")).rejects.toThrow(
         "(500)",
      );
      // A 50 MB body stops after a chunk or two, not read whole.
      expect(pulled).toBeLessThan(1024 * 1024);
   });

   it("reads a remote that does not serve the operation as unsupported", async () => {
      stubFetch(undefined, {
         ok: false,
         status: 404,
         body: "<pre>Cannot GET /x</pre>",
      });
      const answer = await forwardedTableStats(conn, "s", "s.t");
      expect(answer).toMatchObject({
         status: "unsupported",
         method: "host",
         resource: "s.t",
      });
   });

   it("relays a remote's JSON 404 (no such table) as a failure", async () => {
      stubFetch(undefined, {
         ok: false,
         status: 404,
         body: '{"code":404,"message":"Table s.t not found"}',
      });
      await expect(forwardedTableCollations(conn, "s", "s.t")).rejects.toThrow(
         "(404)",
      );
   });

   it("answers nothing for a direct connection", async () => {
      expect(
         await forwardedTableStats(
            { name: "pg", type: "postgres" },
            "s",
            "s.t",
         ),
      ).toBeUndefined();
      expect(
         await forwardedTableCollations(
            { name: "pg", type: "postgres" },
            "s",
            "s.t",
         ),
      ).toBeUndefined();
   });

   it("omits the Authorization header when no accessToken is configured", async () => {
      const tokenless: ApiConnection = {
         name: "analytics",
         type: "publisher",
         publisherConnection: {
            connectionUri:
               "https://org.data.example.com/api/v0/environments/proj/connections/analytics",
         },
      };
      stubFetch([]);
      await getSchemasForConnection(tokenless, noConn);
      expect(lastRequest?.headers["Authorization"]).toBeUndefined();
   });

   it("forwards GET /schemas/<schema>/tables and returns all tables when unfiltered", async () => {
      const tables = [
         { resource: "main.orders" },
         { resource: "main.customers" },
      ];
      stubFetch(tables);
      const result = await listTablesForSchema(conn, "main", noConn);

      expect(lastRequest?.url).toBe(
         "https://org.data.example.com/api/v0/environments/proj/connections/analytics/schemas/main/tables",
      );
      expect(result).toEqual(tables);
   });

   it("URL-encodes the schema name in the tables path", async () => {
      stubFetch([]);
      await listTablesForSchema(conn, "weird schema/name", noConn);
      expect(lastRequest?.url).toContain(
         "/schemas/weird%20schema%2Fname/tables",
      );
   });

   it("filters by bare table name across schema- and catalog-qualified resources", async () => {
      const tables = [
         { resource: "main.orders" }, // "<schema>.<table>"
         { resource: "cat.main.customers" }, // "<catalog>.<schema>.<table>"
         { resource: "main.events" },
      ];
      stubFetch(tables);
      const result = await listTablesForSchema(conn, "main", noConn, [
         "orders",
         "customers",
      ]);
      expect(result.map((t) => t.resource)).toEqual([
         "main.orders",
         "cat.main.customers",
      ]);
   });

   it("returns an empty list when the filter matches nothing (not all rows)", async () => {
      stubFetch([{ resource: "main.orders" }]);
      const result = await listTablesForSchema(conn, "main", noConn, [
         "nonexistent",
      ]);
      expect(result).toEqual([]);
   });

   it("throws an actionable error on a non-ok dataplane response", async () => {
      stubFetch(null, { ok: false, status: 403, body: "forbidden" });
      await expect(getSchemasForConnection(conn, noConn)).rejects.toThrow(
         "failed (403): forbidden",
      );
   });

   it("redacts URL-embedded credentials from error messages", async () => {
      const withCreds: ApiConnection = {
         name: "analytics",
         type: "publisher",
         publisherConnection: {
            connectionUri:
               "https://user:secret@org.data.example.com/api/v0/environments/proj/connections/analytics",
         },
      };
      stubFetch(null, { ok: false, status: 500, body: "boom" });
      await expect(getSchemasForConnection(withCreds, noConn)).rejects.toThrow(
         /Publisher dataplane request to https:\/\/org\.data\.example\.com.*failed \(500\)/,
      );
      await expect(
         getSchemasForConnection(withCreds, noConn),
      ).rejects.not.toThrow(/secret/);
   });

   it("surfaces a network-level failure with the connection name and no token", async () => {
      globalThis.fetch = (async () => {
         throw new Error("ECONNREFUSED");
      }) as unknown as typeof fetch;
      await expect(getSchemasForConnection(conn, noConn)).rejects.toThrow(
         'failed for connection "analytics": ECONNREFUSED',
      );
   });
});

// ---------------------------------------------------------------------------
// listTablesForSchema — bigquery (project-qualified dataset)
// ---------------------------------------------------------------------------
describe("forwardsTableReads", () => {
   it("is true for the publisher type alone, by its introspector's own flag", () => {
      const forwarding = Object.keys(CONNECTION_DIALECTS).filter((type) =>
         forwardsTableReads({ name: "c", type } as ApiConnection),
      );
      expect(forwarding).toEqual(["publisher"]);
   });
});

describe("listTablesForSchema bigquery", () => {
   const bqConnection = {
      name: "bq",
      type: "bigquery",
      bigqueryConnection: {
         defaultProjectId: "default-proj",
         serviceAccountKeyJson: JSON.stringify({ project_id: "default-proj" }),
      },
   } as unknown as ApiConnection;
   const malloyConn = {} as unknown as Connection;
   // Records bigquery.dataset() calls so tests can assert how a (possibly
   // project-qualified) schema name is split into datasetId + projectId.
   const bqDatasetCalls: Array<{ id: string; options?: unknown }> = [];
   let datasetSpy: ReturnType<typeof spyOn>;
   beforeEach(() => {
      bqDatasetCalls.length = 0;
      datasetSpy = spyOn(BigQuery.prototype, "dataset").mockImplementation(((
         id: string,
         options?: unknown,
      ) => {
         bqDatasetCalls.push({ id, options });
         return { getTables: async () => [[]] };
      }) as never);
   });
   afterEach(() => datasetSpy.mockRestore());

   it("splits a project-qualified schema into a bare dataset id + projectId", async () => {
      await listTablesForSchema(bqConnection, "myproj.myds", malloyConn);
      expect(bqDatasetCalls).toHaveLength(1);
      expect(bqDatasetCalls[0]?.id).toBe("myds");
      expect(bqDatasetCalls[0]?.options).toEqual({ projectId: "myproj" });
   });

   it("splits on the last dot so domain-scoped project ids survive", async () => {
      await listTablesForSchema(
         bqConnection,
         "domain.com:proj.myds",
         malloyConn,
      );
      expect(bqDatasetCalls[0]?.id).toBe("myds");
      expect(bqDatasetCalls[0]?.options).toEqual({
         projectId: "domain.com:proj",
      });
   });

   it("passes a bare dataset name through unqualified", async () => {
      await listTablesForSchema(bqConnection, "myds", malloyConn);
      expect(bqDatasetCalls).toHaveLength(1);
      expect(bqDatasetCalls[0]?.id).toBe("myds");
      expect(bqDatasetCalls[0]?.options).toBeUndefined();
   });
});

describe("SQL escaping and identifier validation", () => {
   it("writes each connection type's own literal", async () => {
      const { sqlLiteralForType } = await import("./db_utils");
      // Malloy's own literal (Dialect.sqlLiteralString) for Snowflake and
      // Databricks: a backslash doubled and the quote escaped with one, so
      // the value cannot end its literal early.
      for (const dialect of ["snowflake", "databricks"]) {
         expect(sqlLiteralForType("x\\' OR 1=1 #", dialect)).toBe(
            "'x\\\\\\' OR 1=1 #'",
         );
      }
      // MySQL keeps its spelling, byte for byte.
      expect(sqlLiteralForType("x\\' OR 1=1 #", "mysql")).toBe(
         "'x\\\\'' OR 1=1 #'",
      );
      // Doubled dialects: a backslash is an ordinary character, so doubling it
      // would corrupt a legitimate name like a Postgres schema `data\archive`.
      for (const dialect of [
         "postgres",
         "duckdb",
         "motherduck",
         "ducklake",
         "trino",
      ]) {
         expect(sqlLiteralForType("data\\archive", dialect)).toBe(
            "'data\\archive'",
         );
      }
      expect(sqlLiteralForType("data\\archive", "sqlserver")).toBe(
         "N'data\\archive'",
      );
      expect(sqlLiteralForType("o'brien", "snowflake")).toBe("'o\\'brien'");
      expect(sqlLiteralForType("o'brien")).toBe("'o''brien'");
      expect(sqlLiteralForType("plain", "postgres")).toBe("'plain'");
   });

   it("refuses to build a BigQuery literal rather than mis-escaping one", async () => {
      const { sqlLiteralForType } = await import("./db_utils");
      // Nothing reaches it today (BigQuery introspects through its client,
      // building no SQL), so this pins the failure DIRECTION for whoever adds
      // the first BigQuery SQL path: throw, rather than build one unreviewed.
      expect(() => sqlLiteralForType("o'brien", "bigquery")).toThrow(
         /Cannot build a SQL literal for "bigquery"/,
      );
   });

   it("rejects an identifier that is not a plain name", async () => {
      const { assertSafeSqlIdentifier } = await import("./db_utils");
      // The payload that would otherwise reach a raw identifier position and
      // return real row values from a tool that promises it returns none.
      expect(() =>
         assertSafeSqlIdentifier(
            "(SELECT c1 AS TABLE_NAME FROM customers) x --",
            "catalog name",
         ),
      ).toThrow();
      expect(() => assertSafeSqlIdentifier("a.b", "catalog name")).toThrow();
      expect(() => assertSafeSqlIdentifier("", "catalog name")).toThrow();
      expect(() => assertSafeSqlIdentifier("1abc", "catalog name")).toThrow();
   });

   it("accepts the identifier shapes real catalogs use", async () => {
      const { assertSafeSqlIdentifier } = await import("./db_utils");
      for (const ok of ["memory", "my_catalog", "_x", "c$1"]) {
         expect(assertSafeSqlIdentifier(ok, "catalog name")).toBe(ok);
      }
   });
});

describe("identifier rejection survives the dialect catch blocks", () => {
   // The guard was wired INSIDE a try whose catch rewrapped everything as a
   // plain Error, so on Snowflake, Trino and Databricks a rejected identifier
   // reached the caller as an "unexpected internal error, try again later".
   // Testing the helper alone (above) would not have caught that: all three
   // call sites could be deleted and this file would stay green.
   const dialects = [
      { type: "snowflake", conn: { snowflakeConnection: { database: "db" } } },
      { type: "trino", conn: { trinoConnection: {} } },
      { type: "databricks", conn: { databricksConnection: {} } },
   ] as const;

   for (const { type, conn } of dialects) {
      it(`surfaces an InvalidArgumentError, not a wrapped Error, on ${type}`, async () => {
         const { listTablesForSchema } = await import("./db_utils");
         const { BadRequestError, InvalidArgumentError } = await import(
            "../errors"
         );
         const malloyConnection = {
            runSQL: async () => {
               throw new Error("should not be reached");
            },
         };
         let thrown: unknown;
         try {
            await listTablesForSchema(
               { name: "c", type, ...conn } as never,
               // A catalog segment that is not a plain identifier.
               "evil; DROP TABLE t; --.public",
               malloyConnection as never,
            );
         } catch (error) {
            thrown = error;
         }
         // The subclass is what keeps the MCP layer from answering a bad
         // argument with Malloy syntax advice; the base class is what keeps it
         // an HTTP 400. Both matter, so both are asserted.
         expect(thrown).toBeInstanceOf(InvalidArgumentError);
         expect(thrown).toBeInstanceOf(BadRequestError);
      });
   }
});

describe("catalog names in the schema listings are validated too", () => {
   // The last instance of the raw-interpolation shape, in getSchemasForTrino
   // and getSchemasForDatabricks. Config-derived rather than caller-derived, so
   // not a vulnerability, but an untested fix is how the previous round's
   // extracted-but-never-wired helper got through: assert runSQL is never
   // reached, not merely that something threw.
   const dialects = [
      {
         type: "trino",
         conn: { trinoConnection: { catalog: "evil; DROP TABLE t; --" } },
      },
      {
         type: "databricks",
         conn: {
            databricksConnection: { defaultCatalog: "evil; DROP TABLE t; --" },
         },
      },
   ] as const;

   for (const { type, conn } of dialects) {
      it(`rejects an unsafe configured catalog on ${type} before running SQL`, async () => {
         const { getSchemasForConnection } = await import("./db_utils");
         const { InvalidArgumentError } = await import("../errors");
         let ranSQL = false;
         const malloyConnection = {
            runSQL: async () => {
               ranSQL = true;
               return { rows: [] };
            },
         };
         let thrown: unknown;
         try {
            await getSchemasForConnection(
               { name: "c", type, ...conn } as never,
               malloyConnection as never,
            );
         } catch (error) {
            thrown = error;
         }
         expect(thrown).toBeInstanceOf(InvalidArgumentError);
         expect(ranSQL).toBe(false);
      });
   }
});

describe("an unclassified dialect fails loudly", () => {
   // The classification has been wrong three times in this file's history. A
   // dialect added to the dispatch switch but not to either escape set must not
   // inherit quote-doubling silently, because doubling alone on a
   // backslash-escaping dialect is exploitable rather than merely cosmetic.
   it("throws for a type that is given but unrecognised", async () => {
      const { sqlLiteralForType } = await import("./db_utils");
      expect(() => sqlLiteralForType("x", "some_new_warehouse")).toThrow(
         /Unclassified SQL dialect/,
      );
   });

   it("still doubles quotes when no dialect is supplied at all", async () => {
      const { sqlLiteralForType } = await import("./db_utils");
      expect(sqlLiteralForType("o'brien")).toBe("'o''brien'");
   });

   // Kyle verified this by hand in review, against api-doc.yaml, which is the
   // right source but the wrong mechanism: the next dialect added to the enum
   // would inherit quote-doubling silently and nobody would be checking. Read
   // the enum rather than restating it, so the two cannot drift. Behavioural on
   // purpose, so it needs no new exports from the module under test.
   it("classifies every connection type in the api-doc enum", async () => {
      const { sqlLiteralForType } = await import("./db_utils");
      const { readFileSync } = await import("node:fs");
      const { resolve } = await import("node:path");
      // Same resolution style as theme_key_parity.spec.ts, the other spec that
      // reads this file as the shared contract.
      // Normalised for the same reason as connection_public_view.spec.ts: the
      // anchor below is "\n    Connection:\n", which a CRLF checkout never
      // matches, so this would fail on Windows CI over a newline convention.
      const apiDoc = readFileSync(
         resolve(import.meta.dir, "../../../../api-doc.yaml"),
         "utf8",
      ).replace(/\r\n/g, "\n");
      // Anchor on the schema key rather than its description prose, which is
      // free text and has been reworded under this test.
      const start = apiDoc.indexOf("\n    Connection:\n");
      expect(start).toBeGreaterThan(-1);
      const enumAt = apiDoc.indexOf("enum:", start);
      const types = [
         ...apiDoc
            .slice(enumAt, apiDoc.indexOf("]", enumAt))
            .matchAll(/^\s+(\w+),$/gm),
      ].map((m) => m[1]);
      // Guard the extraction itself: a regex that silently matched nothing
      // would make this test vacuously pass.
      expect(types).toContain("postgres");
      expect(types).toContain("bigquery");
      // A loose floor, not the exact count: pinning 10 would fail spuriously
      // the day a dialect is legitimately removed, and the two names above
      // already prove the extraction found the right block.
      expect(types.length).toBeGreaterThan(5);

      for (const type of types) {
         // Either it produces a literal, or it refuses for a NAMED reason.
         // "Unclassified" means nobody decided, which is the state this test
         // exists to prevent.
         try {
            expect(typeof sqlLiteralForType("o'brien", type)).toBe("string");
         } catch (error) {
            expect((error as Error).message).toContain(
               "Cannot build a SQL literal",
            );
            expect((error as Error).message).not.toContain("Unclassified");
         }
      }
   });
});

describe("the identifier guard rejects the SQL comment token", () => {
   // A hyphen was in the accepted charset and looked harmless. Two of them are
   // the SQL line-comment token, so `a--b.public` executed as `FROM a` with the
   // rest of the query commented away, which can return row values from a tool
   // documented never to return one.
   it("rejects a doubled hyphen, which comments out the rest of the query", async () => {
      const { assertSafeSqlIdentifier } = await import("./db_utils");
      expect(() => assertSafeSqlIdentifier("a--b", "catalog name")).toThrow();
      expect(() =>
         assertSafeSqlIdentifier("cat--x", "database name"),
      ).toThrow();
   });

   it("rejects a single hyphen too, since no dialect reaching here accepts one bare", async () => {
      const { assertSafeSqlIdentifier } = await import("./db_utils");
      expect(() => assertSafeSqlIdentifier("MY-CAT", "catalog name")).toThrow();
   });
});

describe("the rejection message matches what the guard actually accepts", () => {
   // The charset lost its hyphen but this message kept advertising one, so an
   // agent was told its rejected value matched the stated format and had no
   // repair available: the retry loop, arriving through the error text. Three
   // times in this feature's history the code changed and what it says about
   // itself did not, so the two are pinned together here.
   it("does not offer a character the guard rejects", async () => {
      const { assertSafeSqlIdentifier } = await import("./db_utils");
      let message = "";
      try {
         assertSafeSqlIdentifier("bad value", "catalog name");
      } catch (error) {
         message = (error as Error).message;
      }
      expect(message).toContain("plain identifier");
      // Every character class the message names must genuinely be accepted.
      for (const [named, sample] of [
         ["letters", "abc"],
         ["digits", "a1"],
         ["underscore", "a_b"],
         ["dollar", "a$b"],
      ] as const) {
         expect(message).toContain(named);
         expect(assertSafeSqlIdentifier(sample, "x")).toBe(sample);
      }
      expect(message).not.toContain("hyphen");
   });
});

// ---------------------------------------------------------------------------
// A raw Azure URL is read only inside a configured attachment
// ---------------------------------------------------------------------------
describe("listTablesForSchema: Azure file URLs", () => {
   const attached = (fileUrl: string): ApiConnection => ({
      name: "lake",
      type: "duckdb",
      duckdbConnection: {
         attachedDatabases: [
            {
               name: "az_files",
               type: "azure",
               azureConnection: {
                  authType: "sas_token",
                  sasUrl: fileUrl,
               },
            },
         ],
      },
   });
   const describeRows = [{ column_name: "id", column_type: "INTEGER" }];

   it.each([
      "https://internal.example/c/x.parquet",
      "https://acct.blob.core.windows.net/other-container/x.parquet",
      "https://other.blob.core.windows.net/data/x.parquet",
      "abfss://other.dfs.core.windows.net/data/x.parquet",
      "az://other.blob.core.windows.net/data/x.parquet",
   ])(
      "refuses %s, which no attachment covers, without reading it",
      async (url) => {
         const m = mockConnection(describeRows);
         await expect(
            listTablesForSchema(
               attached(
                  "https://acct.blob.core.windows.net/data/a.parquet?sv=1&sig=s",
               ),
               url,
               m.conn,
            ),
         ).rejects.toBeInstanceOf(BadRequestError);
         expect(m.lastSQL).toBe("");
      },
   );

   it("refuses a URL on a connection with no Azure attachment", async () => {
      const m = mockConnection(describeRows);
      await expect(
         listTablesForSchema(
            { name: "plain", type: "duckdb", duckdbConnection: {} },
            "https://acct.blob.core.windows.net/data/x.parquet",
            m.conn,
         ),
      ).rejects.toBeInstanceOf(BadRequestError);
      expect(m.lastSQL).toBe("");
   });

   it("reads a file inside the attachment's container", async () => {
      const m = mockConnection(describeRows);
      const tables = await listTablesForSchema(
         attached(
            "https://acct.blob.core.windows.net/data/a.parquet?sv=1&sig=s",
         ),
         "https://acct.blob.core.windows.net/data/sub/x.parquet",
         m.conn,
      );
      expect(tables).toHaveLength(1);
      expect(m.lastSQL).toContain(
         "acct.blob.core.windows.net/data/sub/x.parquet",
      );
   });
});

describe("validateAzureUrl", () => {
   const ok = [
      "https://acct.blob.core.windows.net/data/x.parquet",
      "abfss://data@acct.dfs.core.windows.net/sub/x.CSV?sas=1",
      "az://data/sub/*.parquet",
      "https://acct.blob.core.windows.net/data/**",
   ];
   for (const url of ok) {
      it(`accepts ${url}`, () => {
         expect(() => validateAzureUrl(url, "url")).not.toThrow();
      });
   }

   const bad = [
      "ftp://acct/data/x.parquet",
      "https://acct.blob.core.windows.net/data/x.txt",
      "https://acct.blob.core.windows.net/data/sub/*/*.parquet",
      "https://acct.blob.core.windows.net/data/a*b/x.parquet",
   ];
   for (const url of bad) {
      it(`rejects ${url}`, () => {
         expect(() => validateAzureUrl(url, "url")).toThrow(BadRequestError);
      });
   }
});
