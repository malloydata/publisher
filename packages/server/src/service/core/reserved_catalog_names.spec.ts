// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A reserved catalog name never reaches an ATTACH. API validation refuses it
// first (connection_config.spec.ts); these cover the last check at the attach
// sites, against a real DuckDB instance: the attach fails with the refusal
// and the instance keeps answering.
import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import type { components } from "../../api";
import { installSettings } from "../../test_helpers/settings_env";
import {
   attachDuckLakeReadOnly,
   attachDuckLakeReadWrite,
} from "../connections/connection";
import {
   createIsolatedBuildSession,
   type IsolatedSessionConnection,
} from "../materialization/run/materialization_build_session";
import {
   assertAttachableCatalogName,
   isReservedDuckDBCatalogName,
   RESERVED_DUCKDB_CATALOG_NAMES,
} from "./reserved_catalog_names";

let restoreSettings: () => void;
beforeAll(() => {
   restoreSettings = installSettings().restore;
});
afterAll(() => restoreSettings());

// Every case gets a private DuckDB instance (a unique working directory is
// part of the instance's share key), disposed after it. A `:memory:`
// DuckDBConnection may join an instance other connections in this process
// share, so a table or an attach one case leaves would reach the next case,
// or another spec file in the same process.
let conn: IsolatedSessionConnection;
let dispose: (() => Promise<void>) | undefined;
function isolatedInstance(): IsolatedSessionConnection {
   const isolated = createIsolatedBuildSession("reserved_catalog_names");
   dispose = isolated.dispose;
   conn = isolated.session;
   return conn;
}
afterEach(async () => {
   await dispose?.();
   dispose = undefined;
});

const CASE_VARIANTS = RESERVED_DUCKDB_CATALOG_NAMES.flatMap((name) => [
   name,
   name.toUpperCase(),
   name[0].toUpperCase() + name.slice(1),
]);

describe("isReservedDuckDBCatalogName", () => {
   it.each(CASE_VARIANTS)("holds %p reserved", (name) => {
      expect(isReservedDuckDBCatalogName(name)).toBe(true);
      expect(() => assertAttachableCatalogName(name)).toThrow(
         /DuckDB reserves/,
      );
   });

   it.each(["lake", "maintenance", "temp_db", "systems", "memory2", ""])(
      "leaves %p alone",
      (name) => {
         expect(isReservedDuckDBCatalogName(name)).toBe(false);
         expect(() => assertAttachableCatalogName(name)).not.toThrow();
      },
   );
});

describe("the pinned DuckDB still keeps these names for itself", () => {
   // If DuckDB stops reserving one of these, the set can shrink; if this
   // fails, read its release notes before changing either side.
   it.each(["main", "system", "temp"])(
      "refuses a plain ATTACH as %p, and keeps answering",
      async (name) => {
         isolatedInstance();
         await expect(
            conn.runSQL(`ATTACH ':memory:' AS "${name}"`),
         ).rejects.toThrow(/reserved name/);
         const { rows } = await conn.runSQL("SELECT 42 AS answer");
         expect(rows).toEqual([{ answer: 42 }]);
      },
   );

   // Publisher reads these schemas unqualified on shared instances.
   it.each([
      [
         "information_schema",
         "SELECT count(*) AS n FROM information_schema.tables",
      ],
      ["pg_catalog", "SELECT count(*) AS n FROM pg_catalog.pg_namespace"],
   ])(
      "still resolves an unqualified read of %p through the built-in schema only",
      async (name, read) => {
         isolatedInstance();
         await conn.runSQL(read);
         await conn.runSQL(`ATTACH ':memory:' AS "${name}"`);
         await expect(conn.runSQL(read)).rejects.toThrow(/Ambiguous/);
      },
   );

   it("holds memory as the instance's own primary catalog", async () => {
      isolatedInstance();
      const { rows } = await conn.runSQL(
         "SELECT database_name FROM duckdb_databases() ORDER BY 1",
      );
      expect(rows.map((r) => r.database_name)).toContain("memory");
   });
});

describe("a DuckLake attach under a reserved name", () => {
   type DucklakeConnection = components["schemas"]["DucklakeConnection"];
   const config: DucklakeConnection = {
      catalog: {
         postgresConnection: {
            host: "127.0.0.1",
            port: 5432,
            databaseName: "catalog",
            userName: "u",
            password: "p",
         },
      },
      storage: { bucketUrl: "/tmp/lake" },
   };

   it.each([
      "main",
      "Memory",
      "system",
      "TEMP",
      "information_schema",
      "PG_Catalog",
   ])(
      "fails before anything runs as %p, and the instance keeps answering",
      async (name) => {
         isolatedInstance();
         await conn.runSQL("CREATE TABLE kept AS SELECT 1 AS x");
         for (const attach of [
            attachDuckLakeReadOnly,
            attachDuckLakeReadWrite,
         ]) {
            await expect(attach(conn, name, config)).rejects.toThrow(
               /DuckDB reserves/,
            );
         }
         const { rows } = await conn.runSQL("SELECT x FROM kept");
         expect(rows).toEqual([{ x: 1 }]);
      },
   );
});
