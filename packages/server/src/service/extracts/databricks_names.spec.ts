// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { components } from "../../api";
import {
   databricksHostName,
   databricksNameParts,
   databricksSettingName,
} from "./databricks_names";
import { unqualifiedRead } from "./extract_binding";
import { connectionIdentityOf } from "./extract_connection_identity";

type ApiConnection = components["schemas"]["Connection"];

describe("Databricks names", () => {
   it("splits a table path by its backtick rules and lower-cases every part", () => {
      expect(databricksNameParts("Main.Sales.Orders")).toEqual([
         "main",
         "sales",
         "orders",
      ]);
      expect(databricksNameParts("`my.cat`.`Sales`.t")).toEqual([
         "my.cat",
         "sales",
         "t",
      ]);
      expect(databricksNameParts('"main".sales.t')).toBeUndefined();
      expect(databricksNameParts("main..t")).toBeUndefined();
   });

   it("reads a default catalog or schema as the one name it is, else as written", () => {
      expect(databricksSettingName("Sales")).toBe("sales");
      expect(databricksSettingName("`Sales`")).toBe("sales");
      expect(databricksSettingName("my-cat")).toEqual({ raw: "my-cat" });
      expect(databricksSettingName(" ")).toBeUndefined();
      expect(databricksSettingName(undefined)).toBeUndefined();
   });

   it("reads a workspace host as the workspace, whatever its spelling", () => {
      for (const host of [
         "adb-1.azuredatabricks.net",
         "https://ADB-1.azuredatabricks.net/",
         "https://adb-1.azuredatabricks.net:443/sql/1.0",
         "adb-1.azuredatabricks.net.",
      ]) {
         expect(databricksHostName(host)).toBe("adb-1.azuredatabricks.net");
      }
      expect(databricksHostName("https://user:pw@adb-1.net")).toBe("adb-1.net");
      expect(databricksHostName("")).toBeUndefined();
   });
});

describe("a Databricks extract's table qualification", () => {
   // A Databricks path is never a file, so the verdict is a refusal or none.
   const read = (path: string) =>
      unqualifiedRead("q", "dbx", path, "databricks", "/pkg") as
         | { code: string; message: string }
         | undefined;

   it("admits a table that names its catalog and schema, quoted or not", () => {
      expect(read("main.sales.orders")).toBeUndefined();
      expect(read("`my.cat`.`sales`.`orders`")).toBeUndefined();
   });

   it("refuses one that leaves a part to the session, naming the parts to add", () => {
      expect(read("sales.orders")).toEqual({
         code: "extract-table-unqualified",
         message:
            "q reads sales.orders on dbx without naming its catalog and schema: an extract's table name hashes the dataset dbx reaches, never a default schema or search path, so name the table in full, as dbx.table('<catalog>.sales.orders')",
      });
      // A quoted part's dot is part of its name: two parts, not three.
      expect(read("`main.sales`.orders")?.code).toBe(
         "extract-table-unqualified",
      );
      expect(read("orders")?.message).toContain(
         "as dbx.table('<catalog>.<schema>.orders')",
      );
   });

   it("never reads a path-shaped name as a package file", () => {
      expect(read("parquet.`/data/x.parquet`")?.code).toBe(
         "extract-table-unqualified",
      );
      expect(read("orders.csv")?.code).toBe("extract-table-unqualified");
   });
});

describe("a Databricks connection's identity", () => {
   const identity = (c: Partial<ApiConnection["databricksConnection"]>) =>
      connectionIdentityOf("dbx", {
         name: "dbx",
         type: "databricks",
         databricksConnection: { host: "adb-1.net", ...c },
      } as ApiConnection);

   it("is the workspace host, default catalog and default schema, as Databricks resolves them", () => {
      expect(
         identity({ defaultCatalog: "main", defaultSchema: "sales" }),
      ).toEqual(
         identity({
            host: "https://ADB-1.net/",
            defaultCatalog: "`Main`",
            defaultSchema: "SALES",
         }),
      );
      expect(identity({ defaultCatalog: "main" })).not.toEqual(
         identity({ defaultCatalog: "other" }),
      );
      expect(identity({ host: "adb-2.net" })).not.toEqual(identity({}));
   });

   it("never reads the HTTP path or a credential", () => {
      expect(identity({ path: "/sql/1.0/warehouses/a", token: "t1" })).toEqual(
         identity({
            path: "/sql/1.0/warehouses/b",
            oauthClientId: "c",
            oauthClientSecret: "s",
         }),
      );
   });

   it("is refused with no host", () => {
      expect(identity({ host: " " })).toEqual({ missing: ["host"] });
   });
});
