// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   qualifiedSnowflakeTablePath,
   snowflakeNameParts,
   snowflakeSettingName,
   snowflakeTablePath,
} from "./snowflake_table_path";

describe("snowflakeNameParts", () => {
   it("splits by Snowflake's identifier rules, not by every dot", () => {
      expect(
         snowflakeNameParts('analytics."My.Schema".orders')?.map(
            (p) => p.literal,
         ),
      ).toEqual(["ANALYTICS", "My.Schema", "ORDERS"]);
      expect(
         snowflakeNameParts('"a""b".s.t')?.map((p) => [p.literal, p.sql]),
      ).toEqual([
         ['a"b', '"a""b"'],
         ["S", "S"],
         ["T", "T"],
      ]);
      expect(snowflakeNameParts(" db . sch . t ")?.length).toBe(3);
   });

   it("refuses what is not a dotted name: an empty part, a stray character", () => {
      expect(snowflakeNameParts("db..t")).toBeUndefined();
      expect(snowflakeNameParts('db."".t')).toBeUndefined();
      expect(snowflakeNameParts("db.s.t-x")).toBeUndefined();
      expect(snowflakeNameParts("")).toBeUndefined();
   });
});

describe("snowflakeTablePath", () => {
   it("names a path's database, schema and table from the right", () => {
      expect(snowflakeTablePath("s.t")).toEqual({
         schema: { literal: "S", sql: "S", quoted: false },
         table: { literal: "T", sql: "T", quoted: false },
      });
      expect(snowflakeTablePath("a.b.c.d")).toBeUndefined();
   });
});

describe("snowflakeSettingName", () => {
   it("reads a connection's database or schema as the catalog stores it", () => {
      expect(snowflakeSettingName("analytics")).toBe("ANALYTICS");
      expect(snowflakeSettingName('"Analytics"')).toBe("Analytics");
      expect(snowflakeSettingName(" PUBLIC ")).toBe("PUBLIC");
      expect(snowflakeSettingName("my-db")).toEqual({ raw: "my-db" });
      // A quoted database named like the raw form is a name, never it.
      expect(snowflakeSettingName('"raw:my-db"')).toBe("raw:my-db");
      expect(snowflakeSettingName("")).toBeUndefined();
      expect(snowflakeSettingName(null)).toBeUndefined();
   });
});

describe("qualifiedSnowflakeTablePath (the rewrite's fill, design §7)", () => {
   const conn = { database: "analytics", schema: '"Sales"' };

   it("fills a missing database and schema from the connection, never replacing a named one", () => {
      expect(qualifiedSnowflakeTablePath("orders", conn)).toEqual({
         path: 'ANALYTICS."Sales".ORDERS',
      });
      expect(qualifiedSnowflakeTablePath("raw.orders", conn)).toEqual({
         path: "ANALYTICS.RAW.ORDERS",
      });
      expect(qualifiedSnowflakeTablePath('db."x.y".orders', conn)).toEqual({
         path: 'DB."x.y".ORDERS',
      });
   });

   it("says which part the connection cannot fill", () => {
      expect(qualifiedSnowflakeTablePath("orders", {})).toEqual({
         missing: ["database", "schema"],
      });
      expect(
         qualifiedSnowflakeTablePath("orders", { database: "analytics" }),
      ).toEqual({ missing: ["schema"] });
      expect(qualifiedSnowflakeTablePath("raw.orders", {})).toEqual({
         missing: ["database"],
      });
      // A setting that is not one identifier fills nothing.
      expect(
         qualifiedSnowflakeTablePath("orders", {
            database: "my-db",
            schema: "PUBLIC",
         }),
      ).toEqual({ missing: ["database"] });
      expect(qualifiedSnowflakeTablePath("a..b", conn)).toEqual({
         invalid: true,
      });
   });
});
