// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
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
