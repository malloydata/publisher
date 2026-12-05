// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Characterization of the Snowflake describe's outputs: for each input,
 * the statements the describe sends (their text and binds) and what it
 * answers. A change to any row here is a behaviour change.
 */

import { describe, expect, it } from "bun:test";
import type { ExtractDescribeColumn } from "../governance/ir/extract_query_shape";
import { DescribeDeadline } from "./describe_timeout";
import {
   describeSnowflakeColumns,
   type SnowflakeDescribeSession,
   type SnowflakeResultColumn,
} from "./snowflake_describe";
import { snowflakeNameParts, snowflakeTablePath } from "./snowflake_table_path";

/** A session that records each statement and answers the catalog reads from `catalog`. */
function session(
   rowType: SnowflakeResultColumn[],
   catalog: Record<string, string | null>,
   ddlDefault = "",
) {
   const sent: { sql: string; binds?: readonly string[] }[] = [];
   const s: SnowflakeDescribeSession = {
      async query(sql, binds, _timeoutMs, describeOnly) {
         sent.push({ sql, ...(binds ? { binds } : {}) });
         if (describeOnly) return { rows: [], queryId: "q", columns: rowType };
         if (sql.includes("INFORMATION_SCHEMA")) {
            return {
               rows: Object.entries(catalog).map(([column, collation]) => ({
                  column,
                  collation,
                  table_type: "BASE TABLE",
               })),
               queryId: "q",
            };
         }
         return {
            rows: [{ key: "DEFAULT_DDL_COLLATION", value: ddlDefault }],
            queryId: "q",
         };
      },
   };
   return { s, sent };
}

const projectionOf = (
   name: string,
   tablePath: string,
   column: string,
): [string, ExtractDescribeColumn] => [
   name,
   { name, projection: { kind: "table", tablePath, column } },
];

async function describeOne(
   tablePath: string,
   column: string,
   catalog: Record<string, string | null>,
) {
   const { s, sent } = session([{ name: "c", type: "text" }], catalog);
   const [c] = await describeSnowflakeColumns(
      s,
      "SELECT 1",
      new Map([projectionOf("c", tablePath, column)]),
      new DescribeDeadline(5_000),
   );
   return {
      text: c.type.kind === "scalar" ? c.type.text : undefined,
      sent: sent.slice(1),
   };
}

describe("the catalog reads a projection makes, by table path (characterization)", () => {
   it.each([
      [
         "ANALYTICS.PUBLIC.CUSTOMERS",
         '"ANALYTICS"',
         ["PUBLIC", "CUSTOMERS"],
         '"ANALYTICS"."PUBLIC"."CUSTOMERS"',
      ],
      [
         "analytics.public.customers",
         '"ANALYTICS"',
         ["PUBLIC", "CUSTOMERS"],
         '"ANALYTICS"."PUBLIC"."CUSTOMERS"',
      ],
      [
         'analytics."Sales".orders',
         '"ANALYTICS"',
         ["Sales", "ORDERS"],
         '"ANALYTICS"."Sales"."ORDERS"',
      ],
      ['"my.db"."s.x"."T"', '"my.db"', ["s.x", "T"], '"my.db"."s.x"."T"'],
      ['"a""b".S.T', '"a""b"', ["S", "T"], '"a""b"."S"."T"'],
   ])(
      "%s reads INFORMATION_SCHEMA in %s with binds %j, and its default IN TABLE %s",
      async (tablePath, db, binds, fqn) => {
         const { sent } = await describeOne(tablePath, "C", { C: null });
         expect(sent).toEqual([
            {
               sql: `SELECT c.COLUMN_NAME AS "column", c.COLLATION_NAME AS "collation", t.TABLE_TYPE AS "table_type" FROM ${db}.INFORMATION_SCHEMA.COLUMNS c JOIN ${db}.INFORMATION_SCHEMA.TABLES t ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ?`,
               binds,
            },
            {
               sql: `SHOW PARAMETERS LIKE 'DEFAULT_DDL_COLLATION' IN TABLE ${fqn}`,
            },
         ]);
      },
   );

   it.each(["customers", "public.customers", "a..b", "a.b.c.d"])(
      "%s, not named in full, reads nothing and is unknown",
      async (tablePath) => {
         const { text, sent } = await describeOne(tablePath, "C", {});
         expect(sent).toEqual([]);
         expect(text).toEqual({
            kind: "unknown",
            reason: `its table ${tablePath} is not named in full`,
         });
      },
   );
});

describe("a projected column's name is matched by Snowflake's identifier rules against the catalog (characterization)", () => {
   it("finds a lower-case (quoted) column under its own spelling", async () => {
      const { text } = await describeOne("A.B.T", "name", {
         name: "en-ci",
      });
      expect(text).toMatchObject({
         kind: "equality",
         reason: "compares under the collation 'en-ci' (case-insensitive)",
      });
   });

   it("prefers the column spelled as written over its upper-cased twin", async () => {
      const { text } = await describeOne("A.B.T", "name", {
         name: null,
         NAME: "en-ci",
      });
      expect(text).toEqual({ kind: "bytewise" });
   });

   it("finds a bare lower-case name under the upper case Snowflake stores it in", async () => {
      const { text } = await describeOne("A.B.T", "name", { NAME: "en-ci" });
      expect(text).toMatchObject({ kind: "equality" });
   });

   it("keeps a double-quoted name exact", async () => {
      expect(
         (await describeOne("A.B.T", '"Name"', { Name: null })).text,
      ).toEqual({ kind: "bytewise" });
      expect(
         (await describeOne("A.B.T", '"Name"', { NAME: null })).text,
      ).toEqual({
         kind: "unknown",
         reason: `its column "Name" is not in its table's INFORMATION_SCHEMA`,
      });
   });

   it("leaves a name unknown when several columns equal it ignoring case", async () => {
      expect(
         (await describeOne("A.B.T", "name", { Name: null, nAME: null })).text,
      ).toMatchObject({ kind: "unknown" });
   });
});

describe("snowflakeNameParts and snowflakeTablePath (characterization)", () => {
   it.each([
      ["db.sch.t", ["DB", "SCH", "T"]],
      [" db . sch . t ", ["DB", "SCH", "T"]],
      ['"a.b".c', ["a.b", "C"]],
      ['"a""b"', ['a"b']],
      ["_x$1.y", ["_X$1", "Y"]],
   ])("%s splits into %j", (path, literals) => {
      expect(snowflakeNameParts(path)?.map((p) => p.literal)).toEqual(literals);
   });

   it.each(["my-db.s.t", "1db.s.t", '"".s.t', "a..b", "`a`.b.c", "", "a."])(
      "%s is not a name",
      (path) => {
         expect(snowflakeNameParts(path)).toBeUndefined();
      },
   );

   it("names at most three parts, from the right", () => {
      expect(snowflakeTablePath("a.b.c.d")).toBeUndefined();
      expect(snowflakeTablePath("s.t")).toMatchObject({
         schema: { literal: "S" },
         table: { literal: "T" },
      });
   });
});
