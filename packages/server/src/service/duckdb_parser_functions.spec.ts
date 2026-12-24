// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Raw SQL on a DuckDB connection may not change the parser of the whole
 * instance: refused on the raw SQL route (assertSingleSelect), in a package's
 * model when it loads (authorSqlRefusals), and by the statement gate on a
 * locked instance (refusedOnLockedInstance).
 */

import { describe, expect, it } from "bun:test";
import { BadRequestError } from "../errors";
import { authorSqlInventory } from "./author_sql_inventory";
import { authorSqlRefusals, refusedOnLockedInstance } from "./duckdb_lockdown";
import { assertSingleSelect } from "./single_select";

const CALLS: [string, string][] = [
   ["enable_peg_parser", "SELECT * FROM enable_peg_parser()"],
   ["disable_peg_parser", 'FROM main."Disable_PEG_Parser" /* c */ ()'],
];

describe("raw SQL that names a DuckDB parser function", () => {
   it.each(CALLS)("refuses %s in a caller's SQL: %p", async (name, sql) => {
      const refused = assertSingleSelect(
         "db",
         sql,
         "locked-down DuckDB connection",
      );
      await expect(refused).rejects.toBeInstanceOf(BadRequestError);
      await expect(refused).rejects.toThrow(`may not name '${name}'`);
   });

   it.each([
      ...CALLS.map(([, sql]) => sql),
      "CALL enable_peg_parser()",
      "PRAGMA disable_peg_parser",
   ])("a locked instance refuses %p", (sql) => {
      expect(refusedOnLockedInstance(sql)).toBeDefined();
   });

   it.each(CALLS)(
      "refuses %s in a source of a package's model: %p",
      async (name, sql) => {
         const refusals = await authorSqlRefusals(
            "m.malloy",
            authorSqlInventory({
               dialect: "duckdb",
               sources: [
                  { type: "sql_select", selectStr: sql },
                  {
                     type: "table",
                     tablePath: "t",
                     fields: [
                        {
                           e: {
                              node: "genericSQLExpr",
                              src: [`(${sql})`],
                              kids: { args: [] },
                           },
                        },
                     ],
                  },
               ],
            }),
         );
         expect(refusals).toHaveLength(2);
         for (const refusal of refusals) expect(refusal).toContain(`'${name}'`);
      },
   );

   it("reads SQL that names neither", async () => {
      await assertSingleSelect("db", "SELECT 1 AS peg_parser");
      expect(refusedOnLockedInstance("SELECT 1 AS peg_parser")).toBeUndefined();
   });
});
