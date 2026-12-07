// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { Materialization } from "../../../storage/DatabaseInterface";
import { backupSuffix, stagingSuffix } from "./build_table_names";
import {
   managedStoredTables,
   storedTableNamedIn,
} from "./managed_stored_tables";
import { ownedTableComment } from "./table_ownership";

const ID = "0123456789abcdef0123";

function runOf(
   packageName: string,
   entries: Record<string, unknown>[],
): Materialization {
   return {
      id: `run-${packageName}`,
      environmentId: "env-id",
      packageName,
      status: "MANIFEST_FILE_READY",
      manifest: {
         entries: Object.fromEntries(
            entries.map((e, i) => [`s${i}`, { sourceEntityId: ID, ...e }]),
         ),
      },
      startedAt: null,
      completedAt: null,
      error: null,
      metadata: null,
      version: null,
      createdAt: new Date(0),
      updatedAt: new Date(0),
   } as unknown as Materialization;
}

/** A connection whose catalog holds `rows` (`s`, `t`, `comment`), recording what it ran. */
function catalogOf(rows: Record<string, unknown>[]) {
   const ran: string[] = [];
   return {
      ran,
      connection: {
         runSQL: async (sql: string) => {
            ran.push(sql);
            return { rows, totalRows: rows.length };
         },
      },
   };
}

describe("managedStoredTables", () => {
   it("knows a table by its ownership mark, read from the connection's own catalog", async () => {
      const { connection, ran } = catalogOf([
         { s: "main", t: "gated__p1", comment: ownedTableComment("e/a") },
         {
            s: "main",
            t: "named",
            comment: ownedTableComment("e/b", "lake.main.named"),
         },
         { s: "main", t: "orders", comment: "the orders, loaded nightly" },
      ]);
      const stored = await managedStoredTables({
         connection: connection as never,
         connectionName: "Lake",
         environmentName: "e",
         runs: [],
      });
      expect([...stored].map(([k, v]) => [k, [...v]])).toEqual([
         ["main.gated__p1", ["e/a"]],
         ["main.named", ["e/b"]],
      ]);
      expect(ran).toHaveLength(1);
      expect(ran[0]).toContain("FROM duckdb_tables()");
      expect(ran[0]).toContain("lower(database_name) = 'lake'");
   });

   it("knows a table a run records on the connection, with its staging and backup copies", async () => {
      const { connection } = catalogOf([]);
      const stored = await managedStoredTables({
         connection: connection as never,
         connectionName: "lake",
         environmentName: "e",
         runs: [
            runOf("a", [
               { physicalTableName: "t1", connectionName: "lake" },
               { physicalTableName: "lake.stripe.t2" },
               { physicalTableName: "lake.t3", connectionName: "lake" },
               // Another connection's, a destination's, another catalog's.
               { physicalTableName: "x1", connectionName: "warehouse" },
               {
                  physicalTableName: "x2",
                  connectionName: "lake",
                  storageDestinationName: "dest",
               },
               { physicalTableName: "other.main.x3", connectionName: "lake" },
            ]),
         ],
      });
      const suffixes = ["", stagingSuffix(ID), backupSuffix(ID)];
      expect([...stored.keys()].sort()).toEqual(
         [
            ...suffixes.map((s) => `main.t1${s}`),
            ...suffixes.map((s) => `stripe.t2${s}`),
            ...suffixes.map((s) => `main.t3${s}`),
         ].sort(),
      );
      expect([...stored.get("main.t1")!]).toEqual(["e/a"]);
   });

   it("throws when the catalog cannot be read", async () => {
      await expect(
         managedStoredTables({
            connection: {
               runSQL: async () => {
                  throw new Error("catalog unreachable");
               },
            } as never,
            connectionName: "lake",
            environmentName: "e",
            runs: [],
         }),
      ).rejects.toThrow("catalog unreachable");
   });
});

describe("storedTableNamedIn", () => {
   const stored = new Map([
      ["main.mine", new Set(["e/a"])],
      ["main.theirs", new Set(["e/b"])],
      ["main.disputed", new Set(["e/a", "e/b"])],
      ["stripe.copy", new Set(["e/b"])],
   ]);

   it.each([
      ["SELECT * FROM theirs", "'main.theirs'"],
      ["SELECT * FROM lake.theirs", "'main.theirs'"],
      ["SELECT * FROM lake.main.THEIRS", "'main.theirs'"],
      ['SELECT * FROM "main"."theirs"', "'main.theirs'"],
      ["SELECT * FROM stripe.copy", "'stripe.copy'"],
      ["SELECT * FROM orders JOIN theirs USING (id)", "'main.theirs'"],
      ["SELECT * FROM disputed", "'main.disputed'"],
      ["SELECT * FROM orders", undefined],
      ["SELECT * FROM other.main.theirs", undefined],
   ])("for %s, answers %s", async (sql, expected) => {
      expect(await storedTableNamedIn(sql, "lake", stored)).toBe(
         expected as string | undefined,
      );
   });

   it("lets the owner read a table only it owns", async () => {
      expect(
         await storedTableNamedIn("SELECT * FROM mine", "lake", stored, "e/a"),
      ).toBeUndefined();
      expect(
         await storedTableNamedIn(
            "SELECT * FROM disputed",
            "lake",
            stored,
            "e/a",
         ),
      ).toBe("'main.disputed'");
      expect(
         await storedTableNamedIn("SELECT * FROM mine", "lake", stored, "e/b"),
      ).toBe("'main.mine'");
   });

   it("refuses SQL it cannot parse, and reads nothing when nothing is stored", async () => {
      expect(await storedTableNamedIn("SELEC nope", "lake", stored)).toBe(
         "SQL it cannot read as a SELECT",
      );
      expect(
         await storedTableNamedIn("SELEC nope", "lake", new Map()),
      ).toBeUndefined();
   });
});
