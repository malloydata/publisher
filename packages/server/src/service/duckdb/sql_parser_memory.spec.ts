// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** A check whose parse runs out of the parser's memory answers a 503 to retry. */

import { DuckDBConnection, DuckDBPreparedStatement } from "@duckdb/node-api";
import { afterEach, describe, expect, it, spyOn } from "bun:test";
import {
   internalErrorToHttpError,
   ServiceUnavailableError,
} from "../../errors";
import {
   boundCatalogReads,
   managedCatalogRefusal,
   modelTextOutOfScope,
   moveTableReferences,
} from "../connections/managed_catalog_scope";
import { classifyBuildError } from "../materialization/run/build_failure_class";
import type { AuthorSqlInventory } from "../model/author_sql_inventory";
import {
   assertStatementAllowed,
   authorSqlRefusals,
   runAsInternalStatement,
} from "./duckdb_lockdown";
import { assertSingleSelect } from "./single_select";

const run = DuckDBPreparedStatement.prototype.run;
const spies: { mockRestore(): void }[] = [];
afterEach(() => {
   for (const spy of spies.splice(0)) spy.mockRestore();
});

const RETURNED = JSON.stringify({
   error: true,
   error_type: "out of memory",
   error_message: "failed to allocate data",
});

/** Makes the parse numbered `nth` from now run out of memory; counts them all. */
function failParse(nth: number, how: "returned" | "thrown") {
   let parses = 0;
   const spy = spyOn(DuckDBPreparedStatement.prototype, "run");
   spies.push(spy);
   spy.mockImplementation(async function (this: DuckDBPreparedStatement) {
      if (++parses !== nth) return run.call(this);
      if (how === "thrown") {
         throw new Error("Out of Memory Error: failed to allocate data");
      }
      return { getRowObjectsJson: async () => [{ j: RETURNED }] } as never;
   });
   return { count: () => parses, restore: () => spy.mockRestore() };
}

const inventory = (part: Partial<AuthorSqlInventory>): AuthorSqlInventory => ({
   sqlSources: [],
   tablePaths: [],
   expressions: [],
   byConnection: [],
   ...part,
});
const onLake = inventory({
   byConnection: [
      { connection: "lake", what: "A .sql() source", sql: "SELECT * FROM t" },
   ],
});

const locked = { normalized: { lockConfiguration: true } };
let unique = 0;
/** A SELECT the statement gate has not admitted yet, so it parses it. */
const fresh = () => `SELECT 'parser memory ${unique++}'`;

const CHECKS: [string, () => Promise<unknown>][] = [
   [
      "a statement about to run on a locked connection",
      () => assertStatementAllowed(locked, fresh()),
   ],
   ["raw SQL", () => assertSingleSelect("duck", "SELECT 1")],
   [
      "a managed connection's SQL",
      () => managedCatalogRefusal("SELECT * FROM t", "lake"),
   ],
   [
      "an extract-bound connection's SQL",
      () =>
         boundCatalogReads("SELECT * FROM t", {
            catalog: "lake",
            schemas: new Set(["main"]),
            extractSchema: "extracts",
            extracts: new Set(),
         }),
   ],
   [
      "SQL whose tables move",
      () => moveTableReferences("SELECT * FROM t", () => ({ keep: true })),
   ],
   [
      "a table at a version",
      () =>
         modelTextOutOfScope(
            "SELECT * FROM t AT (VERSION => 1)",
            "lake",
            new Set(),
         ),
   ],
   [
      "a .sql() source",
      () =>
         authorSqlRefusals("m.malloy", inventory({ sqlSources: ["SELECT 1"] })),
   ],
   [
      "a .table() path",
      () => authorSqlRefusals("m.malloy", inventory({ tablePaths: ["t"] })),
   ],
   [
      "a raw SQL expression",
      () =>
         authorSqlRefusals(
            "m.malloy",
            inventory({
               expressions: [{ fragments: ["abs(", ")"], argCount: 1 }],
            }),
         ),
   ],
   [
      "a model's SQL on a managed connection",
      () =>
         authorSqlRefusals("m.malloy", onLake, {
            managedSchemas: async () => new Set(["main"]),
         }),
   ],
];

describe("a check whose parse runs out of memory", () => {
   for (const how of ["returned", "thrown"] as const) {
      it.each(CHECKS)(`answers a 503 for %s, ${how}`, async (_label, check) => {
         const healthy = failParse(0, how);
         const verdict = await check();
         const parses = healthy.count();
         healthy.restore();
         expect(parses).toBeGreaterThan(0);

         for (let nth = 1; nth <= parses; nth++) {
            const failing = failParse(nth, how);
            const error = await check().then(
               () => undefined,
               (e: unknown) => e,
            );
            failing.restore();
            expect(error).toBeInstanceOf(ServiceUnavailableError);
            expect(internalErrorToHttpError(error as Error)).toMatchObject({
               status: 503,
               json: { reason: "UNAVAILABLE" },
            });
            // A build that meets it is reported as one to retry.
            expect(classifyBuildError(error)).toBe(true);
            // The next one, with memory again, is judged as before.
            expect(await check()).toEqual(verdict);
         }
      });
   }

   it("answers a 503 when the count of a statement's parts runs out", async () => {
      // The parse serializes no CREATE, so its statements are counted.
      await assertStatementAllowed(locked, "CREATE TABLE a AS SELECT 1");
      const extract = spyOn(DuckDBConnection.prototype, "extractStatements");
      spies.push(extract);
      extract.mockRejectedValue(
         new Error("Out of Memory Error: failed to allocate data"),
      );
      await expect(
         assertStatementAllowed(locked, "CREATE TABLE b AS SELECT 1"),
      ).rejects.toBeInstanceOf(ServiceUnavailableError);
   });

   it("runs a statement Publisher marked its own, which it does not parse", async () => {
      const sql = "SELECT * FROM duckdb_extensions()";
      const failing = failParse(1, "thrown");
      await runAsInternalStatement(sql, () =>
         assertStatementAllowed(locked, sql),
      );
      expect(failing.count()).toBe(0);
   });

   it("leaves any other parse error as it was", async () => {
      await expect(assertSingleSelect("duck", "SELEC 1")).rejects.toThrow(
         "it is not a SELECT",
      );
   });
});
