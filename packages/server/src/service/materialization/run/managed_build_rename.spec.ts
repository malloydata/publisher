// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored source's build SQL on a managed connection whose package declares
 * extracts is compiled on the package's extract-bound view, which names the
 * catalog by its storage destination's name (`store.main.t`). The build runs
 * on a session that attaches the same catalog under the connection's own
 * name (`credible`), so each such reference is renamed there before the
 * build's scope check and its CTAS; anything else stays as written, for the
 * scope check to judge.
 */

import { describe, expect, it } from "bun:test";
import { renameDestinationCatalog } from "./managed_build";

const rename = (sql: string, compiledAs: string | undefined = "store") =>
   renameDestinationCatalog(sql, compiledAs, "credible", "kept");

describe("a managed build's SQL compiled at the destination's name for its catalog", () => {
   it("names a table of the catalog by the connection's name", async () => {
      expect(
         await rename(
            'SELECT base."id" AS "id" FROM store.main.customers AS base',
         ),
      ).toBe(
         'SELECT base."id" AS "id" FROM "credible"."main"."customers" AS base',
      );
   });

   it("renames an extract's reader the build reads, a stored source over it", async () => {
      expect(
         await rename(
            'SELECT o.* FROM "store"."extracts"."sorders__x0123456789abcdef__g1" AS o JOIN STORE.main.customers AS c ON c.id = o.account_id',
         ),
      ).toBe(
         'SELECT o.* FROM "credible"."extracts"."sorders__x0123456789abcdef__g1" AS o JOIN "credible"."main"."customers" AS c ON c.id = o.account_id',
      );
   });

   it("leaves every other reference as written, for the scope check", async () => {
      const sql =
         "WITH store AS (SELECT 1 AS id) SELECT * FROM store, main.t, credible.main.u, other.main.v";
      expect(await rename(sql)).toBe(sql);
   });

   it("is the SQL as given where the names match or there is no destination", async () => {
      const sql = "SELECT * FROM store.main.customers";
      expect(
         await renameDestinationCatalog(sql, undefined, "credible", "kept"),
      ).toBe(sql);
      expect(
         await renameDestinationCatalog(sql, "Store", "store", "kept"),
      ).toBe(sql);
   });

   it("refuses SQL it cannot read as one SELECT", async () => {
      await expect(
         rename("SELECT 1 FROM store.main.t; DROP TABLE credible.main.t"),
      ).rejects.toThrow(/Cannot materialize source 'kept'/);
   });
});
