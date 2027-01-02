// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { databaseTableUnreadWarnings } from "./package_warnings";
import type { BuildPlan, UnreadReason } from "./domain/types";
import { testSourceID } from "../../test_helpers/test_file_url";

/**
 * `database-table-unreadable`: one warning per bound database table the bind
 * could not read, named by the source a query names, saying why and whether
 * a retry is pending.
 */
describe("databaseTableUnreadWarnings", () => {
   const plan = {
      graphs: [],
      sources: {
         [testSourceID("orders", "m.malloy")]: {
            name: "orders",
            sourceEntityId: "addr1",
            modelPath: "m.malloy",
         },
         [testSourceID("orders__rollup__r", "m.malloy")]: {
            name: "orders__rollup__r",
            sourceEntityId: "addr2",
            modelPath: "m.malloy",
            preaggregate: { baseSourceName: "orders" },
         },
      },
   } as unknown as BuildPlan;

   it("names the table or rollup, its source or base, a fixed reason and the pending retry", () => {
      expect(
         databaseTableUnreadWarnings(
            [
               {
                  sourceEntityId: "addr1",
                  reason: "timed_out",
                  tableName: "s.orders_t",
               },
               {
                  sourceEntityId: "addr2",
                  reason: "not_found",
                  tableName: "s.r_t",
               },
            ],
            plan,
            true,
         ),
      ).toEqual([
         {
            model: "m.malloy",
            subject: "orders",
            code: "database-table-unreadable",
            reason: "timed_out",
            sourceEntityId: "addr1",
            sourceName: "orders",
            severity: "warn",
            message:
               "The table `s.orders_t` of `orders` could not be read in its database when it was bound (the catalog read timed out), so its queries are answered live. A retry is pending.",
         },
         {
            model: "m.malloy",
            subject: "orders",
            code: "database-table-unreadable",
            reason: "not_found",
            // The rollup's own table, though `subject` names its base.
            sourceEntityId: "addr2",
            sourceName: "orders__rollup__r",
            severity: "warn",
            message:
               "The rollup `orders__rollup__r` of `orders` could not be read in its database when it was bound (it was not found in its database's catalog), so its queries are answered live. A retry is pending.",
         },
      ]);
   });

   it("says the next bind reads it when no retry is left, and warns of nothing once read", () => {
      const [w] = databaseTableUnreadWarnings(
         [{ sourceEntityId: "addr1", reason: "connection_failed" }],
         plan,
         false,
      );
      expect(w.message).toContain(
         "It is read again at the next bind or manifest poll.",
      );
      expect(databaseTableUnreadWarnings([], plan, true)).toEqual([]);
   });

   it("says that a table a restart lost from the package's own in-memory DuckDB needs a new build, and says it of no other", () => {
      const message = (connectionName: string, reason: UnreadReason) =>
         databaseTableUnreadWarnings(
            [{ sourceEntityId: "addr1", reason, tableName: "orders_t" }],
            {
               graphs: [],
               sources: {
                  [testSourceID("orders", "m.malloy")]: {
                     name: "orders",
                     sourceEntityId: "addr1",
                     modelPath: "m.malloy",
                     connectionName,
                  },
               },
            } as unknown as BuildPlan,
            false,
         )[0].message;
      const lost =
         "It is read again at the next bind or manifest poll. The package's own DuckDB is in memory: if the server restarted since the build, the table is gone and needs a new build.";
      // DuckDB answers the read of a table that is gone with an error.
      expect(message("duckdb", "catalog_query_failed")).toEndWith(lost);
      expect(message("duckdb", "not_found")).toEndWith(lost);
      expect(message("duckdb", "timed_out")).not.toContain("new build");
      expect(message("warehouse", "not_found")).not.toContain("new build");
      expect(message("warehouse", "catalog_query_failed")).not.toContain(
         "new build",
      );
   });

   it("quotes the read's own error, its first line only and bounded", () => {
      const [w] = databaseTableUnreadWarnings(
         [
            {
               sourceEntityId: "addr1",
               reason: "catalog_query_failed",
               tableName: "s.orders_t",
               detail:
                  "Binder Error: a statement names a table it may not read\nLINE 1: DESCRIBE ...",
            },
         ],
         plan,
         false,
      );
      expect(w.message).toContain(
         "(the catalog query failed: Binder Error: a statement names a table it may not read)",
      );
      const [long] = databaseTableUnreadWarnings(
         [
            {
               sourceEntityId: "addr1",
               reason: "catalog_query_failed",
               detail: "x".repeat(1000),
            },
         ],
         plan,
         false,
      );
      expect(long.message).toContain(`: ${"x".repeat(297)}...)`);
   });

   it("quotes no path of this server, and none of DuckDB's text of an internal error", () => {
      const message = (detail: string) =>
         databaseTableUnreadWarnings(
            [
               {
                  sourceEntityId: "addr1",
                  reason: "catalog_query_failed",
                  detail,
               },
            ],
            plan,
            false,
         )[0].message;
      const named = message('IO Error: Cannot open "/srv/root/lake.duckdb"');
      expect(named).toContain("IO Error: Cannot open");
      expect(named).not.toContain("/srv");
      const fatal = message("INTERNAL Error: orders_t at 0x1f");
      expect(fatal).not.toContain("orders_t at 0x1f");
   });

   it("says refused, not answered live, where the fallback is refuse", () => {
      const sourceID = testSourceID("orders", "m.malloy");
      const [w] = databaseTableUnreadWarnings(
         [{ sourceEntityId: "addr1", reason: "timed_out" }],
         {
            graphs: [],
            sources: {
               [sourceID]: {
                  ...plan.sources![sourceID],
                  neverLive: true,
               },
            },
         } as unknown as BuildPlan,
         false,
      );
      expect(w.message).toContain(
         "so its queries are refused, as its `freshness.fallback` is `refuse`.",
      );
      expect(w.message).not.toContain("live");
   });

   it("carries the address alone for a table the plan does not know", () => {
      const [w] = databaseTableUnreadWarnings(
         [{ sourceEntityId: "addr9", reason: "not_read" }],
         plan,
         false,
      );
      expect([w.subject, w.sourceEntityId, w.sourceName]).toEqual([
         undefined,
         "addr9",
         undefined,
      ]);
   });
});
