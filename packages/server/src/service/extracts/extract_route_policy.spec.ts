// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The connection routes' policy for a package that declares extracts: raw
 * SQL on a connection it binds extracts into is refused at package scope,
 * whatever it names, and a declared target is not a table there (left out
 * of a listing, its own read refused), in every spelling a route reads.
 */

import { MalloyConfig } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   ExtractRouteRefusedError,
   internalErrorToHttpError,
} from "../../errors";
import { ExtractBinder } from "./extract_binding";
import {
   assertNoRawSqlOnBoundConnection,
   assertNotDeclaredTarget,
   namesDeclaredTarget,
   routeExtractTargets,
   withoutDeclaredTargets,
} from "./extract_route_policy";

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "extract-route-"));
afterAll(() => fs.rmSync(tmp, { recursive: true, force: true }));

function declaringConfig(): MalloyConfig {
   fs.writeFileSync(
      path.join(tmp, "m.malloy"),
      `#(extract) into="credible.orders" freshness.window="1h"
query: orders_extract is pg.table('public.orders') -> { select: id }
`,
   );
   const config = new MalloyConfig({ connections: {} });
   new ExtractBinder(
      { packageName: "sales", packagePath: tmp },
      {
         environmentName: "e",
         destinations: () => [],
         destinationConfig: () => config,
      },
      async () => {
         throw new Error("the policy reads no connection");
      },
   ).register(config);
   return config;
}

const ORDERS = new Set(["orders"]);

describe("the extract route policy", () => {
   it("reads the targets a package binds into a connection, and none elsewhere", async () => {
      const config = declaringConfig();
      expect([...(await routeExtractTargets(config, "credible"))]).toEqual([
         "orders",
      ]);
      expect((await routeExtractTargets(config, "pg")).size).toBe(0);
      expect(
         (await routeExtractTargets(new MalloyConfig({}), "credible")).size,
      ).toBe(0);
      expect((await routeExtractTargets(undefined, "credible")).size).toBe(0);
   });

   it("refuses raw SQL on a bound connection whatever it names, and only there", () => {
      expect(() =>
         assertNoRawSqlOnBoundConnection(ORDERS, "credible", "sales"),
      ).toThrow(ExtractRouteRefusedError);
      expect(() =>
         assertNoRawSqlOnBoundConnection(ORDERS, "credible", "sales"),
      ).toThrow(/^extract-raw-sql: .*credible\.orders/);
      expect(() =>
         assertNoRawSqlOnBoundConnection(new Set(), "credible", "sales"),
      ).not.toThrow();
   });

   it("names a declared target in main in every spelling a route reads", () => {
      for (const p of [
         "orders",
         "ORDERS",
         "main.orders",
         "credible.orders",
         "credible.main.orders",
         '"credible"."main"."orders"',
         'credible.MAIN."orders"',
      ]) {
         expect([
            p,
            namesDeclaredTarget(p, "credible", "duckdb", ORDERS),
         ]).toEqual([p, true]);
      }
      for (const p of [
         "customers",
         "credible.main.customers",
         "analytics.orders",
         "credible.analytics.orders",
         '"Orders2"',
      ]) {
         expect([
            p,
            namesDeclaredTarget(p, "credible", "duckdb", ORDERS),
         ]).toEqual([p, false]);
      }
      expect(
         namesDeclaredTarget("orders", "credible", "duckdb", new Set()),
      ).toBe(false);
   });

   it("refuses a read of a declared target's table, and leaves it out of a listing", () => {
      expect(() =>
         assertNotDeclaredTarget(
            "credible.main.orders",
            "credible",
            "duckdb",
            ORDERS,
            "sales",
         ),
      ).toThrow(/^extract-target-introspection: /);
      expect(() =>
         assertNotDeclaredTarget(
            "credible.main.customers",
            "credible",
            "duckdb",
            ORDERS,
            "sales",
         ),
      ).not.toThrow();
      const listed = [
         { resource: "orders" },
         { resource: "credible.main.orders" },
         { resource: "customers" },
      ];
      expect(
         withoutDeclaredTargets(listed, "main", "credible", "duckdb", ORDERS),
      ).toEqual([{ resource: "customers" }]);
      expect(
         withoutDeclaredTargets(
            [{ resource: "orders" }],
            "analytics",
            "credible",
            "duckdb",
            ORDERS,
         ),
      ).toEqual([{ resource: "orders" }]);
   });

   it("refuses with a typed reason: EXTRACT_SQL_REFUSED and EXTRACT_TARGET_REFUSED, each a 400", () => {
      const reasonOf = (fn: () => void) => {
         try {
            fn();
         } catch (error) {
            return [
               (error as ExtractRouteRefusedError).reason,
               internalErrorToHttpError(error as Error).status,
            ];
         }
         return undefined;
      };
      expect(
         reasonOf(() =>
            assertNoRawSqlOnBoundConnection(ORDERS, "credible", "sales"),
         ),
      ).toEqual(["EXTRACT_SQL_REFUSED", 400]);
      expect(
         reasonOf(() =>
            assertNotDeclaredTarget(
               "credible.main.orders",
               "credible",
               "duckdb",
               ORDERS,
               "sales",
            ),
         ),
      ).toEqual(["EXTRACT_TARGET_REFUSED", 400]);
   });
});
