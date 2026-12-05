// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The connection routes' policy for a package that declares extracts: raw
 * SQL on a connection it extracts into is refused at package scope,
 * whatever it names, and a declared target is not a table there (left out
 * of a listing, its own read refused), in every spelling the contract names
 * and failing closed on any other.
 */

import { MalloyConfig } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   ExtractSqlRefusedError,
   ExtractTargetRefusedError,
   ServiceUnavailableError,
   internalErrorToHttpError,
} from "../../errors";
import { snapshotsChanging } from "../materialization/run/extract_catalog";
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

function binderConfig(packagePath: string): MalloyConfig {
   const config = new MalloyConfig({ connections: {} });
   new ExtractBinder(
      { packageName: "sales", packagePath },
      {
         environmentName: "e",
         snapshotsChanging,
         destinations: () => [],
         destinationConfig: () => config,
      },
      async () => {
         throw new Error("the policy reads no connection");
      },
   ).register(config);
   return config;
}

function declaringConfig(): MalloyConfig {
   fs.writeFileSync(
      path.join(tmp, "m.malloy"),
      `#(extract) into="credible.orders" freshness.window="1h"
query: orders_extract is pg.table('public.orders') -> { select: id }
`,
   );
   return binderConfig(tmp);
}

const ORDERS = new Set(["orders"]);

describe("the extract route policy", () => {
   it("reads the targets a package declares into a connection, and none elsewhere", async () => {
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

   it("answers 503 when the package's declarations cannot be read, never none", async () => {
      const config = binderConfig(path.join(tmp, "no-such-package"));
      const read = routeExtractTargets(config, "credible");
      await expect(read).rejects.toBeInstanceOf(ServiceUnavailableError);
      expect(
         internalErrorToHttpError(
            (await read.catch((e: unknown) => e)) as Error,
            { log: false },
         ).status,
      ).toBe(503);
   });

   it("refuses raw SQL on a connection the package extracts into whatever it names, in the contract's words", () => {
      let thrown: unknown;
      try {
         assertNoRawSqlOnBoundConnection(
            new Set(["orders", "accounts"]),
            "credible",
            "sales",
         );
      } catch (error) {
         thrown = error;
      }
      expect(thrown).toBeInstanceOf(ExtractSqlRefusedError);
      expect((thrown as Error).message).toBe(
         "extract-raw-sql: raw SQL on credible is refused in package sales, which declares extracts into it (credible.accounts, credible.orders): an extract is read only through the package's models, and credible's own tables of those names are not the extract. Query it through a model, or run raw SQL on the environment's credible connection, which reads the database as it is.",
      );
      expect(() =>
         assertNoRawSqlOnBoundConnection(new Set(), "credible", "sales"),
      ).not.toThrow();
   });

   it("names a declared target in main in every spelling the contract names, case-insensitively", () => {
      for (const p of [
         "orders",
         "ORDERS",
         "main.orders",
         "credible.orders",
         "CREDIBLE.Orders",
         "credible.main.orders",
         '"credible"."main"."orders"',
         'credible.MAIN."Orders"',
         '"orders"',
         // Another catalog's main is still refused: a route never reads one.
         "other.main.orders",
      ]) {
         expect([p, namesDeclaredTarget(p, "credible", ORDERS)]).toEqual([
            p,
            true,
         ]);
      }
      for (const p of [
         "customers",
         "credible.main.customers",
         "analytics.orders",
         "credible.analytics.orders",
         '"orders2"',
         "orders_x",
      ]) {
         expect([p, namesDeclaredTarget(p, "credible", ORDERS)]).toEqual([
            p,
            false,
         ]);
      }
      expect(namesDeclaredTarget("orders", "credible", new Set())).toBe(false);
   });

   it("fails closed on a path that does not parse, or has a part that is not a bare identifier, whatever it names", () => {
      for (const p of [
         '"orders',
         'main."ord.ers',
         "main..orders",
         "orders ",
         " orders",
         "orders\t",
         "orders;",
         "orders --",
         "orders LIMIT 0",
         "orders/**/",
         "customers;",
         '"my table"',
         "main.cust omers",
      ]) {
         expect([p, namesDeclaredTarget(p, "credible", ORDERS)]).toEqual([
            p,
            true,
         ]);
      }
      // With no target declared there, the route is the database's as it is.
      expect(namesDeclaredTarget("orders;", "credible", new Set())).toBe(
         false,
      );
   });

   it("refuses a read of a declared target's table in the contract's words, and leaves it out of a listing", () => {
      let thrown: unknown;
      try {
         assertNotDeclaredTarget(
            "credible.main.orders",
            "credible",
            ORDERS,
            "sales",
         );
      } catch (error) {
         thrown = error;
      }
      expect(thrown).toBeInstanceOf(ExtractTargetRefusedError);
      expect((thrown as Error).message).toBe(
         "extract-target-introspection: credible table credible.main.orders is refused in package sales, which declares it an extract target: the package reads it only from its extract, and the database's own table of that name is not the extract.",
      );
      expect(() =>
         assertNotDeclaredTarget(
            "credible.main.customers",
            "credible",
            ORDERS,
            "sales",
         ),
      ).not.toThrow();
      const listed = [
         { resource: "orders" },
         { resource: "Orders" },
         { resource: "credible.main.orders" },
         { resource: "customers" },
      ];
      expect(
         withoutDeclaredTargets(listed, "main", "credible", ORDERS),
      ).toEqual([{ resource: "customers" }]);
      expect(
         withoutDeclaredTargets(
            [{ resource: "orders" }],
            "analytics",
            "credible",
            ORDERS,
         ),
      ).toEqual([{ resource: "orders" }]);
   });

   it("refuses with a typed reason: EXTRACT_SQL_REFUSED and EXTRACT_TARGET_REFUSED, each a 400", () => {
      const answerOf = (fn: () => void) => {
         try {
            fn();
         } catch (error) {
            const answer = internalErrorToHttpError(error as Error, {
               log: false,
            });
            return [answer.status, answer.json.reason];
         }
         return undefined;
      };
      expect(
         answerOf(() =>
            assertNoRawSqlOnBoundConnection(ORDERS, "credible", "sales"),
         ),
      ).toEqual([400, "EXTRACT_SQL_REFUSED"]);
      expect(
         answerOf(() =>
            assertNotDeclaredTarget(
               "credible.main.orders",
               "credible",
               ORDERS,
               "sales",
            ),
         ),
      ).toEqual([400, "EXTRACT_TARGET_REFUSED"]);
   });
});
