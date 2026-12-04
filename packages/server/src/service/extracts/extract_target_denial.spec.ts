// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The served copy's same-catalog move never puts a declared extract target's
 * reader on the destination's `main`: the move rewrites author text the
 * binding never sees, so `credible.table('orders')` would read whatever
 * `main.orders` holds. Both of the move's checks deny the target's name, at
 * the move (`pathRefusal`) and before each query (`sameCatalogRecheck`), for
 * a plain reader and for a rollup's join basis alike, which reach the move
 * through the same copy.
 */

import { MalloyConfig, MalloyError } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { readSameCatalogThroughDestination } from "../materialization/serve/same_catalog_reads";
import { servedCopyAlias } from "../materialization/serve/served_copy_config";
import { testFileURL } from "../../test_helpers/test_file_url";
import { ExtractBinder } from "./extract_binding";
import { withExtractTargetsDenied } from "./extract_target_denial";
import { snapshotsChanging } from "../materialization/run/extract_catalog";

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "extract-denial-"));
afterAll(() => fs.rmSync(tmp, { recursive: true, force: true }));

const ALIAS = servedCopyAlias("credible");

/** A package config whose binder declares `#(extract) into="credible.orders"`. */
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
         snapshotsChanging,
         destinations: () => [],
         destinationConfig: () => config,
      },
      async () => {
         throw new Error("the denial reads no connection");
      },
   ).register(config);
   return config;
}

/** The host's ports, as served_copy_serve.ts adapts them, wrapped. */
function ports(config: MalloyConfig) {
   const reads: unknown[] = [];
   const wrapped = withExtractTargetsDenied(
      {
         managedTablePathRefusal: async () => undefined,
         sameCatalogTablesReadable: async (
            _config: MalloyConfig,
            read: {
               connection: string;
               tables: readonly (readonly [string, string, string])[];
            },
         ) => {
            reads.push(read);
            return true;
         },
      },
      () => config,
   );
   return {
      reads,
      wrapped,
      ports: {
         scope: async () => new Set(["main"]),
         pathRefusal: (p: string, c: string, s: ReadonlySet<string>) =>
            wrapped.managedTablePathRefusal(p, c, s),
         readable: (read: {
            connection: string;
            tables: readonly (readonly [string, string, string])[];
         }) => wrapped.sameCatalogTablesReadable(config, read),
      },
   };
}

const refusal = () =>
   new MalloyError("refused", [
      {
         code: "join-connection-mismatch",
         message: `Cannot join 'x', which is on connection 'credible', into a source on connection '${ALIAS}'`,
         severity: "error",
      },
   ] as never);

const MODEL_URL = testFileURL("pkg", "model.malloy");

const move = (text: string, config: MalloyConfig) =>
   readSameCatalogThroughDestination({
      error: refusal(),
      files: new Map([[MODEL_URL, text]]),
      readText: () => undefined,
      modelDef: { contents: {} },
      rerooted: new Set(),
      ports: ports(config).ports,
   });

describe("the same-catalog move in a package that declares extracts", () => {
   const config = declaringConfig();

   it("declines to move a reader of a declared target, however its path is spelled", async () => {
      for (const spelled of [
         "orders",
         "main.orders",
         "credible.orders",
         "credible.main.orders",
         "ORDERS",
      ]) {
         const out = await move(
            `source: kept is ${ALIAS}.table('lake.kept') extend {\n  join_one: o is credible.table('${spelled}') on true\n}`,
            config,
         );
         expect([spelled, "declined" in out]).toEqual([spelled, true]);
      }
   });

   it("declines a rollup's join basis that reads the target", async () => {
      const out = await move(
         `source: rollup_basis is ${ALIAS}.table('lake.rollup') extend {\n  join_one: o is credible.table('orders') with id\n}`,
         config,
      );
      expect("declined" in out).toBe(true);
   });

   it("still moves the managed database's other tables", async () => {
      const out = await move(
         `source: kept is ${ALIAS}.table('lake.kept') extend {\n  join_one: c is credible.table('customers') on true\n}`,
         config,
      );
      expect("declined" in out).toBe(false);
   });

   it("fails the recheck before each query when a moved table is a declared target's name in main", async () => {
      const { wrapped, reads } = ports(config);
      expect(
         await wrapped.sameCatalogTablesReadable(config, {
            connection: "credible",
            tables: [["credible", "main", "orders"]],
         }),
      ).toBe(false);
      expect(reads).toEqual([]);
      expect(
         await wrapped.sameCatalogTablesReadable(config, {
            connection: "credible",
            tables: [["credible", "main", "customers"]],
         }),
      ).toBe(true);
   });

   it("refuses a declared target at the move itself, whatever the host's own check says", async () => {
      const { wrapped } = ports(config);
      for (const spelled of [
         "orders",
         "main.orders",
         "credible.orders",
         "credible.main.orders",
      ]) {
         expect(
            await wrapped.managedTablePathRefusal(
               spelled,
               "credible",
               new Set(["main"]),
            ),
         ).toContain("declared extract target credible.orders");
      }
      expect(
         await wrapped.managedTablePathRefusal(
            "customers",
            "credible",
            new Set(["main"]),
         ),
      ).toBeUndefined();
   });

   it("denies every table of main when the package's files cannot be listed", async () => {
      const config = new MalloyConfig({ connections: {} });
      new ExtractBinder(
         {
            packageName: "gone",
            packagePath: path.join(tmp, "no-such-package"),
         },
         {
            environmentName: "e",
            snapshotsChanging,
            destinations: () => [],
            destinationConfig: () => config,
         },
         async () => {
            throw new Error("the denial reads no connection");
         },
      ).register(config);
      const { wrapped } = ports(config);
      expect(
         await wrapped.managedTablePathRefusal(
            "customers",
            "credible",
            new Set(["main"]),
         ),
      ).toContain("cannot be read");
   });

   it("denies every table of main when the package's declarations cannot be read at all", async () => {
      const config = new MalloyConfig({ connections: {} });
      new ExtractBinder(
         {
            packageName: "unreadable",
            get packagePath(): string {
               throw new Error("the package cannot be read");
            },
         },
         {
            environmentName: "e",
            snapshotsChanging,
            destinations: () => [],
            destinationConfig: () => config,
         },
         async () => {
            throw new Error("the denial reads no connection");
         },
      ).register(config);
      const { wrapped } = ports(config);
      expect(
         await wrapped.managedTablePathRefusal(
            "customers",
            "credible",
            new Set(["main"]),
         ),
      ).toContain("cannot be read");
      expect(
         await wrapped.sameCatalogTablesReadable(config, {
            connection: "credible",
            tables: [["credible", "main", "customers"]],
         }),
      ).toBe(false);
   });

   it("leaves a package with no binder as it was", async () => {
      const bare = new MalloyConfig({ connections: {} });
      const { wrapped } = ports(bare);
      expect(
         await wrapped.managedTablePathRefusal("orders", "credible", new Set()),
      ).toBeUndefined();
   });
});
