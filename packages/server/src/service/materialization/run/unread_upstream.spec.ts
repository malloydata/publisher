// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored source over another, or joining it, whose table cannot be checked
 * for a change since its build: its columns cannot be read now, or its build
 * recorded no types for them.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as path from "path";
import { logger } from "../../../logger";
import {
   runToSettled,
   serviceOverEnvironment,
} from "../../../test_helpers/materialization_service_harness";
import { withNativeSchema } from "../../../test_helpers/host_manifest";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
   type TempStorage,
} from "../../../test_helpers/temp_storage";
import { parsePackageName } from "../../core/identity";
import { Environment } from "../../environment/environment";
import { __setPackageLoadPoolForTests } from "../../package/load/package_load_pool";

const READERS = {
   over: "totals -> { aggregate: s is t.sum() }",
   joining:
      "orders extend { join_one: totals on region = totals.region } -> { group_by: s is totals.t }",
};
const modelOf = (reader: string) => `##! experimental { persistence }
source: orders is warehouse.table('orders')
#(materialize) name="totals"
source: totals is orders -> { group_by: region; aggregate: t is count() }
#(materialize) name="reader"
source: reader is ${reader}`;
const JOINED_UNREAD =
   "orders extend { join_one: totals on region = totals.region } -> { aggregate: s is count() }";
const UNCHECKED = "recorded no column types";

interface Warehouse {
   runSQL(sql: string, ...rest: unknown[]): Promise<unknown>;
}

let storage: TempStorage;
let environment: Environment;
let warehouse: Warehouse;
let restore: () => void;
beforeEach(async () => {
   ({ restore } = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }));
   await __setPackageLoadPoolForTests(null);
   storage = await openTempStorage("unread-", { id: "env-1", name: "e1" });
   environment = await Environment.create(
      "e1",
      storage.envPath,
      ["warehouse", "other"].map(
         (name) =>
            ({
               name,
               type: "duckdb",
               duckdbConnection: { setupSQL: "SELECT 1" },
            }) as never,
      ),
   );
   warehouse = (await environment.getMalloyConnection(
      "warehouse",
   )) as unknown as Warehouse;
   await warehouse.runSQL(
      "CREATE TABLE orders AS SELECT 'east' AS region FROM range(3)",
   );
});
afterEach(async () => {
   await environment.closeAllConnections().catch(() => undefined);
   await disposeTempStorage(storage);
   restore();
   await __setPackageLoadPoolForTests(null);
});

async function publish(reader: string): Promise<void> {
   writePackageFiles(
      path.join(storage.envPath, "pkg"),
      { "m.malloy": modelOf(reader) },
      { manifest: { name: "pkg", description: "d" } },
   );
   await environment.addPackage("pkg");
}

/** Runs a build, and says how `reader`'s went. */
async function build(options: object = {}) {
   const run = await runToSettled(
      serviceOverEnvironment(
         () => storage.repo,
         () => environment,
      ),
      storage.repo,
      "e1",
      "pkg",
      60_000,
      options as never,
   );
   const { entries = {}, failures = {} } = run.manifest ?? {};
   return {
      id: run.id,
      manifest: run.manifest!,
      from: Object.values(entries)
         .find(({ sourceName }) => sourceName === "reader")
         ?.builtFrom?.map((table) => table.physicalTableName),
      failed: Object.values(failures),
   };
}
/** Makes every read of the columns of `totals`' table fail. */
function columnsAway() {
   const { runSQL } = warehouse;
   return spyOn(warehouse, "runSQL").mockImplementation(async function (
      this: Warehouse,
      sql: string,
      ...rest: unknown[]
   ) {
      if (/^DESCRIBE "?totals/.test(sql))
         throw Object.assign(new Error("away"), { code: "ECONNRESET" });
      return runSQL.call(this, sql, ...rest);
   });
}
/** Builds `reader` again, over the table that `totals` has. */
const again = () => build({ sourceNames: ["reader"], forceRefresh: true });

/**
 * Builds `reader` for a host whose table for `totals`, on `connectionName`,
 * does not exist.
 */
async function hostBuild(connectionName: string) {
   const pkg = await environment.getPackage(parsePackageName("pkg"), false);
   const addressOf = (source: string) =>
      Object.values(pkg.getBuildPlan()!.sources!).find(
         ({ name }) => name === source,
      )!.sourceEntityId!;
   return build({
      buildInstructions: [
         {
            sourceEntityId: addressOf("reader"),
            physicalTableName: "reader_g2",
            materializedTableId: "mt-reader",
            generation: 2,
            realization: "COPY",
         },
      ],
      referenceManifest: [
         withNativeSchema(
            {
               sourceEntityId: addressOf("totals"),
               physicalTableName: "host_totals",
               connectionName,
            },
            [
               { name: "region", type: "VARCHAR" },
               { name: "t", type: "BIGINT" },
            ],
         ),
      ],
   });
}

for (const [how, reader] of Object.entries(READERS)) {
   describe(`a stored source ${how} another whose table cannot be checked`, () => {
      it("is refused, and the package derives its plan again, where the other's table is gone", async () => {
         await publish(reader);
         const reported = spyOn(
            await environment.getPackage(parsePackageName("pkg"), false),
            "reportIncompatible",
         );
         const { failed } = await hostBuild("warehouse");
         expect(failed).toMatchObject([{ code: "schema_incompatible" }]);
         expect(failed[0].reason).toContain(
            "persisted upstream 'totals' was not read from its table, since its table 'host_totals' is gone or cannot be read",
         );
         expect(failed[0].reason).not.toContain("Build again");
         expect(reported).toHaveBeenCalledTimes(1);
      }, 60_000);

      it("fails, for a later build to try again, where its database does not answer", async () => {
         await publish(reader);
         expect(await build()).toMatchObject({ from: ["totals"], failed: [] });
         const away = columnsAway();
         const { failed } = await again();
         away.mockRestore();
         expect(failed).toHaveLength(1);
         const { code, reason, retryable } = failed[0];
         expect({ code, retryable }).toEqual({
            code: undefined,
            retryable: true,
         });
         expect(reason).toContain(
            "the table of persisted upstream 'totals' was not checked, since its columns could not be read",
         );
         expect(reason).toContain("Build again once the database answers.");

         expect(await again()).toMatchObject({ from: ["totals"], failed: [] });
      }, 60_000);

      it(`${how === "joining" ? "is built, with a warning," : "is refused"} where the other's build recorded no types`, async () => {
         await publish(reader);
         const { id, manifest } = await build();
         for (const entry of Object.values(manifest.entries ?? {})) {
            if (entry.sourceName === "totals") delete entry.nativeSchema;
         }
         await storage.repo.updateMaterialization(id, { manifest });
         const warned = spyOn(logger, "warn");
         const { from, failed } = await again();
         const said = warned.mock.calls.filter(([message]) =>
            String(message).includes(UNCHECKED),
         );
         warned.mockRestore();
         if (how === "joining") {
            expect({ from, failed }).toEqual({ from: ["totals"], failed: [] });
            expect(said).toHaveLength(1);
         } else {
            expect(failed).toMatchObject([
               { code: "schema_incompatible", retryable: true },
            ]);
            expect(failed[0].reason).toContain(UNCHECKED);
         }
      }, 60_000);
   });
}

describe("a stored source with a join to another that its query does not read", () => {
   it("is built where the other's columns changed, or cannot be read", async () => {
      await publish(JOINED_UNREAD);
      await build();
      await warehouse.runSQL("ALTER TABLE totals ALTER t TYPE VARCHAR");
      expect(await again()).toMatchObject({ from: undefined, failed: [] });
      const away = columnsAway();
      const { failed } = await again();
      away.mockRestore();
      expect(failed).toEqual([]);
   }, 60_000);

   for (const [reads, reader] of [
      ["is built", JOINED_UNREAD],
      ["is refused, once its query reads it,", READERS.joining],
   ]) {
      it(`${reads} where a host's table for the other names another connection`, async () => {
         await publish(reader);
         const { failed } = await hostBuild("other");
         expect(failed.map(({ code }) => code)).toEqual(
            reader === JOINED_UNREAD ? [] : ["upstream_connection_unproven"],
         );
      }, 60_000);
   }
});
