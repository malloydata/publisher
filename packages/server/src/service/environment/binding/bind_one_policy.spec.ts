// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A bind moves both tiers, the stored tables and the extract generations, in one
 * step, or neither:
 *
 * - one that fails leaves both tiers and the status as they were, for a run's
 *   commit and for a rebind from the store;
 * - while a bind prepares, a reader sees both tiers from before it, and once it
 *   has ended both from after: never one moved without the other.
 */
import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   mock,
   spyOn,
} from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { withNativeSchema } from "../../../test_helpers/host_manifest";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import { unrecordedAudit } from "../../governance/access_record";
import { Environment } from "../environment";
import { parsePackageName } from "../../core/identity";
import type {
   FreshnessManifest,
   ManifestEntry,
} from "../../materialization/domain/types";
import {
   extractEntriesOf,
   type Snapshot,
} from "../../materialization/domain/binding";
import { VersionRecord } from "../../compile/saves/version_record";
import { QueryPrivileges } from "../../query/model_query_request";
import type { Package } from "../../package/package";
import { heldModel } from "../../../test_helpers/spec_environment";

const MODEL = `##! experimental.persistence
source: base is duckdb.sql("SELECT 1 AS a")

#(materialize) name="summary"
source: summary is base -> {
  group_by: a
  aggregate: n is count()
}
`;

const COLUMNS = [
   { name: "a", type: "INTEGER" },
   { name: "n", type: "BIGINT" },
];

/** `summary`'s total `n`: 1 live, 42 from summary_a, 7 from summary_b. */
async function total(pkg: Package): Promise<number> {
   const res = await (await heldModel(pkg, "m.malloy"))!.runQuery(
      unrecordedAudit(),
      { query: "run: summary -> { aggregate: t is n.sum() }" },
      QueryPrivileges.of({ bypassFilters: true }),
   );
   return Number((res.compactResult as unknown as { t: number }[])[0].t);
}

describe("one bind policy", () => {
   let rootDir: string;
   let env: Environment;
   let pkg: Package;
   let id: string;

   const database = (table: string): FreshnessManifest => ({
      [id]: withNativeSchema(
         { tableName: table, connectionName: "duckdb" },
         COLUMNS,
      ),
   });

   /** An extract generation in a storage destination. */
   const EXTRACTS: Record<string, ManifestEntry> = {
      orders__x0123456789abcdef: {
         sourceEntityId: "orders__x0123456789abcdef",
         physicalTableName: "orders__x0123456789abcdef__g1",
         connectionName: "credible",
         destination: "lake",
         generation: 1,
         extract: {
            target: "m.orders",
            address: "orders__x0123456789abcdef",
            snapshot: 1,
         },
      } as ManifestEntry,
   };

   const extractsServed = () =>
      extractEntriesOf(
         (
            pkg.materialization().binding as unknown as {
               servedSnapshot(): Snapshot;
            }
         ).servedSnapshot(),
      )?.length ?? 0;

   /** What serves, read the way a query reads it, and the status. */
   const state = async () => ({
      total: await total(pkg),
      database: pkg.materialization().binding.hasBoundTableNameManifest(),
      extracts: pkg.materialization().boundTables().boundExtractEntries()
         .length,
      status: pkg.getOperationalFields().manifestBindingStatus,
   });

   /** Fail the next bind at the step that lands it. */
   const failNextBind = () =>
      spyOn(VersionRecord.prototype, "bind").mockImplementationOnce(() => {
         throw new Error("injected: the bind failed");
      });

   /** Bind summary_a (42) as a run's commit would, no extracts. */
   const bindRunTables = async () => {
      const outcome = await env.loadRunManifest({
         packageName: "pkg",
         database: database("summary_a"),
         extracts: {},
         commit: async () => {},
      });
      expect(outcome).toEqual({ loaded: true });
      expect(await total(pkg)).toBe(42);
   };

   beforeEach(async () => {
      rootDir = await fs.realpath(
         await fs.mkdtemp(path.join(os.tmpdir(), "publisher-bind-policy-")),
      );
      const envPath = path.join(rootDir, "env");
      writePackageFiles(
         path.join(envPath, "pkg"),
         { "m.malloy": MODEL },
         { manifest: { name: "pkg" } },
      );
      env = await Environment.create("testEnv", envPath, []);
      await env.addPackage("pkg");
      pkg = await env.getPackage(parsePackageName("pkg"), false);
      const duckdb = await pkg
         .getMalloyConfig()
         .connections.lookupConnection("duckdb");
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE summary_a AS SELECT 1 AS a, 42::BIGINT AS n",
      );
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE summary_b AS SELECT 1 AS a, 7::BIGINT AS n",
      );
      id = Object.values(pkg.getBuildPlan()?.sources ?? {})[0]!.sourceEntityId!;
   });

   afterEach(async () => {
      mock.restore();
      await env?.closeAllConnections().catch(() => {});
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   describe("a bind of both tiers that fails", () => {
      it("a run's commit changes nothing, and is not served", async () => {
         await bindRunTables();
         const before = await state();
         failNextBind();
         let committed: unknown;
         const outcome = await env.loadRunManifest({
            packageName: "pkg",
            database: database("summary_b"),
            extracts: EXTRACTS,
            commit: async (o) => {
               committed = o;
            },
         });
         expect(outcome).toMatchObject({ loaded: false, step: "bind" });
         expect(committed).toEqual(outcome);
         expect(await state()).toEqual(before);
      });

      it("a rebind from the store changes nothing, and fails", async () => {
         const before = await state();
         failNextBind();
         await expect(
            env.rebindPackageFromStore("pkg", async () => ({
               database: database("summary_b"),
               extracts: EXTRACTS,
            })),
         ).rejects.toThrow(/injected/);
         expect(await state()).toEqual(before);
      });
   });

   describe("a reader while a bind of both tiers commits", () => {
      it("sees both tiers from before, then both from after", async () => {
         await bindRunTables();
         const seen: { total: number; extracts: number }[] = [];
         const { beginBind } = VersionRecord.prototype;
         spyOn(VersionRecord.prototype, "beginBind").mockImplementation(
            function (this: VersionRecord) {
               const landed = beginBind.call(this);
               return async (write) => {
                  seen.push({
                     total: await total(pkg),
                     extracts: extractsServed(),
                  });
                  return landed(write);
               };
            },
         );
         const outcome = await env.loadRunManifest({
            packageName: "pkg",
            database: database("summary_b"),
            extracts: EXTRACTS,
            commit: async () => {},
         });
         expect(outcome).toEqual({ loaded: true });
         expect(seen).toEqual([{ total: 42, extracts: 0 }]);
         expect(await total(pkg)).toBe(7);
         expect(extractsServed()).toBe(1);
      });
   });
});
