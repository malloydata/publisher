// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every stored (non-extract) manifest entry a run writes carries `schema`
 * and `dataAsOf`, which a host's binder requires: a full build whose
 * columns cannot be read back writes them from what it can spell; a
 * standalone run rebuilds a table whose entry has no anchor rather than
 * carry it; and an orchestrated run's carried upstream is read for its
 * columns and anchored at the epoch when its reference names no
 * `dataAsOf`. On DuckDB, through a real Environment and
 * MaterializationService.
 */

import { DuckDBConnection as MalloyDuckDBConnection } from "@malloydata/db-duckdb";
import { spyOnDuckDB } from "../../src/test_helpers/duckdb_prototype_spy";
import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import * as path from "path";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { __setPackageLoadPoolForTests } from "../../src/service/package/load/package_load_pool";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   openTempStorage,
   disposeTempStorage,
} from "../../src/test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";

setDefaultTimeout(120_000);

const ENV = "e1";
const PKG = "pkg";

const MODEL = `##! experimental.persistence
source: raw is duckdb.sql("""SELECT 1 AS id, 'Ab' AS c""")

#(materialize) name="ms_a"
source: a is raw extend { dimension: up is upper(c) }

#(materialize) name="ms_b"
source: b is a extend { dimension: low is lower(c) }
`;

type Entry = {
   sourceEntityId: string;
   sourceName: string;
   physicalTableName: string;
   connectionName?: string;
   schema?: { name: string; type: string }[];
   nativeSchema?: unknown;
   dataAsOf?: string;
   builtAt?: string;
   contract?: unknown;
   error?: string;
};

describe("every stored entry a run writes carries schema and dataAsOf", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let spy: { mockRestore(): void } | undefined;
   let restore: (() => void) | undefined;
   /** Whether the warehouse refuses to read a built table's columns back. */
   let unreadable = false;

   beforeEach(async () => {
      ({ root, envPath, db, repo } = await openTempStorage("entry-schema-", {
         id: "env-1",
         name: ENV,
      }));
      unreadable = false;
      const fetch = MalloyDuckDBConnection.prototype.fetchSchemaForTables;
      spy = spyOnDuckDB("fetchSchemaForTables").mockImplementation(
         async function (
            this: MalloyDuckDBConnection,
            tables: Record<string, string>,
            ...rest: unknown[]
         ) {
            const built = Object.keys(tables).filter((k) =>
               k.startsWith("ms_"),
            );
            if (unreadable && built.length > 0) {
               return {
                  schemas: {},
                  errors: Object.fromEntries(
                     built.map((k) => [k, "the catalog read timed out"]),
                  ),
               };
            }
            return (fetch as (...a: unknown[]) => unknown).call(
               this,
               tables,
               ...rest,
            );
         } as never,
      );
      restore = installSettings({ env: {} }).restore;
      await __setPackageLoadPoolForTests(null);
      writePackageFiles(
         path.join(envPath, PKG),
         { "m.malloy": MODEL },
         { manifest: { name: PKG, description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, []);
      await env.addPackage(PKG);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterEach(async () => {
      spy?.mockRestore();
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restore?.();
      restore = undefined;
      await __setPackageLoadPoolForTests(null);
   });

   async function build(
      options: Record<string, unknown> = {},
   ): Promise<Materialization> {
      const created = await service.createMaterialization(ENV, PKG, options);
      const deadline = Date.now() + 60_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
         ) {
            const running = (
               service as unknown as {
                  runningAbortControllers: Map<string, unknown>;
               }
            ).runningAbortControllers;
            while (running.has(created.id)) {
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
            const settled = (await repo.getMaterializationById(created.id))!;
            expect([settled.status, settled.error]).toEqual([
               "MANIFEST_FILE_READY",
               null,
            ]);
            return settled;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   const entries = (m: Materialization): Entry[] =>
      Object.values((m.manifest as { entries: Record<string, Entry> }).entries);
   const entryOf = (m: Materialization, name: string): Entry => {
      const hit = entries(m).find((e) => e.sourceName === name);
      if (!hit) throw new Error(`no entry for ${name}`);
      return hit;
   };

   /** Rewrites a committed run's entry, as one an earlier release left. */
   async function rewrite(
      m: Materialization,
      name: string,
      edit: (e: Entry) => Entry,
   ): Promise<void> {
      const manifest = structuredClone(m.manifest) as {
         entries: Record<string, Entry>;
      };
      for (const [k, e] of Object.entries(manifest.entries)) {
         if (e.sourceName === name) manifest.entries[k] = edit(e);
      }
      await repo.updateMaterialization(m.id, { manifest: manifest as never });
   }

   it("a full build whose columns cannot be read back still writes them", async () => {
      unreadable = true;
      const run = await build();
      for (const name of ["a", "b"]) {
         const entry = entryOf(run, name);
         expect(entry.schema?.map((c) => c.name)).toEqual(
            expect.arrayContaining(["id", "c"]),
         );
         expect(entry.dataAsOf).toBeDefined();
      }
   });

   it("a standalone run rebuilds a table whose entry has no dataAsOf, rather than carry it", async () => {
      const first = await build();
      await rewrite(first, "a", ({ dataAsOf: _d, ...rest }) => rest);
      const second = await build();
      const a = entryOf(second, "a");
      expect(a.dataAsOf).toBeDefined();
      expect(Date.parse(a.dataAsOf!)).toBeGreaterThan(Date.parse("2000-01-01"));
      expect(a.builtAt).not.toBe(entryOf(first, "a").builtAt);
   });

   it("an orchestrated run's carried upstream gets its schema, and the epoch for a reference with no dataAsOf", async () => {
      const first = await build();
      const a = entryOf(first, "a");
      // Neither the reference nor this server's store names its columns or
      // its age.
      await rewrite(
         first,
         "a",
         ({ schema: _s, nativeSchema: _n, dataAsOf: _d, ...rest }) => rest,
      );
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const b = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
         (s) => s.name === "b",
      )!;
      const run = await build({
         buildInstructions: [
            {
               sourceEntityId: b.sourceEntityId,
               sourceID: b.sourceID,
               materializedTableId: "mt-b",
               physicalTableName: "ms_b_instructed",
               generation: 1,
               realization: "COPY",
            },
         ],
         referenceManifest: [
            {
               sourceEntityId: a.sourceEntityId,
               physicalTableName: a.physicalTableName,
               connectionName: a.connectionName ?? "duckdb",
               contract: a.contract,
            },
         ],
      });
      const carried = entryOf(run, "a");
      expect(carried.schema?.map((c) => c.name)).toEqual(
         expect.arrayContaining(["id", "c"]),
      );
      expect(carried.dataAsOf).toBe("1970-01-01T00:00:00.000Z");
      expect(entryOf(run, "b").schema?.length).toBeGreaterThan(0);
   });
});
