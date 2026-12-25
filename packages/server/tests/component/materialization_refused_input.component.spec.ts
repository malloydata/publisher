// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A build over a file this server's DuckDB reads as another type than the
 * version was published with (docs/inputs.md, §5), through a real Environment
 * and MaterializationService: each stored source, view, query and rollup that
 * reaches the file fails as its own failure with code `source_refused`, in
 * every kind of run, and what reads no such file builds. Before the file's
 * first check the same failure may be retried.
 */

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   setDefaultTimeout,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { parsePackageName, VersionRef } from "../../src/service/core/identity";
import { Environment } from "../../src/service/environment/environment";
import type { PlannedExtract } from "../../src/service/materialization/domain/extract_generation";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import type { Package } from "../../src/service/package/package";
import * as bindingCheck from "../../src/service/package/load/run_binding_check";
import { __setPackageLoadPoolForTests } from "../../src/service/package/load/package_load_pool";
import type {
   Materialization,
   ResourceRepository,
   VersionContractStore,
} from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { inputChecksSettled } from "../../src/test_helpers/input_checks";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { pollUntil } from "../../src/test_helpers/poll";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";

setDefaultTimeout(120_000);

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";
const V = "1.0.0";

const MODEL = `
source: calls is duckdb.table('data/calls.json') extend {
  measure: n is count()
  #(rollup) grain=[id]
  measure: total is id.sum()
  #(materialize)
  view: by_id is { group_by: id; aggregate: n }
}
source: kept is calls extend { where: at::string != '2024-01-02 03:04:05' }

#(materialize)
source: stored is kept -> { group_by: id; aggregate: n }

#(materialize)
source: over_stored is stored -> { group_by: id }

#(materialize)
query: asked is kept -> { group_by: id; aggregate: n }

#(materialize)
source: fine is duckdb.sql("SELECT 1 AS a") -> { select: a }
`;

type Failure = {
   sourceName: string;
   code?: string;
   retryable?: boolean;
   refused?: boolean;
   reason: string;
};

describe("a build that reaches an input refused for the DuckDB release", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   const restores: (() => void)[] = [];

   async function server(): Promise<Environment> {
      const made = await Environment.create(ENV, envPath, []);
      made.bindVersions(repo, ENV_ID, {
         downloaderFor: (_packageName, location) => async (stagingPath) => {
            await fs.promises.cp(location, stagingPath, { recursive: true });
         },
         contracts: repo as VersionContractStore,
      });
      return made;
   }

   const load = (): Promise<Package> =>
      env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse(V),
      });

   /** Publish the version, then restart over the contract 0.29.6 would have left of it. */
   async function publishedOnDuckdb1(model = MODEL): Promise<void> {
      const dir = path.join(root, "source");
      writePackageFiles(
         dir,
         {
            "data/calls.json":
               '{"id":1,"at":"2024-01-02T03:04:05Z"}\n{"id":2,"at":"2024-01-03T03:04:05Z"}\n',
            "m.malloy": model,
         },
         { manifest: { name: PKG, version: V } },
      );
      env = await server();
      await env.getVersionService()!.publish(
         PKG,
         async (stagingPath) => {
            await fs.promises.cp(dir, stagingPath, { recursive: true });
         },
         { sourceLocation: dir, promotion: "on-publish" },
      );
      await inputChecksSettled(env, PKG, V);
      await env.closeAllConnections();
      const store = repo as VersionContractStore;
      const row = (await store.getVersionContract(ENV_ID, PKG, V))!;
      const text = row
         .contract!.replaceAll('"timestamptz"', '"timestamp"')
         .replaceAll("TIMESTAMP WITH TIME ZONE", "TIMESTAMP");
      expect(text).not.toBe(row.contract!);
      const spies = [
         spyOn(store, "getVersionContract").mockResolvedValue({
            ...row,
            contract: JSON.stringify({
               ...JSON.parse(text),
               capturedBy: { publisher: "0.29.6" },
            }),
         }),
         spyOn(store, "getVersionInputChecks").mockResolvedValueOnce(null),
      ];
      restores.push(...spies.map((s) => () => s.mockRestore()));
      env = await server();
   }

   beforeEach(async () => {
      restores.push(installSettings({ env: {} }).restore);
      await __setPackageLoadPoolForTests(null);
      ({ root, envPath, db, repo } = await openTempStorage("refused-input-", {
         id: ENV_ID,
         name: ENV,
      }));
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      for (const restore of restores.splice(0).reverse()) restore();
      await __setPackageLoadPoolForTests(null);
   });

   async function run(options: Record<string, unknown> = {}) {
      const created = await service.createMaterialization(ENV, PKG, {
         versionId: VersionRef.parse(V),
         ...options,
      } as never);
      let settled: Materialization | null = null;
      await pollUntil(async () => {
         settled = await repo.getMaterializationById(created.id);
         return ["MANIFEST_FILE_READY", "FAILED"].includes(
            settled?.status ?? "",
         );
      }, 60_000);
      const manifest = settled!.manifest as {
         entries?: Record<string, { sourceName: string }>;
         failures?: Record<string, Failure>;
      } | null;
      return {
         status: settled!.status as string,
         built: Object.values(manifest?.entries ?? {}).map((e) => e.sourceName),
         failures: Object.values(manifest?.failures ?? {}),
      };
   }

   const shown = (failures: Failure[]) =>
      failures.map((f) => [f.code, f.retryable, "refused" in f]);

   it("fails each stored source, view, query and rollup over the file, and builds the rest", async () => {
      await publishedOnDuckdb1();
      const pkg = await load();
      await inputChecksSettled(env, PKG, V);
      expect(pkg.refusedInputCount()).toBe(1);
      const plan = Object.values(pkg.getBuildPlan()!.sources);
      const over = plan.filter((s) => s.name !== "fine");
      expect(over.length).toBeGreaterThanOrEqual(5);
      const extract = (queryName: string, sourceName?: string) =>
         pkg.extractBuildRefusal({
            modelPath: "m.malloy",
            queryName,
            sourceName,
         } as PlannedExtract)?.finding.code;
      expect(extract("asked")).toBe("load-type-field-mismatch");
      expect(extract("by_id", "calls")).toBe("load-type-field-mismatch");
      expect(extract("all", "fine")).toBeUndefined();
      for (const options of [{}, { forceRefresh: true }]) {
         const ran = await run(options);
         expect(ran.status).toBe("MANIFEST_FILE_READY");
         expect(ran.built).toEqual(["fine"]);
         expect(ran.failures.map((f) => f.sourceName).sort()).toEqual(
            over.map((s) => s.name).sort(),
         );
         expect(shown(ran.failures)).toEqual(
            over.map(() => ["source_refused", false, false]),
         );
         expect(ran.failures[0].reason).toContain("type changed in its input");
      }
   });

   it("fails a host's instruction so, and keeps each failure on a run that built nothing", async () => {
      await publishedOnDuckdb1();
      const pkg = await load();
      await inputChecksSettled(env, PKG, V);
      const source = Object.values(pkg.getBuildPlan()!.sources).find(
         (s) => s.name === "stored",
      )!;
      const ran = await run({
         buildInstructions: [
            {
               sourceEntityId: source.sourceEntityId,
               sourceID: source.sourceID,
               materializedTableId: "mt",
               generation: 1,
               physicalTableName: "host_stored",
               realization: "COPY",
            },
         ],
      });
      expect([ran.status, ran.built]).toEqual(["FAILED", []]);
      expect(shown(ran.failures)).toEqual([["source_refused", false, false]]);
   });

   it("carries a table forward, and fails the rebuild a forced run asks for", async () => {
      await publishedOnDuckdb1();
      const off = installSettings({
         env: { PUBLISHER_REFUSE_ON_DRIFT: "false" },
      }).restore;
      await load();
      await inputChecksSettled(env, PKG, V);
      expect((await run({ sourceNames: ["stored"] })).built).toEqual([
         "stored",
      ]);
      off();
      await env.recheckVersion(PKG, V, "reload");
      expect((await load()).refusedInputCount()).toBe(1);
      const carried = await run({ sourceNames: ["stored"] });
      expect([carried.built, carried.failures]).toEqual([["stored"], []]);
      const forced = await run({
         sourceNames: ["stored"],
         forceRefresh: true,
      });
      expect([forced.status, forced.built]).toEqual(["FAILED", []]);
      expect(shown(forced.failures)).toEqual([
         ["source_refused", false, false],
      ]);
   });

   it("may be retried while the file waits for its first check", async () => {
      await publishedOnDuckdb1();
      const original = bindingCheck.runBindingCheck;
      const { promise: gate, resolve: release } = Promise.withResolvers<void>();
      const spy = spyOn(bindingCheck, "runBindingCheck").mockImplementation(
         async (job) => {
            await gate;
            return original(job);
         },
      );
      restores.push(() => {
         release();
         spy.mockRestore();
      });
      await load();
      const ran = await run({ sourceNames: ["stored"] });
      expect([ran.status, ran.built]).toEqual(["FAILED", []]);
      expect(shown(ran.failures)).toEqual([["source_refused", true, false]]);
      // One that starts now waits for the check, and fails for what it found.
      const waiting = run({ sourceNames: ["stored"] });
      setTimeout(release, 1_000);
      expect(shown((await waiting).failures)).toEqual([
         ["source_refused", false, false],
      ]);
      await inputChecksSettled(env, PKG, V);
   });

   it("builds as before with refuseOnDrift off", async () => {
      await publishedOnDuckdb1();
      restores.push(
         installSettings({ env: { PUBLISHER_REFUSE_ON_DRIFT: "false" } })
            .restore,
      );
      await load();
      await inputChecksSettled(env, PKG, V);
      const ran = await run({ sourceNames: ["stored"] });
      expect([ran.status, ran.failures]).toEqual(["MANIFEST_FILE_READY", []]);
   });
});
