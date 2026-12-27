// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A manifest bind a transient database error stopped is bound again in the
 * background, with backoff, instead of waiting for someone to name the
 * manifest again; the package serves on as it did meanwhile (`bind_failed`).
 * After the last attempt the failure is in `/status` `loadErrors`, with
 * `transient`, `attempts` and `lastError`, on a package that still serves.
 * A manifest fetch that timed out, or met an object store's 429 or 5xx or a
 * network failure, is retried the same way. Any other bind failure is not
 * retried.
 *
 * Driven on a real Package in a real Environment over DuckDB; the transient
 * error is injected into the bind's recompile, or into its fetch.
 */
import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   type Mock,
   spyOn,
} from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { DuckDBInstanceReplacingError } from "../../errors";
import { INTERNAL_ERROR } from "../../test_helpers/duckdb_fatal_fake";
import { withNativeSchema } from "../../test_helpers/host_manifest";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { backgroundWorkInFlight } from "../core/background_work";
import { unrecordedAudit } from "../governance/access_record";
import { Environment } from "./environment";
import { packageLoadProblems } from "../server_root/environment_store";
import { parsePackageName } from "../core/identity";
import { QueryPrivileges } from "../query/model_query_request";
import type { Package } from "../package/package";
import { markDuckDBKiller } from "../../duckdb_fatal";
import { setTransientRetryPolicyForTesting } from "../package/transient_retry";
import { ManifestFetchTimeoutError } from "../materialization/run/manifest_loader";

const MODEL = `##! experimental.persistence
source: base is duckdb.sql("SELECT 1 AS a")

#(materialize) name="summary"
source: summary is base -> {
  group_by: a
  aggregate: n is count()
}
`;

/** `summary`'s total `n`: 1 live, 42 from the stored table. */
async function total(pkg: Package): Promise<number> {
   const res = await pkg
      .getModel("m.malloy")!
      .runQuery(
         unrecordedAudit(),
         { query: "run: summary -> { aggregate: t is n.sum() }" },
         QueryPrivileges.of({ bypassFilters: true }),
      );
   return Number((res.compactResult as unknown as { t: number }[])[0].t);
}

function tooManyClients(): Error {
   return Object.assign(new Error("sorry, too many clients already"), {
      code: "53300",
   });
}

async function eventually(what: string, check: () => Promise<boolean>) {
   const deadline = Date.now() + 15_000;
   while (!(await check())) {
      if (Date.now() > deadline) throw new Error(`never: ${what}`);
      await new Promise((resolve) => setTimeout(resolve, 50));
   }
}

describe("a manifest bind a transient error stopped", () => {
   let rootDir: string;
   let env: Environment;
   let pkg: Package;
   let manifest: string;
   let reload: Mock<Package["reloadAllModels"]>;
   /** The bind's recompile throws a transient error this many times first. */
   let failures = 0;
   let workDuringReload: number[] = [];
   /** What the recompile throws while it fails. */
   let failWith: () => Error;
   /**
    * The retry window's clock, which only a test moves: on the wall clock a
    * slow runner can pass the window between two steps of a test, and the
    * retries the test waits on are given up.
    */
   let clock = 0;

   const bind = () =>
      (
         env as unknown as {
            bindManifest(pkg: Package, uri: string): Promise<void>;
         }
      ).bindManifest(pkg, manifest);
   const status = () => pkg.getOperationalFields().manifestBindingStatus;
   const problems = () => packageLoadProblems("testEnv", env);

   beforeEach(async () => {
      setTransientRetryPolicyForTesting({
         firstDelayMs: 50,
         maxDelayMs: 100,
         windowMs: 300,
         now: () => clock,
      });
      clock = 0;
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-bind-"));
      const envPath = path.join(rootDir, "env");
      manifest = path.join(rootDir, "manifest.json");
      writePackageFiles(
         path.join(envPath, "pkg"),
         { "m.malloy": MODEL },
         { manifest: { name: "pkg", manifestLocation: manifest } },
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
      const id = Object.values(pkg.getBuildPlan()?.sources ?? {})[0]
         ?.sourceEntityId;
      await fs.writeFile(
         manifest,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: {
               [id!]: withNativeSchema(
                  {
                     sourceEntityId: id,
                     sourceName: "summary",
                     physicalTableName: "summary_a",
                     connectionName: "duckdb",
                  },
                  [
                     { name: "a", type: "INTEGER" },
                     { name: "n", type: "BIGINT" },
                  ],
               ),
            },
         }),
      );
      const real = pkg.reloadAllModels.bind(pkg);
      failWith = tooManyClients;
      reload = spyOn(pkg, "reloadAllModels").mockImplementation(
         async (...args) => {
            workDuringReload.push(backgroundWorkInFlight());
            if (failures > 0) {
               failures--;
               throw failWith();
            }
            return real(...args);
         },
      );
   });

   afterEach(async () => {
      reload.mockRestore();
      setTransientRetryPolicyForTesting(undefined);
      await env.closeAllConnections().catch(() => {});
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("serves on as before, and binds it again in the background", async () => {
      // Fails until the database "answers" again, so what it serves while
      // failing is read before any retry can bind.
      failures = Number.POSITIVE_INFINITY;
      await bind();
      expect(status()).toBe("bind_failed");
      expect(await total(pkg)).toBe(1);
      await eventually("a retry ran", async () => reload.mock.calls.length > 1);
      failures = 0;
      // Waits on the outcome, queries answering from the table, not on the
      // status, which is a separate report of it.
      await eventually(
         "the retried bind serves the table",
         async () => (await total(pkg)) === 42,
      );
      expect(status()).toBe("bound");
      expect(problems()).toEqual([]);
   });

   it("counts the bind and its retry as background work, for the memory governor", async () => {
      workDuringReload = [];
      // Relative to what else in this process is counted: the tally is
      // process-wide, and other specs may share the process.
      const before = backgroundWorkInFlight();
      failures = 1;
      await bind();
      await eventually("a retry ran", async () => reload.mock.calls.length > 1);
      // Settled before teardown closes what the retried bind compiles with:
      // the retried bind serves the table.
      await eventually(
         "the retried bind serves the table",
         async () => (await total(pkg)) === 42,
      );
      expect(workDuringReload.length).toBeGreaterThan(1);
      for (const count of workDuringReload)
         expect(count).toBeGreaterThan(before);
   });

   it("is reported transient, still serving, once its retry window passes", async () => {
      failures = 100;
      await bind();
      expect(status()).toBe("bind_failed");
      // The window passes: the next retry's failure is the last.
      clock = 300;
      await eventually(
         "the attempts run out",
         async () => problems().length > 0,
      );
      expect(problems()).toEqual([
         expect.objectContaining({
            environment: "testEnv",
            package: "pkg",
            stale: true,
            transient: true,
            attempts: expect.any(Number),
            lastError: "sorry, too many clients already",
         }),
      ]);
      expect(problems()[0].message).toContain(
         "The build manifest could not be bound",
      );
      expect(status()).toBe("bind_failed");
      expect(await total(pkg)).toBe(1);
      // Named again once the database answers: bound, and cleared.
      failures = 0;
      await bind();
      expect(status()).toBe("bound");
      expect(problems()).toEqual([]);
   });

   it.each([
      ["a transient failure", tooManyClients],
      ["a failure that is not transient", () => new Error("no such bucket")],
   ])(
      "keeps the serving copy's retry when a replacement not accepted yet records %s",
      async (_what, replacementError) => {
         failures = Number.POSITIVE_INFINITY;
         await bind();
         expect(status()).toBe("bind_failed");
         // A reload's replacement copy binds before the reload is accepted;
         // its bind fails, and the reload is then cancelled, so it never
         // serves.
         const replacement = {
            getPackageName: () => "pkg",
            getVersionId: () => undefined,
         } as unknown as Package;
         (
            env as unknown as {
               retryManifestBindIfTransient(
                  pkg: Package,
                  uri: string,
                  error: unknown,
                  attemptKey: string,
                  recompile: "if-changed",
                  fromRetry: boolean,
               ): void;
            }
         ).retryManifestBindIfTransient(
            replacement,
            manifest,
            replacementError(),
            manifest,
            "if-changed",
            false,
         );
         // The serving copy's own retry still binds once the database
         // answers.
         failures = 0;
         await eventually(
            "the serving copy's retry binds",
            async () => (await total(pkg)) === 42,
         );
         expect(status()).toBe("bound");
      },
   );

   it("is not retried for a failure that is not transient", async () => {
      reload.mockImplementation(async () => {
         throw new Error('relation "summary_a" does not exist');
      });
      await bind();
      expect(status()).toBe("bind_failed");
      await new Promise((resolve) => setTimeout(resolve, 300));
      expect(reload).toHaveBeenCalledTimes(1);
      expect(problems()).toEqual([]);
   });

   it("is bound again for a DuckDB instance being replaced, as a transient failure", async () => {
      failWith = () => new DuckDBInstanceReplacingError();
      failures = Number.POSITIVE_INFINITY;
      await bind();
      expect(status()).toBe("bind_failed");
      await eventually("a retry ran", async () => reload.mock.calls.length > 1);
      failures = 0;
      await eventually(
         "the retried bind serves the table",
         async () => (await total(pkg)) === 42,
      );
      expect(status()).toBe("bound");
   });

   it("is not retried for a fatal error, which is no transient failure", async () => {
      reload.mockImplementation(async () => {
         // A code that would read as transient on its own.
         const killer = Object.assign(new Error(INTERNAL_ERROR), {
            code: "ECONNRESET",
         });
         markDuckDBKiller(killer);
         throw killer;
      });
      await bind();
      expect(status()).toBe("bind_failed");
      await new Promise((resolve) => setTimeout(resolve, 300));
      expect(reload).toHaveBeenCalledTimes(1);
      expect(problems()).toEqual([]);
   });

   describe("a manifest fetch that failed", () => {
      type Fetcher = {
         fetchManifestEntriesWithTimeout(location: string): Promise<unknown>;
      };
      /** The bind's fetch throws `error` this many times first. */
      function failFetches(times: number, error: () => unknown) {
         const fetcher = env as unknown as Fetcher;
         const real = fetcher.fetchManifestEntriesWithTimeout.bind(env);
         let left = times;
         return spyOn(
            fetcher,
            "fetchManifestEntriesWithTimeout",
         ).mockImplementation(async (location: string) => {
            if (left > 0) {
               left--;
               throw error();
            }
            return real(location);
         });
      }

      it.each([
         [
            "an object store's 503",
            () =>
               Object.assign(new Error("Service Unavailable"), { code: 503 }),
         ],
         [
            "an S3 SlowDown",
            () =>
               Object.assign(new Error("Slow Down"), {
                  name: "SlowDown",
                  $metadata: { httpStatusCode: 503 },
               }),
         ],
         ["a timeout", () => new ManifestFetchTimeoutError(manifest, 15_000)],
         [
            "a reset connection",
            () =>
               Object.assign(new Error("socket hang up"), {
                  code: "ECONNRESET",
               }),
         ],
      ])("is bound again in the background after %s", async (_label, error) => {
         const fetch = failFetches(2, error);
         try {
            await bind();
            expect(status()).toBe("bind_failed");
            expect(await total(pkg)).toBe(1);
            await eventually(
               "the retried bind serves the table",
               async () => (await total(pkg)) === 42,
            );
            expect(status()).toBe("bound");
            expect(fetch.mock.calls.length).toBe(3);
            expect(problems()).toEqual([]);
         } finally {
            fetch.mockRestore();
         }
      });

      it("is not retried when the store refuses the read (403)", async () => {
         const fetch = failFetches(1, () =>
            Object.assign(new Error("Forbidden"), { code: 403 }),
         );
         try {
            await bind();
            expect(status()).toBe("bind_failed");
            await new Promise((resolve) => setTimeout(resolve, 300));
            expect(fetch).toHaveBeenCalledTimes(1);
         } finally {
            fetch.mockRestore();
         }
      });
   });
});
