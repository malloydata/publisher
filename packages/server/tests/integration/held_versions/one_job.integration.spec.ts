// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How many jobs a server's load workers run at once: as many as it has workers until
 * it is ready, and from then on two, or as many as `packageLoad.jobsAfterReady` says,
 * whatever is asked of it together.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   pollUntil,
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";
import {
   STORED_ENV,
   storedConnection,
   StoredVersion,
   writeStoredPackage,
} from "../../harness/stored_package";

const ENV = "jobs";
const WORKERS = 4;
const NAMES = Array.from({ length: 8 }, (_, i) => `stored-${i}`);

describe("the jobs of the load workers", () => {
   const sources = tempDir("one-job-src-");
   const root = tempDir("one-job-root-");
   const jobsFile = path.join(root.dir, "jobs");
   let server: SpawnedServer | undefined;

   const start = async (
      config?: unknown,
      env: Record<string, string> = {},
   ): Promise<void> => {
      server = await spawnServer({
         serverRoot: root.dir,
         preload: path.join(import.meta.dir, "preload", "count_jobs.ts"),
         env: {
            ...STORED_ENV,
            JOBS_FILE: jobsFile,
            PUBLISHER_PACKAGE_LOAD_WORKERS: String(WORKERS),
            ...env,
         },
         ...(config ? { config } : {}),
      });
      await server.waitUntilServing(300_000);
   };
   /** How many ran as each job since the last call was taken. */
   const jobsNow = (): number[] => {
      if (!fs.existsSync(jobsFile)) return [];
      const lines = fs.readFileSync(jobsFile, "utf8").split(/\r?\n/);
      fs.rmSync(jobsFile);
      return lines.filter(Boolean).map(Number);
   };
   const versionOf = (name: string, version?: string) =>
      new StoredVersion(() => server!.baseUrl, ENV, name, version);
   /** Each file its own text, so that no save is shared and each version is a job. */
   const written = (name: string, version?: string): string => {
      const at = writeStoredPackage(sources.dir, name, version);
      for (const file of ["orders.malloy", "reports.malloy"])
         fs.appendFileSync(path.join(at, file), `\n// ${name} ${version}\n`);
      return at;
   };
   /** Publishes a version of each package, all at once. */
   const publishAll = async (version: string): Promise<void> => {
      const answers = await Promise.all(
         NAMES.map((name) =>
            versionOf(name, version).publish(written(name, version)),
         ),
      );
      expect(answers.filter(({ status }) => status >= 300)).toEqual([]);
   };

   beforeAll(async () => {
      await start({
         frozenConfig: false,
         environments: [
            {
               name: ENV,
               packages: NAMES.map((name) => ({
                  name,
                  location: written(name),
               })),
               connections: [storedConnection],
            },
         ],
      });
   }, 300_000);

   afterAll(async () => {
      await server?.stop();
      sources.cleanup();
      root.cleanup();
   });

   it("run as many at once as there are workers while the config is published", () => {
      expect(Math.max(...jobsNow())).toBe(WORKERS);
   });

   it("run two at once, and no more, once the server is ready", async () => {
      await publishAll("2.0.0");
      const jobs = jobsNow();
      expect(jobs.length).toBeGreaterThanOrEqual(NAMES.length);
      expect(jobs.filter((running) => running > 2)).toEqual([]);
      expect(Math.max(...jobs)).toBe(2);
   }, 120_000);

   it("do the same where a start makes the saves of kept versions", async () => {
      await server!.stop();
      fs.rmSync(path.join(root.dir, "publisher_data", ".compiled"), {
         recursive: true,
      });
      jobsNow();
      await start();
      expect(Math.max(...jobsNow())).toBe(WORKERS);

      // Publishes, builds and binds together.
      const builds = NAMES.map((name) =>
         versionOf(name).call("POST", `/${name}/materializations`, {
            versionId: "1.0.0",
         }),
      );
      await publishAll("3.0.0");
      for (const [i, { status, body }] of (
         await Promise.all(builds)
      ).entries()) {
         expect(status).toBeLessThan(300);
         const isBuilt = await pollUntil(async () => {
            const run = await versionOf(NAMES[i]!).call(
               "GET",
               `/${NAMES[i]}/materializations/${body.id}`,
            );
            return run.body.status === "MANIFEST_FILE_READY";
         }, 60_000);
         expect(isBuilt).toBe(true);
      }
      const jobs = jobsNow();
      expect(jobs.length).toBeGreaterThan(NAMES.length);
      expect(jobs.filter((running) => running > 2)).toEqual([]);
      expect(Math.max(...jobs)).toBe(2);
   }, 300_000);

   it("run as many at once as packageLoad.jobsAfterReady says", async () => {
      await server!.stop();
      await start(undefined, { PUBLISHER_PACKAGE_LOAD_JOBS_AFTER_READY: "3" });
      jobsNow();
      await publishAll("4.0.0");
      expect(Math.max(...jobsNow())).toBe(3);
   }, 300_000);
});
