// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { MalloyConfig } from "@malloydata/malloy";
import { afterEach, describe, expect, it, spyOn } from "bun:test";
import { ServiceUnavailableError } from "../../errors";
import { logger } from "../../logger";
import * as metrics from "../../package_load_metrics";
import { authorSqlVerdictOf, type ListingJob } from "./version_listing";
import {
   __setPackageLoadPoolForTests,
   PackageLoadPool,
   PackageLoadWorkerExitedError,
} from "./load/package_load_pool";
import { Package } from "./package";

// Answers a listing by the last part of its folder: see the file.
const STAND_IN = new URL(
   "./load/test_fixtures/listing_worker.ts",
   import.meta.url,
);

const job = (what: string) =>
   ({ packageName: "p", folder: `/nowhere/${what}` }) as ListingJob;

async function withPool(
   options: { workers?: number; jobTimeoutMs?: number } = {},
): Promise<PackageLoadPool> {
   const pool = new PackageLoadPool(options.workers ?? 1, STAND_IN, options);
   await __setPackageLoadPoolForTests(pool);
   return pool;
}
afterEach(() => __setPackageLoadPoolForTests(null));

const failure = (listed: Promise<unknown>): Promise<Error> =>
   listed.then(
      () => {
         throw new Error("it listed");
      },
      (error: Error) => error,
   );

async function until(met: () => boolean): Promise<void> {
   const end = Date.now() + 5_000;
   while (!met()) {
      if (Date.now() > end) throw new Error("never came");
      await new Promise((r) => setTimeout(r, 2));
   }
}
const busy = (pool: PackageLoadPool) =>
   (pool as unknown as { workers: { inFlight: Set<string> }[] }).workers.some(
      (w) => w.inFlight.size > 0,
   );

describe("a version listed on a load worker", () => {
   it("gives the listing, and records here what the worker counted", async () => {
      await withPool();
      const degraded = spyOn(metrics, "recordEntitiesDegraded");
      try {
         expect(await Package.listOnWorker(job("fine"))).toEqual({
            listing: { sourceContentSha: "sha" },
            refusals: [],
            invalidExplores: "",
         } as never);
         expect(degraded.mock.calls).toEqual([["fingerprint_failed"]]);
      } finally {
         degraded.mockRestore();
      }
   });

   it("keeps what a listing counts for the thread that has the metrics", () => {
      const kinds: metrics.EntitiesDegradation[] = [];
      metrics.collectEntitiesDegraded(kinds, () => {
         metrics.recordEntitiesDegraded("file_extract_failed");
         metrics.recordEntitiesDegraded("fingerprint_failed");
      });
      expect(kinds).toEqual(["file_extract_failed", "fingerprint_failed"]);
   });

   it("says its models are ready before it waits for a worker", async () => {
      await withPool();
      const stop = new AbortController();
      let readyMs: number | undefined;
      await metrics
         .measurePackageLoad(
            "p",
            () => "error" as never,
            async () => {
               const listed = Package.listOnWorker(job("hang"), {
                  signal: stop.signal,
               });
               readyMs = metrics.packageLoadTimes()!.readyMs;
               stop.abort(new Error("stopped"));
               await listed;
            },
         )
         .catch(() => {});
      expect(readyMs).toBeNumber();
   });

   it("answers 503 when its worker exits, to whoever waits for it", async () => {
      await withPool();
      const error = await failure(Package.listOnWorker(job("exit")));
      expect(error).toBeInstanceOf(ServiceUnavailableError);
      expect(error.cause).toBeInstanceOf(PackageLoadWorkerExitedError);
   });

   it("leaves a worker's exit as it is where nobody waits, so that a start tries again", async () => {
      await withPool();
      const error = await failure(
         Package.listOnWorker(job("exit"), { background: true }),
      );
      expect(error).toBeInstanceOf(PackageLoadWorkerExitedError);
   });

   it("lets through what the listing itself threw, which is no 503", async () => {
      await withPool();
      const error = await failure(Package.listOnWorker(job("throw")));
      expect(error).not.toBeInstanceOf(ServiceUnavailableError);
      expect(error.message).toBe(
         "The save of m.malloy could not be read back.",
      );
   });

   it("ends at the job's limit with a timeout, which is no 503", async () => {
      await withPool({ jobTimeoutMs: 20 });
      const error = await failure(Package.listOnWorker(job("hang")));
      expect(error.name).toBe("PackageLoadTimeoutError");
      // It names what the worker was doing, which was not a compile.
      expect((error as Error & { phase: string }).phase).toBe(
         "describing the compiled package",
      );
      expect(error.message).toContain(
         "describing the compiled package ran past twice packageLoad.jobTimeoutMs",
      );
      expect(error.message).not.toContain("compile ran past");
   });

   it("stops the check of the authors' SQL at the job's limit, and lists the next", async () => {
      await withPool({ jobTimeoutMs: 50 });
      const check = spyOn(
         Package as unknown as { authorSqlVerdict(): Promise<unknown> },
         "authorSqlVerdict",
      );
      try {
         const error = await failure(Package.listOnWorker(job("asks")));
         expect(error.name).toBe("PackageLoadTimeoutError");
         // The signal is the job's own: this caller gave none.
         expect(
            await failure(check.mock.results[0]!.value as Promise<unknown>),
         ).toBe(error);
         const next = await Package.listOnWorker(job("fine"));
         expect(next.refusals).toEqual([]);
      } finally {
         check.mockRestore();
      }
   });

   it("ends at the job's limit after the check was answered, and lists the next", async () => {
      await withPool({ jobTimeoutMs: 1_000 });
      const check = spyOn(
         Package as unknown as { authorSqlVerdict(): Promise<unknown> },
         "authorSqlVerdict",
      );
      try {
         const listed = failure(Package.listOnWorker(job("asked")));
         await until(() => check.mock.calls.length === 1);
         expect(await check.mock.results[0]!.value).toEqual({
            refusals: "",
            warned: [],
         });
         expect((await listed).name).toBe("PackageLoadTimeoutError");
         const next = await Package.listOnWorker(job("fine"));
         expect(next.refusals).toEqual([]);
      } finally {
         check.mockRestore();
      }
   });

   it("takes only a whole answer to the check of the authors' SQL", () => {
      const warning = { code: "raw-sql-minus-before-argument", message: "m" };
      const whole = { refusals: "", warned: [["m.malloy", warning]] };
      expect(authorSqlVerdictOf(whole)).toEqual(whole as never);
      for (const answer of [
         undefined,
         {},
         { refusals: [], warned: [] },
         { refusals: "" },
         { refusals: "", warned: [["m.malloy"]] },
      ]) {
         expect(() => authorSqlVerdictOf(answer)).toThrow("no valid answer");
      }
   });

   it("ends with its signal's reason when that aborts", async () => {
      const pool = await withPool();
      const stop = new AbortController();
      const listed = failure(
         Package.listOnWorker(job("hang"), { signal: stop.signal }),
      );
      await until(() => busy(pool));
      const reason = new Error("stopped");
      stop.abort(reason);
      expect(await listed).toBe(reason);
   });

   it("waits behind a load that somebody waits for, when nobody waits for it", async () => {
      const pool = await withPool();
      const order: string[] = [];
      const first = Package.listOnWorker(job("first"));
      await until(() => busy(pool));
      const later = Package.listOnWorker(job("later"), {
         background: true,
      }).then(() => order.push("background listing"));
      const load = pool
         .loadPackage({
            packagePath: "/nowhere/load",
            packageName: "load",
            environmentName: "env",
            malloyConfig: new MalloyConfig({ connections: {} }),
            defaultConnectionName: "duckdb",
         })
         .then(() => order.push("load"));
      await Promise.all([first, later, load]);
      expect(order).toEqual(["load", "background listing"]);
   });

   it("is logged with its kind and its wait when it takes 30 s or more", async () => {
      const pool = await withPool();
      const info = spyOn(logger, "info");
      const slow = () =>
         (info.mock.calls as unknown[][]).filter(
            ([message]) => message === "A package-load job was slow",
         );
      try {
         await Package.listOnWorker(job("quick"));
         expect(slow()).toEqual([]);
         const listed = Package.listOnWorker(job("slow"));
         await until(() => busy(pool));
         const now = Date.now();
         const clock = spyOn(Date, "now").mockImplementation(
            () => now + 31_000,
         );
         try {
            await listed;
         } finally {
            clock.mockRestore();
         }
         expect(slow()).toEqual([
            [
               "A package-load job was slow",
               expect.objectContaining({
                  kind: "listing",
                  packageName: "p",
                  outcome: "done",
                  jobsAtOnce: 1,
               }),
            ],
         ]);
      } finally {
         info.mockRestore();
      }
   });
});
