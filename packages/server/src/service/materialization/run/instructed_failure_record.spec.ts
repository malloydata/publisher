// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A source's failure record, as `recordInstructedBuildFailure` writes it:
 *
 * - P6-21: with no connection config to redact against (the connection-free
 *   fallback), the reason still names no storage URL;
 * - P5-10: a source the run's cancel stopped records no `retryable`, since it
 *   did not fail (the run settles CANCELLED); a failure in a live run keeps
 *   its classification;
 * - a managed DuckLake connection's build, which writes with the storage
 *   destination's credentials, records none of the destination's secrets;
 * - #2379: a DuckDB INTERNAL or FATAL error is recorded as fixed words, not
 *   DuckDB's text, which can quote a value or a server path;
 * - a re-send refused by a swap it could not settle carries its bounded
 *   code, `cut_swap_unsettled`, and is retryable.
 */

import { describe, expect, it } from "bun:test";
import { recordInstructedBuildFailure } from "./materialization_instructed_run";
import { SessionBroker } from "../../sessions/broker";
import { CutSwapUnsettledError } from "../../../errors";

const ID = "srcaaaaaaaaaaaa";

function runOf(
   signal?: AbortSignal,
   environment: {
      getApiConnection(name: string): unknown;
      listStorageDestinations?(): unknown[];
   } = {
      getApiConnection: () => {
         throw new Error("no connection config in this test");
      },
   },
) {
   return {
      environment,
      upstreamsBySourceID: new Map(),
      failedBySourceID: new Map(),
      failures: {} as Record<string, { reason: string; retryable?: boolean }>,
      failedReasons: [] as string[],
      entries: {},
      ...(signal ? { signal } : {}),
   };
}

function record(
   run: ReturnType<typeof runOf>,
   err: Error,
   connectionName = "wh",
) {
   recordInstructedBuildFailure(
      run as never,
      {
         name: "src",
         sourceID: "src@file:///m.malloy",
         connectionName,
      } as never,
      { physicalTableName: "src_v1", materializedTableId: "mt" } as never,
      ID,
      err,
      { kind: "persist", tier: "database", method: "full" } as never,
   );
   return run.failures[ID];
}

/** A transient failure: the database reset the connection. */
const reset = () =>
   Object.assign(new Error("read ECONNRESET"), { code: "ECONNRESET" });

describe("a source's failure record", () => {
   it("#2379: records a DuckDB INTERNAL or FATAL error as fixed words, in the failure and the run's reasons", () => {
      for (const [raw, type] of [
         [
            "INTERNAL Error: Attempted to access index 9 within vector of size 3 near 'patient=Jane Roe' in /srv/data/acme/claims.parquet",
            "INTERNAL",
         ],
         [
            "FATAL Error: Failed to write /srv/data/acme/claims.parquet: value 'Jane Roe'",
            "FATAL",
         ],
      ] as const) {
         for (const err of [
            new Error(raw),
            // Wrapped by the build step, the DuckDB error as its cause.
            new Error("Build of src failed", { cause: new Error(raw) }),
         ]) {
            const run = runOf();
            const failure = record(run, err);
            expect(failure.reason).toStartWith(`${type} Error: `);
            expect(failure.reason).toContain("its text is withheld");
            const recorded = JSON.stringify({
               failures: run.failures,
               failedReasons: run.failedReasons,
            });
            expect(recorded).not.toMatch(/Jane Roe|acme|claims|vector/);
         }
      }
   });

   it("#2379: keeps DuckDB's invalidation answer and any other error's text", () => {
      const invalidated =
         "FATAL Error: Failed: database has been invalidated because of a previous fatal error. The database must be restarted prior to being used again.";
      expect(record(runOf(), new Error(invalidated)).reason).toBe(invalidated);
      expect(
         record(runOf(), new Error("Binder Error: column x not found")).reason,
      ).toBe("Binder Error: column x not found");
   });

   it("P6-21: names no storage URL when there is no config to redact against", () => {
      const failure = record(
         runOf(),
         new Error(
            "HTTP GET error on 'https://storage.googleapis.com/bkt/org_1/db_2/t.parquet' (HTTP 500)",
         ),
      );
      expect(failure.reason).toContain("<storage path>");
      expect(failure.reason).not.toMatch(/googleapis|bkt|org_1|db_2/);
   });

   it("P5-10: records no retryable for a source the run's cancel stopped", () => {
      const run = new AbortController();
      run.abort();
      expect(record(runOf(run.signal), reset()).retryable).toBeUndefined();
      // A live run's same failure keeps its classification.
      expect(record(runOf(), reset()).retryable).toBe(true);
   });

   it("redacts the storage destination's secrets from a managed connection's build failure", () => {
      const catalog = { host: "pg", port: 5432, databaseName: "lake" };
      const lake = (name: string, password: string, secret: string) => ({
         name,
         type: "ducklake",
         ducklakeConnection: {
            catalog: {
               postgresConnection: { ...catalog, userName: name, password },
            },
            storage: {
               s3Connection: {
                  accessKeyId: `${name}-key`,
                  secretAccessKey: secret,
               },
            },
         },
      });
      const managed = {
         ...lake("credible", "reader-pw-4f1c9a", "reader-s3-8e2b77"),
         managed: true,
      };
      const destination = lake("lake", "writer-pw-77d0e3", "writer-s3-c4a915");
      const failure = record(
         runOf(undefined, {
            getApiConnection: () => managed,
            listStorageDestinations: () => [destination],
         }),
         new Error(
            "IO Error: write refused with secret writer-s3-c4a915 for " +
               "password=writer-pw-77d0e3 and reader-s3-8e2b77",
         ),
         "credible",
      );
      expect(failure.reason).not.toMatch(
         /writer-s3-c4a915|writer-pw-77d0e3|reader-s3-8e2b77/,
      );
      expect(failure.reason).toContain("***");
   });

   it("reports a build the session broker refused, with when to retry and why", async () => {
      // A connection whose build pool of 1 is held: the build's statement
      // waits out its wait.
      const broker = new SessionBroker(() => ({
         queryPoolSize: 5,
         buildPoolSize: 1,
         total: 64,
         waitMs: 30,
         queueMax: 10,
         idleMs: 10_000,
         maxLifetimeMs: 0,
         loginsPerSecond: 100,
         loginBurst: 100,
         breaker: true,
      }));
      const member = broker.register<object>({
         groupKey: "g",
         connectionName: "wh",
         reuse: true,
         driver: {
            open: async () => ({}),
            reset: async () => undefined,
            lend: async () => undefined,
            cancel: async () => undefined,
            close: () => undefined,
            broken: () => false,
            isRefusal: () => false,
         },
      });
      const held = await member.acquire("build", "build");
      const refused = await member
         .acquire("build", "build")
         .catch((e: Error) => e);
      held.release();
      await member.close();
      // As a build reports it: wrapped, the broker's refusal its cause.
      const failure = record(
         runOf(),
         new Error("the build's statement failed", { cause: refused }),
      ) as Record<string, unknown>;
      expect(failure).toMatchObject({
         code: "connection_pool_exhausted",
         retryAfterSeconds: 5,
         retryable: true,
         pool: expect.objectContaining({
            connection: "wh",
            class: "build",
            cause: "cap",
         }),
      });
   });

   it("a re-send refused by a swap it could not settle carries code cut_swap_unsettled, retryable", () => {
      const failure = record(
         runOf(),
         new CutSwapUnsettledError("lake.orders_t", "its backup did not move"),
      ) as Record<string, unknown>;
      expect(failure).toMatchObject({
         code: "cut_swap_unsettled",
         retryable: true,
      });
   });
});
