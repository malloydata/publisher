// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * At load, a worker's upstream-schemas request is answered by the
 * package-load pool on the main thread, outside the load's own async
 * context. A catalog read there that the session broker turns away retries
 * until the job's load deadline, which the pool passes to the read, not
 * only within the read's own budget (0.25.5).
 */
import { describe, expect, it } from "bun:test";
import { PackageLoadPool } from "./package_load_pool";
import type { UpstreamSchemasRequest } from "./protocol";
import { SessionBroker } from "../service/sessions/broker";
import { upstreamTableKey } from "../service/materialization/domain/upstream_schemas";
import type { UpstreamSchemaReader } from "../service/materialization/domain/upstream_schemas";
import { readUpstreamSchemas } from "../service/materialization/run/upstream_schema_read";

const TABLE = "public.deals";
const KEY = upstreamTableKey({ connectionName: "pg", table: TABLE });

/** A Postgres connection whose catalog read needs the one metadata session, held. */
async function fullMetadataLane() {
   const broker = new SessionBroker(() => ({
      perDatabase: 3,
      total: 64,
      waitMs: 50,
      queueMax: 100,
      idleMs: 10_000,
      maxLifetimeMs: 0,
      loginsPerSecond: 100,
      loginBurst: 100,
      statementsPerDatabase: undefined,
      breaker: true,
   }));
   const member = broker.register<object>({
      databaseKey: "db",
      groupKey: "g",
      connectionName: "pg",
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
   const held = await member.acquire("metadata", "load");
   const connection = {
      dialectName: "postgres",
      runSQL: async () => {
         const lease = await member.acquire("metadata", "upstream");
         lease.release();
         return {
            rows: [{ key: KEY, name: "id", type: "bigint", attnum: 1 }],
            totalRows: 0,
         };
      },
   };
   return { member, held, connection };
}

/** The pool's own handler, as a worker's upstream-schemas request reaches it. */
async function askThroughPool(
   connection: object,
   deadlineAt: number | undefined,
) {
   const pool = Object.create(PackageLoadPool.prototype) as {
      jobs: Map<string, unknown>;
      postToWorker(pw: unknown, message: { type: string }): void;
      handleWorkerMessage(
         pw: unknown,
         msg: UpstreamSchemasRequest,
         markReady: () => void,
         spawnTimer: ReturnType<typeof setTimeout>,
      ): void;
   };
   const answers: { type: string; readings?: Record<string, unknown> }[] = [];
   // The read's own budget is short (200 ms), so only the load's deadline
   // keeps it retrying past the moment the session frees.
   const reader: UpstreamSchemaReader = (args) =>
      readUpstreamSchemas({ ...args, timeoutMs: 200 });
   pool.jobs = new Map([
      [
         "job",
         {
            connections: { lookupConnection: async () => connection },
            upstreamSchemas: reader,
            ...(deadlineAt !== undefined ? { deadlineAt } : {}),
         },
      ],
   ]);
   pool.postToWorker = (_pw, message) => answers.push(message);
   pool.handleWorkerMessage(
      { id: 0, exited: false },
      {
         type: "upstream-schemas",
         requestId: "r",
         jobId: "job",
         tables: [{ connectionName: "pg", table: TABLE }],
      },
      () => {},
      setTimeout(() => {}, 0),
   );
   for (let i = 0; i < 1_000; i++) {
      if (answers.length > 0) return answers[0];
      await new Promise((resolve) => setTimeout(resolve, 10));
   }
   throw new Error("no answer");
}

describe("a load worker's upstream read a full metadata lane turns away", () => {
   it("retries until the job's load deadline, then reads the table", async () => {
      const lane = await fullMetadataLane();
      // Freed after the read's own 200 ms budget and its fixed retries.
      setTimeout(() => lane.held.release(), 1_500);
      const answer = await askThroughPool(
         lane.connection,
         performance.now() + 60_000,
      );
      expect(answer.type).toBe("upstream-schemas-response");
      expect(answer.readings?.[KEY]).toEqual({
         columns: [{ name: "id", nativeType: "bigint" }],
         dialect: "postgres",
      });
      await lane.member.close();
   });

   it("with no load deadline, stops within its own budget, check incomplete", async () => {
      const lane = await fullMetadataLane();
      const answer = await askThroughPool(lane.connection, undefined);
      expect(answer.readings?.[KEY]).toMatchObject({
         unread: "catalog_query_failed",
         brokerRefused: true,
      });
      lane.held.release();
      await lane.member.close();
   });
});
