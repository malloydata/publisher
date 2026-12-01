// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A storage destination's session pool on a real DuckDB instance, with the
// statements its lookup issues stubbed (test_helpers/ducklake_fake.ts): the
// members are real sessions of one real instance, so a raw statement on each
// really runs, and really waits, in native code.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { spawnSync } from "child_process";
import * as fs from "fs";
import { tmpdir } from "os";
import { join } from "path";
import sinon from "sinon";
import type { components } from "../api";
import { nativePoolSize } from "../settings/registry/storage";
import {
   DESTINATION,
   loseCatalog,
   rawSQL,
   stubDuckLake,
} from "../test_helpers/ducklake_fake";
import { buildEnvironmentMalloyConfig } from "./connection";
import { isManagedConnection, managedSchemasOf } from "./connection_type";
import { DuckLakeCatalogUnavailableError } from "./ducklake_catalog_unavailable";
import { duckDBInstanceId, isInstanceLocked } from "./duckdb_lockdown";

type ApiConnection = components["schemas"]["Connection"];
type Env = ReturnType<typeof buildEnvironmentMalloyConfig>;
type Lake = DuckDBConnection & {
   setStorageSecretRenewer(renew: () => Promise<void>): void;
   closed?: boolean;
};

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function destinationEnv(
   root: string,
   sessions: number,
   destination: ApiConnection = DESTINATION,
   onDuckLakeReopened?: (name: string) => void,
): Env {
   return buildEnvironmentMalloyConfig([destination], root, false, {
      origin: "storage-destination",
      sessionsPerDestination: sessions,
      onDuckLakeReopened,
   });
}

const lookup = async (env: Env, name = "credible"): Promise<Lake> =>
   (await env.malloyConfig.connections.lookupConnection(name)) as Lake;

/**
 * Look up until `size` distinct members have answered (the pool joins its
 * members in the background, once a lookup has checked the locked
 * instance), or fail at a deadline.
 */
async function members(env: Env, size: number): Promise<Lake[]> {
   const seen = new Set<Lake>();
   const deadline = Date.now() + 10_000;
   while (seen.size < size) {
      if (Date.now() > deadline) {
         throw new Error(`only ${seen.size} of ${size} members joined`);
      }
      seen.add(await lookup(env));
      await sleep(5);
   }
   return [...seen];
}

describe("a storage destination's session pool", () => {
   let root: string;

   beforeEach(() => {
      root = fs.mkdtempSync(join(tmpdir(), "destination-pool-"));
   });

   afterEach(() => {
      sinon.restore();
      fs.rmSync(root, { recursive: true, force: true });
   });

   it("keeps every member on the one instance its primary opened and locked", async () => {
      stubDuckLake({});
      const env = destinationEnv(root, 3);
      try {
         const pool = await members(env, 3);
         const ids = new Set(pool.map((m) => duckDBInstanceId(m)));
         expect(ids.size).toBe(1);
         expect(pool.every((m) => isInstanceLocked(m))).toBe(true);
      } finally {
         await env.releaseConnections();
      }
   });

   it("never shares the instance with another environment's destination, or a connection of the same name", async () => {
      stubDuckLake({});
      const otherRoot = fs.mkdtempSync(join(tmpdir(), "destination-pool-b-"));
      const env = destinationEnv(root, 2);
      const other = destinationEnv(otherRoot, 2);
      const asConnection = buildEnvironmentMalloyConfig(
         [DESTINATION],
         root,
         false,
      );
      try {
         const ours = await members(env, 2);
         const theirs = await members(other, 2);
         const plain = await lookup(asConnection);
         const id = duckDBInstanceId(ours[0]);
         expect(theirs.every((m) => duckDBInstanceId(m) !== id)).toBe(true);
         expect(duckDBInstanceId(plain)).not.toBe(id);
         // An environment connection keeps its one session.
         for (let i = 0; i < 4; i++) {
            expect(await lookup(asConnection)).toBe(plain);
         }
      } finally {
         await env.releaseConnections();
         await other.releaseConnections();
         await asConnection.releaseConnections();
         fs.rmSync(otherRoot, { recursive: true, force: true });
      }
   });

   it("is one session at size 1, as before pools", async () => {
      stubDuckLake({});
      const env = destinationEnv(root, 1);
      try {
         const first = await lookup(env);
         for (let i = 0; i < 6; i++) expect(await lookup(env)).toBe(first);
      } finally {
         await env.releaseConnections();
      }
   });

   it("records every member as managed, with its schemas, before a caller gets it", async () => {
      stubDuckLake({});
      const managed = { ...DESTINATION, managed: true } as ApiConnection;
      const env = destinationEnv(root, 3, managed);
      const searchPaths = new Map<object, number>();
      const runSQL = DuckDBConnection.prototype
         .runSQL as unknown as sinon.SinonStub;
      runSQL.callThrough?.();
      try {
         const seen = new Set<Lake>();
         const deadline = Date.now() + 10_000;
         while (seen.size < 3 && Date.now() < deadline) {
            // Checked on the value the wrapped lookup hands back, before the
            // caller runs anything on it.
            const member = await lookup(env);
            expect(isManagedConnection(member)).toBe(true);
            expect([...(managedSchemasOf(member) ?? [])]).toEqual(["main"]);
            seen.add(member);
            await sleep(5);
         }
         expect(seen.size).toBe(3);
         // Each member set its own search path (a session setting; the
         // primary sets it at attach and again on its first locked check).
         for (const call of runSQL.getCalls()) {
            if (String(call.args[0]).startsWith("SET search_path")) {
               searchPaths.set(
                  call.thisValue,
                  (searchPaths.get(call.thisValue) ?? 0) + 1,
               );
            }
         }
         for (const member of seen) {
            expect(searchPaths.get(member) ?? 0).toBeGreaterThanOrEqual(1);
         }
      } finally {
         await env.releaseConnections();
      }
   });

   it("reopens a pool of 3 whose instance lost its catalog, closing every member", async () => {
      const { stateOf } = stubDuckLake({});
      const reopened: string[] = [];
      const env = destinationEnv(root, 3, DESTINATION, (n) => reopened.push(n));
      try {
         const pool = await members(env, 3);
         const oldId = duckDBInstanceId(pool[0]);
         await loseCatalog(pool[0], stateOf(pool[0]));
         // A member's read confirms the loss and drops the instance's
         // cached check, as a stored read does.
         await expect(
            pool[1].runSQL("SELECT count(*) FROM credible.main.t"),
         ).rejects.toBeInstanceOf(DuckLakeCatalogUnavailableError);
         // The lookup that finds it gone evicts the whole pool and answers
         // from a fresh instance.
         const healed = await lookup(env);
         expect(pool).not.toContain(healed);
         expect(duckDBInstanceId(healed)).not.toBe(oldId);
         expect(stateOf(healed).attached.has("credible")).toBe(true);
         expect(reopened).toEqual(["credible"]);
         for (const member of pool) expect(member.closed).toBe(true);
         // The routed query answers on the fresh instance.
         const result = await healed.runSQL(
            "SELECT count(*) FROM credible.main.t",
         );
         expect(result).toBeDefined();
         // And the fresh pool fills on its own instance.
         const fresh = await members(env, 3);
         expect(new Set(fresh.map((m) => duckDBInstanceId(m))).size).toBe(1);
         expect(duckDBInstanceId(fresh[0])).not.toBe(oldId);
      } finally {
         await env.releaseConnections();
      }
   });

   it("closes every member when its generation is released, and the next generation pools anew", async () => {
      stubDuckLake({});
      const first = destinationEnv(root, 3);
      const pool = await members(first, 3);
      await first.releaseConnections();
      for (const member of pool) expect(member.closed).toBe(true);

      const second = destinationEnv(root, 3);
      try {
         const next = await members(second, 3);
         for (const member of next) expect(pool).not.toContain(member);
         expect(next.every((m) => !m.closed)).toBe(true);
      } finally {
         await second.releaseConnections();
      }
   });

   it("renews an expired storage secret once for two members, each statement running once more", async () => {
      let renewals = 0;
      const reads = new Map<string, number>();
      stubDuckLake({
         beforeRead: async (sql) => {
            const which = /expiring_(\w)/.exec(sql)?.[1];
            if (!which) return;
            reads.set(which, (reads.get(which) ?? 0) + 1);
            if (renewals === 0) {
               throw new Error("ExpiredToken: The provided token has expired.");
            }
         },
      });
      const env = destinationEnv(root, 2);
      try {
         const [a, b] = await members(env, 2);
         let release!: () => void;
         const held = new Promise<void>((r) => (release = r));
         const renew = async () => {
            await held;
            renewals++;
         };
         a.setStorageSecretRenewer(renew);
         b.setStorageSecretRenewer(renew);
         const both = Promise.all([
            a.runSQL("SELECT 1 AS expiring_a"),
            b.runSQL("SELECT 1 AS expiring_b"),
         ]);
         await sleep(50);
         release();
         await both;
         expect(renewals).toBe(1);
         expect(reads.get("a")).toBe(2);
         expect(reads.get("b")).toBe(2);
      } finally {
         await env.releaseConnections();
      }
   });

   describe.skipIf(process.platform === "win32")(
      "native concurrency, a FIFO per statement",
      () => {
         /**
          * Fire `count` reads, each blocking in native code on its own named
          * pipe until it is written, on the members lookups hand out, and
          * count the pipes with a reader open, up to a deadline. A writer's
          * non-blocking open succeeds only once a reader holds the pipe; the
          * writer is kept open, unwritten, so that reader stays blocked.
          */
         async function blockedReaders(
            env: Env,
            count: number,
            target: number,
            waitMs = 10_000,
         ): Promise<number> {
            const dir = fs.mkdtempSync(join(root, "fifos-"));
            const fifos = Array.from({ length: count }, (_, i) =>
               join(dir, `f${i}.csv`),
            );
            for (const fifo of fifos) {
               expect(spawnSync("mkfifo", [fifo]).status).toBe(0);
            }
            const writers = new Map<number, number>();
            const settled = new Set<number>();
            const written = new Set<number>();
            const runs: Promise<unknown>[] = [];
            try {
               // One tick: the reservations spread them over the members.
               const picked = await Promise.all(fifos.map(() => lookup(env)));
               fifos.forEach((fifo, i) => {
                  runs.push(
                     rawSQL(
                        picked[i],
                        `SELECT count(*) AS n FROM read_csv('${fifo}', header=false, auto_detect=false, columns={'a':'INTEGER'})`,
                     ).finally(() => settled.add(i)),
                  );
               });
               const deadline = Date.now() + waitMs;
               while (writers.size < target && Date.now() < deadline) {
                  fifos.forEach((fifo, i) => {
                     if (writers.has(i)) return;
                     try {
                        writers.set(
                           i,
                           fs.openSync(
                              fifo,
                              fs.constants.O_WRONLY | fs.constants.O_NONBLOCK,
                           ),
                        );
                     } catch {
                        // No reader yet.
                     }
                  });
                  await sleep(20);
               }
               // Give a read that should not overlap a moment to show up.
               await sleep(200);
               fifos.forEach((fifo, i) => {
                  if (writers.has(i)) return;
                  try {
                     writers.set(
                        i,
                        fs.openSync(
                           fifo,
                           fs.constants.O_WRONLY | fs.constants.O_NONBLOCK,
                        ),
                     );
                  } catch {
                     // Still queued.
                  }
               });
               return writers.size;
            } finally {
               // Write every pipe, so every read finishes.
               const deadline = Date.now() + 20_000;
               while (settled.size < count && Date.now() < deadline) {
                  fifos.forEach((fifo, i) => {
                     if (written.has(i)) return;
                     let fd = writers.get(i);
                     if (fd === undefined) {
                        try {
                           fd = fs.openSync(
                              fifo,
                              fs.constants.O_WRONLY | fs.constants.O_NONBLOCK,
                           );
                        } catch {
                           return;
                        }
                     }
                     writers.delete(i);
                     try {
                        fs.writeSync(fd, "1\n");
                     } finally {
                        fs.closeSync(fd);
                     }
                     written.add(i);
                  });
                  await sleep(20);
               }
               await Promise.allSettled(runs);
            }
         }

         it("runs the pool's statements at once, up to the native pool", async () => {
            stubDuckLake({});
            const size = 4;
            const env = destinationEnv(root, size);
            try {
               await members(env, size);
               const target = Math.min(size, nativePoolSize());
               expect(
                  await blockedReaders(env, size, target),
               ).toBeGreaterThanOrEqual(target);
            } finally {
               await env.releaseConnections();
            }
         }, 60_000);

         it("runs one statement at a time at size 1", async () => {
            stubDuckLake({});
            const env = destinationEnv(root, 1);
            try {
               await lookup(env);
               await lookup(env);
               expect(await blockedReaders(env, 3, 2, 1_000)).toBe(1);
            } finally {
               await env.releaseConnections();
            }
         }, 60_000);
      },
   );
});
