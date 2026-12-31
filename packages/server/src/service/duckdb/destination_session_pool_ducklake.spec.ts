// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A storage destination's session pool on a real DuckDB instance, with the
// statements its lookup issues stubbed (test_helpers/ducklake_fake.ts): the
// members are real sessions of one real instance, so a raw statement on each
// really runs, and really waits, in native code.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { spawnSync } from "child_process";
import * as fs from "fs";
import { tmpdir } from "os";
import { join } from "path";
import sinon from "sinon";
import type { components } from "../../api";
import { logger } from "../../logger";
import { DestinationSessionPool } from "./destination_session_pool";
import { nativePoolSize } from "./statement_timing";
import {
   failLikeDuckDB,
   handleOf,
   INTERNAL_ERROR,
   kill,
} from "../../test_helpers/duckdb_fatal_fake";
import {
   DESTINATION,
   loseCatalog,
   rawSQL,
   stubDuckLake,
} from "../../test_helpers/ducklake_fake";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import { destinationThreadsOf } from "./duckdb_session_setup";
import { installSettings } from "../../test_helpers/settings_env";
import {
   isManagedConnection,
   managedSchemasOf,
} from "../connections/connection_type";
import { DuckLakeCatalogUnavailableError } from "./ducklake_catalog_unavailable";
import { instanceSecretRenewers } from "../connections/cloud_storage_secret";
import {
   hardCloseOutcome,
   isInvalidatedDuckDBConnection,
   resetDuckDBDeathForTests,
} from "./duckdb_hard_close";
import {
   duckDBInstanceHasHoldersOutside,
   duckDBInstanceId,
   duckDBInstanceOf,
   isInstanceLocked,
} from "./duckdb_lockdown";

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
   onDuckDBReopened?: (name: string) => void,
): Env {
   return buildEnvironmentMalloyConfig([destination], root, false, {
      origin: "storage-destination",
      sessionsPerDestination: sessions,
      onDuckDBReopened,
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
      resetDuckDBDeathForTests();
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

   it("sets the destination's own limits on its instance before the lock, once for the pool, and leaves an environment connection on the general ones", async () => {
      const settings = installSettings({
         env: {
            PUBLISHER_DUCKDB_MEMORY_LIMIT: "512MiB",
            PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT: "2GiB",
            PUBLISHER_DUCKDB_DESTINATION_THREADS: "16",
            PUBLISHER_DUCKDB_DESTINATION_CACHE_VALIDATION: "NO_VALIDATION",
         },
      });
      stubDuckLake({});
      const runSQL = DuckDBConnection.prototype
         .runSQL as unknown as sinon.SinonStub;
      const env = destinationEnv(root, 3);
      const asConnection = buildEnvironmentMalloyConfig(
         [DESTINATION],
         root,
         false,
      );
      try {
         const pool = await members(env, 3);
         const plain = await lookup(asConnection);
         const calls = runSQL.getCalls();
         const on = (members: object[]) =>
            calls
               .filter((call) => members.includes(call.thisValue))
               .map((call) => String(call.args[0]).trim());
         const issued = on(pool);
         const destinationSets = [
            "SET memory_limit = '2GiB'",
            "SET threads = 16",
            "SET validate_external_file_cache = 'NO_VALIDATION'",
         ];
         const lock = issued.indexOf("SET lock_configuration=true");
         expect(lock).toBeGreaterThan(-1);
         for (const set of destinationSets) {
            // Once for the whole pool, by the session that opened the
            // instance, before its lock.
            expect(issued.filter((q) => q === set)).toHaveLength(1);
            expect(issued.indexOf(set)).toBeLessThan(lock);
         }
         expect(issued).not.toContain("SET memory_limit = '512MiB'");
         for (const member of pool) {
            expect(destinationThreadsOf(member)).toBe(16);
         }

         const plainIssued = on([plain]);
         expect(plainIssued).toContain("SET memory_limit = '512MiB'");
         expect(plainIssued.some((q) => q.startsWith("SET threads"))).toBe(
            false,
         );
         expect(
            plainIssued.some((q) => q.startsWith("SET validate_external")),
         ).toBe(false);
         expect(destinationThreadsOf(plain)).toBeUndefined();
      } finally {
         await env.releaseConnections();
         await asConnection.releaseConnections();
         settings.restore();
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

   it("retires the pool at the death of its instance, before any lookup", async () => {
      stubDuckLake({});
      const retire = sinon.spy(DestinationSessionPool.prototype, "retire");
      const env = destinationEnv(root, 3);
      try {
         const pool = await members(env, 3);
         await kill(pool[1]);
         // The death alone moved the pool's epoch: no lookup has run since.
         expect(retire.callCount).toBe(1);
         expect(
            (retire.thisValues[0] as DestinationSessionPool<Lake>).primary,
         ).toBe(pool[0]);
      } finally {
         await env.releaseConnections();
      }
   });

   it("heals a pool of 3 whose member's statement killed the instance onto one fresh instance", async () => {
      stubDuckLake({});
      const env = destinationEnv(root, 3);
      try {
         const pool = await members(env, 3);
         await kill(pool[1]);
         for (const member of pool) {
            expect(isInvalidatedDuckDBConnection(member)).toBe(true);
         }
         // The lookup that finds it dead answers from a fresh instance.
         const healed = await lookup(env);
         expect(pool).not.toContain(healed);
         expect(isInvalidatedDuckDBConnection(healed)).toBe(false);
         for (const member of pool) expect(member.closed).toBe(true);
         const fresh = await members(env, 3);
         expect(new Set(fresh.map((m) => duckDBInstanceId(m))).size).toBe(1);
         expect(duckDBInstanceId(fresh[0])).toBe(duckDBInstanceId(healed));
         expect(duckDBInstanceHasHoldersOutside(fresh[0], fresh)).toBe(false);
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
      // And each member's native connection is freed now, not at GC.
      for (const member of pool) {
         expect(hardCloseOutcome(member)).toBe("disconnected");
      }

      const second = destinationEnv(root, 3);
      try {
         const next = await members(second, 3);
         for (const member of next) expect(pool).not.toContain(member);
         expect(next.every((m) => !m.closed)).toBe(true);
      } finally {
         await second.releaseConnections();
      }
   });

   describe("a join in flight", () => {
      const managed = { ...DESTINATION, managed: true } as ApiConnection;

      /**
       * A managed destination of 3 whose next member's join is parked on its
       * own search path statement (a session setting each member issues).
       * Resolves once a join is parked, with the primary and the parked
       * member, and the release that lets it go on.
       */
      async function parkedJoin(reopened?: (name: string) => void): Promise<{
         env: Env;
         stateOf: ReturnType<typeof stubDuckLake>["stateOf"];
         primary: Lake;
         parked: Lake;
         letGo: () => void;
      }> {
         const known: { primary?: Lake } = {};
         let parked: Lake | undefined;
         let letGo!: () => void;
         const gate = new Promise<void>((r) => (letGo = r));
         let onParked!: () => void;
         const parkedSignal = new Promise<void>((r) => (onParked = r));
         const { stateOf } = stubDuckLake({
            beforeRead: async (sql, connection) => {
               if (
                  known.primary &&
                  connection !== known.primary &&
                  sql.startsWith("SET search_path")
               ) {
                  parked = connection as Lake;
                  onParked();
                  await gate;
               }
            },
         });
         const env = destinationEnv(root, 3, managed, reopened);
         const primary = await lookup(env);
         known.primary = primary;
         // The second lookup checks the locked instance and starts the joins.
         expect(await lookup(env)).toBe(primary);
         await parkedSignal;
         return { env, stateOf, primary, parked: parked!, letGo };
      }

      it("closes the member a release left joining, and the release waits for it", async () => {
         const { env, primary, parked, letGo } = await parkedJoin();
         let released = false;
         const release = env.releaseConnections().then(() => {
            released = true;
         });
         await sleep(50);
         // The release waits out the join rather than leave its member open.
         expect(released).toBe(false);
         letGo();
         await release;
         expect(primary.closed).toBe(true);
         expect(parked.closed).toBe(true);
         expect(hardCloseOutcome(parked)).toBe("disconnected");
      });

      it("closes the member an eviction left joining, and answers from a fresh pool", async () => {
         const reopened: string[] = [];
         const { env, stateOf, primary, parked, letGo } = await parkedJoin(
            (n) => reopened.push(n),
         );
         try {
            await loseCatalog(primary, stateOf(primary));
            await expect(
               primary.runSQL("SELECT count(*) FROM credible.main.t"),
            ).rejects.toBeInstanceOf(DuckLakeCatalogUnavailableError);
            // The lookup that evicts waits for the parked join to close.
            // Read now: a closed connection's share key names the fresh one.
            const oldId = duckDBInstanceId(primary);
            let letGoCalled = false;
            let early = false;
            const healing = lookup(env).then((c) => {
               early = !letGoCalled;
               return c;
            });
            await sleep(50);
            letGoCalled = true;
            letGo();
            const healed = await healing;
            expect(early).toBe(false);
            expect(healed).not.toBe(primary);
            expect(healed).not.toBe(parked);
            expect(duckDBInstanceId(healed)).not.toBe(oldId);
            expect(reopened).toEqual(["credible"]);
            expect(parked.closed).toBe(true);
            // The late member never serves.
            for (let i = 0; i < 6; i++) {
               expect(await lookup(env)).not.toBe(parked);
            }
         } finally {
            letGo();
            await env.releaseConnections();
         }
      });

      it("a death with no lookup ends the parked join as late, never as a failed join to retry", async () => {
         const warn = spyOn(logger, "warn").mockImplementation(() => logger);
         const retire = sinon.spy(DestinationSessionPool.prototype, "retire");
         const { env, primary, parked, letGo } = await parkedJoin();
         try {
            await kill(primary);
            // The pool joining the parked member is retired by the death itself.
            expect(retire.callCount).toBe(1);
            expect(
               (retire.thisValues[0] as DestinationSessionPool<Lake>).primary,
            ).toBe(primary);
            letGo();
            // No lookup arrives: the death alone retires the pool, so the
            // join that was parked is late, not a failure to retry.
            await sleep(100);
            expect(parked.closed).toBe(true);
            expect(
               warn.mock.calls.filter(([message]) =>
                  String(message).includes("failed to join"),
               ),
            ).toEqual([]);
            const healed = await lookup(env);
            expect(healed).not.toBe(primary);
            expect(healed).not.toBe(parked);
            const fresh = await members(env, 3);
            expect(fresh).not.toContain(parked);
            expect(duckDBInstanceHasHoldersOutside(fresh[0], fresh)).toBe(
               false,
            );
         } finally {
            warn.mockRestore();
            letGo();
            await env.releaseConnections();
         }
      });
   });

   it("never joins again after a member's join statement killed the instance", async () => {
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      const known: { primary?: Lake } = {};
      let killed = 0;
      // Each session that set its search path: a join is one more.
      const sessionsSet = new Set<object>();
      stubDuckLake({
         beforeRead: async (sql, connection) => {
            if (!sql.startsWith("SET search_path")) return;
            sessionsSet.add(connection);
            // Only the first member's join, not a primary's own session setup.
            if (!known.primary || connection === known.primary || killed > 0) {
               return;
            }
            killed++;
            failLikeDuckDB(handleOf(connection), INTERNAL_ERROR);
            await rawSQL(connection, "SELECT 2");
         },
      });
      const env = destinationEnv(root, 3, {
         ...DESTINATION,
         managed: true,
      } as ApiConnection);
      try {
         const primary = await lookup(env);
         known.primary = primary;
         await lookup(env);
         await sleep(100);
         expect(killed).toBe(1);
         expect(isInvalidatedDuckDBConnection(primary)).toBe(true);
         // The healed instance's pool never fills: a join there could kill it too.
         const healed = await lookup(env);
         expect(healed).not.toBe(primary);
         const settled = sessionsSet.size;
         for (let i = 0; i < 6; i++) await lookup(env);
         await sleep(100);
         expect(sessionsSet.size).toBe(settled);
         const logged = (error.mock.calls as unknown[][]).filter(
            ([, meta]) =>
               (meta as { code?: string } | undefined)?.code ===
               "destination_session_join_killed_instance",
         );
         expect(logged).toHaveLength(1);
         expect(logged[0][1]).toMatchObject({ fatalType: "INTERNAL" });
         expect(JSON.stringify(logged)).not.toContain("shared_ptr");
      } finally {
         error.mockRestore();
         await env.releaseConnections();
      }
   });

   it("waits for a draining generation's holder before evicting a pool that lost its catalog", async () => {
      const { stateOf } = stubDuckLake({});
      const reopened: string[] = [];
      const env = destinationEnv(root, 3, DESTINATION, (n) => reopened.push(n));
      try {
         const pool = await members(env, 3);
         // The first lookup answers with the primary.
         const primary = pool[0]!;
         // Another generation's connection holds the instance.
         const shareKey = (primary as unknown as { shareKey: string }).shareKey;
         const activeDB = (
            DuckDBConnection.activeDBs as Record<
               string,
               { connections: unknown[] }
            >
         )[shareKey];
         const draining = {};
         activeDB.connections.push(draining);
         await loseCatalog(primary, stateOf(primary));
         await expect(
            pool[1].runSQL("SELECT count(*) FROM credible.main.t"),
         ).rejects.toBeInstanceOf(DuckLakeCatalogUnavailableError);
         for (let i = 0; i < 3; i++) {
            await expect(lookup(env)).rejects.toBeInstanceOf(
               DuckLakeCatalogUnavailableError,
            );
         }
         // Not evicted while the other holder keeps the instance.
         expect(reopened).toEqual([]);
         for (const member of pool) expect(member.closed).toBeFalsy();

         // The holder released: the pool is evicted whole and reopened.
         activeDB.connections = activeDB.connections.filter(
            (c) => c !== draining,
         );
         const healed = await lookup(env);
         expect(pool).not.toContain(healed);
         expect(reopened).toEqual(["credible"]);
         for (const member of pool) expect(member.closed).toBe(true);
      } finally {
         await env.releaseConnections();
      }
   });

   it("gives each joining member the instance's storage-secret renewer", async () => {
      let renewals = 0;
      const renewedOn: DuckDBConnection[] = [];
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
      const env = destinationEnv(root, 3);
      try {
         const primary = await lookup(env);
         // What a credential-chain secret's attach registers for its instance.
         let release!: () => void;
         const held = new Promise<void>((r) => (release = r));
         instanceSecretRenewers.set(
            duckDBInstanceOf(primary)!,
            async (target) => {
               renewedOn.push(target);
               await held;
               renewals++;
            },
         );
         const pool = await members(env, 3);
         const [a, b] = pool.filter((m) => m !== primary);
         // Neither member's renewer was set by hand: each took the
         // instance's when it joined.
         const both = Promise.all([
            a!.runSQL("SELECT 1 AS expiring_a"),
            b!.runSQL("SELECT 1 AS expiring_b"),
         ]);
         await sleep(50);
         release();
         await both;
         expect(renewals).toBe(1);
         expect(renewedOn).toHaveLength(1);
         expect([a, b]).toContain(renewedOn[0] as Lake);
         expect(reads.get("a")).toBe(2);
         expect(reads.get("b")).toBe(2);
      } finally {
         await env.releaseConnections();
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
