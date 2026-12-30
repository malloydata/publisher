// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The catalog on a real Postgres, through StorageManager as the server opens it
// (store.postgresUrl): migrations and the shape check, the repositories' records, a
// boot during an outage and an outage while running. Opt-in: set
// PUBLISHER_TEST_POSTGRES_URL to a superuser URL; the spec creates a database
// of its own and drops it. A TCP proxy stands between the server and Postgres
// so the spec can take the database away and bring it back.

import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as net from "net";
import * as os from "os";
import * as path from "path";
import { Client } from "pg";
import { logger } from "../../logger";
import { RevisionConflictError } from "../revision";
import { randomUUID } from "crypto";
import {
   failInterruptedMaterializations,
   isRemoteCatalogFailure,
   StorageManager,
} from "../StorageManager";
import { INTERRUPTED_RUN_ERROR } from "../DatabaseInterface";
import { createRunLeasePolicy } from "../duckdb/run_lease";
import { unusableStoreReason } from "../unusable_store";
import { isConnectionFailure } from "./catalog_health";
import {
   PostgresCatalogDriver,
   StoreLockUnavailableError,
} from "./PostgresCatalogDriver";
import { readLedger } from "../migrations/runner";
import { MIGRATIONS } from "../migrations/index";
import { notInUtc } from "../../test_helpers/spec_catalog";

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

/** A proxy to Postgres that can stop answering and come back on the same port. */
class OnOffProxy {
   private server: net.Server | null = null;
   private readonly sockets = new Set<net.Socket>();
   private readonly pairs: [net.Socket, net.Socket][] = [];
   constructor(
      readonly port: number,
      private readonly target: { host: string; port: number },
   ) {}

   async open(): Promise<void> {
      this.server = net.createServer((client) => {
         const upstream = net.connect(this.target.port, this.target.host);
         for (const s of [client, upstream]) {
            this.sockets.add(s);
            s.on("close", () => this.sockets.delete(s));
            s.on("error", () => s.destroy());
         }
         client.pipe(upstream).pipe(client);
         this.pairs.push([client, upstream]);
      });
      await new Promise<void>((resolve) =>
         this.server!.listen(this.port, "127.0.0.1", resolve),
      );
   }

   /**
    * Stop carrying traffic on every open connection without closing it, as a
    * server or network that stops answering. New connections still pass.
    */
   stall(): void {
      for (const [client, upstream] of this.pairs.splice(0)) {
         client.unpipe(upstream);
         upstream.unpipe(client);
      }
   }

   /** Stop listening and cut every connection, as a database that went away. */
   async close(): Promise<void> {
      for (const s of this.sockets) s.destroy();
      this.sockets.clear();
      await new Promise<void>((resolve) =>
         this.server ? this.server.close(() => resolve()) : resolve(),
      );
      this.server = null;
   }
}

/**
 * A session-mode pooler: a database session whose client left is reset
 * (`DISCARD ALL`) and handed to the next client, so two servers' sessions can
 * have one pid and one start time. A client whose startup packet holds
 * `waitFor`'s text is not let in until `letIn`.
 */
class SessionPooler {
   private readonly idle: { session: net.Socket; greeting: Buffer }[] = [];
   private readonly sockets = new Set<net.Socket>();
   private readonly waiting: (() => void)[] = [];
   private held: string | undefined;
   private server: net.Server | null = null;
   constructor(
      readonly port: number,
      private readonly target: { host: string; port: number },
   ) {}

   async open(): Promise<void> {
      this.server = net.createServer((client) => {
         this.keep(client);
         client.once("data", (startup) => {
            const enter = () => this.enter(client, startup);
            if (this.held && startup.includes(this.held)) {
               this.waiting.push(enter);
            } else enter();
         });
      });
      await new Promise<void>((resolve) =>
         this.server!.listen(this.port, "127.0.0.1", resolve),
      );
   }

   waitFor(text: string): void {
      this.held = text;
   }

   letIn(): void {
      this.held = undefined;
      for (const enter of this.waiting.splice(0)) enter();
   }

   /** Cut every client, as a network that drops them; the sessions stay. */
   cutClients(): void {
      for (const s of this.sockets) {
         if (s.localPort === this.port) s.destroy();
      }
   }

   get idleSessions(): number {
      return this.idle.length;
   }

   async close(): Promise<void> {
      for (const s of this.sockets) s.destroy();
      await new Promise<void>((resolve) =>
         this.server ? this.server.close(() => resolve()) : resolve(),
      );
   }

   private keep(socket: net.Socket): void {
      this.sockets.add(socket);
      socket.on("close", () => this.sockets.delete(socket));
      socket.on("error", () => socket.destroy());
   }

   private enter(client: net.Socket, startup: Buffer): void {
      const kept = this.idle.shift();
      if (kept) {
         this.join(client, kept.session, kept.greeting);
         return;
      }
      const session = net.connect(this.target.port, this.target.host);
      this.keep(session);
      // A new session's login is the client's to answer (a password, where
      // the database asks for one), so each side hears the other until the
      // session is ready.
      const up = (data: Buffer) => session.write(data);
      const down = (data: Buffer) => client.write(data);
      client.on("data", up);
      session.on("data", down);
      this.untilReady(session, (said) => {
         client.off("data", up);
         session.off("data", down);
         this.join(client, session, fromAuthenticationOk(said), true);
      });
      session.write(startup);
   }

   private join(
      client: net.Socket,
      session: net.Socket,
      greeting: Buffer,
      greeted = false,
   ) {
      const down = (data: Buffer) => client.write(data);
      session.on("data", down);
      session.once("close", () => client.destroy());
      client.on("data", (data) => {
         // Terminate ends the client's side alone.
         if (data[0] === "X".charCodeAt(0)) client.end();
         else session.write(data);
      });
      client.once("close", () => {
         if (session.destroyed) return;
         session.off("data", down);
         this.untilReady(session, () => this.idle.push({ session, greeting }));
         const sql = Buffer.from("DISCARD ALL\0");
         const head = Buffer.alloc(5);
         head.write("Q");
         head.writeInt32BE(4 + sql.length, 1);
         session.write(Buffer.concat([head, sql]));
      });
      if (!greeted) client.write(greeting);
   }

   /** All that `session` says up to ReadyForQuery, the last six bytes of it. */
   private untilReady(session: net.Socket, then: (said: Buffer) => void): void {
      let said = Buffer.alloc(0);
      const listen = (data: Buffer) => {
         said = Buffer.concat([said, data]);
         if (said[said.length - 6] !== "Z".charCodeAt(0)) return;
         session.off("data", listen);
         then(said);
      };
      session.on("data", listen);
   }
}

/**
 * What a session said from AuthenticationOk on: the greeting for a later
 * client, which is asked for no password of its own.
 */
function fromAuthenticationOk(said: Buffer): Buffer {
   for (let at = 0; at + 5 <= said.length; ) {
      const length = said.readInt32BE(at + 1);
      const isOk =
         said[at] === "R".charCodeAt(0) &&
         length === 8 &&
         said.readInt32BE(at + 5) === 0;
      if (isOk) return said.subarray(at);
      at += 1 + length;
   }
   return said;
}

async function freePort(): Promise<number> {
   const probe = net.createServer();
   await new Promise<void>((r) => probe.listen(0, "127.0.0.1", r));
   const port = (probe.address() as net.AddressInfo).port;
   await new Promise<void>((r) => probe.close(() => r()));
   return port;
}

async function until(
   condition: () => boolean,
   timeoutMs = 10_000,
): Promise<void> {
   const deadline = Date.now() + timeoutMs;
   while (!condition()) {
      if (Date.now() > deadline) throw new Error("condition not reached");
      await new Promise((r) => setTimeout(r, 50));
   }
}

describe.skipIf(!PG_URL)("the catalog on Postgres", () => {
   const database = `catalog_spec_${Date.now()}`;
   let proxy: OnOffProxy;
   let postgresUrl: string;
   const managers: StorageManager[] = [];
   const dirs: string[] = [];

   async function admin<T>(fn: (c: Client) => Promise<T>): Promise<T> {
      const c = new Client({ connectionString: PG_URL });
      await c.connect();
      try {
         return await fn(c);
      } finally {
         await c.end();
      }
   }

   function manager(
      url = postgresUrl,
      leases?: ConstructorParameters<typeof StorageManager>[1],
   ): StorageManager {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "catalog-pg-"));
      dirs.push(dir);
      const m = new StorageManager(
         {
            type: "duckdb",
            duckdb: { path: path.join(dir, "publisher.db") },
            postgresUrl: url,
            catalogPingMs: 250,
         },
         leases,
      );
      managers.push(m);
      return m;
   }

   beforeAll(async () => {
      await admin((c) => c.query(`CREATE DATABASE ${database}`));
      const target = new URL(PG_URL!);
      proxy = new OnOffProxy(await freePort(), {
         host: target.hostname,
         port: Number(target.port || 5432),
      });
      await proxy.open();
      const url = new URL(PG_URL!);
      url.host = `127.0.0.1:${proxy.port}`;
      url.pathname = `/${database}`;
      postgresUrl = notInUtc(url.toString());
   });

   afterEach(async () => {
      for (const m of managers.splice(0))
         await m.close().catch(() => undefined);
   });

   afterAll(async () => {
      await proxy?.close();
      await admin((c) =>
         c.query(`DROP DATABASE IF EXISTS ${database} WITH (FORCE)`),
      );
      for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
   });

   it("migrates an empty catalog, verifies its shape, and a second boot applies nothing", async () => {
      const first = manager();
      await first.initialize();
      expect(first.catalogReachable()).toBe(true);
      const ledger = await readLedger(first.getCatalogDriver());
      expect(ledger.map((row) => row.version)).toEqual(
         MIGRATIONS.map((m) => m.id),
      );
      await first.close();

      const second = manager();
      await second.initialize();
      expect(await readLedger(second.getCatalogDriver())).toHaveLength(
         MIGRATIONS.length,
      );
   });

   it("keeps the records on Postgres, not in publisher.db", async () => {
      const m = manager();
      await m.initialize();
      const repo = m.getRepository();
      const env = await repo.createEnvironment({
         name: `env_${Date.now()}`,
         path: "/tmp/env",
      });
      await repo.createConnection({
         environmentId: env.id,
         name: "pg",
         type: "postgres",
         config: { host: "db" },
      });
      await repo.createPackage({
         environmentId: env.id,
         name: "pkg",
      });
      const run = await repo.createMaterialization(env.id, "pkg", "PENDING", {
         trigger: "scheduler",
      });
      expect((await repo.getEnvironmentByName(env.name))?.id).toBe(env.id);
      expect((await repo.listConnections(env.id)).map((c) => c.name)).toEqual([
         "pg",
      ]);
      expect((await repo.listPackages(env.id)).map((p) => p.name)).toEqual([
         "pkg",
      ]);
      expect((await repo.getMaterializationById(run.id))?.status).toBe(
         "PENDING",
      );
      const local = await m.getDuckDbConnection().all<{
         n: number | bigint;
      }>("SELECT count(*) AS n FROM environments WHERE name = ?", [env.name]);
      expect(Number(local[0].n)).toBe(0);
   });

   it("settles a run another boot left FAILED, keeping its metadata and marking it interrupted and retryable", async () => {
      const m = manager();
      await m.initialize();
      const repo = m.getRepository();
      const env = await repo.createEnvironment({
         name: `swept_${Date.now()}`,
         path: "/tmp/swept",
      });
      const run = await repo.createMaterialization(env.id, "pkg", "PENDING", {
         trigger: "scheduler",
         mode: "auto",
      });

      // The open sweep of a later boot, on this catalog.
      const settled = await failInterruptedMaterializations(
         m.getCatalogDriver(),
         createRunLeasePolicy({ bootId: randomUUID() }),
      );

      expect(settled.map((r) => r.id)).toContain(run.id);
      const swept = (await repo.getMaterializationById(run.id))!;
      expect(swept.status).toBe("FAILED");
      expect(swept.error).toBe(INTERRUPTED_RUN_ERROR);
      expect(swept.metadata).toEqual({
         trigger: "scheduler",
         mode: "auto",
         errorCode: "RUN_INTERRUPTED",
         errorRetryable: true,
      });
   });

   it("tells a second create of the same package as a duplicate, which the package sync then updates", async () => {
      const m = manager();
      await m.initialize();
      const repo = m.getRepository();
      const env = await repo.createEnvironment({
         name: `dup_${Date.now()}`,
         path: "/tmp/dup",
      });
      const pkg = { environmentId: env.id, name: "p", manifestPath: "/tmp/p" };
      await repo.createPackage(pkg);
      const err = await repo.createPackage(pkg).catch((e: unknown) => e);
      expect(m.getCatalogDriver().isUniqueViolation(err)).toBe(true);
      // Postgres's own words, which a message match on "UNIQUE" or
      // "Constraint" missed.
      expect(/UNIQUE|Constraint/.test((err as Error).message)).toBe(false);
   });

   it("keeps what a version is bound to, for the content it has", async () => {
      const m = manager();
      await m.initialize();
      const repo = m.getRepository();
      const env = await repo.createEnvironment({
         name: `bound_${Date.now()}`,
         path: "/tmp/bound",
      });
      const AT = { manifestPath: "s3://m.json", manifestDigest: "d" };
      const put = (binding: string, contentHash = "h") =>
         repo.putVersionBinding!(env.id, "pkg", "1.0.0", {
            contentHash,
            ...AT,
            binding,
         });
      const get = () => repo.getVersionBinding!(env.id, "pkg", "1.0.0");
      expect(await put("early")).toBe(false);
      await repo.commitPublish(
         {
            environmentId: env.id,
            packageName: "pkg",
            versionId: "1.0.0",
            dirName: "1.0.0",
            contentHash: "h",
            sourceLocation: null,
            manifestPath: null,
            description: null,
         },
         () => true,
         { createPackage: true },
      );
      expect(await put("first")).toBe(true);
      expect(await put("second")).toBe(true);
      expect(await put("late", "other")).toBe(false);
      expect(await get()).toEqual({
         contentHash: "h",
         ...AT,
         binding: "second",
      });
      await repo.deleteVersion(env.id, "pkg", "1.0.0");
      expect(await get()).toBeNull();
   });

   it("moves a revision on each update, and refuses a write that names a stale one", async () => {
      const m = manager();
      await m.initialize();
      const repo = m.getRepository();
      const env = await repo.createEnvironment({
         name: `rev_${Date.now()}`,
         path: "/tmp/rev",
      });
      expect(env.revision).toBe(1);
      const updated = await repo.updateEnvironment(
         env.id,
         { description: "first" },
         { expectedRevision: 1 },
      );
      expect(updated.revision).toBe(2);
      await expect(
         repo.updateEnvironment(
            env.id,
            { description: "stale" },
            { expectedRevision: 1 },
         ),
      ).rejects.toBeInstanceOf(RevisionConflictError);
      expect((await repo.getEnvironmentById(env.id))?.description).toBe(
         "first",
      );
   });

   it("fails a statement on a session that stopped answering, closes it, and serves the next on a new one", async () => {
      const driver = new PostgresCatalogDriver(postgresUrl, {
         maxConnections: 1,
         queryTimeoutMillis: 500,
      });
      try {
         await driver.run("SELECT 1");
         proxy.stall();
         const started = Date.now();
         const err = await driver.all("SELECT 1").catch((e: unknown) => e);
         expect((err as Error).message).toContain("Query read timeout");
         expect(Date.now() - started).toBeLessThan(5_000);
         expect(driver.reachability.reachable).toBe(false);
         // The stalled session was closed rather than handed back, and the
         // statement queue is free: the next statement opens a new one.
         expect(await driver.all<{ one: number }>("SELECT 1 AS one")).toEqual([
            { one: 1 },
         ]);
         expect(driver.reachability.reachable).toBe(true);
      } finally {
         await driver.close();
      }
   });

   it("survives the server dropping a session mid-transaction: the transaction fails, the process does not", async () => {
      const driver = new PostgresCatalogDriver(postgresUrl, {
         maxConnections: 1,
      });
      let down = false;
      try {
         const err = await driver
            .transaction(async (tx) => {
               await tx.run("SELECT 1");
               // The server goes away while the transaction is open.
               await proxy.close();
               down = true;
               await new Promise((r) => setTimeout(r, 200));
               await tx.run("SELECT 1");
            })
            .catch((e: unknown) => e);
         expect(isConnectionFailure(err)).toBe(true);
         expect(driver.reachability.reachable).toBe(false);
         await proxy.open();
         down = false;
         expect(await driver.all<{ one: number }>("SELECT 1 AS one")).toEqual([
            { one: 1 },
         ]);
      } finally {
         if (down) await proxy.open();
         await driver.close();
      }
   });

   it("lets one process open the store: a second waits, not ready, until the first stops", async () => {
      const warn = spyOn(logger, "warn");
      try {
         const first = manager();
         await first.initialize();
         const second = manager();
         let opened = false;
         const opening = second.initialize().then(() => {
            opened = true;
         });
         // It found the store held, and said so once.
         await until(() =>
            (warn.mock.calls as unknown[][]).some(
               (call) =>
                  (call[1] as { code?: string } | undefined)?.code ===
                  "store_locked",
            ),
         );
         await new Promise((r) => setTimeout(r, 300));
         expect(opened).toBe(false);
         // As a rolling update's old pod stops: the lock goes with it.
         await first.close();
         await opening;
         expect(opened).toBe(true);
         expect(
            (warn.mock.calls as unknown[][]).filter(
               (call) =>
                  (call[1] as { code?: string } | undefined)?.code ===
                  "store_locked",
            ),
         ).toHaveLength(1);
      } finally {
         warn.mockRestore();
      }
   }, 30_000);

   const LOCK_KEY = "hashtext('malloy-publisher:public')";
   /** End the session that holds the store's lock, as a failover does. */
   async function dropLockSession(c: Client): Promise<void> {
      const { rows } = await c.query(
         `SELECT pg_terminate_backend(l.pid) AS ended
            FROM pg_locks l JOIN pg_database d ON d.oid = l.database
           WHERE l.locktype = 'advisory' AND l.granted AND d.datname = $1
              AND ((l.classid::bigint << 32) | l.objid::bigint) = ${LOCK_KEY}`,
         [database],
      );
      expect(rows).toEqual([{ ended: true }]);
   }
   const codes = (spy: { mock: { calls: unknown[] } }) =>
      (spy.mock.calls as unknown[][]).map(
         (call) => (call[1] as { code?: string } | undefined)?.code,
      );
   const newEnv = (m: StorageManager, name: string) =>
      m.getRepository().createEnvironment({ name, path: "/tmp/lock" });

   /**
    * End the lock's session with another process already in line for the
    * lock, so that one has it before the first can take it back. Returns
    * what lets the lock go.
    */
   async function takeStore(): Promise<() => Promise<void>> {
      const taker = new Client({ connectionString: postgresUrl });
      taker.on("error", () => undefined);
      await taker.connect();
      const taking = taker.query(`SELECT pg_advisory_lock(${LOCK_KEY})`);
      await admin(async (c) => {
         for (let i = 0; i < 100; i++) {
            const { rows } = await c.query(
               `SELECT 1 FROM pg_locks l JOIN pg_database d ON d.oid = l.database
                 WHERE l.locktype = 'advisory' AND NOT l.granted AND d.datname = $1`,
               [database],
            );
            if (rows.length > 0) break;
            await new Promise((r) => setTimeout(r, 50));
         }
         await dropLockSession(c);
      });
      await taking;
      return () => taker.end();
   }
   /** The session holding the store's lock. */
   const lockHolder = () =>
      admin(
         async (c) =>
            (
               await c.query(
                  `SELECT l.pid FROM pg_locks l JOIN pg_database d ON d.oid = l.database
                    WHERE l.locktype = 'advisory' AND l.granted AND d.datname = $1
              AND ((l.classid::bigint << 32) | l.objid::bigint) = ${LOCK_KEY}`,
                  [database],
               )
            ).rows[0]?.pid as number | undefined,
      );

   it("writes on the session that holds the lock, and commits nothing of a transaction it drops under", async () => {
      const driver = new PostgresCatalogDriver(postgresUrl);
      try {
         expect(await driver.holdStoreLock()).toBe(true);
         driver.opened();
         await driver.run("DROP TABLE IF EXISTS lock_writes");
         await driver.run("CREATE TABLE lock_writes (id INTEGER)");
         const insert = (id: number) =>
            driver.all<{ pid: number }>(
               "INSERT INTO lock_writes VALUES (?) RETURNING pg_backend_pid() AS pid",
               [id],
            );
         expect((await insert(1))[0].pid).toBe((await lockHolder())!);
         await expect(
            driver.transaction(async (tx) => {
               await tx.run("INSERT INTO lock_writes VALUES (2)");
               await admin(dropLockSession);
               await tx.run("INSERT INTO lock_writes VALUES (3)");
            }),
         ).rejects.toThrow();
         expect((await insert(4))[0].pid).toBe((await lockHolder())!);
         expect(
            await driver.all("SELECT id FROM lock_writes ORDER BY id"),
         ).toEqual([{ id: 1 }, { id: 4 }]);
         await driver.run("DROP TABLE lock_writes");
      } finally {
         await driver.close();
      }
   }, 30_000);

   it("before the boot has opened the store, waits for a process that took it instead of giving up", async () => {
      const driver = new PostgresCatalogDriver(postgresUrl);
      let told = 0;
      driver.onTakenOver = () => told++;
      try {
         expect(await driver.holdStoreLock()).toBe(true);
         const release = await takeStore();
         const write = () =>
            driver.run("CREATE TABLE IF NOT EXISTS boot_t (id INTEGER)");
         try {
            await expect(write()).rejects.toBeInstanceOf(
               StoreLockUnavailableError,
            );
            expect(await driver.holdStoreLock()).toBe(false);
         } finally {
            await release();
         }
         for (let i = 0; i < 50 && !(await driver.holdStoreLock()); i++) {
            await new Promise((r) => setTimeout(r, 50));
         }
         await write();
         await driver.run("DROP TABLE boot_t");
         expect(told).toBe(0);
      } finally {
         await driver.close();
      }
   }, 30_000);

   it("takes the store's lock back when its session drops, before the next write", async () => {
      const warn = spyOn(logger, "warn");
      try {
         const m = manager();
         await m.initialize();
         await admin(dropLockSession);
         await until(() => codes(warn).includes("store_lock_lost"));
         await newEnv(m, `retaken_${Date.now()}`);
         expect(m.catalogReachable()).toBe(true);
         // The lock is held again: no other process can open the store.
         const other = new PostgresCatalogDriver(postgresUrl);
         try {
            expect(await other.holdStoreLock()).toBe(false);
         } finally {
            await other.close();
         }
      } finally {
         warn.mockRestore();
      }
   }, 30_000);

   it("takes the lock back from its own session the server still holds after the network stalled", async () => {
      // A name of its own in the URL does not hide whose session it is.
      const named = new URL(postgresUrl);
      named.searchParams.set("application_name", "analytics");
      const m = manager(named.toString());
      await m.initialize();
      proxy.stall();
      // The ping finds the session dead, while the server still has it.
      await until(() => !m.catalogReachable());
      await until(() => m.catalogReachable());
      await newEnv(m, `stalled_${Date.now()}`);
   }, 30_000);

   it("leaves alone the session of a server that took the store on the one a pooler took from it", async () => {
      const target = new URL(PG_URL!);
      const pooler = new SessionPooler(await freePort(), {
         host: target.hostname,
         port: Number(target.port || 5432),
      });
      await pooler.open();
      const through = (name: string) => {
         const url = new URL(postgresUrl);
         url.host = `127.0.0.1:${pooler.port}`;
         url.searchParams.set("application_name", name);
         return new PostgresCatalogDriver(url.toString());
      };
      const replaced = through("replaced_server");
      const next = through("next_server");
      const warn = spyOn(logger, "warn");
      try {
         let takenOver = 0;
         replaced.onTakenOver = () => takenOver++;
         expect(await replaced.holdStoreLock()).toBe(true);
         replaced.opened();

         // The first loses its client side, and the second is let in first, on
         // the database session that was the first's.
         pooler.waitFor("replaced_server");
         pooler.cutClients();
         await until(() => pooler.idleSessions === 1);
         expect(await next.holdStoreLock()).toBe(true);
         next.opened();
         expect(pooler.idleSessions).toBe(0);
         warn.mockClear();

         pooler.letIn();
         await until(
            () => takenOver > 0 || codes(warn).includes("store_lock_lost"),
         );
         expect(codes(warn)).not.toContain("store_lock_lost");
         expect(next.holdsStore).toBe(true);
         expect(replaced.holdsStore).toBe(false);
      } finally {
         warn.mockRestore();
         await replaced.close();
         await next.close();
         await pooler.close();
      }
   }, 30_000);

   it("refuses writes for good, not ready, once another process took the store, and leaves its runs to it", async () => {
      const first = manager();
      let toldTakenOver = 0;
      first.onStoreTakenOver(() => toldTakenOver++);
      await first.initialize();
      const env = await newEnv(first, `taken_${Date.now()}`);
      const run = await first
         .getRepository()
         .createMaterialization(env.id, "pkg", "PENDING", {
            trigger: "scheduler",
         });

      const release = await takeStore();
      try {
         await until(() => toldTakenOver > 0);
      } finally {
         await release();
      }

      const refused = "Another Publisher process holds this server's";
      expect(first.catalogReachable()).toBe(false);
      await expect(newEnv(first, "refused")).rejects.toThrow(refused);

      // The second server, a process of its own to the runs' leases, opens the
      // store and settles the first's run.
      const second = manager(postgresUrl, {
         policy: createRunLeasePolicy({ bootId: randomUUID() }),
      });
      await second.initialize();
      const settled = await second
         .getRepository()
         .getMaterializationById(run.id);
      expect(settled?.status).toBe("FAILED");
      await expect(
         first.getRepository().updateMaterialization(run.id, {
            status: "MANIFEST_FILE_READY",
         }),
      ).rejects.toThrow(refused);

      // The other stopping does not give the store back: what this process
      // holds in memory is no longer what the store says.
      await second.close();
      await new Promise((r) => setTimeout(r, 500));
      expect(first.catalogReachable()).toBe(false);
      await expect(newEnv(first, "refused")).rejects.toThrow(refused);
      expect(toldTakenOver).toBe(1);
   }, 30_000);

   it("--initialize-storage resets the Postgres catalog", async () => {
      const m = manager();
      await m.initialize();
      await m.getRepository().createEnvironment({
         name: "to_reset",
         path: "/tmp/reset",
      });
      await m
         .getCatalogDriver()
         .run(
            "CREATE TABLE IF NOT EXISTS another_apps_state (id INTEGER PRIMARY KEY)",
         );
      await m
         .getCatalogDriver()
         .run(
            "INSERT INTO another_apps_state VALUES (1) ON CONFLICT DO NOTHING",
         );
      await m.close();
      const reset = manager();
      await reset.initialize(true);
      expect(
         await reset.getRepository().getEnvironmentByName("to_reset"),
      ).toBeNull();
      // A table in the same schema that Publisher never declared is left.
      expect(
         await reset
            .getCatalogDriver()
            .all("SELECT id FROM another_apps_state"),
      ).toEqual([{ id: 1 }]);
   });

   it("waits for a catalog that is down at boot, and opens once it answers", async () => {
      await proxy.close();
      const m = manager();
      let opened = false;
      const opening = m.initialize().then(() => {
         opened = true;
      });
      // An attempt that failed, not a guess at how long one takes.
      await until(() => !m.catalogReachable());
      expect(opened).toBe(false);
      await proxy.open();
      await opening;
      expect(opened).toBe(true);
      expect(m.catalogReachable()).toBe(true);
   }, 30_000);

   it("refuses a catalog a newer release migrated, as the catalog's refusal, never publisher.db's", async () => {
      const first = manager();
      await first.initialize();
      await first
         .getCatalogDriver()
         .run(
            "INSERT INTO schema_migrations (version, name, checksum, compatible_with_prior, applied_at) VALUES (?, ?, ?, ?, ?)",
            [999, "from_a_newer_release", "x", false, new Date()],
         );
      await first.close();
      const err = await manager()
         .initialize()
         .catch((e: unknown) => e);
      expect(unusableStoreReason(err)).toBe("too_new");
      // What keeps store.onUnusable=recreate from setting publisher.db and
      // the package copies aside over a refusal they cannot repair.
      expect(isRemoteCatalogFailure(err)).toBe(true);
      const db = new Client({ connectionString: postgresUrl });
      await db.connect();
      try {
         await db.query("DELETE FROM schema_migrations WHERE version = 999");
      } finally {
         await db.end();
      }
   });

   it("a close while the boot waits for the catalog ends the wait at once", async () => {
      await proxy.close();
      try {
         const m = manager();
         const opening = m.initialize().catch((e: unknown) => e);
         await until(() => !m.catalogReachable());
         // The boot now waits a second before trying again.
         const started = Date.now();
         await m.close();
         expect(Date.now() - started).toBeLessThan(500);
         expect(String(await opening)).toContain(
            "Storage closed while waiting for the Postgres catalog",
         );
      } finally {
         await proxy.open();
      }
   });

   it("is unreachable while the database is gone, and reachable again when it is back", async () => {
      const m = manager();
      await m.initialize();
      expect(m.catalogReachable()).toBe(true);
      await proxy.close();
      await until(() => !m.catalogReachable());
      await proxy.open();
      await until(() => m.catalogReachable());
      // And the catalog serves again.
      expect(await m.getRepository().listEnvironments()).toBeDefined();
   }, 30_000);
});
