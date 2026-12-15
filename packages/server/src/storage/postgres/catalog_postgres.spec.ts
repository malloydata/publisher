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
import { isRemoteCatalogFailure, StorageManager } from "../StorageManager";
import { unusableStoreReason } from "../unusable_store";
import { isConnectionFailure } from "./catalog_health";
import {
   PostgresCatalogDriver,
   StoreLockLostError,
} from "./PostgresCatalogDriver";
import { readLedger } from "../migrations/runner";
import { MIGRATIONS } from "../migrations/index";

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
      options: { catalogPingMs?: number; onStoreTakenOver?: () => void } = {},
   ): StorageManager {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "catalog-pg-"));
      dirs.push(dir);
      const m = new StorageManager({
         type: "duckdb",
         duckdb: { path: path.join(dir, "publisher.db") },
         postgresUrl,
         catalogPingMs: options.catalogPingMs ?? 100,
         onStoreTakenOver: options.onStoreTakenOver ?? (() => undefined),
      });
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
      postgresUrl = url.toString();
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
         manifestPath: "/tmp/env/pkg",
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

   /** End the session holding the store's lock, as a server restart would. */
   async function dropStoreLockSession(): Promise<void> {
      const ended = await admin((c) =>
         c.query(
            `SELECT pg_terminate_backend(l.pid) AS ended FROM pg_locks l
             JOIN pg_database d ON d.oid = l.database
             WHERE l.locktype = 'advisory' AND l.granted AND d.datname = $1`,
            [database],
         ),
      );
      expect(ended.rows).toHaveLength(1);
   }

   it("refuses statements once its store lock is lost, and serves again when it takes the lock back", async () => {
      // A slow ping, so the next statement is what takes the lock back.
      const first = manager({ catalogPingMs: 60_000 });
      await first.initialize();
      await dropStoreLockSession();
      await until(() => !first.catalogReachable());
      // Nobody else holds it: taken back before the statement runs.
      await expect(
         first.getCatalogDriver().all("SELECT 1 AS one"),
      ).resolves.toEqual([{ one: 1 }]);
      expect(first.catalogReachable()).toBe(true);
   }, 30_000);

   it("stops when another process took the store while its lock was lost: statements refused, readiness failed, the takeover handled once", async () => {
      let takenOver = 0;
      const first = manager({
         catalogPingMs: 60_000,
         onStoreTakenOver: () => takenOver++,
      });
      await first.initialize();
      // A replacement waiting for the store, as in a rolling update.
      const second = manager();
      const opening = second.initialize();
      await new Promise((r) => setTimeout(r, 300));
      await dropStoreLockSession();
      await opening;
      expect(second.catalogReachable()).toBe(true);

      const refused = await first
         .getCatalogDriver()
         .all("SELECT 1")
         .catch((e: unknown) => e);
      expect(refused).toBeInstanceOf(StoreLockLostError);
      expect(first.catalogReachable()).toBe(false);
      await first
         .getCatalogDriver()
         .all("SELECT 1")
         .catch(() => undefined);
      expect(takenOver).toBe(1);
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
