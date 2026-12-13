// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { Mutex } from "async-mutex";
import {
   BadRequestError,
   ConnectionSaveError,
   internalErrorToHttpError,
} from "../errors";
import { resetInstrumentsForTesting } from "../telemetry";
import {
   type MetricsHarness,
   startMetricsHarness,
} from "../test_helpers/metrics_harness";
import { ConnectionService } from "./connection_service";
import { Environment } from "./environment";
import { EnvironmentStore } from "./environment_store";
import { installSettings } from "../test_helpers/settings_env";
import { parseEnvironmentName } from "./identity";
import { startedStore } from "../test_helpers/started_store";
import { failNthWrite } from "../test_helpers/write_failure";

/**
 * An environment's connection list has replace semantics: a PATCH that leaves
 * a connection out removes it. The database rows restore connections on
 * boot, so the removal must reach them, or the connection comes back on the
 * next restart.
 */

const ENV = "conn_env";

let root: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;

beforeEach(() => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "env-conn-persist-")),
   );
   fs.mkdirSync(path.join(root, "server"));
});

afterEach(async () => {
   await closeStore();
   restoreSettings?.();
   restoreSettings = undefined;
   fs.rmSync(root, { recursive: true, force: true });
});

async function openStore(): Promise<EnvironmentStore> {
   restoreSettings?.();
   restoreSettings = installSettings({
      cwd: path.join(root, "server"),
   }).restore;
   store = startedStore(new EnvironmentStore(path.join(root, "server")));
   await store.finishedInitialization;
   return store;
}

async function closeStore() {
   if (!store) return;
   const current = store;
   store = undefined;
   for (const env of current.getLoadedEnvironments()) {
      await env.closeAllConnections();
   }
   const internals = current as unknown as {
      storageManager: { close(): Promise<void> };
   };
   await internals.storageManager.close();
}

async function restart(): Promise<EnvironmentStore> {
   await closeStore();
   return openStore();
}

const pg = (name: string, port = 5432) =>
   ({
      name,
      type: "postgres",
      postgresConnection: {
         host: "127.0.0.1",
         port,
         userName: "u",
         databaseName: "d",
      },
   }) as never;

async function connectionNames(current: EnvironmentStore) {
   const env = await current.getEnvironment(parseEnvironmentName(ENV));
   return env
      .listApiConnections()
      .map((c) => c.name)
      .sort();
}

/** Every repository method `run` calls on `store`'s real repository, in order. */
async function repositoryCalls(
   store: EnvironmentStore,
   run: () => Promise<unknown>,
): Promise<string[]> {
   const manager = store.storageManager;
   const real = manager.getRepository();
   const calls: string[] = [];
   const recording = new Proxy(real, {
      get: (target, key, receiver) => {
         const value = Reflect.get(target, key, receiver);
         if (typeof value !== "function") return value;
         return (...args: unknown[]) => {
            calls.push(String(key));
            return (value as (...a: unknown[]) => unknown).apply(target, args);
         };
      },
   });
   const original = manager.getRepository;
   manager.getRepository = () => recording;
   try {
      await run();
   } finally {
      manager.getRepository = original;
   }
   return calls;
}

describe("an environment PATCH writes what it carried, and nothing else", () => {
   it("a readme alone writes the environment's change and no connection, destination or package row", async () => {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a"), pg("b")],
      } as never);
      const calls = await repositoryCalls(first, () =>
         first.updateEnvironment(ENV, { name: ENV, readme: "hi" } as never),
      );
      expect(calls).toEqual(["applyEnvironmentChange"]);
   });

   it("a connection list writes that list, in one change", async () => {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a")],
      } as never);
      const calls = await repositoryCalls(first, () =>
         first.updateEnvironment(ENV, {
            name: ENV,
            connections: [pg("a"), pg("b")],
         } as never),
      );
      expect(calls).toEqual(["applyEnvironmentChange"]);
   });
});

describe("environment connection list persistence", () => {
   it("keeps a connection a PATCH removed gone after a restart", async () => {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("keep_me"), pg("drop_me")],
      } as never);
      expect(await connectionNames(first)).toEqual(["drop_me", "keep_me"]);

      await first.updateEnvironment(ENV, {
         name: ENV,
         connections: [pg("keep_me")],
      } as never);
      expect(await connectionNames(first)).toEqual(["keep_me"]);

      const second = await restart();
      expect(await connectionNames(second)).toEqual(["keep_me"]);
   });

   it("a prune that fails part-way removes none of the removed connections' rows", async () => {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("keep_me"), pg("drop_a"), pg("drop_b")],
      } as never);
      const db = first.storageManager.getDuckDbConnection();
      const stored = async () =>
         (await db.all<{ name: string }>("SELECT name FROM connections"))
            .map((r) => r.name)
            .sort();
      expect(await stored()).toEqual(["drop_a", "drop_b", "keep_me"]);

      // The second of the two row deletes fails.
      const failing = failNthWrite(db, 2, /^\s*DELETE FROM connections\b/i);
      await first
         .updateEnvironment(ENV, {
            name: ENV,
            connections: [pg("keep_me")],
         } as never)
         .catch(() => undefined);
      failing.restore();

      // Neither removed row went: not drop_a alone, which the next boot would
      // read back as the connection list.
      expect(await stored()).toEqual(["drop_a", "drop_b", "keep_me"]);
   });

   it("a destination prune that fails part-way removes none of the removed destinations' rows", async () => {
      const lake = (name: string) => ({
         name,
         type: "ducklake",
         ducklakeConnection: {
            catalog: {
               postgresConnection: {
                  host: "catalog.internal",
                  databaseName: "ducklake",
                  userName: "publisher",
                  password: "catalog-secret",
               },
            },
            storage: { bucketUrl: `gs://managed-tier/${name}` },
         },
      });
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a")],
         storageDestinations: [lake("keep"), lake("drop_a"), lake("drop_b")],
      } as never);
      const db = first.storageManager.getDuckDbConnection();
      const stored = async () =>
         (
            await db.all<{ name: string }>(
               "SELECT name FROM storage_destinations",
            )
         )
            .map((r) => r.name)
            .sort();
      expect(await stored()).toEqual(["drop_a", "drop_b", "keep"]);

      // The second of the two row deletes fails.
      const failing = failNthWrite(
         db,
         2,
         /^\s*DELETE FROM storage_destinations\b/i,
      );
      await first
         .updateEnvironment(ENV, {
            name: ENV,
            connections: [pg("a")],
            storageDestinations: [lake("keep")],
         } as never)
         .catch(() => undefined);
      failing.restore();

      // Neither removed row went: not drop_a alone, which the next boot would
      // read back as the destination list.
      expect(await stored()).toEqual(["drop_a", "drop_b", "keep"]);
   });

   it("still persists an added and an updated connection across a restart", async () => {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a")],
      } as never);
      await first.updateEnvironment(ENV, {
         name: ENV,
         connections: [pg("a", 6543), pg("b")],
      } as never);

      const second = await restart();
      expect(await connectionNames(second)).toEqual(["a", "b"]);
      const env = await second.getEnvironment(parseEnvironmentName(ENV));
      expect(env.getApiConnection("a").postgresConnection?.port).toBe(6543);
   });

   it("leaves stored connections alone when a PATCH carries no connection list", async () => {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a"), pg("b")],
      } as never);
      await first.updateEnvironment(ENV, { name: ENV, readme: "hi" } as never);

      const second = await restart();
      expect(await connectionNames(second)).toEqual(["a", "b"]);
   });

   it("does not prune stored connections against a list marked as a fallback", async () => {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a"), pg("b")],
      } as never);
      await first.addEnvironment(
         { name: ENV, connections: [pg("a")] } as never,
         false,
         { connectionsAreFallback: true },
      );

      const second = await restart();
      expect(await connectionNames(second)).toEqual(["a", "b"]);
   });

   it("refuses a re-pushed config whose connection lists a schema its destination builds into, and keeps the stored list", async () => {
      const lake = (name: string, extra: object, ducklake: object) => ({
         name,
         type: "ducklake",
         ...extra,
         ducklakeConnection: {
            catalog: {
               postgresConnection: {
                  host: "catalog.internal",
                  databaseName: "ducklake",
                  userName: "publisher",
                  password: "catalog-secret",
               },
            },
            storage: { bucketUrl: `gs://managed-tier/${name}` },
            ...ducklake,
         },
      });
      const destination = lake(
         "lake",
         {},
         { destinationSchema: "materialized" },
      );
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a")],
         storageDestinations: [destination],
      } as never);

      await expect(
         first.addEnvironment({
            name: ENV,
            connections: [
               lake(
                  "models",
                  { managed: true },
                  { readableSchemas: ["materialized"] },
               ),
            ],
            storageDestinations: [destination],
         } as never),
      ).rejects.toThrow(BadRequestError);
      expect(await connectionNames(first)).toEqual(["a"]);
   });

   async function storedConnectionNames(current: EnvironmentStore) {
      const repository = current.storageManager.getRepository();
      const dbEnvironment = await repository.getEnvironmentByName(ENV);
      return (await repository.listConnections(dbEnvironment!.id))
         .map((row) => row.name)
         .sort();
   }

   it("keeps a fallback list a fallback after a single connection is added", async () => {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a"), pg("b")],
      } as never);
      // A reload replaces the list with the config's, here none: a fallback.
      await first.getEnvironment(parseEnvironmentName(ENV), true);
      expect(await connectionNames(first)).toEqual([]);

      // One connection edit must not make that partial list the desired
      // state, or the next PATCH prunes every row it lacks.
      await new ConnectionService(first).addConnection(ENV, "c", pg("c"));
      await first.updateEnvironment(ENV, { name: ENV, readme: "hi" } as never);
      expect(await storedConnectionNames(first)).toEqual(["a", "b", "c"]);

      const second = await restart();
      expect(await connectionNames(second)).toEqual(["a", "b", "c"]);
   });

   it("keeps a boot fallback a fallback after a single connection is updated", async () => {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a"), pg("b")],
      } as never);
      await first.addEnvironment(
         { name: ENV, connections: [pg("a")] } as never,
         true,
         { connectionsAreFallback: true },
      );
      await new ConnectionService(first).updateConnection(ENV, "a", {
         postgresConnection: { port: 6543 },
      } as never);
      await first.updateEnvironment(ENV, { name: ENV, readme: "hi" } as never);
      expect(await storedConnectionNames(first)).toEqual(["a", "b"]);

      const second = await restart();
      expect(await connectionNames(second)).toEqual(["a", "b"]);
   });

   it("prunes against a fallback list once a PATCH replaces it", async () => {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a"), pg("b")],
      } as never);
      await first.getEnvironment(parseEnvironmentName(ENV), true);
      await new ConnectionService(first).addConnection(ENV, "c", pg("c"));
      await first.updateEnvironment(ENV, {
         name: ENV,
         connections: [pg("a")],
      } as never);
      expect(await storedConnectionNames(first)).toEqual(["a"]);

      const second = await restart();
      expect(await connectionNames(second)).toEqual(["a"]);
   });

   it("deletes the row of a single connection deleted from an authoritative list", async () => {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a"), pg("b")],
      } as never);
      await new ConnectionService(first).deleteConnection(ENV, "b");
      expect(await storedConnectionNames(first)).toEqual(["a"]);
      await first.updateEnvironment(ENV, { name: ENV, readme: "hi" } as never);

      const second = await restart();
      expect(await connectionNames(second)).toEqual(["a"]);
   });

   it("keeps the row of a connection added while an environment PATCH syncs", async () => {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a")],
      } as never);
      const service = new ConnectionService(first);
      const repository = first.storageManager.getRepository();

      // Whether the POST's connection update found the lock taken, i.e. it
      // waits for the PATCH's sync rather than running inside it.
      let postBlocked!: () => void;
      const blocked = new Promise<void>((resolve) => (postBlocked = resolve));
      const originalExclusive =
         Environment.prototype.runConnectionUpdateExclusive;
      Environment.prototype.runConnectionUpdateExclusive = function <T>(
         this: Environment,
         fn: () => Promise<T>,
      ): Promise<T> {
         const mutex = (this as unknown as { connectionMutex: Mutex })
            .connectionMutex;
         if (mutex.isLocked()) postBlocked();
         return originalExclusive.call(this, fn) as Promise<T>;
      };

      // The PATCH writes its list after it has taken the in-memory one.
      // Right there, run the POST, and let it go as far as it can: to the end
      // when nothing serializes it, which forces the bad interleaving (its
      // row lands before the list that does not hold it is written).
      let post: Promise<void> | undefined;
      let armed = false;
      const originalApply = repository.applyEnvironmentChange;
      repository.applyEnvironmentChange = async (environmentId, change) => {
         if (armed) {
            armed = false;
            post = service.addConnection(ENV, "b", pg("b"));
            await Promise.race([post, blocked]);
         }
         return originalApply.call(repository, environmentId, change);
      };

      try {
         armed = true;
         await first.updateEnvironment(ENV, {
            name: ENV,
            connections: [pg("a")],
         } as never);
         expect(post).toBeDefined();
         await post;
      } finally {
         repository.applyEnvironmentChange = originalApply;
         Environment.prototype.runConnectionUpdateExclusive = originalExclusive;
      }

      expect(await connectionNames(first)).toEqual(["a", "b"]);
      const dbEnvironment = await repository.getEnvironmentByName(ENV);
      const rows = await repository.listConnections(dbEnvironment!.id);
      expect(rows.map((row) => row.name).sort()).toEqual(["a", "b"]);

      const second = await restart();
      expect(await connectionNames(second)).toEqual(["a", "b"]);
   });

   it("fails the update and changes nothing when its write fails, instead of answering success", async () => {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a")],
      } as never);
      const repository = first.storageManager.getRepository();
      const original = repository.applyEnvironmentChange;
      repository.applyEnvironmentChange = () =>
         Promise.reject(new Error("disk full"));
      try {
         const failure = await first
            .updateEnvironment(ENV, {
               name: ENV,
               connections: [pg("a"), pg("b")],
            } as never)
            .then(
               () => undefined,
               (error: unknown) => error,
            );
         expect(failure).toBeInstanceOf(ConnectionSaveError);
         expect((failure as Error).message).toContain("nothing changed");
         // The storage error is logged, not sent.
         expect((failure as Error).message).not.toContain("disk full");
         expect(
            internalErrorToHttpError(failure as Error, { log: false }).status,
         ).toBe(500);
      } finally {
         repository.applyEnvironmentChange = original;
      }
      // Memory is as it was, and so is what a restart reads back.
      expect(await connectionNames(first)).toEqual(["a"]);
      const second = await restart();
      expect(await connectionNames(second)).toEqual(["a"]);
   });
});

/**
 * A connection row that fails to save must not cut the rest of the sync short:
 * memory has already changed, and an environment whose package rows were
 * never written comes back from a restart with no packages.
 */
describe("a connection row that fails to save", () => {
   let harness: MetricsHarness;

   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetInstrumentsForTesting();
   });

   afterEach(async () => {
      await harness.shutdown();
      resetInstrumentsForTesting();
   });

   function packageDir(): string {
      const dir = path.join(root, "sales_source");
      fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({ name: "sales", description: "Sales" }),
      );
      fs.writeFileSync(
         path.join(dir, "sales.malloy"),
         "source: one is duckdb.sql('select 1 as x')\n",
      );
      return dir;
   }

   const environmentPayload = () =>
      ({
         name: ENV,
         connections: [pg("a"), pg("b")],
         storageDestinations: [
            {
               name: "lake",
               type: "ducklake",
               ducklakeConnection: {
                  catalog: {
                     postgresConnection: {
                        host: "catalog.internal",
                        port: 5432,
                        databaseName: "ducklake",
                        userName: "publisher",
                     },
                  },
                  storage: { bucketUrl: "gs://bucket/lake" },
               },
            },
         ],
         packages: [{ name: "sales", location: packageDir() }],
      }) as never;

   /** Fail the first write of connection "a"'s row; let every other through. */
   function failRowOfAOnce(current: EnvironmentStore) {
      const repository = current.storageManager.getRepository();
      const original = repository.createConnection;
      let failed = false;
      repository.createConnection = (data) => {
         if (!failed && data.name === "a") {
            failed = true;
            return Promise.reject(new Error("disk full"));
         }
         return original.call(repository, data);
      };
      return () => {
         repository.createConnection = original;
      };
   }

   async function storedRows(current: EnvironmentStore) {
      const repository = current.storageManager.getRepository();
      const dbEnvironment = await repository.getEnvironmentByName(ENV);
      expect(dbEnvironment).toBeDefined();
      const id = dbEnvironment!.id;
      return {
         connections: (await repository.listConnections(id))
            .map((row) => row.name)
            .sort(),
         destinations: (await repository.listStorageDestinations(id)).map(
            (row) => row.name,
         ),
         packages: (await repository.listPackages(id)).map((row) => row.name),
      };
   }

   it("on a request, still writes the other rows, then fails naming the connection", async () => {
      const current = await openStore();
      const restore = failRowOfAOnce(current);
      try {
         const failure = await current
            .addEnvironment(environmentPayload())
            .then(
               () => undefined,
               (error: unknown) => error,
            );
         expect(failure).toBeInstanceOf(ConnectionSaveError);
         expect((failure as ConnectionSaveError).connectionNames).toEqual([
            "a",
         ]);
         expect((failure as Error).message).toContain('"a"');
      } finally {
         restore();
      }

      expect(await storedRows(current)).toEqual({
         connections: ["b"],
         destinations: ["lake"],
         packages: ["sales"],
      });
      expect(
         await harness.collectCounter(
            "publisher_connection_save_failures_total",
            { path: "request" },
         ),
      ).toBe(1);
   });

   it("on a reload a read triggered, answers with the environment and counts the failure", async () => {
      const current = await openStore();
      await current.addEnvironment({
         name: ENV,
         connections: [pg("a"), pg("b")],
      } as never);
      // A reload syncs the config's list, which this store has none for:
      // stand in a config that declares "a", and fail the write of its row.
      const repository = current.storageManager.getRepository();
      const original = repository.updateConnection;
      const env = await current.getEnvironment(parseEnvironmentName(ENV));
      const originalUpdate = env.update.bind(env);
      env.update = (payload) =>
         originalUpdate({ ...payload, connections: [pg("a")] });
      repository.updateConnection = () =>
         Promise.reject(new Error("disk full"));
      let reloaded: Environment;
      try {
         reloaded = await current.getEnvironment(
            parseEnvironmentName(ENV),
            true,
         );
      } finally {
         repository.updateConnection = original;
         env.update = originalUpdate;
      }

      expect(reloaded.listApiConnections().map((c) => c.name)).toEqual(["a"]);
      expect(
         await harness.collectCounter(
            "publisher_connection_save_failures_total",
            { path: "reload" },
         ),
      ).toBe(1);
      expect(
         await harness.collectCounter(
            "publisher_connection_save_failures_total",
            { path: "request" },
         ),
      ).toBe(0);
   });

   it("at boot, loads the environment and writes the other rows", async () => {
      const current = await openStore();
      const restore = failRowOfAOnce(current);
      let loaded: Environment;
      try {
         // The boot paths (config load, database restore) pass
         // skipInitialization.
         loaded = await current.addEnvironment(environmentPayload(), true);
      } finally {
         restore();
      }

      expect(loaded.listApiConnections().map((c) => c.name)).toEqual([
         "a",
         "b",
      ]);
      expect(current.getLoadedEnvironments()).toContain(loaded);
      expect(await storedRows(current)).toEqual({
         connections: ["b"],
         destinations: ["lake"],
         packages: ["sales"],
      });
      expect(
         await harness.collectCounter(
            "publisher_connection_save_failures_total",
            { path: "boot" },
         ),
      ).toBe(1);
   });
});
