// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { randomBytes } from "node:crypto";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   BadRequestError,
   ConnectionSaveError,
   internalErrorToHttpError,
} from "../../errors";
import { logger } from "../../logger";
import { resetInstrumentsForTesting } from "../../telemetry";
import {
   type MetricsHarness,
   startMetricsHarness,
} from "../../test_helpers/metrics_harness";
import type { CatalogDriver } from "../../storage/catalog_driver";
import { makeKeyring } from "../../storage/secret_cipher";
import { resealSecrets } from "../../storage/secrets";
import { ConnectionService } from "../../usecases/connections";
import { Environment } from "./environment";
import { EnvironmentStore } from "../server_root/environment_store";
import { type Lock, locks } from "../locks";
import { installSettings } from "../../test_helpers/settings_env";
import { parseEnvironmentName } from "../core/identity";
import { startedStore } from "../../test_helpers/started_store";
import { failNthWrite } from "../../test_helpers/write_failure";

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

async function openStore(
   env: Record<string, string> = {},
): Promise<EnvironmentStore> {
   restoreSettings?.();
   restoreSettings = installSettings({
      cwd: path.join(root, "server"),
      env,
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

/** The arguments of each call repositoryCalls recorded, in order. */
let changes: unknown[][] = [];

/** Every repository method `run` calls on `store`'s real repository, in order. */
async function repositoryCalls(
   store: EnvironmentStore,
   run: () => Promise<unknown>,
): Promise<string[]> {
   changes = [];
   const manager = store.storageManager;
   const real = manager.getRepository();
   const calls: string[] = [];
   const recording = new Proxy(real, {
      get: (target, key, receiver) => {
         const value = Reflect.get(target, key, receiver);
         if (typeof value !== "function") return value;
         return (...args: unknown[]) => {
            calls.push(String(key));
            changes.push(args);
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

describe("an entry whose two stored copies differ", () => {
   const warnings = () => {
      const spy = spyOn(logger, "warn");
      return {
         taken: () =>
            spy.mock.calls
               .map((call) => String(call[0]))
               .filter((line) => line.includes("two copies that differ")),
         done: () => spy.mockRestore(),
      };
   };
   const lake = {
      name: "lake",
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: { host: "127.0.0.1", userName: "u" },
         },
         storage: { bucketUrl: "s3://made-up/lake" },
      },
   };

   /** A store whose `a` and `lake` differ, opened again, with what its start warned. */
   async function differing() {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a"), pg("b")],
         storageDestinations: [lake],
      } as never);
      const db = first.storageManager.getCatalogDriver();
      await db.run("UPDATE connections SET config = ? WHERE name = 'a'", [
         JSON.stringify(pg("a", 6543)),
      ]);
      await db.run("UPDATE storage_destinations SET config = ?", [
         JSON.stringify({ ...lake, ducklakeConnection: {} }),
      ]);
      return restarted();
   }

   async function restarted() {
      const log = warnings();
      try {
         return { store: await restart(), warned: log.taken() };
      } finally {
         log.done();
      }
   }

   it("is warned of at each start, and a PATCH that leaves both lists out keeps the warning", async () => {
      const { store: second, warned } = await differing();
      expect(warned).toHaveLength(2);
      await second.updateEnvironment(ENV, { name: ENV, readme: "hi" } as never);
      expect((await restarted()).warned).toEqual(warned);
      expect((await restarted()).warned).toEqual(warned);
   });

   it("is not warned of once a PATCH sent the entries as they are in use", async () => {
      const { store: second } = await differing();
      await second.updateEnvironment(ENV, {
         name: ENV,
         connections: [pg("a"), pg("b")],
         storageDestinations: [lake],
      } as never);
      const { store: third, warned } = await restarted();
      expect(warned).toEqual([]);
      const env = await third.getEnvironment(parseEnvironmentName(ENV));
      expect(env.getApiConnection("a").postgresConnection?.port).toBe(5432);
   });

   it("keeps encrypted secrets encrypted through a PATCH that sends its entries unchanged", async () => {
      const key = randomBytes(32).toString("hex");
      const env = { PUBLISHER_STORE_SECRETS_KEY: key };
      const withSecret = (name: string) => ({
         name,
         type: "postgres",
         postgresConnection: {
            host: "127.0.0.1",
            userName: "u",
            password: "made-up-pw",
         },
      });
      const first = await openStore(env);
      await first.addEnvironment({
         name: ENV,
         connections: [withSecret("a"), withSecret("b")],
      } as never);
      // Stored without the attributes a loaded environment gives its entries.
      await new ConnectionService(first).addConnection(
         ENV,
         "c",
         withSecret("c") as never,
      );
      await closeStore();
      const second = await openStore(env);
      const db = second.storageManager.getCatalogDriver();
      await resealSecrets(db, makeKeyring(key, undefined, true));
      const { password: _taken, ...other } = withSecret("a").postgresConnection;
      await db.run("UPDATE connections SET config = ? WHERE name <> 'b'", [
         JSON.stringify({ postgresConnection: { ...other, host: "other" } }),
      ]);
      // As a client that read the entries sends them back: no secret.
      const echoed = (name: string) => ({
         name,
         type: "postgres",
         postgresConnection: other,
      });
      await second.updateEnvironment(ENV, {
         name: ENV,
         connections: [echoed("a"), echoed("b"), echoed("c")],
      } as never);
      const stored = JSON.stringify([
         await db.all("SELECT name, config FROM connections ORDER BY name"),
         await db.all("SELECT ciphertext FROM secrets"),
      ]);
      expect(stored).not.toContain("made-up-pw");
      const { config } = (await second.storageManager
         .getRepository()
         .getConnectionByName(
            (await second.storageManager
               .getRepository()
               .getEnvironmentByName(ENV))!.id,
            "c",
         ))!;
      expect(config).toMatchObject({
         postgresConnection: { host: "127.0.0.1", password: "made-up-pw" },
      });
   });

   it("is not warned of once the connection route sent the entry", async () => {
      const { store: second } = await differing();
      await new ConnectionService(second).updateConnection(ENV, "a", pg("a"));
      const { warned } = await restarted();
      expect(warned).toHaveLength(1);
      expect(warned[0]).toStartWith('Storage destination "lake"');
   });
});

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
      // The change carries the readme alone, not the lists the body left out.
      expect(Object.keys(changes[0][1] as object)).toEqual(["description"]);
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
      expect(Object.keys(changes[0][1] as object)).toEqual([
         "connections",
         "sent",
      ]);
   });

   it("answers 400, not a failure to retry, for a secret the store refuses, and changes nothing", async () => {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a")],
      } as never);
      const sealed = {
         name: "b",
         type: "postgres",
         postgresConnection: {
            host: "127.0.0.1",
            userName: "u",
            password: "$pubsec$v1$made-up",
         },
      };
      for (const write of [
         () =>
            first.updateEnvironment(ENV, {
               name: ENV,
               connections: [pg("a"), sealed],
            } as never),
         () =>
            first.updateEnvironment(ENV, {
               name: ENV,
               connections: [{ ...sealed, name: "a" }],
            } as never),
      ]) {
         const error = await write().then(
            () => undefined,
            (e: unknown) => e as Error,
         );
         expect(internalErrorToHttpError(error!).status).toBe(400);
         expect(error!.message).not.toContain("made-up");
         expect(await connectionNames(first)).toEqual(["a"]);
      }
   });

   it("refuses an update that sends one of two secrets it cannot read, naming the other, and keeps both", async () => {
      const key = () => ({
         PUBLISHER_STORE_SECRETS_KEY: randomBytes(32).toString("hex"),
      });
      const tunneled = (secrets: { password?: string; privateKey?: string }) =>
         ({
            name: "a",
            type: "postgres",
            postgresConnection: {
               host: "db.invalid",
               port: 5432,
               userName: "u",
               ...(secrets.password ? { password: secrets.password } : {}),
            },
            proxy: {
               type: "ssh",
               ssh: {
                  host: "bastion.invalid",
                  username: "u",
                  ...(secrets.privateKey
                     ? { privateKey: secrets.privateKey }
                     : {}),
               },
            },
         }) as never;
      const kept = key();
      const first = await openStore(kept);
      await first.addEnvironment({
         name: ENV,
         connections: [
            tunneled({ password: "made-up-pw", privateKey: "made-up-key" }),
         ],
      } as never);
      // As the release that seals leaves the store at its boot.
      const { storageManager } = first as unknown as {
         storageManager: { getCatalogDriver(): CatalogDriver };
      };
      await resealSecrets(
         storageManager.getCatalogDriver(),
         makeKeyring(kept.PUBLISHER_STORE_SECRETS_KEY, undefined, true),
      );
      await closeStore();

      const second = await openStore(key());
      const connection = async () =>
         (
            await second.getEnvironment(parseEnvironmentName(ENV))
         ).getApiConnection("a");
      const before = await connection();
      for (const write of [
         () =>
            second.updateEnvironment(ENV, {
               name: ENV,
               connections: [tunneled({ password: "new-pw" })],
            } as never),
         () =>
            new ConnectionService(second).updateConnection(
               ENV,
               "a",
               tunneled({ password: "new-pw" }),
            ),
      ]) {
         const error = await write().then(
            () => undefined,
            (e: unknown) => e as Error,
         );
         expect(internalErrorToHttpError(error!).status).toBe(400);
         expect(error!.message).toContain("send proxy.ssh.privateKey.");
         expect(error!.message).not.toMatch(/new-pw|\$pubsec\$/);
         expect(await connection()).toEqual(before);
      }
      // One that changes nothing of it is not an update of it.
      await second.updateEnvironment(ENV, {
         name: ENV,
         connections: [{ name: "a" }, pg("b")],
      } as never);
      await closeStore();

      const third = await openStore(kept);
      expect(
         (
            await third.getEnvironment(parseEnvironmentName(ENV))
         ).getApiConnection("a"),
      ).toMatchObject(
         tunneled({ password: "made-up-pw", privateKey: "made-up-key" }),
      );
      expect(await connectionNames(third)).toEqual(["a", "b"]);
   });

   it("a reload of an unchanged environment leaves its row's revision where it was", async () => {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a")],
         readme: "same",
      } as never);
      const repository = first.storageManager.getRepository();
      const before = (await repository.getEnvironmentByName(ENV))!.revision;
      await first.getEnvironment(parseEnvironmentName(ENV), true);
      await first.getEnvironment(parseEnvironmentName(ENV), true);
      expect((await repository.getEnvironmentByName(ENV))!.revision).toBe(
         before,
      );
   });

   it("a create stores its readme as the row's description however slowly README.md reads, so a reload moves no revision", async () => {
      const first = await openStore();
      // A slow disk (a loaded CI runner): the environment's README.md read
      // lands after its row is written unless the create waits for it.
      const readFile = fs.promises.readFile;
      const slowReadme = spyOn(fs.promises, "readFile").mockImplementation(
         (async (file: fs.PathLike, ...rest: unknown[]) => {
            if (String(file).endsWith("README.md")) {
               await new Promise((resolve) => setTimeout(resolve, 200));
            }
            return (readFile as (...a: unknown[]) => Promise<unknown>)(
               file,
               ...rest,
            );
         }) as never,
      );
      try {
         await first.addEnvironment({
            name: ENV,
            connections: [pg("a")],
            readme: "same",
         } as never);
      } finally {
         slowReadme.mockRestore();
      }
      const repository = first.storageManager.getRepository();
      const created = (await repository.getEnvironmentByName(ENV))!;
      // Past any read still in flight, as the reload in CI was.
      await new Promise((resolve) => setTimeout(resolve, 300));
      await first.getEnvironment(parseEnvironmentName(ENV), true);
      const reloaded = (await repository.getEnvironmentByName(ENV))!;
      expect([created.description, reloaded.revision]).toEqual([
         "same",
         created.revision,
      ]);
   });

   it("a change that does not save leaves README.md and memory as they were", async () => {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a")],
         readme: "before",
      } as never);
      const env = await first.getEnvironment(parseEnvironmentName(ENV));
      const readmePath = path.join(env.metadata.location!, "README.md");
      const before = fs.readFileSync(readmePath, "utf-8");
      const repository = first.storageManager.getRepository();
      const original = repository.applyEnvironmentChange;
      repository.applyEnvironmentChange = () =>
         Promise.reject(new Error("disk full"));
      try {
         await first
            .updateEnvironment(ENV, {
               name: ENV,
               readme: "after",
               connections: [pg("a"), pg("b")],
            } as never)
            .catch(() => undefined);
      } finally {
         repository.applyEnvironmentChange = original;
      }
      expect(fs.readFileSync(readmePath, "utf-8")).toBe(before);
      expect(env.metadata.readme).not.toBe("after");
      expect(await connectionNames(first)).toEqual(["a"]);
   });

   it("a README that cannot be written writes nothing to the store", async () => {
      const first = await openStore();
      await first.addEnvironment({
         name: ENV,
         connections: [pg("a")],
      } as never);
      const env = await first.getEnvironment(parseEnvironmentName(ENV));
      const readmePath = path.join(env.metadata.location!, "README.md");
      // A directory where the file goes: the write fails.
      fs.rmSync(readmePath, { force: true });
      fs.mkdirSync(readmePath);
      const calls = await repositoryCalls(first, () =>
         first
            .updateEnvironment(ENV, {
               name: ENV,
               readme: "x",
               connections: [pg("a"), pg("b")],
            } as never)
            .catch(() => undefined),
      );
      expect(calls).toEqual([]);
      const second = await restart();
      expect(await connectionNames(second)).toEqual(["a"]);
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
         const mutex = (this as unknown as { connectionMutex: Lock })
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
            // Its own request: it holds nothing the PATCH holds.
            post = new Promise<void>((resolve, reject) =>
               locks.detach(() =>
                  service
                     .addConnection(ENV, "b", pg("b"))
                     .then(resolve, reject),
               ),
            );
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
describe("connection and destination lists that fail to save", () => {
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

   /** Fail the first write of the environment's lists; let every other through. */
   function failListsOnce(current: EnvironmentStore) {
      const repository = current.storageManager.getRepository();
      const original = repository.applyEnvironmentChange;
      let failed = false;
      repository.applyEnvironmentChange = (environmentId, change) => {
         if (!failed) {
            failed = true;
            return Promise.reject(new Error("disk full"));
         }
         return original.call(repository, environmentId, change);
      };
      return () => {
         repository.applyEnvironmentChange = original;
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

   it("on a create, writes the package rows and none of the lists, then fails naming the connections", async () => {
      const current = await openStore();
      const restore = failListsOnce(current);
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
            "b",
         ]);
         expect((failure as Error).message).not.toContain("disk full");
      } finally {
         restore();
      }

      // The lists are one transaction: neither half of them is written.
      expect(await storedRows(current)).toEqual({
         connections: [],
         destinations: [],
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
      const env = await current.getEnvironment(parseEnvironmentName(ENV));
      const originalUpdate = env.update.bind(env);
      env.update = (payload) =>
         originalUpdate({ ...payload, connections: [pg("a")] });
      const restore = failListsOnce(current);
      let reloaded: Environment;
      try {
         reloaded = await current.getEnvironment(
            parseEnvironmentName(ENV),
            true,
         );
      } finally {
         restore();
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

   it("a repeated create writes a row for a package that has none, as a first one whose package row failed leaves", async () => {
      const current = await openStore();
      await current.addEnvironment(environmentPayload());
      const db = current.storageManager.getDuckDbConnection();
      await db.run("DELETE FROM packages");
      expect((await storedRows(current)).packages).toEqual([]);
      await current.addEnvironment(environmentPayload());
      expect((await storedRows(current)).packages).toEqual(["sales"]);
   });

   it("at boot, loads the environment and writes the package rows", async () => {
      const current = await openStore();
      const restore = failListsOnce(current);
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
         connections: [],
         destinations: [],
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
