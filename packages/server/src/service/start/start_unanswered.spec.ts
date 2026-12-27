// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The first start after an upgrade, while the databases of some versions are away: one
 * host takes the connection and says nothing, and one refuses it.
 */

import { afterAll, beforeAll, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as net from "net";
import * as os from "os";
import * as path from "path";
import type { components } from "../../api";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { pollUntil } from "../../test_helpers/poll";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { PackageLoadPool } from "../package/load/package_load_pool";
import { setTransientRetryPolicyForTesting } from "../package/transient_retry";
import { EnvironmentStore } from "../server_root/environment_store";
import { OpenedOnce } from "./opened_once";
import { holdVersions } from "./server_versions";

type ApiConnection = components["schemas"]["Connection"];

const VERSIONS = { silent: 3, refusing: 2, here: 2 };
const TABLE = `CREATE TABLE IF NOT EXISTS orders AS SELECT 1 AS id`;
/** Of one connection to answer. */
const ANSWER_MS = 15_000;

const connectionTo = (name: string): ApiConnection => ({
   name,
   type: "duckdb",
   duckdbConnection: { setupSQL: TABLE },
});

let root: string;
let pool: PackageLoadPool;
let restore = () => {};
const silent = net.createServer(() => {});
const portOf = (server: net.Server) =>
   (server.address() as net.AddressInfo).port;
const listening = (server: net.Server) =>
   new Promise<void>((done) => server.listen(0, "127.0.0.1", done));

beforeAll(async () => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "start-unanswered-"));
   const packages = Object.entries(VERSIONS).flatMap(([connection, many]) =>
      Array.from({ length: many }, (_, i) => {
         const name = `${connection}_${i}`;
         const location = path.join(root, "sources", name);
         writePackageFiles(
            location,
            {
               "orders.malloy": `source: orders is ${connection}.table('orders')\n`,
            },
            { manifest: { name, version: "1.0.0" } },
         );
         return { name, location };
      }),
   );
   fs.mkdirSync(path.join(root, "server"));
   fs.writeFileSync(
      path.join(root, "server", "publisher.config.json"),
      JSON.stringify({
         environments: [
            {
               name: "shop",
               packages,
               connections: Object.keys(VERSIONS).map(connectionTo),
            },
         ],
      }),
   );
   restore = installSettings({
      cwd: path.join(root, "server"),
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
   pool = new PackageLoadPool(1);
   await listening(silent);
});
afterAll(async () => {
   silent.close();
   await pool.shutdown();
   restore();
   fs.rmSync(root, { recursive: true, force: true });
});

const start = async () => {
   const store = new EnvironmentStore(path.join(root, "server"));
   const versions = holdVersions(store, {
      pool,
      workers: 1,
      timeoutMs: 240_000,
   });
   const began = performance.now();
   void store.start();
   await store.finishedInitialization;
   const tookMs = performance.now() - began;
   const close = async () => {
      versions.stop();
      for (const each of store.getLoadedEnvironments()) {
         await each.closeAllConnections();
      }
      await (
         store as unknown as { storageManager: { close(): Promise<void> } }
      ).storageManager.close();
   };
   return { store, tookMs, close };
};

const repositoryOf = (store: EnvironmentStore) =>
   (
      store as unknown as {
         storageManager: { getRepository(): ResourceRepository };
      }
   ).storageManager.getRepository();

/** Stores what `by` makes of each connection's name. */
async function connect(
   repository: ResourceRepository,
   by: (name: string) => ApiConnection | undefined,
) {
   const [environment] = await repository.listEnvironments();
   for (const { id, name } of await repository.listConnections(
      environment!.id,
   )) {
      const config = by(name);
      if (!config) continue;
      await repository.updateConnection(id, {
         type: config.type,
         config,
      } as Parameters<typeof repository.updateConnection>[1]);
   }
}

async function deleteContracts(repository: ResourceRepository) {
   const [environment] = await repository.listEnvironments();
   for (const row of await repository.listVersionsByEnvironment(
      environment!.id,
   )) {
      await repository.deleteVersionContract!(
         row.environmentId,
         row.packageName,
         row.versionId,
      );
   }
}

it("is ready in time, names the versions that were not read, closes, and reads them before it is ready the next time", async () => {
   const before = await start();
   expect((await before.store.getStatus()).loadErrors).toBeUndefined();
   // Only a port that nothing listens on any more refuses for certain.
   const gone = net.createServer();
   await listening(gone);
   const ports = { silent: portOf(silent), refusing: portOf(gone) };
   await new Promise((done) => gone.close(done));
   const repository = repositoryOf(before.store);
   await connect(repository, (name) => {
      const port = ports[name as keyof typeof ports];
      return port === undefined
         ? undefined
         : {
              name,
              type: "postgres",
              postgresConnection: {
                 host: "127.0.0.1",
                 port,
                 databaseName: "shop",
                 userName: "reader",
                 password: "none",
              },
           };
   });
   await deleteContracts(repository);
   await before.close();

   const { store, tookMs, close } = await start();
   // The three versions on the silent host wait for it once.
   expect(tookMs).toBeGreaterThan(ANSWER_MS - 1_000);
   expect(tookMs).toBeLessThan(ANSWER_MS + 10_000);
   const { loadErrors, environments } = await store.getStatus();
   const named = loadErrors!.filter(({ versionId }) => versionId === "1.0.0");
   expect(named.map((each) => each.package).sort()).toEqual([
      "refusing_0",
      "refusing_1",
      "silent_0",
      "silent_1",
      "silent_2",
   ]);
   expect(named.every(({ transient }) => transient === true)).toBe(true);
   for (const { package: name, message } of named) {
      expect(message).toContain(`"${name!.split("_")[0]}"`);
   }
   expect(
      environments![0]!
         .packages!.filter(({ name }) => name!.startsWith("here"))
         .map(({ loaded }) => loaded),
   ).toEqual([true, true]);

   // The tries after ready may be waiting for the silent host now.
   const began = performance.now();
   const again = repositoryOf(store);
   await connect(again, (name) =>
      name in ports ? connectionTo(name) : undefined,
   );
   await close();
   expect(performance.now() - began).toBeLessThan(5_000);

   // They answer now: each version is read before the next start is ready.
   const last = await start();
   const status = await last.store.getStatus();
   expect(status.loadErrors).toBeUndefined();
   expect(status.environments![0]!.packages!.map((p) => p.loaded)).toEqual(
      Array(7).fill(true),
   );
   await last.close();
}, 90_000);

it("reads them by itself once the database is back after the server is ready, with no query", async () => {
   const before = await start();
   await deleteContracts(repositoryOf(before.store));
   await before.close();

   let isBack = false;
   const { open } = OpenedOnce.prototype;
   const opens = spyOn(OpenedOnce.prototype, "open").mockImplementation(
      function (this: OpenedOnce, ...of) {
         return of[1] === "refusing" && !isBack
            ? Promise.reject(new Error("connect ECONNREFUSED 127.0.0.1:5432"))
            : open.apply(this, of);
      },
   );
   setTransientRetryPolicyForTesting({ firstDelayMs: 500, maxDelayMs: 500 });
   const { store, close } = await start();
   try {
      const { loadErrors } = await store.getStatus();
      expect(loadErrors!.map((each) => each.package).sort()).toEqual([
         "refusing_0",
         "refusing_1",
      ]);
      isBack = true;
      const areRead = async () =>
         (await store.getStatus()).loadErrors === undefined;
      expect(await pollUntil(areRead, 30_000, 100)).toBe(true);
   } finally {
      setTransientRetryPolicyForTesting(undefined);
      opens.mockRestore();
      await close();
   }
}, 90_000);
