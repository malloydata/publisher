// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a server holds of a catalog's snapshots, which a snapshot expiry by id
 * spares (`Reclaimer.withSnapshotHolds`): real Environments over a real store,
 * with the loaded copies' bindings stood in.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import type { components } from "../../../api";
import {
   disposeTempStorage,
   openTempStorage,
   type TempStorage,
} from "../../../test_helpers/temp_storage";
import { buildEnvironmentMalloyConfig } from "../../connections/connection";
import { Environment } from "../../environment/environment";
import type { ManifestEntry } from "../domain/types";
import { Reclaimer } from "./reclaimer";
import { SnapshotHoldersUnreadableError } from "./storage_admin";

type ApiConnection = components["schemas"]["Connection"];

const catalog = (
   name: string,
   database: string,
   metadataSchema: string,
   host = "catalog.test",
): ApiConnection =>
   ({
      name,
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: {
               host,
               port: 5432,
               databaseName: database,
               userName: "u",
            },
            metadataSchema,
         },
         storage: { bucketUrl: `/nowhere/${database}/` },
      },
   }) as ApiConnection;

/** The catalog being expired, under another name than the destination's. */
const LAKE = catalog("ds_shared", "lake_db", "ds_shared");
const OTHER = catalog("other", "other_db", "ds_other");
/** `lake` reaches the expired catalog by another address than the admin's. */
const DESTINATIONS = [
   catalog("lake", "lake_db", "ds_shared", "pooler.test"),
   OTHER,
];
const ENV_ID = "env-1";

const entry = (snapshot: number, destination = "lake"): ManifestEntry =>
   ({
      sourceEntityId: `x${snapshot}`,
      physicalTableName: `orders__x${snapshot}__g1`,
      storageDestinationName: destination,
      dataAsOf: "2026-12-10T00:00:00.000Z",
      extract: {
         target: `${destination}.orders`,
         address: `orders__x${snapshot}`,
         generation: 1,
         snapshot,
      },
   }) as ManifestEntry;

const entries = (...all: ManifestEntry[]) =>
   Object.fromEntries(all.map((e) => [e.sourceEntityId, e]));

let storage: TempStorage;
let env: Environment;
let environments: Environment[];
let versionCopies: Map<string, unknown>;

async function environment(name: string, envPath: string) {
   const created = new Environment(
      name,
      envPath,
      buildEnvironmentMalloyConfig([], envPath),
      [],
      DESTINATIONS,
   );
   created.peekVersion = ((packageName: string, versionId: string) =>
      versionCopies.get(`${packageName}@${versionId}`)) as never;
   environments.push(created);
   return created;
}

beforeEach(async () => {
   storage = await openTempStorage("snapshot-holds-", {
      id: ENV_ID,
      name: "e",
   });
   environments = [];
   versionCopies = new Map();
   env = await environment("e", storage.envPath);
   env.bindVersions(storage.repo, ENV_ID, {
      downloaderFor: () => async () => {},
   });
});
afterEach(async () => {
   for (const each of environments) await each.closeAllConnections();
   await disposeTempStorage(storage);
});

const reclaimer = (loaded: () => Environment[] = () => environments) =>
   new Reclaimer({
      repository: () => storage.repo,
      host: { getLoadedEnvironments: loaded } as never,
      lifecycle: {} as never,
      dropManifestEntries: {} as never,
   });

const holds = (by = reclaimer()) =>
   by.withSnapshotHolds(LAKE, async (held) =>
      [...held].sort(([a], [b]) => a - b),
   );

/** The refusal's message, having checked the expiry never ran. */
async function refusal(by = reclaimer()): Promise<string> {
   let ran = false;
   const error = await by
      .withSnapshotHolds(LAKE, async () => {
         ran = true;
      })
      .then(
         () => undefined,
         (e: unknown) => e,
      );
   expect(ran).toBe(false);
   expect(error).toBeInstanceOf(SnapshotHoldersUnreadableError);
   return (error as Error).message;
}

const copyOf = (
   packageName: string,
   bound: ManifestEntry[],
   versionId?: string,
) => ({
   getPackageName: () => packageName,
   getVersionId: () => versionId,
   getReadableManifestLocation: () => null,
   releaseConnections: async () => {},
   boundTables: () => ({ boundExtractEntries: () => bound }),
});

const load = (into: Environment, packageName: string, copy: unknown) =>
   (into as unknown as { packages: Map<string, unknown> }).packages.set(
      packageName,
      copy,
   );

async function run(
   packageName: string,
   built: ManifestEntry[],
   options: {
      at?: number;
      version?: string;
      metadata?: Record<string, unknown>;
      environmentId?: string;
   } = {},
) {
   const environmentId = options.environmentId ?? ENV_ID;
   const made = await storage.repo.createMaterialization(
      environmentId,
      packageName,
      "PENDING",
      options.metadata ?? null,
      { version: options.version ?? null },
   );
   await storage.repo.updateMaterialization(made.id, {
      status: "MANIFEST_FILE_READY",
      completedAt: new Date(Date.UTC(2026, 0, options.at ?? 1)),
      manifest: {
         entries: entries(...built),
      } as never,
   });
}

const packageRow = (name: string, environmentId = ENV_ID) =>
   storage.repo.createPackage({ environmentId, name, manifestPath: "" });

function manifestFile(name: string, content: string): string {
   const file = path.join(storage.root, `${name}.json`);
   fs.writeFileSync(file, content);
   return file;
}
const manifest = (name: string, ...all: ManifestEntry[]) =>
   manifestFile(name, JSON.stringify({ entries: entries(...all) }));

async function version(
   packageName: string,
   versionId: string,
   manifestPath: string | null = null,
) {
   await storage.repo.commitPublish(
      {
         versionId,
         environmentId: ENV_ID,
         packageName,
         dirName: versionId,
         contentHash: `h-${packageName}-${versionId}`,
         sourceLocation: null,
         manifestPath,
         description: null,
         hostOwned: manifestPath !== null,
      },
      () => false,
      { createPackage: true },
   );
}

describe("what a server holds of a catalog's snapshots", () => {
   it("holds what each loaded copy is bound to, bound over stored, on this catalog only", async () => {
      await packageRow("sales");
      await run("sales", [entry(2), entry(3)]);
      await version("shop", "1.0.0");
      load(
         env,
         "sales",
         copyOf("sales", [entry(1), entry(2), entry(9, "other")]),
      );
      versionCopies.set("shop@1.0.0", copyOf("shop", [entry(4)], "1.0.0"));

      expect(await holds()).toEqual([
         [1, "bound"],
         [2, "bound"],
         [3, "stored"],
         [4, "bound"],
      ]);
   });

   it("holds what a restart binds: the newest committed run's entries, not an older one's", async () => {
      await packageRow("sales");
      await run("sales", [entry(1)], { at: 1 });
      await run("sales", [entry(2), entry(3, "other")], { at: 2 });

      expect(await holds()).toEqual([[2, "stored"]]);
   });

   it("holds what a version with no run of its own reads", async () => {
      await version("sales", "1.0.0");
      await run("sales", [entry(1)], { at: 1 });
      // A host's run for another version, which 1.0.0 never serves from.
      await run("sales", [entry(2)], {
         at: 2,
         version: "2.0.0",
         metadata: { mode: "orchestrated" },
      });

      expect(await holds()).toEqual([
         [1, "stored"],
         [2, "stored"],
      ]);
   });

   it("holds an incremental source's newest entry that a later run did not rebuild", async () => {
      await packageRow("sales");
      const carried = { ...entry(1), ledger: {} } as ManifestEntry;
      await run("sales", [carried], { at: 1 });
      await run("sales", [entry(2)], { at: 2 });

      expect(await holds()).toEqual([
         [1, "stored"],
         [2, "stored"],
      ]);
   });

   it("holds what every registered manifest names, an archived version's and a failed package's included", async () => {
      await version("sales", "1.0.0", manifest("served", entry(1)));
      await version("sales", "0.9.0", manifest("archived", entry(2)));
      await storage.db.run(
         "UPDATE versions SET archived_at = now() WHERE version_id = '0.9.0'",
      );
      fs.mkdirSync(path.join(storage.envPath, "broken"));
      fs.writeFileSync(
         path.join(storage.envPath, "broken", "publisher.json"),
         JSON.stringify({
            name: "broken",
            manifestLocation: manifest("unversioned", entry(3)),
         }),
      );
      (
         env as unknown as {
            lifecycle: { recordAddFailure(n: string, m: string): void };
         }
      ).lifecycle.recordAddFailure("broken", "a model did not compile");

      expect(await holds()).toEqual([
         [1, "stored"],
         [2, "stored"],
         [3, "stored"],
      ]);
   });

   it("reads nothing of an environment that does not use the catalog", async () => {
      await storage.db.run(
         "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES ('env-2', 'f', '/f', now(), now())",
      );
      const elsewhere = new Environment(
         "f",
         storage.envPath,
         buildEnvironmentMalloyConfig([], storage.envPath),
         [],
         [OTHER],
      );
      environments.push(elsewhere);
      elsewhere.registeredManifests = () => {
         throw new Error("read");
      };

      expect(await holds()).toEqual([]);
   });

   it("holds two environments' packages of one name under their locks together", async () => {
      await storage.db.run(
         "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES ('env-2', 'f', '/f', now(), now())",
      );
      const second = await environment("f", storage.envPath);
      for (const name of ["sales", "a", "a-b"]) {
         load(env, name, copyOf(name, [entry(name.length)]));
         load(second, name, copyOf(name, [entry(10 + name.length)]));
      }

      expect((await holds()).map(([snapshot]) => snapshot)).toEqual([
         1, 3, 5, 11, 13, 15,
      ]);
   });

   it("keeps runs, loads and version writes out until the expiry settles", async () => {
      await version("sales", "1.0.0");
      let release!: () => void;
      let entered!: () => void;
      const inside = new Promise<void>((resolve) => (entered = resolve));
      const expiry = reclaimer().withSnapshotHolds(LAKE, () => {
         entered();
         return new Promise<void>((resolve) => (release = resolve));
      });
      await inside;

      const ran: string[] = [];
      const waiting = [
         env.withPackageLock("sales", async () => void ran.push("package")),
         env
            .getVersionService()!
            .withVersionLock("sales", "1.0.0", async () => ran.push("version")),
      ];
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(ran).toEqual([]);

      release();
      await expiry;
      await Promise.all(waiting);
      expect(ran.sort()).toEqual(["package", "version"]);
   });
});

describe("a holder that cannot be read expires nothing", () => {
   it("a registered manifest that holds nothing usable, named without its location", async () => {
      await version("sales", "1.0.0", manifestFile("torn", "not json"));

      const message = await refusal();
      expect(message).toContain("version 1.0.0 of package 'sales'");
      expect(message).toContain("environment 'e'");
      expect(message).not.toContain(storage.root);
   });

   it("an unversioned package's publisher.json that cannot be read", async () => {
      load(env, "sales", copyOf("sales", []));
      fs.mkdirSync(path.join(storage.envPath, "sales"));
      fs.writeFileSync(
         path.join(storage.envPath, "sales", "publisher.json"),
         "{",
      );

      const message = await refusal();
      expect(message).toContain("package 'sales'");
      expect(message).not.toContain(storage.root);
   });

   it("an environment the store has that is not loaded", async () => {
      expect(await refusal(reclaimer(() => []))).toContain(
         "environment 'e' is not loaded",
      );
   });

   it("an environment whose storage destinations could not be read", async () => {
      env.hasAuthoritativeStorageDestinations = () => false;

      expect(await refusal()).toContain(
         "the storage destinations of environment 'e'",
      );
   });

   it("a materialization in progress, whose commits nothing names yet", async () => {
      await packageRow("sales");
      await storage.repo.createMaterialization(
         ENV_ID,
         "sales",
         "PENDING",
         null,
      );

      expect(await refusal()).toContain(
         "package 'sales' of environment 'e' has a materialization in progress",
      );
   });

   it("registered manifests that changed between the read and the locks", async () => {
      await version("sales", "1.0.0", manifest("served", entry(1)));
      const read = env.registeredManifests.bind(env);
      let reads = 0;
      env.registeredManifests = async () => {
         const listed = await read();
         return ++reads === 1
            ? listed
            : [
                 ...listed,
                 {
                    ...listed[0],
                    manifestLocation: manifest("later", entry(2)),
                 },
              ];
      };

      expect(await refusal()).toContain("changed while they were read");
   });

   it("a loaded copy that does not say what it binds", async () => {
      load(env, "sales", {
         ...copyOf("sales", []),
         boundTables: undefined,
      });

      expect(await refusal()).toContain("package 'sales'");
   });
});
