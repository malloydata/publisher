// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A real server over a temp root, for the domain characterization specs
 * (each `domain_*_characterize.spec.ts` under `src/service/`): an EnvironmentStore with its
 * PackageController and VersionController, DuckDB-only packages written on
 * disk. Test-only: it reaches private fields to observe, never to change
 * behaviour.
 */

import fs from "fs";
import os from "os";
import path from "path";
import { PackageController } from "../controller/package.controller";
import { VersionController } from "../controller/version.controller";
import { backgroundWorkInFlight } from "../service/core/background_work";
import { pendingDuckDBReleases } from "../service/duckdb/duckdb_hard_close";
import type { Environment } from "../service/environment/environment";
import { EnvironmentStore } from "../service/server_root/environment_store";
import { parseEnvironmentName } from "../service/core/identity";
import type { Package } from "../service/package/package";
import type { VersionService } from "../service/versions/version_service";
import { installSettings } from "./settings_env";
import { startedStore } from "./started_store";
import { writePackageFiles } from "./temp_package";
import { testRetrieval } from "./test_retrieval";

export const GOOD_MODEL = `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`;
export const BROKEN_MODEL = `source: numbers is duckdb.sql("SELECT 1 AS answer") extend { dimension: x is nope }\n`;

export interface DomainServer {
   root: string;
   serverRoot: string;
   store: EnvironmentStore;
   packages: PackageController;
   versions: VersionController;
   /** Write a package's files under the root and return their directory. */
   source(name: string, version?: string, model?: string): string;
   environment(name: string): Promise<Environment>;
   versionService(name: string): Promise<VersionService<Package>>;
   /** Wait out loads, and the background work and DuckDB releases begun since boot. */
   settle(): Promise<void>;
   restart(): Promise<void>;
   close(): Promise<void>;
}

/**
 * Boot a server whose config names `environments`, each package published
 * from a directory written here as version 1.0.0, unless `PUBLISHER_WATCH`
 * names the environment (then it is mounted in place, unversioned).
 */
export async function bootDomainServer(
   environments: Array<{ name: string; packages: string[] }>,
   env: Record<string, string> = {},
): Promise<DomainServer> {
   // Both counters are process-wide, and a spec that ran earlier in the same
   // bun process can leave work it never settles (a fake read held open for
   // a deadline test). Settling waits for this server's work, so it waits
   // for the counts to come back to where they stood before the boot.
   const backgroundBefore = backgroundWorkInFlight();
   const releasesBefore = pendingDuckDBReleases();
   const root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "domain-char-")),
   );
   const serverRoot = path.join(root, "server");
   fs.mkdirSync(serverRoot);
   const source = (name: string, version?: string, model = GOOD_MODEL) => {
      const dir = path.join(root, "sources", `${name}-${version ?? "dev"}`);
      fs.rmSync(dir, { recursive: true, force: true });
      writePackageFiles(
         dir,
         { "model.malloy": model },
         { manifest: { name, description: `${name} package`, version } },
      );
      return dir;
   };
   fs.writeFileSync(
      path.join(serverRoot, "publisher.config.json"),
      JSON.stringify({
         frozenConfig: false,
         environments: environments.map(({ name, packages }) => ({
            name,
            packages: packages.map((pkg) => ({
               name: pkg,
               location: source(pkg, "1.0.0"),
            })),
            connections: [],
         })),
      }),
   );
   const restoreSettings = installSettings({ env, cwd: serverRoot }).restore;
   let store = startedStore(new EnvironmentStore(serverRoot));
   await store.finishedInitialization;

   const closeStore = async () => {
      for (const environment of store.getLoadedEnvironments()) {
         await environment.closeAllConnections();
      }
      await (
         store as unknown as { storageManager: { close(): Promise<void> } }
      ).storageManager.close();
   };

   const server: DomainServer = {
      root,
      serverRoot,
      store,
      packages: new PackageController(store, testRetrieval(store)),
      versions: new VersionController(store),
      source,
      environment: (name) =>
         server.store.getEnvironment(parseEnvironmentName(name), false),
      versionService: async (name) =>
         (
            await server.environment(name)
         ).getVersionService() as VersionService<Package>,
      settle: async () => {
         const deadline = Date.now() + 30_000;
         for (;;) {
            for (const environment of server.store.getLoadedEnvironments()) {
               const body = environment.describeForStatus({
                  includeLoading: true,
               });
               await Promise.all(
                  (body.packages ?? []).map((p) =>
                     environment.awaitPackageLoads(p.name ?? ""),
                  ),
               );
            }
            if (
               backgroundWorkInFlight() <= backgroundBefore &&
               pendingDuckDBReleases() <= releasesBefore
            )
               return;
            if (Date.now() > deadline) {
               throw new Error("background work still under way after 30 s");
            }
            await new Promise((r) => setTimeout(r, 5));
         }
      },
      restart: async () => {
         await closeStore();
         store = startedStore(new EnvironmentStore(serverRoot));
         await store.finishedInitialization;
         server.store = store;
         server.packages = new PackageController(store, testRetrieval(store));
         server.versions = new VersionController(store);
      },
      close: async () => {
         await closeStore();
         restoreSettings();
         fs.rmSync(root, { recursive: true, force: true });
      },
   };
   return server;
}

/** A promise and the function that settles it. */
export function gate(): { promise: Promise<void>; open: () => void } {
   let open!: () => void;
   const promise = new Promise<void>((resolve) => (open = resolve));
   return { promise, open };
}

/** Whether `promise` settles within `ms`; it keeps running either way. */
export async function settlesWithin(
   promise: Promise<unknown>,
   ms: number,
): Promise<boolean> {
   let settled = false;
   void promise.then(
      () => (settled = true),
      () => (settled = true),
   );
   const deadline = Date.now() + ms;
   while (!settled && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 5));
   }
   return settled;
}
