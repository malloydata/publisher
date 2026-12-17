// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A real server over a temp root, for the domain characterization specs
 * (`src/service/domain_*_characterize.spec.ts`): an EnvironmentStore with its
 * PackageController and VersionController, DuckDB-only packages written on
 * disk, and a recorder of every lock the environment, package and version
 * aggregates take. Test-only: it reaches private fields to observe, never to
 * change behaviour.
 */

import fs from "fs";
import os from "os";
import path from "path";
import { PackageController } from "../controller/package.controller";
import { VersionController } from "../controller/version.controller";
import { backgroundWorkInFlight } from "../service/background_work";
import { pendingDuckDBReleases } from "../service/duckdb_hard_close";
import type { Environment } from "../service/environment";
import { EnvironmentStore } from "../service/environment_store";
import { parseEnvironmentName } from "../service/identity";
import { KeyedLock } from "../service/materialization/run/keyed_lock";
import type { Package } from "../service/package";
import type { EnvironmentKey } from "../service/registry_keys";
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

// ---------------------------------------------------------------------------
// The lock recorder
// ---------------------------------------------------------------------------

/**
 * Today's lock names (docs/design/server-domain.md §2.1, SD-L0 to SD-L5,
 * recorded without the prefix): L0 the environment's (per name, on the
 * store), L1 the connections', L2 the package's, L3 a version's, L3' a
 * version folder's, L4 the package's table lock, L5 the owned-name lock.
 */
export type LockName = "L0" | "L1" | "L2" | "L3" | "L3'" | "L4" | "L5";

export interface LockEvent {
   lock: LockName;
   key: string;
   /** `+` granted, `-` released. */
   step: "+" | "-";
}

type MutexLike = {
   acquire(...args: unknown[]): Promise<() => void>;
   runExclusive<T>(fn: () => Promise<T> | T): Promise<T>;
};

const TRACED = Symbol("traced");

/**
 * Records every grant and release of the locks it was attached to, in order.
 * Grants and releases of one lock by one holder are paired, so the record
 * shows nesting: a lock granted while another is still held was taken under
 * it.
 */
export class LockRecorder {
   events: LockEvent[] = [];
   private keyedRestore: (() => void) | undefined;
   private readonly envIds = new Map<string, string>();

   record(lock: LockName, key: string, step: "+" | "-"): void {
      this.events.push({ lock, key, step });
   }

   /** Patch one mutex in place so its grants and releases are recorded. */
   traceMutex(mutex: unknown, lock: LockName, key: string): void {
      const m = mutex as MutexLike & { [TRACED]?: boolean };
      if (m[TRACED]) return;
      m[TRACED] = true;
      const acquire = m.acquire.bind(m);
      m.acquire = async (...args: unknown[]) => {
         const release = await acquire(...args);
         this.record(lock, key, "+");
         let released = false;
         return () => {
            if (!released) {
               released = true;
               this.record(lock, key, "-");
            }
            release();
         };
      };
      m.runExclusive = async <T>(fn: () => Promise<T> | T) => {
         const release = await m.acquire();
         try {
            return await fn();
         } finally {
            release();
         }
      };
   }

   /** Replace a `Map<string, Mutex>` field so every mutex put in it is traced. */
   traceMutexMap(owner: object, field: string, lock: LockName): void {
      const holder = owner as Record<string, Map<string, unknown>>;
      const existing = holder[field];
      if ((existing as { [TRACED]?: boolean })[TRACED]) return;
      const trace = (value: unknown, key: string) =>
         this.traceMutex(value, lock, key);
      class TracedMap extends Map<string, unknown> {
         [TRACED] = true;
         override set(key: string, value: unknown): this {
            trace(value, key);
            return super.set(key, value);
         }
      }
      const traced = new TracedMap();
      for (const [key, value] of existing) traced.set(key, value);
      holder[field] = traced;
   }

   /** Trace the store's L0 map, and every environment it holds or adds. */
   attachStore(store: EnvironmentStore): void {
      this.traceMutexMap(store, "environmentMutexes", "L0");
      for (const environment of store.getLoadedEnvironments()) {
         this.attachEnvironment(environment);
      }
      const holder = store as unknown as {
         environments: Map<EnvironmentKey, Environment>;
      };
      const environments = holder.environments;
      if (!(environments as { [TRACED]?: boolean })[TRACED]) {
         const attach = (environment: Environment) =>
            this.attachEnvironment(environment);
         class TracedEnvironments extends Map<EnvironmentKey, Environment> {
            [TRACED] = true;
            override set(key: EnvironmentKey, value: Environment): this {
               attach(value);
               return super.set(key, value);
            }
         }
         const traced = new TracedEnvironments();
         for (const [key, value] of environments) traced.set(key, value);
         holder.environments = traced;
      }
      this.attachKeyedLocks();
   }

   /** Trace one environment's L1, L2 and its version service's L3, L3'. */
   attachEnvironment(environment: Environment): void {
      const name = environment.getEnvironmentName();
      const id = environment.catalogId();
      if (id) this.envIds.set(id, name);
      const holder = environment as unknown as {
         connectionMutex: unknown;
         versionService: VersionService<Package> | null;
      };
      this.traceMutex(holder.connectionMutex, "L1", name);
      this.traceMutexMap(environment, "packageMutexes", "L2");
      if (holder.versionService) {
         this.traceMutexMap(holder.versionService, "versionLocks", "L3");
         this.traceMutexMap(holder.versionService, "filesLocks", "L3'");
      }
   }

   /** L4 and L5 are KeyedLocks: L4's key is `envId|package`. */
   private attachKeyedLocks(): void {
      if (this.keyedRestore) return;
      const proto = KeyedLock.prototype as unknown as {
         acquire(key: string): Promise<() => void>;
      };
      const original = proto.acquire;
      const record = (lock: LockName, key: string, step: "+" | "-") =>
         this.record(lock, key, step);
      const envIds = this.envIds;
      proto.acquire = async function (this: KeyedLock, key: string) {
         const release = await original.call(this, key);
         const bar = key.indexOf("|");
         const lock: LockName = bar === -1 ? "L5" : "L4";
         const shown =
            bar === -1
               ? key
               : `${envIds.get(key.slice(0, bar)) ?? "?"}|${key.slice(bar + 1)}`;
         record(lock, shown, "+");
         let released = false;
         return () => {
            if (!released) {
               released = true;
               record(lock, shown, "-");
            }
            release();
         };
      };
      this.keyedRestore = () => {
         proto.acquire = original;
      };
   }

   detach(): void {
      this.keyedRestore?.();
      this.keyedRestore = undefined;
   }

   /**
    * The record as nesting: each grant as `L2(pkg)`, with the locks held at
    * that moment before it (`L2(pkg) > L3(pkg@1.0.0)`). Deduplicated and
    * sorted, so the number of times one step repeats does not matter.
    */
   nesting(filter: (e: LockEvent) => boolean = () => true): string[] {
      const held: LockEvent[] = [];
      const seen = new Set<string>();
      for (const event of this.events) {
         if (!filter(event)) continue;
         const label = `${event.lock}(${event.key})`;
         if (event.step === "+") {
            seen.add(
               [...held.map((h) => `${h.lock}(${h.key})`), label].join(" > "),
            );
            held.push(event);
         } else {
            const at = held.findLastIndex(
               (h) => h.lock === event.lock && h.key === event.key,
            );
            if (at !== -1) held.splice(at, 1);
         }
      }
      return [...seen].sort();
   }

   clear(): void {
      this.events = [];
   }
}
