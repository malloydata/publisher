// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type {
   CatalogDatabase,
   EnvironmentPeek,
   PackageLookup,
} from "../service/server_root/environment_ports";
import { logger } from "../logger";
import type { Environment } from "../service/environment/environment";
import type { Package } from "../service/package/package";
import type { TransactionQueries } from "../storage/duckdb/DuckDBConnection";
import type { EmbeddingIndexStatus } from "./index/embedding_index";
import { deleteEnvironmentRows, deletePackageRows } from "./index/purge";
import {
   checkIndexes,
   indexFromStored,
   type IndexArgs,
} from "./index/engine_state";
import {
   getPackageEmbeddingStatus,
   startPackageEmbeddingSync,
} from "./index/package_embedding";
import { rankTables } from "./index/schema_index";
import { getPackageIndex } from "./model/package_entities";
import type { PackageIndex, SearchResult } from "./model/types";
import { RetrievalRegistry } from "./registry";
import { type FcjQueryArgs, runFcjQuery } from "./search/engine";

/** One ranked search: everything runFcjQuery takes but the registry, the store, the catalog and its own signal. */
type SearchArgs = Omit<
   FcjQueryArgs,
   "registry" | "environmentStore" | "catalog" | "signal"
>;

/** One search_database_schema ranking: everything rankTables takes but the caches. */
type RankSchemaTablesArgs = Omit<Parameters<typeof rankTables>[0], "caches">;

/**
 * What retrieval reads from the environment store: packages by name, and
 * (when the store can say) whether a package is still the one served.
 */
type RetrievalStore = PackageLookup & Partial<EnvironmentPeek>;

/**
 * The catalog for a RetrievalService that never builds or purges an index
 * (a spec's controller): every read fails as storage that has not
 * initialized does.
 */
export const NO_CATALOG: CatalogDatabase = {
   getDuckDbConnection() {
      throw new Error("Storage not initialized");
   },
   getDerivedStore() {
      throw new Error("Storage not initialized");
   },
};

/**
 * The one door into retrieval for the rest of the server: the get_context
 * search, a package's index status, the build a load starts, and the purge a
 * delete owes. Holds the store, the catalog database the index lives in,
 * and the RetrievalRegistry that owns every piece of state retrieval keeps
 * (index builds, caches, held pages, the embedding queue, the chat model,
 * the value-lookup resolver and slot pool).
 *
 * The service passes the registry, or the one field a callee needs, to
 * retrieval's modules; none reads a registry it was not given. The
 * composition root builds one per process; a service built without one (a
 * spec's, or a tool's default) gets a fresh one of its own.
 *
 * A search answers a domain SearchResult; turning it into an MCP result is
 * the get_context tool's job, not retrieval's.
 */
export class RetrievalService {
   readonly registry: RetrievalRegistry;
   /** During a start: the packages that were loaded, and their environments' names. */
   private loadedAtStart: Map<Package, string> | undefined;
   private stopped = false;

   constructor(
      private readonly environmentStore: RetrievalStore,
      private readonly catalog: CatalogDatabase,
      registry: RetrievalRegistry = new RetrievalRegistry(),
   ) {
      this.registry = registry;
   }

   /**
    * One package's entity index (what get_context lists and searches), built
    * once per loaded Package. Throws when the package does not load.
    */
   packageIndex(
      environmentName: string,
      packageName: string,
   ): Promise<PackageIndex> {
      return getPackageIndex(
         this.registry.packageIndexes,
         this.environmentStore,
         environmentName,
         packageName,
      );
   }

   /** A ranked get_context search over one package's index. */
   search(args: SearchArgs): Promise<SearchResult> {
      return runFcjQuery({
         ...args,
         registry: this.registry,
         environmentStore: this.environmentStore,
         catalog: this.catalog,
      });
   }

   /** How far one package's search index has got. */
   status(
      environmentName: string,
      packageName: string,
      loaded?: Package,
   ): Promise<EmbeddingIndexStatus> {
      return getPackageEmbeddingStatus(
         this.registry,
         this.environmentStore,
         environmentName,
         packageName,
         loaded,
      );
   }

   private indexArgs(environmentName: string, pkg: Package): IndexArgs {
      return {
         registry: this.registry,
         environmentStore: this.environmentStore,
         catalog: this.catalog,
         environmentName,
         packageName: pkg.getPackageName(),
         pkg,
      };
   }

   /**
    * A package is about to serve (boot, add, install, reload, a new
    * `latest`): make its index from stored rows, so that its first search is
    * answered in full. Asks no provider and no database. Does nothing during a
    * start ({@link startBegins}).
    */
   async beforePackageServes(
      environment: Environment,
      pkg: Package,
   ): Promise<void> {
      if (this.loadedAtStart) return;
      await indexFromStored({
         ...this.indexArgs(environment.getEnvironmentName(), pkg),
         // The store's own lookup waits for the boot, which waits for this.
         environmentStore: { getEnvironment: async () => environment },
      });
   }

   /** It serves: queue what its index still wants. Only schedules work. */
   onPackageLoaded(environmentName: string, pkg: Package): void {
      if (this.loadedAtStart) {
         this.loadedAtStart.set(pkg, environmentName);
         return;
      }
      startPackageEmbeddingSync(this.indexArgs(environmentName, pkg));
   }

   /**
    * The server starts. Until {@link indexWhatStarted} no index is made: it would
    * be made beside the compiles, which take the most memory then.
    */
   startBegins(): void {
      this.loadedAtStart = new Map();
   }

   /**
    * Every load of the start has ended, and the server is not ready yet: make the
    * index of each package that was loaded, one at a time, and queue what it still
    * wants. From now on a package that loads gets its index as it loads. Never
    * rejects.
    */
   async indexWhatStarted(): Promise<void> {
      const loaded = this.loadedAtStart;
      this.loadedAtStart = undefined;
      if (!loaded?.size) return;
      const began = performance.now();
      // One job of the builds' queue, which the memory governor counts as it runs.
      // The builds it queues come after it: they may wait for a provider.
      await this.registry.embeddingSyncQueue.enqueue(async () => {
         for (const [pkg, environmentName] of loaded) {
            if (this.stopped) return;
            await this.indexOne(environmentName, pkg);
         }
      });
      logger.info("Search indexes of the start made", {
         packages: loaded.size,
         durationMs: Math.round(performance.now() - began),
      });
   }

   private async indexOne(
      environmentName: string,
      pkg: Package,
   ): Promise<void> {
      const packageName = pkg.getPackageName();
      try {
         const environment =
            this.environmentStore.peekEnvironment?.(environmentName);
         // Unloaded, or replaced, since: the copy that serves has its own turn.
         if (environment?.peekPackage(packageName) !== pkg) return;
         await this.beforePackageServes(environment, pkg);
         this.onPackageLoaded(environmentName, pkg);
      } catch (error) {
         logger.warn("The search index of a start could not be made", {
            environmentName,
            packageName,
            error,
         });
      }
   }

   /** The server stops: {@link indexWhatStarted} makes no further index. */
   stop(): void {
      this.stopped = true;
   }

   /** Queue the index builds that came due. Run once a minute; only schedules work. */
   checkIndexes(): void {
      checkIndexes({
         registry: this.registry,
         environmentStore: this.environmentStore,
         catalog: this.catalog,
      });
   }

   /** Rank a schema's tables for search_database_schema, through the process's schema caches. */
   rankSchemaTables(args: RankSchemaTablesArgs): ReturnType<typeof rankTables> {
      return rankTables({ ...args, caches: this.registry.schemaIndex });
   }

   /**
    * Drop what retrieval stored for a deleted package, or for a whole
    * environment when `packageName` is omitted (purge.ts). Rejects on a
    * storage failure; the caller decides whether that matters. With `within`
    * (the transaction that deletes the package's or environment's own row)
    * the rows kept in the records' database go in that commit.
    */
   async purge(
      environmentName: string,
      packageName?: string,
      within?: TransactionQueries,
   ): Promise<void> {
      if (packageName === undefined) {
         await deleteEnvironmentRows(this.catalog, environmentName, within);
      } else {
         await deletePackageRows(
            this.catalog,
            environmentName,
            packageName,
            within,
         );
      }
   }
}
