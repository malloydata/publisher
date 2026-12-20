// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { EmbeddingModel } from "../llm/types";
import type {
   CatalogDatabase,
   EnvironmentPeek,
   PackageLookup,
} from "../../service/server_root/environment_ports";
import { Package } from "../../service/package/package";
import {
   embeddingConfigured,
   embeddingCredential,
   getEmbeddingProvider,
} from "../llm/embedding_provider";
import { NoCredentialError } from "../llm/credential_file";
import {
   perSourceLastSyncedAtOf,
   perSourceStateOf,
   perSourceStatusOf,
   perSourceVectorProgressOf,
   keyArrived,
   kickPerSourceBuild,
   refreshValuesAfterBind,
   stillServed,
} from "./engine_state";
import type { EmbeddingIndexStatus } from "./embedding_index";
import { getPackageIndex, packageIndexOf } from "../model/package_entities";
import type { RetrievalRegistry } from "../registry";

/**
 * The search index state for one package: the build state of the find, list,
 * judge engine's index (see ./engine_state.ts), with how many of its
 * entity vectors are stored. `loaded` is the package (or the version of it)
 * already resolved; without it, the served package's.
 *
 * It says what a `get_context` search would do now:
 * - `lexical` with no embedding provider; `lexical` with
 *   `reason: "credential-withheld"` while the embedding credential file says
 *   there is no key for now;
 * - `error` while that file is missing, unreadable or holds no key;
 * - `indexing`, with the rebuild's progress, while an index built without a
 *   key is built again with one (it answers lexically meanwhile);
 * - `lexical` with `reason: "cooldown"` and `lastError.retryAt` while such an
 *   index waits to retry a rebuild that failed (it answers lexically then too).
 *
 * With `catalog`, a read also starts the rebuild of an index built without a
 * key that the file holds now, as a search would ({@link kickPerSourceBuild}).
 */
export async function getPackageEmbeddingStatus(
   registry: RetrievalRegistry,
   environmentStore: PackageLookup & Partial<EnvironmentPeek>,
   environmentName: string,
   packageName: string,
   loaded?: Package,
   catalog?: CatalogDatabase,
): Promise<EmbeddingIndexStatus> {
   const empty = {
      embeddedRows: 0,
      totalRows: 0,
      totalEntities: 0,
      embeddedEntities: 0,
   };
   if (!embeddingConfigured()) return { status: "lexical", ...empty };
   let provider: EmbeddingModel | null;
   try {
      provider = getEmbeddingProvider();
   } catch (error) {
      return {
         status: "error",
         lastError: {
            message: error instanceof Error ? error.message : String(error),
         },
         ...empty,
      };
   }
   if (!provider) return { status: "lexical", ...empty };
   const pkgIndex = loaded
      ? await packageIndexOf(registry.packageIndexes, loaded, packageName)
      : await getPackageIndex(
           registry.packageIndexes,
           environmentStore,
           environmentName,
           packageName,
        );
   // Before the credential answers below, so a key that arrived starts its
   // rebuild whatever the embedding file says. Only the served package's
   // ready index is kicked: a pinned version nobody serves would have its
   // state dropped by the build, and a package with no state has a build
   // its load already queued.
   // Only for a key that arrived: a rebuild for unread values is left to a
   // search, as it was before credential files, so polling the status never
   // starts warehouse reads.
   const before = perSourceStateOf(registry, pkgIndex.pkg);
   if (
      catalog &&
      before?.status === "ready" &&
      keyArrived(registry, before) &&
      stillServed({
         environmentStore,
         environmentName,
         packageName,
         pkg: pkgIndex.pkg,
      })
   ) {
      kickPerSourceBuild({
         registry,
         environmentStore,
         catalog,
         environmentName,
         packageName,
         pkg: pkgIndex.pkg,
      });
   }
   const credential = embeddingCredential();
   if (credential?.state === "none") {
      return {
         status: "error",
         lastError: {
            message: new NoCredentialError("embedding", credential).message,
         },
         ...empty,
      };
   }
   // Lexical only from a ready index, as a search answers; a build still
   // running, or one that failed, is reported as the build below.
   if (
      credential?.state === "withheld" &&
      perSourceStateOf(registry, pkgIndex.pkg)?.status === "ready"
   ) {
      return { status: "lexical", reason: "credential-withheld", ...empty };
   }
   const perSource = perSourceStatusOf(registry, pkgIndex.pkg);
   const lastSyncedAt = perSourceLastSyncedAtOf(registry, pkgIndex.pkg);
   const state = perSourceStateOf(registry, pkgIndex.pkg);
   // An index built without a key, and the file holds one now: it serves
   // lexically until the rebuild lands.
   if (
      credential?.state === "live" &&
      state?.status === "ready" &&
      state.index.provider === null
   ) {
      if (state.rebuilding) {
         return {
            status: "indexing",
            ...(state.rebuildProgress ?? empty),
            perSource,
         };
      }
      // A failed rebuild waits out its cool-down while the old index
      // answers lexically, as a search says.
      if (state.rebuildError !== undefined) {
         return {
            status: "lexical",
            reason: "cooldown",
            lastError: {
               message: state.rebuildError,
               ...(state.rebuildAt !== undefined
                  ? { retryAt: new Date(state.rebuildAt).toISOString() }
                  : {}),
            },
            ...empty,
            perSource,
         };
      }
      // Not started yet: a read without `catalog` does not start it.
      return { status: "indexing", ...empty, perSource };
   }
   return {
      status: perSource.status as EmbeddingIndexStatus["status"],
      ...perSourceVectorProgressOf(registry, pkgIndex.pkg),
      ...(lastSyncedAt ? { lastSyncedAt } : {}),
      perSource,
   };
}

/**
 * Start the search index build for a package that has just loaded, so the
 * index is ready before the first question, and build its values again
 * whenever a run binds new data an `#(index)` dimension reads (a new
 * extract generation, a rebuilt stored table), which is not a load. Only
 * starts the build; see {@link kickPerSourceBuild} and
 * {@link refreshValuesAfterBind}. Wired to the environment store's
 * package-loaded hook at server start.
 */
export function startPackageEmbeddingSync(
   registry: RetrievalRegistry,
   environmentStore: PackageLookup & Partial<EnvironmentPeek>,
   catalog: CatalogDatabase,
   environmentName: string,
   pkg: Package,
): void {
   const args = {
      registry,
      environmentStore,
      catalog,
      environmentName,
      packageName: pkg.getPackageName(),
      pkg,
   };
   kickPerSourceBuild(args);
   // Once per Package: a reload is a new one, and its old one is dropped.
   const mz = pkg.materialization?.();
   if (mz && !registry.bindWatched.has(pkg)) {
      registry.bindWatched.add(pkg);
      mz.onBoundDataChanged((changed) =>
         refreshValuesAfterBind(args, (fields) =>
            mz.boundDataReachesIndex(changed, fields),
         ),
      );
   }
}
