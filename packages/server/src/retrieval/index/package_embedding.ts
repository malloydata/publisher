// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { EmbeddingModel } from "../llm/types";
import type {
   CatalogDatabase,
   EnvironmentPeek,
   PackageLookup,
} from "../../service/environment_ports";
import { Package } from "../../service/package";
import {
   embeddingConfigured,
   embeddingCredential,
   getEmbeddingProvider,
} from "../llm/embedding_provider";
import { NoCredentialError } from "../llm/credential_file";
import {
   fcjLastSyncedAtOf,
   fcjStateOf,
   fcjStatusOf,
   fcjVectorProgressOf,
   kickFcjBuild,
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
 * - `lexical` with no embedding provider, or while the embedding credential
 *   file says there is no key for now;
 * - `error` while that file is missing, unreadable or holds no key, and while
 *   an index built without a key waits to retry a rebuild that failed;
 * - `indexing`, with the rebuild's progress, while an index built without a
 *   key is built again with one (it answers lexically meanwhile).
 */
export async function getPackageEmbeddingStatus(
   registry: RetrievalRegistry,
   environmentStore: PackageLookup,
   environmentName: string,
   packageName: string,
   loaded?: Package,
): Promise<EmbeddingIndexStatus> {
   const empty = {
      embeddedRows: 0,
      totalRows: 0,
      totalEntities: 0,
      embeddedEntities: 0,
   };
   if (!embeddingConfigured()) return { status: "lexical", ...empty };
   // Reading the file also starts the builds waiting on a key that arrived.
   const credential = embeddingCredential();
   if (credential?.state === "withheld") {
      return { status: "lexical", ...empty };
   }
   if (credential?.state === "none") {
      return {
         status: "error",
         lastError: {
            message: new NoCredentialError("embedding", credential).message,
         },
         ...empty,
      };
   }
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
   const fcj = fcjStatusOf(registry, pkgIndex.pkg);
   const lastSyncedAt = fcjLastSyncedAtOf(registry, pkgIndex.pkg);
   const state = fcjStateOf(registry, pkgIndex.pkg);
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
            fcj,
         };
      }
      return {
         status: "error",
         lastError: {
            message:
               state.rebuildError ??
               "The index was built without an embedding key and has not been built again yet.",
            ...(state.rebuildAt !== undefined
               ? { retryAt: new Date(state.rebuildAt).toISOString() }
               : {}),
         },
         ...empty,
         fcj,
      };
   }
   return {
      status: fcj.status as EmbeddingIndexStatus["status"],
      ...fcjVectorProgressOf(registry, pkgIndex.pkg),
      ...(lastSyncedAt ? { lastSyncedAt } : {}),
      fcj,
   };
}

/**
 * Start the search index build for a package that has just loaded, so the
 * index is ready before the first question. Only starts the build; see
 * {@link kickFcjBuild}. Wired to the environment store's package-loaded hook
 * at server start.
 */
export function startPackageEmbeddingSync(
   registry: RetrievalRegistry,
   environmentStore: PackageLookup & Partial<EnvironmentPeek>,
   catalog: CatalogDatabase,
   environmentName: string,
   pkg: Package,
): void {
   kickFcjBuild({
      registry,
      environmentStore,
      catalog,
      environmentName,
      packageName: pkg.getPackageName(),
      pkg,
   });
}
