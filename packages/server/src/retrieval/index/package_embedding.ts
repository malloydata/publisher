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
 * - `error` while that file is missing, unreadable or holds no key;
 * - `indexing`, with the rebuild's progress, while an index built without a
 *   key is built again with one (it answers lexically meanwhile);
 * - `lexical` with `reason: "cooldown"` and `lastError.retryAt` while such an
 *   index waits to retry a rebuild that failed (it answers lexically then too).
 *
 * With `catalog`, a read also starts the rebuild of an index built without a
 * key that the file holds now, as a search would ({@link kickFcjBuild}).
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
   // Only a ready index is kicked: one with no state is a version nobody
   // serves, or a package whose load already queued its build.
   if (catalog && fcjStateOf(registry, pkgIndex.pkg)?.status === "ready") {
      kickFcjBuild({
         registry,
         environmentStore,
         catalog,
         environmentName,
         packageName,
         pkg: pkgIndex.pkg,
      });
   }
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
            fcj,
         };
      }
      // Not started yet: a read without `catalog` does not start it.
      return { status: "indexing", ...empty, fcj };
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
