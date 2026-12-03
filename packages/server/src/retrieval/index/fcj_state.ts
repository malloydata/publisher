// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's search index build state (engine_state.ts). Its own module so
 * the RetrievalRegistry, which holds one per Package, names the type without
 * importing the module that reads the registry.
 */

import type {
   CatalogDatabase,
   EnvironmentPeek,
   PackageLookup,
} from "../../service/environment_ports";
import type { Package } from "../../service/package";
import type { FcjIndex } from "./index_build";
import type { VectorProgress } from "./vectors";

/** Which credential files had no key when a package's index was built. */
export interface CredentialLack {
   embedding: boolean;
   llm: boolean;
   /**
    * Set when the embedding file held a key and the provider refused it: the
    * file's version then. That key is not tried again; a new version of the
    * file is what starts the next build.
    */
   refusedEmbeddingVersion?: string;
}

/**
 * A package whose index was built while a credential file held no key: its
 * build starts again when that key arrives (engine_state.ts). Holds the
 * package weakly, so a package dropped meanwhile is not kept alive.
 */
export interface AwaitingCredential {
   environmentName: string;
   packageName: string;
   pkg: WeakRef<Package>;
   environmentStore: PackageLookup & Partial<EnvironmentPeek>;
   catalog: CatalogDatabase;
   lacked: CredentialLack;
}

export type FcjState =
   | {
        status: "building";
        startedAt: number;
        /** Set once the vectors step starts. */
        progress?: VectorProgress;
        /** When a vector this build keeps was last written. */
        lastSyncedAt?: number;
     }
   | {
        status: "ready";
        index: FcjIndex;
        /** When this index's vectors were last written; unset when it has none. */
        lastSyncedAt?: number;
        /** Set when value reads failed: when to build again for them. */
        rebuildAt?: number;
        /**
         * Builds in a row that left values unread. Each doubles the wait
         * before the next ({@link valueRetryDelayMs}).
         */
        valueFailures?: number;
        /** A rebuild for failed value reads is queued; this index serves until it lands. */
        rebuilding?: boolean;
        /**
         * Set while a rebuild for a key that arrived embeds: how far it has
         * got. This index, with no vectors, serves lexically meanwhile.
         */
        rebuildProgress?: VectorProgress;
     }
   | { status: "error"; message: string; failedAt: number };
