// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's search index build state (engine_state.ts). Its own module so
 * the RetrievalRegistry, which holds one per Package, names the type without
 * importing the module that reads the registry.
 */

import type { Package } from "../../service/package/package";
import type { FcjIndex } from "./index_build";
import type { VectorProgress } from "./vectors";

/** Which credential files had no key when a package's index was built. */
export interface CredentialLack {
   embedding: boolean;
   llm: boolean;
}

/** What a load leaves for the moment its package serves. */
export interface LoadedIndex {
   index: FcjIndex;
   lacked: CredentialLack;
   lastSyncedAt?: number;
   /** Text of the chat model's is missing, so the index is built again. */
   incomplete: boolean;
   /** Whether a bind brought new data since the load began to make it. */
   bound: { anew: boolean };
   /** Stop listening for that. The release of a package that never serves does it too. */
   unwatch?: () => void;
   /** The rows it did not want (stored_only.ts). */
   deletes: (() => Promise<unknown>)[];
}

/** Held weakly: a package that was replaced must not stay for the check. */
export interface ServedPackage {
   environmentName: string;
   packageName: string;
   pkg: WeakRef<Package>;
}

export type FcjState =
   | {
        status: "building";
        /** Unset for an index whose vectors were made at an older address. */
        startedAt?: number;
        /** Set once the vectors step starts. */
        progress?: VectorProgress;
        /** When a vector this build keeps was last written. */
        lastSyncedAt?: number;
        /**
         * A bind served new data an `#(index)` dimension reads while this
         * build ran, so the values it read may be the older ones: build again
         * behind it once it lands (engine_state.ts refreshValuesAfterBind).
         */
        rebound?: boolean;
     }
   | {
        status: "ready";
        index: FcjIndex;
        /** When this index's vectors were last written; unset when it has none. */
        lastSyncedAt?: number;
        /**
         * Set when value reads failed, or a rebuild failed: when to build
         * again. The index serves until then.
         */
        rebuildAt?: number;
        /**
         * When the earliest read of a live-source `#(index)` dimension comes
         * due (value_refresh.ts): after it, the index of a package that is
         * searched is built again behind this one, re-reading only the
         * dimensions due.
         */
        valuesDueAt?: number;
        /**
         * Builds in a row that left values unread. Each doubles the wait
         * before the next ({@link valueRetryDelayMs}).
         */
        valueFailures?: number;
        /**
         * Rebuilds in a row that failed. Each doubles the wait before the
         * next; a rebuild that lands clears it.
         */
        rebuildFailures?: number;
        /** A rebuild for failed value reads is queued; this index serves until it lands. */
        rebuilding?: boolean;
        /** See the building state's `rebound`: set on a rebuild that is running. */
        rebound?: boolean;
        /**
         * Set while a rebuild for a key that arrived embeds: how far it has
         * got. This index, with no vectors, serves lexically meanwhile.
         */
        rebuildProgress?: VectorProgress;
        /** The last rebuild's failure, while the next waits for `rebuildAt`. */
        rebuildError?: string;
        /**
         * Set when the index was built while a credential file held no key:
         * which. The check that finds that key in the file now builds again
         * (engine_state.ts rebuildDue).
         */
        lacked?: CredentialLack;
        /**
         * Set with `rebuildError`: the credentials the failed rebuild started
         * with (engine_state.ts credentialsNow). The rebuild starts without
         * waiting out the cool-down once they differ.
         */
        failedWith?: string;
     }
   | {
        status: "error";
        message: string;
        failedAt: number;
        /** The credentials the failed build started with, as above. */
        failedWith: string;
     };
