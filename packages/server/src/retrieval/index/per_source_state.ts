// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's search index build state (engine_state.ts). Its own module so
 * the RetrievalRegistry, which holds one per Package, names the type without
 * importing the module that reads the registry.
 */

import type { PerSourceIndex } from "./index_build";
import type { VectorProgress } from "./vectors";

/** Which credential files had no key when a package's index was built. */
export interface CredentialLack {
   embedding: boolean;
   llm: boolean;
}

export type PerSourceState =
   | {
        status: "building";
        startedAt: number;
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
        index: PerSourceIndex;
        /** When this index's vectors were last written; unset when it has none. */
        lastSyncedAt?: number;
        /**
         * Set when value reads failed, or a rebuild failed: when to build
         * again. The index serves until then.
         */
        rebuildAt?: number;
        /**
         * When the earliest read of a live-source `#(index)` dimension comes
         * due (value_refresh.ts): a request after it rebuilds the index
         * behind this one, re-reading only the dimensions due.
         */
        valuesDueAt?: number;
        /** See PerSourceIndex.keyphrasesDueAt: a request after it rebuilds. */
        keyphrasesDueAt?: number;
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
         * which. A request or status read that finds that key in the file
         * now builds again (engine_state.ts keyArrived).
         */
        lacked?: CredentialLack;
        /**
         * Set with `rebuildError` when the failed rebuild ran while a
         * credential file held no key: which. That key arriving starts the
         * rebuild without waiting out the cool-down.
         */
        failedWithout?: CredentialLack;
     }
   | { status: "error"; message: string; failedAt: number };
