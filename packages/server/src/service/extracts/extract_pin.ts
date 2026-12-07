// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The extract generations a query pinned (`Snapshot.extracts`), held for the
 * query's own async work: every statement it runs reads them, so a bind
 * during the query does not move it to another generation.
 *
 * The store follows async work started inside the query, so work that
 * outlives it (a rebind the query's failed read starts, a timer a commit
 * arms) is started {@link outsideQueryPin}: it reads the generations bound
 * when it runs, never the query's.
 */

import { AsyncLocalStorage } from "async_hooks";
import type { ManifestEntry } from "../materialization/domain/types";

const pinnedExtracts = new AsyncLocalStorage<readonly ManifestEntry[]>();

/**
 * Run `fn` (a query, from its pin on) reading `entries`, the extract
 * generations its snapshot holds, for every statement. With none (a
 * snapshot that holds no extract entries), each statement reads the
 * generations bound.
 */
export function withPinnedExtracts<T>(
   entries: readonly ManifestEntry[] | undefined,
   fn: () => Promise<T>,
): Promise<T> {
   return entries === undefined ? fn() : pinnedExtracts.run(entries, fn);
}

/** The extract generations the current query pinned; undefined outside one. */
export function pinnedExtractEntries(): readonly ManifestEntry[] | undefined {
   return pinnedExtracts.getStore();
}

/**
 * Run `fn` with no query's pin: for work that may start inside a query and
 * outlive it (a fire-and-forget task, a timer's callback), so it and
 * everything it starts read the generations bound when they run.
 */
export function outsideQueryPin<T>(fn: () => T): T {
   return pinnedExtracts.exit(fn);
}
