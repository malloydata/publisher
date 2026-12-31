// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The binding store a query pinned (`Pinned.store`), held for the query's
 * own async work: every statement it runs reads the extract generations its
 * snapshot holds, so a bind during the query does not move it to another
 * generation. The pin also holds the instant the query began, which an
 * extract's expiry is measured at, and its relation map, where each
 * extract's `table:` entry is decided by the query's first statement that
 * read it (the generation it reads, the last-served fallback, the expiry):
 * every later statement of the query reads the same, so an extract only
 * has to be fresh enough when the query began.
 *
 * The store follows async work started inside the query, so work that
 * outlives it (a rebind the query's failed read starts, a timer a commit
 * arms) is started {@link outsideQueryPin}: it reads the generations bound
 * when it runs, never the query's.
 */

import { AsyncLocalStorage } from "async_hooks";
import {
   extractEntriesOf,
   type Pinned,
   type RelationMap,
} from "../materialization/domain/binding";
import type { ManifestEntry } from "../materialization/domain/types";

interface ExtractPin {
   readonly entries: readonly ManifestEntry[];
   /** Whether the manifest that names them could not be read (`Snapshot.manifestUnread`). */
   readonly manifestUnread: boolean;
   /** When the query began (its pin): an extract's expiry is measured here. */
   readonly at: Date;
   /** The pin's relation map, where each extract's decision is kept. */
   readonly relations: RelationMap;
}

const pinnedExtracts = new AsyncLocalStorage<ExtractPin>();

/**
 * Run `fn` (a query, from its pin on) reading the extract generations
 * `pinned`'s snapshot holds, for every statement. With none (a snapshot
 * that holds no extract entries), each statement reads the generations
 * bound.
 */
export function withPinnedExtracts<T>(
   pinned: Pinned,
   fn: () => Promise<T>,
): Promise<T> {
   const entries = extractEntriesOf(pinned.snapshot);
   return entries === undefined
      ? fn()
      : pinnedExtracts.run(
           {
              entries,
              manifestUnread: pinned.snapshot.manifestUnread === true,
              at: pinned.asOf,
              relations: pinned.store.relations,
           },
           fn,
        );
}

/** The extract generations the current query pinned; undefined outside one. */
export function pinnedExtractEntries(): readonly ManifestEntry[] | undefined {
   return pinnedExtracts.getStore()?.entries;
}

/** Whether the current query's version has a manifest that could not be read. */
export function pinnedManifestUnread(): boolean {
   return pinnedExtracts.getStore()?.manifestUnread === true;
}

/** When the current query began (its pin); undefined outside one. */
export function pinnedExtractInstant(): Date | undefined {
   return pinnedExtracts.getStore()?.at;
}

/**
 * The current query's relation map, where a statement reads what the
 * query's first statement decided of each extract; undefined outside a
 * query's pin.
 */
export function pinnedRelations(): RelationMap | undefined {
   return pinnedExtracts.getStore()?.relations;
}

/**
 * Run `fn` with no query's pin: for work that may start inside a query and
 * outlive it (a fire-and-forget task, a timer's callback), so it and
 * everything it starts read the generations bound when they run.
 */
export function outsideQueryPin<T>(fn: () => T): T {
   return pinnedExtracts.exit(fn);
}
