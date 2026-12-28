// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Tells a read that Publisher itself refused from one that a database did. Malloy
 * gives a failed schema read as a text alone, so a refusal is noted where it is
 * thrown, and whoever asked for the read learns of it by {@link refusedByPublisher}.
 */

import { AsyncLocalStorage } from "node:async_hooks";

const asked = new AsyncLocalStorage<{ refused: boolean }>();

/** Notes that Publisher refuses what is being read, and gives `refusal` back. */
export function ownRefusal<T>(refusal: T): T {
   const store = asked.getStore();
   if (store) store.refused = true;
   return refusal;
}

/** What `read` answers, and whether Publisher refused it, or a part of it. */
export async function refusedByPublisher<T>(
   read: () => Promise<T>,
): Promise<{ answer: T; refused: boolean }> {
   const store = { refused: false };
   const answer = await asked.run(store, read);
   return { answer, refused: store.refused };
}
