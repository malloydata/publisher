// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Environment } from "../service/environment/environment";
import { peekVersionSlot } from "./version_slot_state";

/**
 * Wait until no check of `packageName`@`versionId`'s inputs waits or runs:
 * the background check its load, its bind or a connection edit started has
 * installed and stored what it found (docs/inputs.md, §4).
 */
export async function inputChecksSettled(
   env: Environment,
   packageName: string,
   versionId: string,
): Promise<void> {
   const { checksWaiting } = env as unknown as { checksWaiting: Set<string> };
   const key = JSON.stringify([packageName, versionId]);
   for (;;) {
      const running = peekVersionSlot(env, packageName, versionId)?.inputs
         .recheck?.running;
      // A check that failed is the spec's to see on the copy it left.
      if (running) await running.catch(() => {});
      else if (checksWaiting.has(key)) await Bun.sleep(1);
      else return;
   }
}
