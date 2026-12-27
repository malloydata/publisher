// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Environment } from "../service/environment/environment";
import { peekVersionSlot } from "./version_slot_state";

/** Wait until no check of `packageName`@`versionId`'s inputs runs. */
export async function inputChecksSettled(
   env: Environment,
   packageName: string,
   versionId: string,
): Promise<void> {
   for (;;) {
      const running = peekVersionSlot(env, packageName, versionId)?.inputs
         .recheck?.running;
      if (!running) return;
      // A check that failed is the spec's to see on the copy it left.
      await running.catch(() => {});
   }
}
