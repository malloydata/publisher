// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { spyOn } from "bun:test";
import type { Package } from "../service/package";

/**
 * Let `pkg`'s next reloads install files changed since its load, as if its
 * load gates had passed them: for specs of what a reload's install does with
 * new text. `Package.reloadAllModels` otherwise binds over the loaded models
 * (package_rebind_gated.spec.ts).
 */
export function reloadAsGated(pkg: Package): void {
   spyOn(
      pkg as unknown as { readsGatedText(): boolean },
      "readsGatedText",
   ).mockReturnValue(true);
}
