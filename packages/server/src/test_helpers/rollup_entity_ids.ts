// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { isRollupOrigin } from "../service/materialization/domain/table_plans";
import type { BuildPlan } from "../service/materialization/domain/types";

/**
 * The content addresses of the rollups a package's plan synthesized, read
 * off each planned source's `origin`, as the facade reads them.
 */
export function rollupEntityIds(pkg: {
   getBuildPlan(): BuildPlan | null;
}): Set<string> {
   const ids = new Set<string>();
   for (const source of Object.values(pkg.getBuildPlan()?.sources ?? {})) {
      if (isRollupOrigin(source.origin) && source.sourceEntityId) {
         ids.add(source.sourceEntityId);
      }
   }
   return ids;
}
