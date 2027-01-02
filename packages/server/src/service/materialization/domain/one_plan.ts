// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Facts about a package's one build plan (stored entries and extracts
 * together, `PackageMaterialization.getBuildPlan`). Pure.
 */

import type { components } from "../../../api";

type BuildPlan = components["schemas"]["BuildPlan"];

/**
 * Whether the one build plan `plan` lists any table the package declares: a
 * stored entry or an extract, planned, refused or omitted (by source, or
 * by a file whose sources could not be named).
 */
export function listsAnyTable(plan: BuildPlan): boolean {
   return (
      Object.keys(plan.sources).length > 0 ||
      Object.keys(plan.refusedSources ?? {}).length > 0 ||
      (plan.omittedSources?.length ?? 0) > 0 ||
      (plan.omittedFiles?.length ?? 0) > 0
   );
}

/**
 * Whether the package of the one build plan `plan` may store a table: the
 * plan lists one, or it is marked as leaving out the package's extracts
 * (`extractsUnplanned`), which is not a package without extracts.
 */
export function plansAnyTable(plan: BuildPlan): boolean {
   return listsAnyTable(plan) || plan.extractsUnplanned === true;
}
