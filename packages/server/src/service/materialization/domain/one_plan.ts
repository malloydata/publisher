// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Facts about a package's one build plan (stored entries and extracts
 * together, `PackageMaterialization.getBuildPlan`). Pure.
 */

import type { components } from "../../../api";

type BuildPlan = components["schemas"]["BuildPlan"];

/**
 * Whether the one build plan `plan` holds any table the package declares: a
 * stored entry or an extract, planned, refused or omitted (by source, or
 * by a file whose sources could not be named).
 */
export function plansAnyTable(plan: BuildPlan): boolean {
   return (
      Object.keys(plan.sources).length > 0 ||
      Object.keys(plan.refusedSources ?? {}).length > 0 ||
      (plan.omittedSources?.length ?? 0) > 0 ||
      (plan.omittedFiles?.length ?? 0) > 0
   );
}
