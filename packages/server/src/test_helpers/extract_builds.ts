// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { ExtractBuildOrder } from "../service/materialization/domain/extract_generation";
import type {
   ManifestEntry,
   SourceFailure,
} from "../service/materialization/domain/types";
import {
   extractBuilder,
   type ExtractBuildContext,
} from "../service/materialization/run/extract_build";

/**
 * Build each order, upstreams first, with the extract mechanism's builder
 * alone (a run walks it beside its stored tables, run_walk.ts): the
 * manifest entry of each generation written, by its plan entry's
 * `sourceEntityId`, and each failure.
 */
export async function buildExtracts(
   orders: readonly ExtractBuildOrder[],
   context: ExtractBuildContext,
): Promise<{
   entries: Record<string, ManifestEntry>;
   failures: Record<string, SourceFailure>;
}> {
   const builder = extractBuilder(orders, context);
   for (const node of builder.nodes()) await builder.build(node);
   return {
      entries: { ...builder.entries() },
      failures: { ...builder.failures() },
   };
}
