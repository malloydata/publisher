// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Which build of a compiled model holds a source's table, for the key that Malloy gives it. */

import type { Model } from "@malloydata/malloy";
import {
   buildTargetsOf,
   declaredBuild,
   targetKeySQL,
} from "../../governance/build_statement";
import { modelDefOfModel } from "../../model/ir/compiled_model";
import { SourceMap } from "../text/source_map";

/** Throws when `model` builds no table for the source at `sourceID`. */
export async function buildThatHolds(
   runtime: Parameters<typeof buildTargetsOf>[0],
   model: Model,
   sourceID: string,
): Promise<{ connectionName: string; sql: string }> {
   const { connections } = await buildTargetsOf(runtime, model);
   const built = SourceMap.of(modelDefOfModel(model));
   const target = connections
      .flatMap(({ targets }) => targets)
      .find(({ sources }) =>
         sources.some((source) => {
            // The source that a query runs on is redeclared as another name of it.
            const def = built.node(source.sourceID)?.def as BuiltFrom;
            return [source.sourceID, def?.referenceID, def?.extends].includes(
               sourceID,
            );
         }),
      );
   if (!target) {
      throw new Error("A stored result's model does not read its table.");
   }
   return {
      connectionName: target.connectionName,
      sql: targetKeySQL(declaredBuild(target)),
   };
}

/** The sources that a source names itself after. */
type BuiltFrom = { referenceID?: string; extends?: string } | undefined;
