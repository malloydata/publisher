// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a database is asked about to learn how a source compares its strings, so a
 * comparison is answered from a stored table only where both compare alike. It
 * follows from the model, so it is made where the model is compiled and kept in the
 * version's file: no server compiles for it while it serves.
 */

import type { ModelDef, SourceDef } from "@malloydata/malloy";
import { savedProbe } from "../../model/compile_facts";
import { tablesHeldBy } from "../../model/ir/prepared_query";
import { queryTableReads } from "../../model/ir/source_reads";
import { sourceAt } from "../../model/ir/source_root";
import { capabilitiesOf } from "../domain/dialect";
import { tellsRealColumns } from "../domain/real_tables";
import type { StringReads } from "../domain/string_reads";
import { stringLeaves } from "../reads/string_leaves";
import { probeQueries, type ProbeCompiles } from "../text/string_probes";

/** A source of a model file from which a query can reach a stored table. */
export interface ReachingSource {
   modelPath: string;
   /** Its name in that file. */
   name: string;
   source: SourceDef;
   modelDef: ModelDef;
   /** The sourceIDs of those tables. */
   reached: ReadonlySet<string>;
}

/**
 * Undefined: its dialect compares every string byte for byte, or nothing tells how
 * it does, and its database is not asked which columns are real. With neither probes nor tables, the connection's settings alone tell.
 */
export async function stringReadsOf(
   { name, source, modelDef, reached }: ReachingSource,
   compiles: ProbeCompiles,
): Promise<StringReads | undefined> {
   const { connection, dialect, sourceID } = source;
   const scope = capabilitiesOf(dialect).stringCollation;
   if (sourceID === undefined) return undefined;
   const own = { sourceID, connection, dialect, reached: [...reached].sort() };
   const held = { tables: tablesHeldBy(source, modelDef, connection) };
   if (scope === undefined || scope === "binary") {
      return tellsRealColumns(dialect) ? { ...own, ...held } : undefined;
   }
   if (scope === "instance") return { ...own, ...held };
   if (scope === "dataset") {
      const tables = queryTableReads(source, [{}]);
      if (tables) {
         const names = tables
            .filter(({ connectionName }) => connectionName === connection)
            .map(({ table }) => table);
         return { ...own, tables: [...new Set(names)].sort() };
      }
      // SQL that its author wrote reads tables that no one can name.
   }
   const leaves = stringLeaves(source);
   const asked = leaves.filter(({ selectable }) => selectable);
   const [all, ...each] =
      asked.length > 0
         ? await Promise.all(
              probeQueries(compiles, name, asked, scope === "column"),
           )
         : [];
   const probes = all
      ? [
           {
              sql: savedProbe(all[0]!.probe),
              fields: asked.map(({ path }) => path),
           },
        ]
      : each.flatMap((one, i) =>
           one?.[0]
              ? { sql: savedProbe(one[0].probe), fields: [asked[i]!.path] }
              : [],
        );
   const probed = new Set(probes.flatMap(({ fields }) => fields));
   const unprobed = leaves
      .map(({ path }) => path)
      .filter((path) => !probed.has(path));
   return {
      ...own,
      ...(scope === "column" && held),
      probes,
      ...(unprobed.length > 0 && { unprobed }),
   };
}

/** The sources of `files` that `read` says reach a table, each one once. */
export function reachingSources(
   files: readonly { modelPath: string; modelDef: ModelDef }[],
   /** By a name in a file, tables that a query on it can reach. */
   read: readonly { modelPath: string; name: string; tables: string[] }[],
): ReachingSource[] {
   const modelDefs = new Map(files.map((one) => [one.modelPath, one.modelDef]));
   const found = new Map<string, ReachingSource & { reached: Set<string> }>();
   for (const { modelPath, name, tables } of read) {
      const modelDef = modelDefs.get(modelPath);
      if (tables.length === 0 || !modelDef) continue;
      const asked = sourceAt(modelDef, name);
      if (asked?.source.sourceID === undefined) continue;
      const { sourceID } = asked.source;
      const known = found.get(sourceID);
      const one = known ?? {
         modelPath,
         ...asked,
         modelDef,
         reached: new Set(),
      };
      for (const id of tables) one.reached.add(id);
      found.set(sourceID, one);
   }
   return [...found.values()];
}
