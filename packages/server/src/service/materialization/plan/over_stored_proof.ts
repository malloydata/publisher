// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The plan-time proof that a downstream compiled over its upstream's stored
 * table (a persisted view's or named query's build source, or a rollup)
 * builds the table the plan gives it, recorded on its table plan so a run
 * only reads the decision:
 *
 *  - over a `#@ persist` upstream, the compile keeps the upstream's own
 *    `#@ persist`, which leaves the downstream's fully inlined SQL, and so
 *    its address, unchanged: the two addresses must be equal;
 *  - over a `#(materialize)` upstream, the upstream is re-rooted on its
 *    generated build source, which moves the downstream's SQL, so its own
 *    address cannot match. The build source must instead be at the
 *    upstream's planned address (the same build source, so the same table),
 *    the downstream's SQL rendered over that table alone must read it, and
 *    its columns must be the planned downstream's, by name, type and
 *    numeric subtype.
 *
 * Each check is defensive: a compile made as planned passes them all. Each
 * guards a drift between the second compile and the plan and fails closed:
 * a view or query that fails it is refused at plan (`generated_build_failed`),
 * a rollup builds from the warehouse (build_plan.ts).
 * Addresses are compared over one connection digest for both sources, which
 * share a connection, so the comparison needs no live connection.
 */

import type { PersistSource } from "@malloydata/malloy";
import { Manifest } from "@malloydata/malloy";
import { outputColumnsOf } from "../../governance/ir/compiled_model";
import { readsTable } from "../domain/table_name";
import type { OverStoredBase } from "../domain/table_plans";
import {
   buildSQLOf,
   compilerBuildId,
   computeSourceEntityId,
   presentAs,
} from "./addressing";

/** The table name the proof renders an upstream's table under. */
const PROOF_TABLE = "publisher_over_stored_proof_table";

/** The proof's address of a source, over one digest for its connection. */
function proofAddress(s: PersistSource): string {
   return computeSourceEntityId(s, { [s.connectionName]: "proof" });
}

/** One base a `#(materialize)` variant re-roots, as the proof reads it. */
interface ResolvedBase {
   /** Its build source, presented as its planned table. */
   buildSource: PersistSource;
   address: string;
   /** The key Malloy reads its table by. */
   key: string;
}

/**
 * Each base `variant` re-roots, the first (`base`, or the planned one the
 * variant carries) and `alsoOver`, resolved; undefined when one has no
 * planned table or its build source is not at its planned address.
 */
function resolvedBases(
   variant: OverStoredBase,
   base: PersistSource | undefined,
   plannedOf: (sourceID: string) => PersistSource | undefined,
): ResolvedBase[] | undefined {
   if (!variant.baseBuildSource) return undefined;
   const first = base ?? variant.plannedBaseSource;
   if (!first) return undefined;
   const bases = [
      { buildSource: variant.baseBuildSource, planned: first },
      ...(variant.alsoOver ?? []).map((b) => ({
         buildSource: b.baseBuildSource,
         planned: b.plannedSource ?? plannedOf(b.rerootedSourceID),
      })),
   ];
   const resolved: ResolvedBase[] = [];
   for (const b of bases) {
      if (!b.planned) return undefined;
      const buildSource = presentAs(b.buildSource, {
         name: b.planned.name,
         sourceID: b.planned.sourceID,
      });
      const address = proofAddress(b.planned);
      if (proofAddress(buildSource) !== address) return undefined;
      resolved.push({
         buildSource,
         address,
         key: compilerBuildId(buildSource),
      });
   }
   return resolved;
}

/**
 * Whether `variant`, `planned` compiled over its upstreams' stored tables,
 * builds `planned`'s table. `base` is the upstream a `#(materialize)`
 * variant re-roots first (its planned table source); absent for a
 * `#@ persist`-kept upstream. Each base the variant re-roots, the first and
 * `alsoOver`, must present its build source at its planned address, and the
 * variant's SQL must read the table of every one its query uses (at least
 * one), and contain nothing of one it does not. Bases at one address are
 * one table. `plannedOf` finds the planned
 * table source of an upstream `alsoOver` names, when the variant does not
 * carry it. Never throws: a check that cannot be made is false.
 */
export function overStoredProven(
   planned: PersistSource,
   variant: OverStoredBase,
   base?: PersistSource,
   plannedOf: (sourceID: string) => PersistSource | undefined = () => undefined,
): boolean {
   try {
      // Equal addresses are equal SQL: the same table, columns and all.
      if (!variant.baseBuildSource) {
         return proofAddress(variant.source) === proofAddress(planned);
      }
      if (!sameColumns(variant.source, planned)) return false;
      const bases = resolvedBases(variant, base, plannedOf);
      if (!bases) return false;
      // One proof table per address, filed under the address and the key
      // Malloy reads it by (they differ where the address folds in a
      // `name=` or projection). Two bases at one address (`a` and `b`, both
      // `raw -> { select: k, v }`) are one stored table, as Malloy reads
      // them: one proof table each would file the second over the first's
      // key, and the query would never read the first. Two at two addresses
      // under one key cannot each be read from its own table: refused here,
      // and by the finished plan, which knows the addresses tables are
      // placed at (sameBuildStoredApart in build_plan.ts).
      const each: {
         table: string;
         address: string;
         keys: Set<string>;
         ownSQL: string;
      }[] = [];
      for (const b of bases) {
         const ownSQL = buildSQLOf(b.buildSource, new Manifest().buildManifest);
         const same = each.find((t) => t.address === b.address);
         if (same) {
            // One address is one build: their SQL agrees.
            if (same.ownSQL !== ownSQL) return false;
            same.keys.add(b.key);
            continue;
         }
         if (each.some((t) => t.keys.has(b.key))) return false;
         each.push({
            table: `${PROOF_TABLE}_${each.length}`,
            address: b.address,
            keys: new Set([b.address, b.key]),
            ownSQL,
         });
      }
      const manifestOf = (tables: typeof each) => {
         const m = new Manifest();
         for (const t of tables) {
            for (const key of t.keys) m.update(key, { tableName: t.table });
         }
         return m;
      };
      const all = manifestOf(each);
      // Every base the query uses is read from its planned table, so none is
      // recomputed from the warehouse and no two snapshots of one upstream
      // mix. A base it does not use (a join no field of the query reads)
      // leaves its SQL alone and appears nowhere in it.
      const live = buildSQLOf(variant.source, new Manifest().buildManifest);
      const sql = buildSQLOf(variant.source, all.buildManifest);
      let used = 0;
      for (const b of each) {
         const alone = buildSQLOf(
            variant.source,
            manifestOf([b]).buildManifest,
         );
         if (alone === live) {
            if (live.includes(b.ownSQL.trim())) return false;
            continue;
         }
         if (!readsTable(sql, b.table)) return false;
         used++;
      }
      return used > 0;
   } catch {
      return false;
   }
}

/**
 * Whether two sources output the same columns, by name, type and numeric
 * subtype, in order: an integer column where the plan has a float is drift.
 */
function sameColumns(a: PersistSource, b: PersistSource): boolean {
   return (
      JSON.stringify(outputColumnsOf(a)) === JSON.stringify(outputColumnsOf(b))
   );
}
