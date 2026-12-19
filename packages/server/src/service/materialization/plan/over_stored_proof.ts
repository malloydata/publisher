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

/**
 * Whether `variant`, `planned` compiled over its upstreams' stored tables,
 * builds `planned`'s table. `base` is the upstream a `#(materialize)`
 * variant re-roots first (its planned table source); absent for a
 * `#@ persist`-kept upstream. Each base the variant re-roots, the first and
 * `alsoOver`, must present its build source at its planned address, and the
 * variant's SQL must read the table of every one its query uses (at least
 * one), and contain nothing of one it does not. `plannedOf` finds the planned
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
      const address = (s: PersistSource) =>
         computeSourceEntityId(s, { [s.connectionName]: "proof" });
      // The same table, columns and all: the same address, and, checked
      // directly rather than through it, the same compiler key and build
      // SQL. An address that hashes text, not SQL, says nothing of either.
      if (!variant.baseBuildSource) {
         return (
            address(variant.source) === address(planned) &&
            sameBuild(variant.source, planned)
         );
      }
      if (!sameColumns(variant.source, planned)) return false;
      const first = base ?? variant.plannedBaseSource;
      if (!first) return false;
      const bases = [
         { buildSource: variant.baseBuildSource, planned: first },
         ...(variant.alsoOver ?? []).map((b) => ({
            buildSource: b.baseBuildSource,
            planned: b.plannedSource ?? plannedOf(b.rerootedSourceID),
         })),
      ];
      const all = new Manifest();
      const each: { table: string; manifest: Manifest; ownSQL: string }[] = [];
      // One marker per physical table: two bases with one address (the same
      // build SQL) are one table, read once.
      const tableOfAddress = new Map<string, string>();
      const tableOfKey = new Map<string, string>();
      for (const [k, b] of bases.entries()) {
         if (!b.planned) return false;
         const buildSource = presentAs(b.buildSource, {
            name: b.planned.name,
            sourceID: b.planned.sourceID,
         });
         const baseAddress = address(b.planned);
         if (address(buildSource) !== baseAddress) return false;
         // And the same compiler key and build SQL as the planned base,
         // checked directly, not through the address.
         if (!sameBuild(buildSource, b.planned)) return false;
         const table = tableOfAddress.get(baseAddress) ?? `${PROOF_TABLE}_${k}`;
         tableOfAddress.set(baseAddress, table);
         const key = compilerBuildId(buildSource);
         // A compiler key that would have to select two physical tables
         // cannot be proven.
         if ((tableOfKey.get(key) ?? table) !== table) return false;
         tableOfKey.set(key, table);
         const manifest = new Manifest();
         for (const m of [all, manifest]) {
            m.update(baseAddress, { tableName: table });
            // Also under the compiler's own key for the base, which differs
            // from its address when the address folds in a `name=` or
            // projection.
            m.update(key, { tableName: table });
         }
         each.push({
            table,
            manifest,
            ownSQL: buildSQLOf(buildSource, new Manifest().buildManifest),
         });
      }
      // Every base the query uses is read from its planned table, so none is
      // recomputed from the warehouse and no two snapshots of one upstream
      // mix. A base it does not use (a join no field of the query reads)
      // leaves its SQL alone and appears nowhere in it.
      const live = buildSQLOf(variant.source, new Manifest().buildManifest);
      const sql = buildSQLOf(variant.source, all.buildManifest);
      let used = 0;
      for (const b of each) {
         const alone = buildSQLOf(variant.source, b.manifest.buildManifest);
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
 * Whether `a` and `b` build the same thing: the same compiler key and the
 * same build SQL, with nothing built. Never throws: a source either cannot
 * key is not the same.
 */
function sameBuild(a: PersistSource, b: PersistSource): boolean {
   try {
      const empty = () => new Manifest().buildManifest;
      return (
         compilerBuildId(a) === compilerBuildId(b) &&
         buildSQLOf(a, empty()) === buildSQLOf(b, empty())
      );
   } catch {
      return false;
   }
}

/**
 * For each of `buildSources`, whether `source`'s build SQL reads its table:
 * rendered with that build source's table alone in the manifest, under its
 * address and the key the compiler files it by (as {@link overStoredProven}
 * keys it), the SQL names the table. A build source no field of the build
 * reads (a join the query prunes) leaves the SQL as it renders with nothing
 * built, and appears nowhere in it. One whose table the render does not
 * select, while the live SQL still holds its own build SQL, is read under a
 * key the manifest missed: it counts as read, so the proof sees it and
 * refuses the rollup rather than build it reading that base live. Undefined
 * when a render throws.
 */
export function storedTablesRead(
   source: PersistSource,
   buildSources: readonly PersistSource[],
): boolean[] | undefined {
   try {
      const empty = new Manifest().buildManifest;
      const live = buildSQLOf(source, empty);
      return buildSources.map((buildSource, k) => {
         const table = `${PROOF_TABLE}_${k}`;
         const manifest = new Manifest();
         manifest.update(
            computeSourceEntityId(buildSource, {
               [buildSource.connectionName]: "proof",
            }),
            { tableName: table },
         );
         manifest.update(compilerBuildId(buildSource), { tableName: table });
         const sql = buildSQLOf(source, manifest.buildManifest);
         if (sql === live) {
            return live.includes(buildSQLOf(buildSource, empty).trim());
         }
         return readsTable(sql, table);
      });
   } catch {
      return undefined;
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
