// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Served copy pair tables: a parent re-rooted on a stored table that holds
 * its join's rows beside its own, for the served copy (served_copy_serve.ts).
 * Which pairs a query reads and the checks it must pass before one answers,
 * and the re-root text that reads the joined source through the pair's
 * record.
 */

import type { CompileFacts } from "../../model/compile_facts";
import { activeName } from "../../model/ir/fields";
import {
   buildRowLevelProbe,
   gateFilterText,
   liftProbeFilterCondition,
} from "../../governance/authorize";
import type { FieldClassification } from "../../governance/classification";
import { collectEntryPointGates } from "../../governance/gate_classification";
import { hiddenAccess, holdsZonedQuery } from "../../model/ir/compiled_model";
import { cutZonesOf, oneZone } from "./cut_zones";
import {
   flatPairQueryVerdict,
   pairConditionReads,
   pairMeasureLevels,
   pairMeasurePresence,
   pairQueryReadLevel,
   type FlatPair,
} from "../../model/ir/pair_flat_query";
import { resolveStructRefSource } from "../../model/ir/prepared_query";
import type { MaterializePair, MaterializePlan } from "../domain/table_plans";
import type { BigIntegerRead } from "../stored_column_types";
import { fieldNotes } from "../text/field_notes";
import { SourceMap } from "../text/source_map";
import type {
   JoinedTruncations,
   JoinedColumn,
   PairBlockReroot,
   PairHopColumns,
   PairMeasure,
   PairReroot,
   ServedColumn,
} from "./served_copy";
import {
   driftsFromLive,
   joinedColumnNotes,
   liveTypesAsNative,
} from "./served_copy_columns";
import type { AnswerAttempt, Compiled } from "./served_copy_types";

/** The caller's detail for a query that reads two blocks of a pair table, or one it cannot place. */
const PAIR_BLOCKS_DETAIL =
   "The table stores more than one inlined join_many, one block of rows each, and the query reads more than one of them (live aggregates each by its own key over their cross product, which no block holds), so it is answered without this table.";

/**
 * A table of several inlined paths is read one block at a time: the
 * block of the one path the query reads, from that block's copy. A
 * query that reads two paths is answered live: live aggregates each of
 * the two joins by its own key over their cross product, which no
 * block holds.
 * Returns the block the query reads when it is not this copy's lane: the
 * query is answered from that block's copy.
 */
export async function pairBlockLane(
   attempt: AnswerAttempt,
   pairsRead: readonly NonNullable<Compiled["pairs"]>[number][],
): Promise<number | undefined> {
   const { compiled, decline, prepared } = attempt;
   const multi = pairsRead.find((p) => p.blocks);
   if (multi?.blocks && pairsRead.length === 1) {
      const { structRef, query } = await prepared();
      const struct = resolveStructRefSource<{
         fields?: unknown;
         filterList?: unknown;
      }>(structRef, compiled.modelDef as never);
      const levels = multi.blocks.map((b) =>
         pairQueryReadLevel(query, struct, b),
      );
      if (levels.some((l) => l === undefined)) {
         decline(
            "the query could not be read to tell which inlined join_many it reads",
            "served_copy_pair_shape",
            PAIR_BLOCKS_DETAIL,
         );
      }
      const read = levels.flatMap((l, i) => ((l ?? 0) > 0 ? [i] : []));
      if (read.length > 1) {
         decline(
            "the query reads more than one inlined join_many of a pair table",
            "served_copy_pair_shape",
            PAIR_BLOCKS_DETAIL,
         );
      }
      if (read.length === 1 && read[0] !== compiled.lane) {
         return read[0];
      }
   }
   return undefined;
}

/** The queried source's struct, and the sourceIDs on its chain. */
async function queriedChain(attempt: AnswerAttempt): Promise<{
   struct: { fields?: unknown; filterList?: unknown } | undefined;
   chain: readonly string[];
}> {
   const { compiled, prepared } = attempt;
   const { structRef } = await prepared();
   const struct = resolveStructRefSource<{
      fields?: unknown;
      filterList?: unknown;
   }>(structRef, compiled.modelDef as never);
   const chain = struct
      ? SourceMap.of(compiled.modelDef).chainOf(struct as never)
      : [];
   return { struct, chain };
}

/**
 * The pair tables a query reads, one entry per table. Sources whose build SQL
 * is identical (differing only in gates or `name=`) share one database table
 * at their one content address, so each is a pair at that one path. Read
 * once, that table is read as the queried source's own when the queried
 * source is one of them, as on `storage=`, where each source has a table of
 * its own. Read more than once, or by a source that is none of them, every
 * sharer is kept, and {@link checkPairTables} declines it as a read through
 * a join.
 */
export async function pairsReadPerTable(
   attempt: AnswerAttempt,
   compiledSql: Pick<CompileFacts, "tableReadCount">,
   pairsRead: NonNullable<Compiled["pairs"]>,
): Promise<NonNullable<Compiled["pairs"]>> {
   const byPath = new Map<string, NonNullable<Compiled["pairs"]>>();
   for (const p of pairsRead) {
      byPath.set(p.tablePath, [...(byPath.get(p.tablePath) ?? []), p]);
   }
   if (byPath.size === pairsRead.length) return pairsRead;
   const { chain } = await queriedChain(attempt);
   return [...byPath].flatMap(([tablePath, sharers]) => {
      const own = sharers.find((p) => chain.includes(p.sourceID));
      return sharers.length > 1 &&
         own &&
         compiledSql.tableReadCount(tablePath) === 1
         ? [own]
         : sharers;
   });
}

/**
 * A pair table (an inlined join_many) is read flat: exact only for the
 * aggregates pair_flat_query.ts proves, and only as the queried
 * source's own table, never through a join to it (its rows would fan
 * out the joining source).
 */
export async function checkPairTables(
   attempt: AnswerAttempt,
   pairsRead: readonly NonNullable<Compiled["pairs"]>[number][],
): Promise<void> {
   const { compiled, decline, prepared } = attempt;
   if (pairsRead.length > 0) {
      const { query } = await prepared();
      const { struct, chain } = await queriedChain(attempt);
      const own = pairsRead.find((p) => chain.includes(p.sourceID));
      const verdict =
         pairsRead.length > 1 || !own
            ? {
                 kind: "refused" as const,
                 reason:
                    "the query reads a pair table other than as the source it stores (through a join to it, whose rows would fan out the joining source, or from a source built on it)",
              }
            : await (async () => {
                 const gates = await pairGatesRead(compiled, struct, own.pair);
                 return gates.fansOut
                    ? {
                         kind: "refused" as const,
                         reason:
                            "a row-level gate on the queried source reads through a join that fans out the pair table's rows",
                      }
                    : flatPairQueryVerdict(
                         query,
                         struct,
                         own.pair,
                         gates.level,
                      );
              })();
      if (verdict.kind !== "served") {
         // A query that reads no child field goes to the next candidate
         // (another stored table, or live) even when the flat rows would
         // answer it exactly: they hold each parent once per child.
         if (verdict.kind === "parent_only") {
            decline(
               "the query reads nothing through the inlined join_many, so its pair table is not read for it",
               "served_copy_pair_parent_only",
               "The table stores this source once per child of its inlined join_many and the query reads no child field, so it is answered without this table, which would read every child row to count each parent once.",
            );
         } else {
            decline(
               `the pair table cannot answer this query exactly: ${verdict.reason}`,
               "served_copy_pair_shape",
               `The table stores an inlined join_many flat, which cannot answer this query exactly (${verdict.reason}), so it is answered without this table.`,
            );
         }
      }
   }
}

/**
 * What the row-level gates (`#(access_filter)`) on the queried entry point
 * read of a pair table: the deepest level of its inlined path, and whether
 * one reads through a join that fans out its rows (another join_many, or
 * another block's record). The governor grafts the gate on the served copy
 * after the router chose it, so the pair check never sees it in the query: a
 * gate that filters on a child field would drop a parent's flagged row while
 * its other rows stay, and its parent measures would undercount; one that
 * reads another join_many joins it into every pair row, which no aggregate
 * over the flat rows survives. Each gate is compiled as the governor's own
 * probe and read from its IR; one that does not compile or cannot be read
 * counts as reading through such a join.
 */
async function pairGatesRead(
   compiled: Compiled,
   struct: unknown,
   pair: FlatPair,
): Promise<{ level: number; fansOut: boolean }> {
   const gates = collectEntryPointGates(
      struct as never,
      compiled.modelDef as never,
   ).filter((g) => g.route === "access_filter");
   if (gates.length === 0) return { level: 0, fansOut: false };
   const materializer = compiled.materializer;
   const unreadable = { level: 0, fansOut: true };
   if (!materializer) return unreadable;
   const reads = async (): Promise<{ level: number; fansOut: boolean }> => {
      let level = 0;
      for (const gate of gates) {
         const target = gate.struct?.as ?? gate.struct?.name;
         if (typeof target !== "string") return unreadable;
         const filterText = gateFilterText(gate.exprs);
         try {
            const prepared = await materializer
               .loadQuery(buildRowLevelProbe(target, filterText))
               .getPreparedQuery();
            const lifted = liftProbeFilterCondition(
               prepared,
               `row-level probe for "${target}"`,
               filterText,
            );
            // The gate reads the entry point's fields, as it is grafted there.
            const source = (gate.struct ?? struct) as { fields?: unknown };
            const read = pairConditionReads(lifted, source, pair);
            if (read === undefined || read.fansOut) return unreadable;
            level = Math.max(level, read.level);
         } catch {
            return unreadable;
         }
      }
      return { level, fansOut: false };
   };
   const key = [
      pair.join,
      ...gates.map(
         (g) =>
            `${g.struct?.as ?? g.struct?.name}\u0000${g.exprs.join("\u0000")}`,
      ),
   ].join("\u0001");
   const memo = (compiled.pairGatesRead ??= new Map());
   let answer = memo.get(key);
   if (answer === undefined) {
      answer = reads();
      memo.set(key, answer);
   }
   return answer;
}

/** The query check's view of a served pair table ({@link FlatPair}). */
export function flatPairOf(pair: PairReroot): FlatPair {
   return {
      join: pair.join,
      parentRowField: pair.parentRowField,
      ...(pair.hops ? { hops: pair.hops.map((h) => h.join) } : {}),
      ...(pair.levelRows
         ? { levelRowFields: pair.levelRows.map((l) => l.field) }
         : {}),
      ...(pair.oneParentLevels
         ? { oneParentLevels: pair.oneParentLevels }
         : {}),
      // A stored computed child field need not be null on a childless
      // parent's null-extended row, so a sum of one reads that row: at the
      // leaf as above it.
      ...(pair.childStoredDimensions.length > 0
         ? {
              computedFields: pair.childStoredDimensions.map(
                 (d) => `${pair.join}.${d}`,
              ),
           }
         : {}),
      ...(pair.levelPresent?.some((p) => p !== undefined)
         ? { levelPresentFields: pair.levelPresent.map((p) => p?.field) }
         : {}),
      ...(pair.leafKeyChecked ? { leafKeyChecked: true } : {}),
      ...(pair.block
         ? { otherRecords: pair.block.others.map((o) => o.join) }
         : {}),
   };
}

/** Each block's path of a multi-path pair table, by block number. */
export function blockPaths(
   plan: MaterializePlan | undefined,
): { join: string; hops?: string[] }[] {
   return (plan?.pairBlocks?.blocks ?? []).map((b) => ({
      join: b.join,
      ...(b.hops ? { hops: b.hops.map((h) => h.join) } : {}),
   }));
}

/**
 * How the served copy reads one pair table, from its plan, the stored
 * schema, the author's compiled source (`sourceFields`) and the joined
 * sources': each stored child column renamed internally under a name no
 * field of the model has (`taken`), and each measure over one level above the
 * leaf re-declared over that level's rows. `lane` picks the block a table of
 * several inlined paths is read for (its first, otherwise). Undefined when
 * the table does not store what the plan says (a column missing).
 * `leafKeyChecked` says whether the table's contract records the leaf's key
 * unique and never null, for the leaf source's sourceID.
 */
export function pairRerootOf(
   plan: MaterializePlan,
   pair: MaterializePair,
   sourceFields: readonly unknown[],
   stored: ReadonlyMap<string, string>,
   map: SourceMap,
   taken: readonly string[],
   lineage: ReadonlyMap<string, FieldClassification>,
   lane = 0,
   bigRead: (
      field: unknown,
      column: { name: string; type: string },
   ) => BigIntegerRead | undefined = () => undefined,
   leafKeyChecked: (sourceID: string) => boolean = () => false,
   /** Keep the child truncations cut in a zone, for the read checks. */
   keepsZoned = false,
): PairReroot | undefined {
   const blocks = plan.pairBlocks;
   const block = blocks
      ? blocks.blocks[Math.min(Math.max(0, lane), blocks.blocks.length - 1)]
      : pair;
   const parentRow = stored.get(block.parentRowColumn);
   if (!parentRow) return undefined;
   const used = new Set(taken);
   const fresh = (base: string) => {
      let name = `${base}__pair`;
      for (let n = 2; used.has(name); n++) name = `${base}__pair_${n}`;
      used.add(name);
      return name;
   };
   const records = pairRecordsOf(
      plan,
      block,
      sourceFields,
      stored,
      map,
      lineage,
      bigRead,
      fresh,
      keepsZoned,
   );
   if (!records) return undefined;
   const { own, others, childStoredDimensions, annotatedFields } = records;
   const { leftOut, zoned } = records;
   const parentRowField = fresh(block.parentRowColumn);
   const levelRows: { column: ServedColumn; field: string }[] = [];
   for (const hop of block.hops ?? []) {
      const type = stored.get(hop.rowColumn);
      if (type === undefined) return undefined;
      levelRows.push({
         column: { name: hop.rowColumn, type },
         field: fresh(hop.rowColumn),
      });
   }
   let blockReroot: PairBlockReroot | undefined;
   if (blocks) {
      const type = stored.get(blocks.laneColumn);
      if (type === undefined) return undefined;
      blockReroot = {
         lane: blocks.blocks.indexOf(block),
         laneColumn: { name: blocks.laneColumn, type },
         laneField: fresh(blocks.laneColumn),
         others,
      };
   }
   // Each level of the path has a row where its primary key, read through
   // the record, is not null: the test Malloy makes of a joined source's own
   // rows (Malloy 0.0.438 on). Declared only where the build checked
   // that key unique and never null, so the test fails on a childless row's
   // null-extended row alone: a level above the leaf on every build (its
   // check fails the build), the leaf only where its recorded check passed.
   const path = {
      join: block.join,
      hops: (block.hops ?? []).map((h) => h.join),
   };
   const leaf = 1 + path.hops.length;
   const levelKeys = [
      { key: block.childKey, sourceID: block.childSourceID },
      ...(block.hops ?? []).map((h) => ({ key: h.key, sourceID: h.sourceID })),
   ];
   const leafChecked = leafKeyChecked(levelKeys[leaf - 1].sourceID);
   const levelPresent: ({ field: string; keyPath: string[] } | undefined)[] =
      levelKeys.map(({ key }, i) => {
         const level = i + 1;
         const columns =
            level === 1 ? own.childColumns : (own.hops ?? [])[i - 1]?.columns;
         if (!columns?.some((c) => c.name === key)) return undefined;
         if (level === leaf && !leafChecked) return undefined;
         const names = [path.join, ...path.hops.slice(0, i)];
         return {
            field: fresh(`__${names.join("__")}__present`),
            keyPath: [...names, key],
         };
      });
   const parentMeasures = pairParentMeasures(
      sourceFields,
      path,
      block,
      childStoredDimensions,
      levelPresent,
      leaf,
      fresh,
   );
   // Only a level a re-declared measure reads its presence field at
   // declares one: no query can name it.
   const presentUsed = levelPresent.map((p, i) =>
      parentMeasures.some((m) => m.present && m.level === i + 1)
         ? p
         : undefined,
   );
   return {
      join: block.join,
      parentRowColumn: { name: block.parentRowColumn, type: parentRow },
      parentRowField,
      childColumns: own.childColumns,
      annotatedFields,
      parentMeasures,
      ...(leftOut.length > 0 ? { leftOut } : {}),
      ...(zoned.length > 0 ? { joinedTruncations: zoned } : {}),
      childStoredDimensions,
      ...(own.hops ? { hops: own.hops } : {}),
      ...(levelRows.length > 0 ? { levelRows } : {}),
      ...(block.oneParentLevels && block.oneParentLevels.length > 0
         ? { oneParentLevels: block.oneParentLevels }
         : {}),
      ...(presentUsed.some((p) => p !== undefined)
         ? { levelPresent: presentUsed }
         : {}),
      ...(leafChecked ? { leafKeyChecked: true as const } : {}),
      ...(blockReroot ? { block: blockReroot } : {}),
      ...(own.access ? { access: own.access } : {}),
   };
}

/**
 * The records of one pair table's blocks: `block`'s own, and the other
 * blocks' of a table of several inlined paths, each with its stored child
 * columns renamed internally (`fresh`), with the block's child fields that
 * carry annotations and its stored computed dimensions. Undefined when the
 * table does not store a column the plan names, or a child column has no
 * faithful read.
 */
function pairRecordsOf(
   plan: MaterializePlan,
   block: MaterializePair,
   sourceFields: readonly unknown[],
   stored: ReadonlyMap<string, string>,
   map: SourceMap,
   lineage: ReadonlyMap<string, FieldClassification>,
   bigRead: (
      field: unknown,
      column: { name: string; type: string },
   ) => BigIntegerRead | undefined,
   fresh: (base: string) => string,
   keepsZoned: boolean,
) {
   const blocks = plan.pairBlocks;
   const zoned: JoinedTruncations[] = [];
   const childStoredDimensions: string[] = [];
   const annotatedFields: string[] = [];
   const leftOut: string[] = [];
   let missing = false;
   // The stored fields of the joined source at one point of a path: `names`
   // from the source down to it, `sourceID` its declaration.
   const levelColumns = (
      names: readonly string[],
      sourceID: string,
      own: boolean,
   ): (JoinedColumn & { internalName: string })[] => {
      const fieldsOf = new Map(
         (
            ((map.node(sourceID)?.def as { fields?: unknown[] })?.fields ??
               []) as {
               name?: unknown;
               as?: unknown;
               e?: unknown;
               timeframe?: unknown;
            }[]
         ).map((f) => [activeName(f), f] as const),
      );
      const at = names.join(".");
      const out: (JoinedColumn & { internalName: string })[] = [];
      for (const c of plan.columns) {
         if (c.join === undefined || (c.path ?? [c.join]).join(".") !== at) {
            continue;
         }
         const type = stored.get(c.column);
         if (type === undefined) {
            missing = true;
            continue;
         }
         const field = fieldsOf.get(c.dimension);
         // A big-integer child field is read through its native type in the
         // record; one no cast reads exactly leaves
         // the table to its fallback.
         const big = bigRead(field, { name: c.column, type });
         // So does one live types as a warehouse-native type, which no
         // stored declaration reads back as.
         // So does one stored as another type than live's.
         if (
            (big && !big.castTo) ||
            liveTypesAsNative(field) ||
            driftsFromLive(type, field)
         ) {
            missing = true;
            continue;
         }
         // Cut in the joined source's own query: read only in that zone, or
         // left out (`inlinedJoinsOf`).
         if (typeof field?.timeframe === "string" && type !== "date") {
            const def = map.node(sourceID)?.def;
            const cutIn = keepsZoned ? cutZonesOf(def, [c.dimension]) : [];
            if (cutIn.length > 0) {
               zoned.push({ names: [c.dimension], cutIn: oneZone(cutIn) });
            } else if (!keepsZoned && holdsZonedQuery(def)) {
               leftOut.push(c.dimension);
               continue;
            }
         }
         const { notes, annotated } = joinedColumnNotes(
            field,
            lineage.get(`${at}.${c.dimension}`),
         );
         // A field read only through another block's record never reaches a
         // result from this block, which declines any query reading it.
         if (annotated && own) {
            annotatedFields.push(
               names.length > 1
                  ? `${names.slice(1).join(".")}.${c.dimension}`
                  : c.dimension,
            );
         }
         if (own && field?.e !== undefined) {
            childStoredDimensions.push(
               `${names.slice(1).concat(c.dimension).join(".")}`,
            );
         }
         out.push({
            name: c.dimension,
            column: c.column,
            internalName: fresh(c.column),
            type,
            ...(big?.castTo ? { nativeCast: big.castTo } : {}),
            ...(notes.length > 0 ? { notes } : {}),
            ...(typeof field?.timeframe === "string"
               ? { timeframe: field.timeframe }
               : {}),
         });
      }
      return out;
   };
   // A join the author hides keeps its modifier on its record, read off the
   // author's compiled source.
   const joinAccess = (join: string) => {
      const def = (
         sourceFields as {
            name?: unknown;
            as?: unknown;
            join?: unknown;
            accessModifier?: unknown;
         }[]
      ).find((f) => f.join !== undefined && activeName(f) === join);
      return def ? hiddenAccess(def) : undefined;
   };
   const recordOf = (p: MaterializePair, own: boolean) => {
      const names = [p.join];
      const access = joinAccess(p.join);
      const childColumns = levelColumns(names, p.childSourceID, own);
      const hops: PairHopColumns[] = [];
      for (const hop of p.hops ?? []) {
         names.push(hop.join);
         hops.push({
            join: hop.join,
            columns: levelColumns(names, hop.sourceID, own),
         });
      }
      return {
         join: p.join,
         childColumns,
         ...(hops.length > 0 ? { hops } : {}),
         ...(access ? { access } : {}),
      };
   };
   const own = recordOf(block, true);
   const others = (blocks?.blocks ?? [])
      .filter((b) => b !== block)
      .map((b) => recordOf(b, false));
   if (missing) return undefined;
   return {
      own,
      others,
      childStoredDimensions,
      annotatedFields,
      leftOut,
      zoned,
   };
}

/**
 * A measure over one level is re-declared over that level's rows: above
 * the leaf under its flag, and at any level of the path under its
 * presence field where it needs one (it counts, or sums a value not null
 * on a childless row's null-extended row). One at the leaf that needs
 * none reads every row as it stands. One reading several levels, one that
 * needs a presence field it cannot have (none declared, or a `min` or
 * `max` beside the count), or anything else, is left as it is, so a query
 * that reads it is answered live (pair_flat_query.ts).
 */
function pairParentMeasures(
   sourceFields: readonly unknown[],
   path: { join: string; hops: string[] },
   block: MaterializePair,
   childStoredDimensions: readonly string[],
   levelPresent: readonly ({ field: string; keyPath: string[] } | undefined)[],
   leaf: number,
   fresh: (base: string) => string,
): PairMeasure[] {
   const levels = pairMeasureLevels(sourceFields, path);
   const presence = pairMeasurePresence(sourceFields, {
      ...path,
      computedFields: childStoredDimensions.map((d) => `${block.join}.${d}`),
   });
   const parentMeasures: PairMeasure[] = [];
   for (const f of sourceFields as {
      name?: unknown;
      as?: unknown;
      accessModifier?: unknown;
   }[]) {
      const name = activeName(f);
      const level = levels.get(name);
      if (!level || level.size !== 1) continue;
      const only = [...level][0];
      const present =
         only > 0 &&
         presence.get(name) === "needed" &&
         levelPresent[only - 1] !== undefined;
      if (only === leaf && !present) continue;
      // A private measure cannot be renamed by an extension; a public one
      // that reads it carries the flag to it.
      if (f.accessModifier === "private") continue;
      const notes = fieldNotes(f);
      parentMeasures.push({
         name,
         internalName: fresh(name),
         ...(notes.length > 0 ? { notes } : {}),
         ...(f.accessModifier === "internal"
            ? { access: "internal" as const }
            : {}),
         ...(only > 0 ? { level: only } : {}),
         ...(present ? { present: true as const } : {}),
      });
   }
   return parentMeasures;
}
