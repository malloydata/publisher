// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Rollup time zones: whether a query that sets its own `timezone:` may be
 * read from a rollup the build evaluated in the model's zone, for the rollup
 * leg (rollup_variants.ts). Pure over the plan and the compiled IR; a decline
 * is `TIME_ZONE` ({@link LegDecline}).
 */

import { activeName } from "../../governance/ir/fields";
import type { EnforcedGates } from "../../governance/access_record";
import { LegDecline } from "../domain/leg_decline";
import type { RollupVariantPlan } from "../domain/table_plans";
import { fieldPathsIn } from "../reads/gate_paths";
import { gateIdentifiers } from "../reads/gate_reads";
import { pathGrainEntries } from "./rollup_variant_text";

/** A zoned query's decline: the rollup was built in the model's zone. */
function zonedQueryDecline(): LegDecline {
   return new LegDecline(
      "rollup_time_zone",
      "the query sets its own time zone and reads a time the rollup stored in the model's",
   );
}

/** The temporal types, the only ones a query's `timezone:` reads differently. */
const ZONED_TYPES = new Set(["date", "timestamp", "timestamptz"]);

/** Literals and calls whose value an expression takes in the zone it is evaluated in. */
const ZONED_NODES = new Set(["now", "timestampLiteral", "timestamptzLiteral"]);

/** Whether an expression holds a literal or call read in the evaluating zone (`now`, a timestamp literal). */
function hasZonedNode(e: unknown, depth = 0): boolean {
   if (depth > 64 || e === null || typeof e !== "object") return false;
   if (Array.isArray(e)) return e.some((x) => hasZonedNode(x, depth + 1));
   if (ZONED_NODES.has(String((e as { node?: unknown }).node))) return true;
   return Object.values(e).some((v) => hasZonedNode(v, depth + 1));
}

/**
 * Why a query that sets its own `timezone:` is not read from `plan`, or
 * undefined. It is the served copy's rule: what the build evaluated in
 * the model's zone must not depend on the zone, and what the query evaluates
 * itself it evaluates in its own zone over the stored values, as live does.
 *
 * - A column stored as the base has it (a `date`, a `timestamp`, anything
 *   without an expression) holds the same value in every zone, so the query
 *   may read it, truncate it or filter on it; but not a column a query base
 *   truncated (it carries a timeframe), stored in the base's zone.
 * - A computed dimension or a measure was evaluated by the build: it depends
 *   on the zone when its expression reads a time (a truncation, an
 *   extraction, a comparison), directly or through another computed field,
 *   or holds `now` or a timestamp literal.
 * - The stored partials and the base's `where:` were evaluated by the
 *   build: any time they read depends on the zone.
 * - A field reached through one of the base's joins is not proved: declined.
 *
 * - A field the entry point's gates read is checked as the build's own
 *   reads are: the gates are grafted on the variant after this check, in the
 *   query's zone, so a gate over a stored day truncated in the model's zone
 *   would admit another day's groups.
 *
 * `extra` are build-evaluated reads the caller adds (a join branch's grain).
 * Fails closed on usage that could not be read.
 */
export function zoneDecline(
   plan: RollupVariantPlan,
   struct: object | undefined,
   usage: readonly (readonly string[])[] | undefined,
   gates: EnforcedGates | undefined,
   extra: readonly (readonly string[])[] = [],
): LegDecline | undefined {
   if (usage === undefined || struct === undefined) return zonedQueryDecline();
   const def = struct as { fields?: unknown[]; filterList?: unknown[] };
   const fields = new Map(
      (def.fields ?? []).map((f) => {
         const field = f as { name?: unknown; as?: unknown };
         return [activeName(field), f as object];
      }),
   );
   type Field = {
      type?: unknown;
      e?: unknown;
      join?: unknown;
      timeframe?: unknown;
   };
   const memo = new Map<string, boolean>();
   const storedPaths = pathGrainEntries(plan);
   // A one-hop path a stored column holds, as the build read it through
   // the join: a column of the joined source stored as it has it holds the
   // same value in every zone; a truncation, a computed time, or a join
   // whose condition reads a time does not. Anything unread is zoned.
   const joinOf = (name: string) =>
      fields.get(name) as
         | (Field & { fields?: unknown[]; onExpression?: unknown })
         | undefined;
   const joinedOf = (join: { fields?: unknown[] }) =>
      new Map(
         (join.fields ?? []).map((f) => {
            const field = f as { name?: unknown; as?: unknown };
            return [activeName(field), f as Field];
         }),
      );
   const temporal = (f: Field | undefined) =>
      !f || f.join !== undefined || ZONED_TYPES.has(String(f.type));
   // Whether the condition of the join `name` reads a time, or anything it
   // cannot read: the build evaluated it in the model's zone.
   const conditionDependsOnZone = (name: string): boolean => {
      const join = joinOf(name);
      if (!join || join.join === undefined) return true;
      const joined = joinedOf(join);
      return (
         hasZonedNode(join.onExpression) ||
         fieldPathsIn(join.onExpression).some((p) =>
            p.length === 1
               ? temporal(fields.get(p[0] as string) as Field | undefined)
               : p.length !== 2 ||
                 p[0] !== name ||
                 temporal(joined.get(p[1] as string)),
         )
      );
   };
   // A one-hop path a stored column holds, as the build read it through
   // the join: a column of the joined source stored as it has it holds the
   // same value in every zone; a truncation, a computed time, or a join
   // whose condition reads a time does not. Anything unread is zoned.
   const joinedDependsOnZone = (path: readonly string[]): boolean => {
      const join = joinOf(path[0] as string);
      if (!join || conditionDependsOnZone(path[0] as string)) return true;
      const joined = joinedOf(join);
      const f = joined.get(path[1] as string);
      if (!f || f.join !== undefined) return true;
      if (f.e === undefined) {
         return f.timeframe !== undefined && ZONED_TYPES.has(String(f.type));
      }
      return (
         ZONED_TYPES.has(String(f.type)) ||
         hasZonedNode(f.e) ||
         fieldPathsIn(f.e).some(
            (p) =>
               p.length !== 1 ||
               temporal(joined.get(p[0] as string)) ||
               joined.get(p[0] as string)?.e !== undefined,
         )
      );
   };
   const pathJoins = new Set(
      [...storedPaths.keys()].map((p) => p.slice(0, p.indexOf("."))),
   );
   // A read of a stored path's join condition (`account.account_id`, which
   // a query reading the path reads through the join): judged with it.
   const conditionRead = (path: readonly string[]) =>
      path.length === 2 &&
      pathJoins.has(path[0] as string) &&
      fieldPathsIn(joinOf(path[0] as string)?.onExpression).some(
         (p) => p.join(".") === path.join("."),
      );
   const isStoredPath = (path: readonly string[]) =>
      path.length === 2 && storedPaths.has(path.join("."));
   // A field's value as the table holds it: does it depend on the zone?
   const storedDependsOnZone = (path: readonly string[]): boolean => {
      const [name] = path;
      // An empty path reads no field (`count()`).
      if (name === undefined) return false;
      if (isStoredPath(path)) return joinedDependsOnZone(path);
      if (conditionRead(path)) {
         return conditionDependsOnZone(path[0] as string);
      }
      if (path.length !== 1) return true;
      const f = fields.get(name) as Field | undefined;
      if (!f) return false;
      if (f.join !== undefined) return true;
      // A column a query base truncated (`group_by: d is t.day`) carries its
      // timeframe: a truncation stored in the base's zone.
      if (f.e === undefined) {
         return f.timeframe !== undefined && ZONED_TYPES.has(String(f.type));
      }
      const known = memo.get(name);
      if (known !== undefined) return known;
      // A cycle cannot compile; read as independent while it is walked.
      memo.set(name, false);
      const depends =
         hasZonedNode(f.e) || fieldPathsIn(f.e).some(evaluatedReadsTime);
      memo.set(name, depends);
      return depends;
   };
   // A read inside an expression the build evaluated: any time is zoned.
   const evaluatedReadsTime = (path: readonly string[]): boolean => {
      const [name] = path;
      if (name === undefined) return false;
      if (isStoredPath(path)) return joinedDependsOnZone(path);
      if (path.length !== 1) return true;
      const f = fields.get(name) as Field | undefined;
      if (!f) return false;
      if (f.e === undefined && f.join === undefined) {
         return ZONED_TYPES.has(String(f.type));
      }
      return storedDependsOnZone(path);
   };
   const stored = plan.rollupMeasures.flatMap((m) =>
      m.partials.flatMap((p) => [p.leaf.joinPath, ...p.leaf.reads]),
   );
   const where = fieldPathsIn(def.filterList);
   const gated = gateIdentifiers(
      gates ? [...gates.authorize, ...gates.accessFilter] : [],
   ).map((id) => [id]);
   return usage.some(storedDependsOnZone) ||
      extra.some(storedDependsOnZone) ||
      where.some(evaluatedReadsTime) ||
      gated.some(evaluatedReadsTime) ||
      hasZonedNode(def.filterList) ||
      stored.some((p) => p.length > 0 && evaluatedReadsTime(p))
      ? zonedQueryDecline()
      : undefined;
}
