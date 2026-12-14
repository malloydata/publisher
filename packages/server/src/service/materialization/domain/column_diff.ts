// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one walk every column comparison makes: each captured column matched
 * by name to one observed now, then judged. Its callers keep their own codes:
 * an input's binding check, a stored table's bind, an upstream moved since
 * its build, and a delta's column types against its stored table's. No I/O.
 */

/**
 * The entry of `entries` named `name`: by its exact name first, else the one
 * entry whose name matches it case-blind, when exactly one does (a catalog
 * may hold `id` and a quoted `ID` as two columns, which a fold would
 * collide). An entry `nameOf` names undefined is skipped.
 */
export function columnNamed<T>(
   entries: Iterable<T>,
   name: string,
   nameOf: (entry: T) => string | undefined = (e) =>
      (e as { name: string }).name,
): T | undefined {
   let folded: T | undefined;
   let foldedCount = 0;
   const lower = name.toLowerCase();
   for (const entry of entries) {
      const n = nameOf(entry);
      if (n === undefined) continue;
      if (n === name) return entry;
      if (n.toLowerCase() === lower) {
         folded = entry;
         foldedCount++;
      }
   }
   return foldedCount === 1 ? folded : undefined;
}

/**
 * How a captured column with no exact observed match finds one:
 *
 * - `exact`: it does not; it is gone.
 * - `observed`: by {@link columnNamed}'s case-blind fold, as a bind reads a
 *   table.
 * - `unmatched`: the same, but only when it is the one captured column
 *   without an exact match that folds to the name, and only among observed
 *   columns no captured column names exactly, as an input's binding check
 *   reads one: a column another captured column names is that column's.
 */
export type ColumnFold = "exact" | "observed" | "unmatched";

/** A captured column the walk found gone, or judged. */
export type ColumnDiffEntry<C, O, K extends string> =
   | { kind: "gone"; captured: C }
   | { kind: K; captured: C; observed: O };

/**
 * Each captured column gone from `observed` or judged by `judge`, in
 * captured order; a pair `judge` answers undefined for is left out.
 */
export function diffColumns<
   C extends { name: string },
   O extends { name: string },
   K extends string,
>(
   captured: readonly C[],
   observed: readonly O[],
   judge: (captured: C, observed: O) => K | undefined,
   fold: ColumnFold = "observed",
): ColumnDiffEntry<C, O, K>[] {
   const match = matcher(captured, observed, fold);
   return captured.flatMap((c): ColumnDiffEntry<C, O, K>[] => {
      const now = match(c.name);
      if (now === undefined) return [{ kind: "gone", captured: c }];
      const kind = judge(c, now);
      return kind === undefined ? [] : [{ kind, captured: c, observed: now }];
   });
}

/** The names of the captured columns of `diff` of kind `kind`. */
export function namesOf<K extends string>(
   diff: readonly { kind: K | "gone"; captured: { name: string } }[],
   kind: K | "gone",
): string[] {
   return diff.filter((e) => e.kind === kind).map((e) => e.captured.name);
}

function matcher<O extends { name: string }>(
   captured: readonly { name: string }[],
   observed: readonly O[],
   fold: ColumnFold,
): (name: string) => O | undefined {
   if (fold === "observed") return (name) => columnNamed(observed, name);
   // The first observed column of each name, as a scan in order finds it.
   const byName = new Map<string, O>();
   for (const o of observed) if (!byName.has(o.name)) byName.set(o.name, o);
   const exact = (name: string) => byName.get(name);
   if (fold === "exact") return exact;
   const capturedNames = new Set(captured.map((c) => c.name));
   const unmatchedFolds = new Map<string, number>();
   for (const c of captured) {
      if (byName.has(c.name)) continue;
      const k = c.name.toLowerCase();
      unmatchedFolds.set(k, (unmatchedFolds.get(k) ?? 0) + 1);
   }
   const unclaimed = observed.filter((o) => !capturedNames.has(o.name));
   return (name) =>
      exact(name) ??
      (unmatchedFolds.get(name.toLowerCase()) === 1
         ? columnNamed(unclaimed, name)
         : undefined);
}
