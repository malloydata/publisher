// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The name a query's run target is read under, when it is a source the model
 * names, unchanged: the view, query and rollup legs answer only such a call.
 * A source of the querying file is a bare name. Malloy inlines a source the
 * model imports, so that run target is an object: it is the named source only
 * when the model's entry under its `as` has the same `sourceID`, fields and
 * filters. An inline extension (`orders extend { … } -> …`) carries no
 * `sourceID` or changes its fields, so it is never named. `declaredName`,
 * when given, is the one name the leg accepts, so an import alias, read under
 * another name, is not named either. No I/O.
 */
export function runTargetName(
   ref: unknown,
   modelDef: { contents?: Record<string, unknown> } | undefined,
   declaredName?: string,
): string | undefined {
   if (typeof ref === "string") return ref;
   if (ref === null || typeof ref !== "object") return undefined;
   const struct = ref as {
      as?: unknown;
      sourceID?: unknown;
      fields?: unknown;
      filterList?: unknown;
   };
   if (typeof struct.as !== "string" || typeof struct.sourceID !== "string") {
      return undefined;
   }
   if (declaredName !== undefined && struct.as !== declaredName) {
      return undefined;
   }
   const named = modelDef?.contents?.[struct.as] as typeof struct | undefined;
   if (!named || named.sourceID !== struct.sourceID) return undefined;
   const same = (a: unknown, b: unknown) =>
      JSON.stringify(a ?? null) === JSON.stringify(b ?? null);
   return same(named.fields, struct.fields) &&
      same(named.filterList, struct.filterList)
      ? struct.as
      : undefined;
}
