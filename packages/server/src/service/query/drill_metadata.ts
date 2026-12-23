// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { API, type ModelDef, type Result } from "@malloydata/malloy";
import type * as Malloy from "@malloydata/malloy-interfaces";
import { identifier, quotedIdentifier } from "../core/malloy_text";

/**
 * Correct the drill metadata Malloy writes into a result, where as written
 * it would make a client's "rows behind this value" return the wrong rows.
 * Returns false when it could not: Malloy's internal result shape is not
 * the one read here.
 *
 * A client builds those rows as
 * `run: <source> -> { where: <each dimension's code> = <its value>; select: * }`,
 * reading each dimension's code from `drill_expression.code` and whether a
 * level can be drilled at all from `drillable`. Malloy 0.0.438 gets four of
 * those wrong, and only the server still holds what it needs to fix them:
 *
 * - The root of a pipeline of more than one stage is marked `drillable`.
 *   Its dimensions are an earlier stage's outputs, which the source cannot be
 *   filtered by. Malloy already leaves a nested pipeline unmarked; the root
 *   is unmarked the same way.
 * - A computed dimension declared in a joined source (`users.signup_year is
 *   created_at.year`) gets its declaration text as its code, which reads the
 *   root source's `created_at`. Its dotted name (`users.signup_year`) is
 *   written instead.
 * - A time truncation with no name of its own (`group_by: created_at.month`
 *   in a view or a nest) gets the bare field as its code, without the
 *   truncation and without a join path. Where the result still says which
 *   field and truncation it was, that is written; otherwise the dimension
 *   gets no code, so a client offers no rows for it rather than wrong ones.
 * - A raw column is written by its bare name, even one Malloy reads as a
 *   keyword: a column `now` gets `now`, the current time, and a column
 *   `true` gets `true`, which a client cannot tell from a constant
 *   `group_by: flag is true`. Such a name is back-quoted, here and in a
 *   truncation's path, so a bare keyword code is always a constant.
 *
 * And one that is not wrong rows but exposure (#2043): a computed dimension
 * declared in the query's own source (`has_discount is discount_code is not
 * null`) gets its declaration text as its code, so every reader of the
 * result is sent how the field is computed, private columns included, and a
 * client's rows query then fails to compile on them. Its back-quoted name is
 * written instead, which the source resolves with its own access. A field a
 * view defines itself has no name in the source, so its text stays, unless
 * it reads a `private:` or `internal:` field of the source: that text is
 * withheld and the dimension gets no code, as above.
 *
 * Remove each rule once a Malloy release writes the metadata this way. Each
 * rule has a spec in drill_metadata.spec.ts that runs Malloy without it and
 * fails once Malloy is fixed.
 */
function correctDrillMetadata(result: Result): boolean {
   const queryResult = result._queryResult;
   const structs = queryResult?.structs as unknown as ResultField[] | undefined;
   const root = structs?.[structs.length - 1];
   if (root === undefined) return false;
   if (root.resultMetadata?.sourceField === LAST_STAGE)
      root.resultMetadata.drillable = false;
   correctFields(
      root.fields ?? [],
      // The result's own model: the one its query compiled against, so it
      // declares a source the caller's query text declared too, and a
      // served copy's. MALLOY-GAP(unfiled): no public read of a result's
      // model or of its source's declared fields.
      sourceFieldsOf(result._modelDef, queryResult?.sourceExplore),
   );
   return true;
}

/** A field of the query's source, as much as {@link correctFields} reads. */
interface SourceField {
   name: string;
   type?: string;
   code?: string;
   accessModifier?: string;
}

/** What the query's source declares, for telling its fields from a view's. */
interface SourceFields {
   /** Each declared field by its name in the source. */
   byName: Map<string, SourceField>;
   /** The names of its `private:` and `internal:` fields. */
   hidden: string[];
}

/**
 * The fields of the source the query ran on, read from the compiled model,
 * or undefined when the model does not declare the source the result names
 * (Malloy moved its internals), which withholds every computed code.
 */
function sourceFieldsOf(
   modelDef: ModelDef | undefined,
   name: string | undefined,
): SourceFields | undefined {
   if (modelDef === undefined || name === undefined) return undefined;
   const source = modelDef.contents[name];
   if (!source || !("fields" in source) || !Array.isArray(source.fields))
      return undefined;
   const byName = new Map<string, SourceField>();
   const hidden: string[] = [];
   for (const field of source.fields) {
      // A declared field (a user type's member is not one of the source's).
      if (!("type" in field)) continue;
      const fieldName = field.as ?? field.name;
      byName.set(fieldName, {
         name: field.name,
         type: field.type,
         ...("code" in field && typeof field.code === "string"
            ? { code: field.code }
            : {}),
         ...("accessModifier" in field &&
         typeof field.accessModifier === "string"
            ? { accessModifier: field.accessModifier }
            : {}),
      });
      const access = byName.get(fieldName)?.accessModifier;
      if (access === "private" || access === "internal") hidden.push(fieldName);
   }
   return { byName, hidden };
}

/**
 * The root tag that says a result's drill metadata was corrected. A client
 * offers rows only when it is present, so a server without the correction
 * (any Publisher before it) gets no rows rather than wrong ones. It stays
 * after the rules above are removed: it then says the metadata needed no
 * correction, and a client still has to tell an older server apart.
 */
export const DRILL_METADATA_CORRECTED = "drill_metadata_corrected";

/**
 * The stable result a client receives: drill metadata corrected, then
 * wrapped, then stamped with {@link DRILL_METADATA_CORRECTED} on its root,
 * unless the correction could not run.
 */
export function wrapWithCorrectDrillMetadata(result: Result): Malloy.Result {
   const corrected = correctDrillMetadata(result);
   const wrapped = API.util.wrapResult(result);
   // Unstamped when the internals moved and nothing was corrected.
   if (!corrected) return wrapped;
   wrapped.annotations = [
      ...(wrapped.annotations ?? []),
      { value: `#(malloy) ${DRILL_METADATA_CORRECTED}\n` },
   ];
   return wrapped;
}

/** What Malloy names the final stage of a pipeline of more than one. */
export const LAST_STAGE = "~computeLastStage~";

/** A result field, as much of Malloy's internal definition as this reads. */
interface ResultField {
   name: string;
   timeframe?: string;
   fields?: ResultField[];
   resultMetadata?: {
      sourceField?: string;
      sourceExpression?: string;
      fieldKind?: string;
      drillable?: boolean;
      drillExpression?: {
         kind: string;
         truncation?: string;
         field_reference?: { name: string; path?: string[] };
      };
   };
}

function correctFields(
   fields: ResultField[],
   source: SourceFields | undefined,
): void {
   for (const field of fields) {
      if (field.fields) correctFields(field.fields, source);
      const meta = field.resultMetadata;
      if (meta?.fieldKind !== "dimension") continue;
      const code = drillCode(field, meta, source);
      // Malloy writes a code for every dimension, so to write none the
      // field is no longer reported as one. Malloy's other reader of
      // `fieldKind` (`sourceWasDimension`) only decides the code too; the
      // spec pins that the field is still a non-measure column.
      if (code === null) delete meta.fieldKind;
      else if (code !== undefined) meta.sourceExpression = code;
   }
}

/**
 * The code to write for a dimension: a string, `undefined` to keep what
 * Malloy writes, or `null` to write none.
 */
function drillCode(
   field: ResultField,
   meta: NonNullable<ResultField["resultMetadata"]>,
   source: SourceFields | undefined,
): string | null | undefined {
   const { sourceField, sourceExpression, drillExpression } = meta;
   // A field the served copy redefines over its stored column (a stored
   // timeframe truncated again, a column an older build typed cast on read:
   // `order_month is order_month__stored.month`) would name that internal
   // column, which no live compile has; the field's own name filters the
   // same rows in both, back-quoted if a keyword (`now`).
   if (
      sourceExpression &&
      sourceField &&
      !sourceField.includes(".") &&
      storedInternalName(sourceField).test(sourceExpression)
   )
      return identifier(sourceField);
   // A dotted source field is a field declared in a join. Its declaration
   // text names the join's fields, so its path is the code.
   if (sourceExpression && sourceField?.includes(".")) return sourceField;
   if (sourceExpression) {
      // A computed dimension of the query's own source: its name, not its
      // declaration, which may read a private column (#2043).
      const declared = sourceField && source?.byName.get(sourceField);
      if (
         declared &&
         declared.code === sourceExpression &&
         declared.type !== "turtle"
      )
         return quotedIdentifier(sourceField);
      // A view's own field whose text reads a field the source hides: the
      // text is not the reader's to see, and could not be run anyway. With
      // no declared fields to check against, no text is sent.
      if (source === undefined || readsAny(sourceExpression, source.hidden))
         return null;
      return undefined;
   }
   if (field.timeframe === undefined) {
      // A raw column: Malloy writes its path, or its bare name, as is.
      const path = sourceField?.includes(".")
         ? sourceField.split(".")
         : [field.name];
      return path.every((name) => identifier(name) === name)
         ? undefined
         : namePath(path);
   }
   const reference = drillExpression?.field_reference;
   if (
      drillExpression?.kind === "time_truncation" &&
      reference !== undefined &&
      drillExpression.truncation !== undefined
   )
      return `${namePath([...(reference.path ?? []), reference.name])}.${
         drillExpression.truncation
      }`;
   return null;
}

/** A field path as Malloy reads it: each name bare unless it is a keyword. */
function namePath(path: string[]): string {
   return path.map(identifier).join(".");
}

/**
 * Whether Malloy `code` names any of `names` as a field of the source: bare
 * or back-quoted, and not as the tail of a dotted path (a join's own field
 * of the same name). A string literal that spells one also counts, which
 * only withholds a code that was harmless.
 */
function readsAny(code: string, names: string[]): boolean {
   return names.some((name) => {
      const escaped = name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      return new RegExp(
         `(?<![\\w.\`])(?:${escaped}|\`${escaped}\`)(?![\\w\`])`,
      ).test(code);
   });
}

/**
 * The served copy's internal name for `field`'s stored column
 * (`<field>__stored`, or `<field>__stored_<n>` past a collision), as the
 * start of an expression, quoted or not.
 */
function storedInternalName(field: string): RegExp {
   const escaped = field.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
   return new RegExp(`^\\(?\\s*\`?${escaped}__stored(_\\d+)?\\b`);
}
