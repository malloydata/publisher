// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Planning a model's `#(materialize)` sources: reading each declaration,
 * refusing what cannot be stored and served equal to live, and deciding the
 * rest's stored columns, inlined joins and pair layout, read-time terms,
 * key checks and the parent each extension table builds over. The
 * generated text is `build_file_generator.ts`'s.
 *
 * `planModelMaterialize` is read by the companion compiler
 * (`materialize_compile.ts`); the refusal findings by the build plan.
 *
 * Pure: it reads a compiled model's contents and the probe compiler's
 * answers, and returns plans and refusals.
 */

import { parseSourceID } from "../../core/source_identity";
import { storesOwnOutput } from "../domain/identity_build";
import { refusalKey, type MaterializeRefusal } from "./refusal";
import { isQueryShaped } from "../domain/query_shaped";
import { freshnessValueProblem } from "../domain/freshness";
import {
   CARRIED_KEYS,
   MATERIALIZE_ROUTE,
   PAIR_PARENT_ROW,
   PAIR_LANE_COLUMN,
   buildSourceName,
   pairKeyChecks,
   givenReadTerms,
   storedJoinCycles,
   type SourceDefLike,
   type FieldLike,
} from "./build_file_generator";
import { bareFieldPath } from "../reads/read_walk";
import {
   materializeNotes,
   placementOf,
   tableOwnerOf,
   EMPTY_STORAGE_REASON,
   type RouteTag,
} from "./declaration";
import { incrementalDeclarationRejections } from "./incremental_policy";
import { writtenIncrementalKeys } from "./incremental_declaration";
import { ENV_REFERENCE_REASON } from "./persist_annotation_validation";
import { tableNameProblem, writtenNameProblem } from "../domain/table_name";
import {
   boundInvocationReason,
   readsBoundArgument,
   unkeyableInChain,
   unboundParameterNamesOf,
   unboundParameterReason,
} from "./persist_source_fields";
import { declaredNotes } from "../../model/ir/declared_notes";
import { Annotations, type DocumentLocation } from "@malloydata/malloy";
import {
   routeOfNote,
   readRouteTag,
   routeGroup,
   writesPath,
   MATERIALIZE_INVALID_CODE,
   type AnnotationFinding,
   type PackageAnnotationFinding,
} from "../../core/annotations/annotation_reader";
import { hiddenAccess } from "../../model/ir/compiled_model";
import {
   describeKeyType,
   keyTypeProblem,
   nativeBigintCast,
   type KeySide,
   type KeyType,
} from "../../model/ir/key_type";
import {
   argumentsOtherThanDefaults,
   keyColumnsOf,
} from "../../model/ir/source_graph";
import {
   SourceMap,
   type FieldJoinReads,
   type SourceJoin,
} from "../text/source_map";
import {
   pairLeafContractKeys,
   pairLevelRowColumn,
   type MaterializeColumn,
   type LeftOutDimension,
   type CallerInput,
   type MaterializePair,
   type MaterializePairBlocks,
   type MaterializePlan,
   type InlineCollationKey,
   type InlineUniquenessCheck,
   type KeyTypeProbe,
   type ChainMode,
   type StoredParent,
   type JoinedStoredSide,
} from "../domain/table_plans";
import {
   optsOutOwn,
   readsInATimeZone,
   readsWithOtherArguments,
   UPSTREAM_TABLE_UNUSABLE_REASON,
} from "./downstream_upstreams";
import {
   currentTimeFields,
   givenReadingFields,
   withinDeclaration,
   classifyWhereTerms,
   relationReadsCurrentTime,
} from "./persist_dynamic_terms";
import {
   callerIndependent,
   type FieldDependence,
} from "../../model/probe_compiler";
import {
   declarationOf,
   givenWhereNotOwnReason,
   readTimeTermsOf,
   withDeclaration,
} from "./materialize_read_time";
import type { MalloyRange, TermUse } from "../domain/read_time_terms";
import { capabilitiesOf, describeDialects } from "../domain/dialect";
import { bigintKeySides } from "../domain/key_type_probe";
import { dialectReadsCollations } from "../domain/column_contract";
import type { RefusedReason } from "../domain/types";
import {
   PLAIN_PROPERTY,
   readQueryMetadataGroup,
} from "../domain/query_metadata_group";
import {
   rollingWindowTerms,
   leftOutTermReadElsewhere,
   leftOutWindowTerms,
} from "./rolling_window";
import { sha256Hex, short } from "../../address/digest";
import { backtickedName } from "../../core/malloy_text";

/**
 * The keys carried as a group of string properties (`freshness.window="24h"`,
 * `query_metadata.team="ops"`), as `#@ persist` reads them.
 */
const CARRIED_GROUPS = ["freshness", "query_metadata"] as const;

/** A table name `#@ persist name=` accepts (see persist_annotation_validation.ts). */
const PLAIN_TABLE_NAME = /^[A-Za-z0-9_-]+$/;

/**
 * The table name a `#(materialize)` source's build takes: the source's own
 * name when it is plain, else its plain characters (runs of the rest folded
 * to `_`) and a hash of the whole name, so a source named outside ASCII, or
 * with a space, is still built, and two names that fold alike never share a
 * table.
 */
export function materializeTableName(sourceName: string): string {
   if (PLAIN_TABLE_NAME.test(sourceName)) return sourceName;
   const folded = sourceName
      .replace(/[^A-Za-z0-9_-]+/g, "_")
      .replace(/^_+|_+$/g, "");
   // Its own preimage, kept: it names a table.
   return `${folded || "source"}_${short(sha256Hex(sourceName), 8)}`;
}

/** Keys `#(materialize)` reads for the plan itself, not the persist line. */
const PLANNED_KEYS = ["inline"] as const;

/**
 * The code of the warning on a pair table whose `refresh="incremental"` is
 * not honoured: the table is rebuilt in full on every refresh, and served.
 */
const MATERIALIZE_PAIR_FULL_REFRESH_CODE = "materialize-pair-full-refresh";
/**
 * The code of the warning on an inlined join_one whose joined source holds a
 * column live types as warehouse-native or JSON: the served copy leaves it
 * out of the join's record, so a query reading it answers live.
 */
const MATERIALIZE_INLINE_COLUMN_LIVE_CODE = "materialize-inline-column-live";
const MATERIALIZE_EXTENSION_FULL_REFRESH_CODE =
   "materialize-extension-full-refresh";
const MATERIALIZE_EXTENSION_KEEPS_MOVED_ROWS_CODE =
   "materialize-extension-keeps-moved-rows";

/**
 * Every key the generator reads, which must be the route's closed set in the
 * annotation reader (`MATERIALIZE_KEYS`); a spec holds the two equal.
 */
export const GENERATOR_KEYS: readonly string[] = [
   ...CARRIED_KEYS,
   ...CARRIED_GROUPS,
   ...PLANNED_KEYS,
];

const WATERMARK_LIST_REASON =
   "#(materialize) `watermark=` takes a list only on an incremental pair " +
   "table (an inlined join_many); name one dimension";

const MATERIALIZE_UNPARSEABLE_CODE = "materialize-unparseable";

/**
 * A `#(materialize)` source's refusal: `malformed` under `outcome.malformed`
 * (its record, when relaxed, `whenRelaxed`), or refused alone as
 * `outcome.refused`, keyed by the source.
 */
export function materializeRefusal(
   source: Pick<MaterializePlan, "sourceName" | "sourceID">,
   why: string,
   outcome:
      | { malformed: string; whenRelaxed?: RefusedReason }
      | { refused: RefusedReason },
): MaterializeRefusal {
   const key = (reason: RefusedReason) =>
      refusalKey(source.sourceID, source.sourceName, reason, "database");
   return {
      kind: "materialize",
      sourceName: source.sourceName,
      sourceID: source.sourceID,
      reason: why,
      outcome:
         "refused" in outcome
            ? { refused: key(outcome.refused) }
            : {
                 malformed: outcome.malformed,
                 ...(outcome.whenRelaxed
                    ? { whenRelaxed: key(outcome.whenRelaxed) }
                    : {}),
              },
   };
}

/** The Malloy atomic types a stored column can hold. */
const ATOMIC_TYPES = new Set([
   "string",
   "number",
   "boolean",
   "date",
   "timestamp",
   "timestamptz",
   "json",
   "sql native",
]);

/**
 * `plan`, declared with `#@ persist`: a query-shaped source stores its query's
 * output, and its `extend` block's dimensions are computed when it is read,
 * as its `#@ persist` table always held them. Its build is then the source
 * itself, at the address that table has (build_file_generator.ts). Any other
 * source, which `#@ persist` never stored, is stored as `#(materialize)`
 * stores it.
 */
function asPersistSynonym(
   plan: MaterializePlan,
   def: SourceDefLike,
): MaterializePlan {
   if (
      !isQueryShaped(def as Parameters<typeof isQueryShaped>[0]) ||
      plan.pair ||
      plan.pairBlocks ||
      (plan.inline ?? []).length > 0
   ) {
      return plan;
   }
   return {
      ...plan,
      persistSynonym: true,
      columns: plan.columns.filter((c) => !c.computed),
   };
}

/**
 * The source's own `#(materialize)` declaration, read from the notes its own
 * statement declares (not inherited: an extension of a materialized source is
 * planned only when it declares its own).
 */
function readMaterializeDeclaration(
   def: SourceDefLike,
   contents: Readonly<Record<string, unknown>> = {},
):
   | {
        tag: RouteTag;
        /** The keys it sets: a deleted key (`-storage`) is not one. */
        keys: string[];
        /** Parse errors: a declaration with any is not read at all. */
        errors: string[];
        /** A line read `@env.`, which the reader dropped. */
        readsEnv: boolean;
        /**
         * Read off its `#@ persist`, the synonym: that route's own closed
         * key set has already judged its keys (`persistAnnotationFindings`).
         */
        persistSynonym: boolean;
        /** A retired or unknown key, from the registry's key check. */
        keyFinding?: AnnotationFinding;
        /** Where its first note is written. */
        at?: DocumentLocation;
     }
   | undefined {
   const own = declaredNotes(def, contents);
   const notes = materializeNotes(def, own);
   if (notes.length === 0) return undefined;
   const { tag, log, findings } = readRouteTag(
      new Annotations({ notes } as ConstructorParameters<
         typeof Annotations
      >[0]),
      "materialize",
   );
   return {
      tag,
      keys: [...tag.entries()]
         .map(([key]) => key)
         .filter((key) => writesPath(tag, key)),
      ...(findings[0] ? { keyFinding: findings[0] } : {}),
      errors: log
         .filter((entry) => entry.severity === "error")
         .map((entry) => entry.message),
      readsEnv: log.some((entry) => entry.code === "env-reference-dropped"),
      persistSynonym: !own.some(
         (note) => routeOfNote(note.text) === MATERIALIZE_ROUTE,
      ),
      ...(notes[0]?.at ? { at: notes[0].at } : {}),
   };
}

/**
 * The declaration's `#@ persist` keys by key path, or why one cannot be
 * carried: a value of the wrong shape (an array where a string goes would
 * otherwise be dropped silently). Unknown keys are refused first, by the
 * registry's key check.
 */
export function carriedPersistKeys(
   declaration: Pick<
      NonNullable<ReturnType<typeof readMaterializeDeclaration>>,
      "tag" | "keys"
   >,
):
   | {
        persist: Record<string, string>;
        watermarks?: string[];
        mergeKeys?: string[];
     }
   | { reason: string; code?: string } {
   const persist: Record<string, string> = {};
   let watermarks: string[] | undefined;
   let mergeKeys: string[] | undefined;
   for (const key of CARRIED_KEYS) {
      if (!declaration.keys.includes(key)) continue;
      // A list of watermark fields is a pair table's (see pairIncremental);
      // the caller refuses it on any other source. `merge_key=` is a list of
      // columns, a scalar standing for one.
      const list =
         key === "watermark" || key === "merge_key"
            ? declaration.tag.array(key)
            : undefined;
      if (list !== undefined) {
         const names = list.map((i) => i.text());
         if (
            names.length === 0 ||
            names.some((n) => typeof n !== "string" || n.trim() === "")
         ) {
            return {
               reason:
                  key === "watermark"
                     ? "#(materialize) `watermark=` must be a string, or a list of " +
                       'field names such as watermark=["updated_at", "items.loaded_at"]'
                     : "#(materialize) `merge_key=` must be a column, or a list of " +
                       'columns such as merge_key=["order_id", "region"]',
            };
         }
         const unique = [...new Set((names as string[]).map((n) => n.trim()))];
         if (key === "watermark") watermarks = unique;
         else mergeKeys = unique;
         continue;
      }
      const value = declaration.tag.text(key);
      if (value === undefined) {
         return { reason: `#(materialize) \`${key}=\` must be a string` };
      }
      if (key === "merge_key") {
         if (value.trim() === "") {
            return { reason: "#(materialize) `merge_key=` must name a column" };
         }
         mergeKeys = [value.trim()];
         continue;
      }
      persist[key] = value;
   }
   for (const group of CARRIED_GROUPS) {
      if (!declaration.keys.includes(group)) continue;
      if (group === "query_metadata") {
         const read = readQueryMetadataGroup(
            routeGroup(declaration.tag, group),
         );
         if ("problem" in read) {
            return {
               reason: `#(materialize) ${read.problem}`,
               ...(read.code ? { code: read.code } : {}),
            };
         }
         for (const [property, text] of Object.entries(read.queryMetadata)) {
            persist[`query_metadata.${property}`] = text;
         }
         continue;
      }
      const written = [
         ...(routeGroup(declaration.tag, group)?.entries() ?? []),
      ];
      // A deleted property (`-freshness.window`) is not written.
      const properties = written.filter(([property]) =>
         declaration.tag.has(group, property),
      );
      if (properties.length === 0 && written.length > 0) continue;
      if (properties.length === 0) {
         return {
            reason: `#(materialize) \`${group}\` takes properties, as \`${group}.<name>="…"\``,
         };
      }
      if (group === "freshness") {
         const problem = freshnessValueProblem(
            routeGroup(declaration.tag, group)!,
         );
         if (problem !== undefined)
            return { reason: `#(materialize) ${problem}` };
      }
      for (const [property, value] of properties) {
         const text = value.text();
         if (!PLAIN_PROPERTY.test(property) || text === undefined) {
            return {
               reason: `#(materialize) \`${group}.${property}\` must be a plain name with a string value`,
            };
         }
         persist[`${group}.${property}`] = text;
      }
   }
   return {
      persist,
      ...(watermarks ? { watermarks } : {}),
      ...(mergeKeys ? { mergeKeys } : {}),
   };
}

/**
 * A compiled field's name when it is an atomic dimension a table can hold,
 * public or not (see {@link hiddenAccess}).
 */
function storableDimension(field: FieldLike): string | undefined {
   const dimension =
      typeof field.as === "string"
         ? field.as
         : typeof field.name === "string"
           ? field.name
           : undefined;
   if (dimension === undefined) return undefined;
   if (field.join !== undefined) return undefined;
   if (typeof field.type !== "string" || !ATOMIC_TYPES.has(field.type)) {
      return undefined;
   }
   if (
      field.expressionType === "aggregate" ||
      field.expressionType === "analytic" ||
      field.expressionType === "ungrouped_aggregate"
   ) {
      return undefined;
   }
   return dimension;
}

/**
 * Whether a compiled field is an array or record its table can hold as it
 * is: a persisted query's `nest:` (a repeated record), or an array or record
 * (struct) column the source reads, none computed. A declared `join_one:` or
 * `join_many:` is the joined source's type, never `array` or `record`, so it
 * is not one. A hidden one is a candidate, as a hidden dimension is, marked
 * with its `access` by {@link materializeColumns}.
 */
function storableNested(field: FieldLike): string | undefined {
   if (field.type !== "array" && field.type !== "record") return undefined;
   if (field.e !== undefined) return undefined;
   const dimension =
      typeof field.as === "string"
         ? field.as
         : typeof field.name === "string"
           ? field.name
           : undefined;
   return dimension;
}

/**
 * The stored columns of a source: its atomic dimensions, arrays and records
 * ({@link storableNested}), less any whose value reads through a join that is
 * not inlined (a reference join is read at query time, so what reads through
 * it is computed at read). A field whose join usage is unknown is stored only
 * when the source has no join.
 *
 * A private or internal dimension is a candidate too, marked with its
 * `access`: whether the build can select it is settled on the build
 * copy (`materialize_compile.ts`), which drops the ones it cannot, such as a
 * field private on a source this one extends. One with a timeframe is stored
 * too: the served copy restores its timeframe with the same `__stored`
 * redefinition a public one gets, both statements carrying the field's own
 * modifier (`served_copy.ts`).
 */
export function materializeColumns(
   def: SourceDefLike,
   options: {
      joinReads?: ReadonlyMap<string, FieldJoinReads | undefined>;
      inline?: ReadonlySet<string>;
      hasJoins?: boolean;
      /** Dimensions the build leaves out because each depends on the caller. */
      leftOut?: ReadonlySet<string>;
      /** Stored computed dimensions the probe cleared of the time zone. */
      zoneFree?: ReadonlySet<string>;
      /**
       * The table cannot hold two column names that differ only by case
       * ({@link foldsColumnCase}): a computed dimension the source's own
       * `extend` writes, named like another column but for case, is left
       * out and computed at read.
       */
      foldsCase?: boolean;
   } = {},
): MaterializeColumn[] {
   const out: MaterializeColumn[] = [];
   const perRead = currentTimeFields(def.fields);
   // A dimension that reads a given is never stored, whoever asks.
   const perCaller = givenReadingFields(def.fields);
   const writesOwn = ownDeclarationWrites(def);
   // Computed dimensions the served copy can compute at read if left out.
   const leavable = new Set<string>();
   const fieldOf = new Map<string, FieldLike>();
   for (const raw of def.fields ?? []) {
      const field = raw as FieldLike;
      const nested = storableNested(field);
      if (nested !== undefined) {
         const access = hiddenAccess(field);
         out.push({
            dimension: nested,
            column: nested,
            computed: false,
            ...(access ? { access } : {}),
         });
         continue;
      }
      const dimension = storableDimension(field);
      if (dimension === undefined) continue;
      if (perRead.has(dimension)) continue;
      if (field.e !== undefined && perCaller.has(dimension)) continue;
      if (options.leftOut?.has(dimension)) continue;
      const access = hiddenAccess(field);
      const computed = field.e !== undefined;
      if (computed && options.joinReads) {
         const reads = options.joinReads.get(dimension);
         if (reads === undefined) {
            if (options.hasJoins) continue;
         } else if (
            reads.nested ||
            [...reads.joins].some((j) => !options.inline?.has(j))
         ) {
            continue;
         }
      }
      if (computed && writesOwn(field)) leavable.add(dimension);
      fieldOf.set(dimension, field);
      out.push({
         dimension,
         column: dimension,
         computed,
         ...(computed && options.zoneFree?.has(dimension)
            ? { zoneFree: true as const }
            : {}),
         ...(access ? { access } : {}),
      });
   }
   if (!options.foldsCase) return out;
   // A table that renames the second name (DuckDB) keeps both columns, and
   // reading either reads the right values when one is only the other under
   // another case (`order_id is ORDER_ID`): stored as before, as an
   // inherited pair is ({@link caseFoldedInheritedDecline}), so a key or
   // watermark naming it still finds its column.
   if (capabilitiesOf(def.dialect).renamesCaseFoldedColumn) {
      for (const d of [...leavable]) {
         const field = fieldOf.get(d);
         const twin = out.find(
            (c) =>
               c.dimension !== d &&
               c.column.toLowerCase() === d.toLowerCase() &&
               field !== undefined &&
               (isBareReferenceTo(field, c.column) ||
                  isBareReferenceTo(fieldOf.get(c.dimension) ?? {}, d)),
         );
         if (twin) leavable.delete(d);
      }
   }
   return withoutCaseFoldedDuplicates(out, (c) => leavable.has(c.dimension));
}

/**
 * Whether the table a source builds cannot hold two column names that differ
 * only by case, as its dialect says ({@link Capabilities.caseBlindColumnNames}:
 * BigQuery refuses the second, DuckDB renames it to `name_1`, so reading
 * the name reads the other column). A Postgres or Snowflake table holds
 * both, and stores them as before.
 */
function foldsColumnCase(dialect: unknown): boolean {
   return capabilitiesOf(dialect).caseBlindColumnNames;
}

/**
 * `columns` less each one `leavable` allows whose name another column's
 * equals once case is ignored (`scientific_name is SCIENTIFIC_NAME`).
 * DuckDB and BigQuery ignore the case of a
 * column's name, so a table holding both fails its build as ambiguous or as
 * a duplicate. A column left out is computed at read, so only one the served
 * copy keeps the definition of may be: a source's own computed dimension.
 * Every other column is kept, so of two that collide and neither may be left
 * out, both are stored as before; of two leavable, the first is kept.
 */
function withoutCaseFoldedDuplicates(
   columns: MaterializeColumn[],
   leavable: (c: MaterializeColumn) => boolean,
): MaterializeColumn[] {
   const taken = new Set(
      columns.filter((c) => !leavable(c)).map((c) => c.column.toLowerCase()),
   );
   return columns.filter((c) => {
      if (!leavable(c)) return true;
      const folded = c.column.toLowerCase();
      if (taken.has(folded)) return false;
      taken.add(folded);
      return true;
   });
}

/**
 * The refusal of a source that inherits a computed dimension named like one
 * of its stored columns but for case (`scientific_name is SCIENTIFIC_NAME`
 * declared in a source it extends), where its table cannot hold both names.
 * The source's own such dimension is left out and computed at read
 * ({@link withoutCaseFoldedDuplicates}), but an inherited one is not in the
 * served copy's text, so the build would fail, or on DuckDB read the other
 * column's values. The source is answered live instead, and its warning
 * says how to rename the dimension; the rest of the package is unaffected.
 */
function caseFoldedInheritedDecline(
   def: PlannedDef,
   columns: readonly MaterializeColumn[],
   map: SourceMap,
): Declined | undefined {
   const writesOwn = ownDeclarationWrites(def);
   const fieldOf = new Map<string, FieldLike>();
   for (const raw of def.fields ?? []) {
      const field = raw as FieldLike;
      const dimension = storableDimension(field);
      if (dimension !== undefined) fieldOf.set(dimension, field);
   }
   // A table that renames the second name keeps both columns; reading
   // either name then reads one of them, which is right only when the two
   // hold the same values: one is the other under another case.
   const renames = capabilitiesOf(def.dialect).renamesCaseFoldedColumn;
   // A field private in the source this one extends is never stored: no
   // extension can select it, so its build copy drops it, and it clashes
   // with nothing in the table. One this source makes private itself
   // (`include { private: x }`) is lifted by its build copy and stored. A
   // base that does not resolve here counts as keeping it, so a clash is
   // never missed.
   const baseFields = new Map<string, FieldLike>();
   for (const raw of map.node(def.sourceID)?.base?.def?.fields ?? []) {
      const field = raw as FieldLike;
      const dimension = storableDimension(field);
      if (dimension !== undefined) baseFields.set(dimension, field);
   }
   const stored = columns.filter((c) => {
      if (c.access !== "private") return true;
      const inBase = baseFields.get(c.dimension);
      return !(inBase !== undefined && hiddenAccess(inBase) === "private");
   });
   for (const c of stored) {
      // An inlined join's columns are the joined source's, not inherited.
      if (!c.computed || c.join !== undefined) continue;
      const field = fieldOf.get(c.dimension);
      if (field === undefined || writesOwn(field)) continue;
      const folded = c.column.toLowerCase();
      const other = stored.find(
         (d) => d !== c && d.column.toLowerCase() === folded,
      );
      if (!other) continue;
      const otherField = fieldOf.get(other.dimension);
      if (
         renames &&
         (isBareReferenceTo(field, other.column) ||
            (otherField !== undefined &&
               isBareReferenceTo(otherField, c.dimension)))
      ) {
         continue;
      }
      const where = `a ${describeDialects(new Set([String(def.dialect)]))} table`;
      // `rename:` renames a column, so it is advice only when the other
      // name is one.
      const rename = other.computed
         ? ""
         : `, or, if it only renames the column, replace it there with ` +
           `\`rename: ${c.dimension} is ${other.column}\``;
      return new Declined(
         `it inherits dimension "${c.dimension}" from a source it extends, ` +
            `and its stored table would also hold ` +
            `${other.computed ? "dimension" : "column"} "${other.column}", ` +
            `a name ${where} treats as the same, so it cannot be built. ` +
            `Rename the dimension where it is declared (for example ` +
            `"${c.dimension}_value")${rename}`,
         { refused: "column_name_case_collision" },
      );
   }
   return undefined;
}

/** Whether `field` is `column` itself under another name (`x is COLUMN`). */
function isBareReferenceTo(field: FieldLike, column: string): boolean {
   return bareFieldPath(field.e)?.join(".") === column;
}

/**
 * Whether the source's own declaration writes a field, so the served copy
 * keeps its definition and can compute it at read; one a base declares is
 * not in the served copy's text.
 */
function ownDeclarationWrites(
   def: SourceDefLike,
): (field: FieldLike) => boolean {
   const declaration = declarationOf(def);
   return (field) => {
      const at = (
         field as { location?: { url?: unknown; range?: MalloyRange } }
      ).location;
      return (
         typeof at?.url === "string" &&
         at.range !== undefined &&
         withinDeclaration([{ url: at.url, range: at.range }], declaration)
      );
   };
}

/**
 * Which of a materialized source's computed dimensions depend on the caller,
 * from the probe compiler's answers (`probed`, by dimension; absent
 * when no probe ran) and the IR walks, and which stored ones the probe
 * cleared of the time zone. A caller-dependent dimension is left out when
 * the served copy keeps its definition: one the source's own declaration
 * writes. A given-reading one a base declares is a refusal: the served copy
 * could not compute it at read, so the source answers live. So is an inlined
 * join through which a given is read: its stored columns would hold one
 * caller's values. A zone-dependent one a base declares is stored as built.
 */
function callerDependentDimensions(
   def: SourceDefLike,
   probed: ReadonlyMap<string, FieldDependence> | undefined,
   inline: readonly string[] = [],
):
   | { leftOut: LeftOutDimension[]; zoneFree: Set<string> }
   | { reason: string; refusal: RefusedReason } {
   const givenIR = givenReadingFields(def.fields);
   for (const j of inline) {
      // Every level of a path (`items.options`) is stored, its rows and its
      // fields, so a given read at any level holds one caller's values.
      const levels = j
         .split(".")
         .map((_, i, all) => all.slice(0, i + 1).join("."));
      if (
         levels.some(
            (level) =>
               givenIR.has(level) ||
               [...givenIR].some((path) => path.startsWith(`${level}.`)),
         )
      ) {
         return {
            reason:
               `inline= names ${backtickedName(j)}, through which a given is read, ` +
               "so its stored columns would hold one caller's values; " +
               "reference the join instead",
            refusal: "reads_given",
         };
      }
   }
   const timeIR = currentTimeFields(def.fields);
   // The served copy keeps the field's definition only when the source's own
   // declaration writes it.
   const kept = ownDeclarationWrites(def);
   const leftOut: LeftOutDimension[] = [];
   const zoneFree = new Set<string>();
   for (const raw of def.fields ?? []) {
      const field = raw as FieldLike;
      const dimension = storableDimension(field);
      if (dimension === undefined || field.e === undefined) continue;
      const probe = probed?.get(dimension);
      const reads: CallerInput[] = [];
      if (givenIR.has(dimension) || (probe?.givens?.length ?? 0) > 0) {
         reads.push("given");
      }
      if (timeIR.has(dimension) || probe?.currentTime === true) {
         reads.push("current_time");
      }
      if (probe?.timeZone === true) reads.push("time_zone");
      const own = reads.length > 0 && kept(field);
      if (reads.includes("given") && !own) {
         return {
            reason: dimensionNotOwnReason(dimension, "a given"),
            refusal: "inherited_where_with_given",
         };
      }
      if (reads.includes("current_time") && !own) {
         return {
            reason: dimensionNotOwnReason(dimension, "the current time"),
            refusal: "current_time",
         };
      }
      const perRead =
         reads.includes("given") ||
         reads.includes("current_time") ||
         (reads.includes("time_zone") && own);
      if (perRead) {
         leftOut.push({ dimension, reads });
      } else if (reads.length === 0 && callerIndependent(probe)) {
         zoneFree.add(dimension);
      }
   }
   return { leftOut, zoneFree };
}

function dimensionNotOwnReason(
   dimension: string,
   reads: "a given" | "the current time",
): string {
   return (
      `the dimension ${backtickedName(dimension)} reads ${reads} and is not ` +
      "declared on this source, so it could not be computed over the " +
      "stored table at read; the source is answered live. To serve it " +
      `from a table, declare the ${reads === "a given" ? "given-reading" : "current-time"} ` +
      "dimension on the materialized source itself"
   );
}

function columnType(def: SourceDefLike, dimension: string): string {
   for (const raw of def.fields ?? []) {
      const field = raw as FieldLike;
      const name = typeof field.as === "string" ? field.as : field.name;
      if (name === dimension && typeof field.type === "string") {
         return field.type;
      }
   }
   return "";
}

/**
 * The columns of one inlined join's joined source: its public atomic
 * dimensions (never a hidden one) that read no join of their own (one hop),
 * each stored as `<join>__<field>`, or, for a join further down an inlined
 * path of join_manys, as `<join>__<next join>__…__<field>` (`path` names the
 * joins from the source to this one). When the join itself is private or
 * internal on the source, `access` is its modifier and each column carries
 * it: the build copy lifts the join so its build can read it, and the
 * served copy's record keeps the join's modifier, so a caller reads
 * `<join>.<field>` exactly where live lets it.
 */
function inlinedJoinColumns(
   map: SourceMap,
   join: SourceJoin,
   path: readonly string[] = [join.name],
   access?: "private" | "internal",
   foldsCase = false,
): MaterializeColumn[] {
   const joined = map.joinedReadsOf(join);
   const reads = joined.fieldJoins;
   const hasJoins = joined.joins.length > 0;
   // Computed at read, like the source's own (Rolling windows).
   const perRead = currentTimeFields(join.fields);
   const out: MaterializeColumn[] = [];
   // The joined source's computed dimensions: one left out is answered live
   // (the served copy has no join to compute it through), never wrong.
   const leavable = new Set<string>();
   for (const raw of join.fields) {
      const field = raw as FieldLike;
      const dimension = storableDimension(field);
      if (dimension === undefined) continue;
      // The joined source's exposed dimensions only: its hidden fields are
      // its own, not this source's to store.
      if (hiddenAccess(field)) continue;
      if (perRead.has(dimension)) continue;
      if (field.e !== undefined) {
         const r = reads.get(dimension);
         if (r === undefined ? hasJoins : r.joins.size > 0 || r.nested) {
            continue;
         }
         leavable.add(dimension);
      }
      out.push({
         dimension,
         column: `${path.join("__")}__${dimension}`,
         computed: true,
         join: path[0],
         ...(path.length > 1 ? { path: [...path] } : {}),
         ...(access ? { access } : {}),
      });
   }
   return foldsCase
      ? withoutCaseFoldedDuplicates(out, (c) => leavable.has(c.dimension))
      : out;
}

/** The Malloy types a pair table can store as a typed null (`null::<type>`). */
const NULLABLE_TYPES: ReadonlySet<string> = new Set([
   "string",
   "number",
   "boolean",
   "date",
   "timestamp",
   "timestamptz",
]);

/**
 * The joins an `inline=` entry names, from the source down (`"items"`, or a
 * path of join_manys, `"items.options"`), or why it cannot be inlined. The
 * first is checked as {@link inlineRefusal} checks any inlined join; each one
 * past it must be a join_many of the joined source before it, declared as a
 * source, on the source's connection, keyed on that joined source's own
 * columns. A path through a join_one is refused: live aggregates a join_many
 * past a join_one once per row of that join_many however many parents share
 * the joined row (a symmetric aggregate on its key), which no flat row
 * reproduces.
 */
function inlinedPathOf(
   entry: string,
   joins: readonly SourceJoin[],
   map: SourceMap,
   connection: unknown,
   dialect: unknown,
   own: unknown,
): { path: SourceJoin[] } | { reason: string; invalid?: true } {
   const names = entry.split(".");
   const quoted = backtickedName(entry);
   // Names no join: invalid, whatever the model is.
   if (names.some((n) => n === "") || !joins.some((j) => j.name === names[0])) {
      return {
         reason: `inline= names ${quoted}, which is not a join or a path of joins of this source`,
         invalid: true,
      };
   }
   const first = inlineRefusal(names[0], joins, map, connection, dialect, own);
   if (first) return { reason: first };
   const path = [joins.find((j) => j.name === names[0]) as SourceJoin];
   if (names.length === 1) return { path };
   const throughOne =
      `inline= names ${quoted}, a path through a join_one; only a path of ` +
      "join_manys is stored as a pair table (live counts a row past a " +
      "join_one once however many parents share it, which no stored row " +
      "reproduces), so inline the join_one alone";
   if (path[0].relationship !== "many") return { reason: throughOne };
   for (let k = 1; k < names.length; k++) {
      const prev = path[k - 1];
      const next = map
         .joinedReadsOf(prev)
         .joins.find((j) => j.name === names[k]);
      if (!next) {
         return {
            reason: `inline= names ${quoted}, and ${backtickedName(names[k])} is not a join of the source ${backtickedName(prev.name)} joins`,
            invalid: true,
         };
      }
      if (next.relationship !== "many") return { reason: throughOne };
      // A join the joined source hides is read by no source joining it, the
      // build's included, so the build's query would not compile, and with it
      // the companion every `#(materialize)` source of the model builds from.
      const hidden = prev.fields.some((raw) => {
         const f = raw as FieldLike;
         return (
            f.join !== undefined &&
            (f.as ?? f.name) === names[k] &&
            hiddenAccess(f) !== undefined
         );
      });
      if (hidden) {
         return {
            reason:
               `inline= names ${quoted}, whose ${backtickedName(names[k])} is not ` +
               `public on the source ${backtickedName(prev.name)} joins, so no ` +
               "source joining it reads through it",
         };
      }
      if (
         typeof connection === "string" &&
         next.connection !== undefined &&
         next.connection !== connection
      ) {
         return {
            reason:
               `inline= names ${quoted}, whose ${backtickedName(names[k])} reads ` +
               "another connection than the source, so one build query cannot read both",
         };
      }
      const through = next.condition
         ? [...next.condition.joins].filter((j) => j !== next.name)
         : undefined;
      if (!through || through.length > 0 || next.condition?.nested) {
         return {
            reason:
               `inline= names ${quoted}, whose ${backtickedName(names[k])} is keyed ` +
               "on another join than the one before it; inline only a path " +
               "whose every join is keyed on the joined source before it",
         };
      }
      if (!next.sourceID || !parseSourceID(next.sourceID)) {
         return {
            reason:
               `inline= names ${quoted}, whose ${backtickedName(names[k])} joins a ` +
               "source defined in place; declare it as a source so the served " +
               "copy can read it from the pair table",
         };
      }
      const bound = boundArgumentsRefusal(
         `inline= names ${quoted}, whose ${backtickedName(names[k])}`,
         next,
         map,
      );
      if (bound) return { reason: bound };
      const typed = keyTypeRefusal(entry, next, true, dialect);
      if (typed) return { reason: typed };
      path.push(next);
   }
   return { path };
}

/**
 * Why `inline=` cannot inline the join named `name` on a source, or undefined
 * when it can: a join_one or join_many on the source's own connection, its
 * condition reading no other join, joining a declared source with the
 * arguments its declaration reads ({@link boundArgumentsRefusal}); a join_one
 * keyed by one equality on a column of it (what the uniqueness check groups
 * by); any join keyed by one such equality compared in the key column's own
 * type ({@link keyTypeRefusal}). What a join_many needs beyond this is
 * {@link pairRefusal}'s.
 */
function inlineRefusal(
   name: string,
   joins: readonly SourceJoin[],
   map: SourceMap,
   connection: unknown,
   dialect: unknown,
   own: unknown,
): string | undefined {
   const join = joins.find((j) => j.name === name);
   if (!join) {
      return `inline= names \`${name}\`, which is not a join of this source`;
   }
   if (join.relationship === "cross") {
      return (
         `inline= names \`${name}\`, a join_cross: inlining a join_cross ` +
         "arrives in a later release"
      );
   }
   if (
      typeof connection === "string" &&
      join.connection !== undefined &&
      join.connection !== connection
   ) {
      return (
         `inline= names \`${name}\`, which reads another connection than the ` +
         "source, so one build query cannot read both"
      );
   }
   const through = join.condition
      ? [...join.condition.joins].filter((j) => j !== name)
      : undefined;
   if (!through || through.length > 0 || join.condition?.nested) {
      return (
         `inline= names \`${name}\`, whose condition reads ` +
         (through && through.length > 0
            ? `another join (${through.map(backtickedName).join(", ")})`
            : "another join") +
         ", so a source row could be stored once per row of that join; " +
         "inline only a join keyed on the source's own columns"
      );
   }
   if (join.relationship === "one") {
      const shape = keyShapeRefusal(name, join);
      if (shape) return shape;
   }
   if (!join.sourceID || !parseSourceID(join.sourceID)) {
      return (
         `inline= names \`${name}\`, which joins a source defined in place; ` +
         (join.relationship === "one"
            ? "declare it as a source so its uniqueness can be checked at build"
            : "declare it as a source so the served copy can read it from the pair table")
      );
   }
   const bound = boundArgumentsRefusal(
      `inline= names \`${name}\`, which`,
      join,
      map,
   );
   if (bound) return bound;
   if (join.relationship !== "one") {
      return keyTypeRefusal(name, join, false, dialect);
   }
   const typed =
      join.keyColumn !== undefined
         ? keyTypeRefusal(name, join, false, dialect)
         : compositeKeyRefusal(name, join, dialect);
   if (typed) return typed;
   return (
      unprovenGroupingRefusal(name, join, dialect) ??
      stringKeyRefusal(name, join, map, dialect, own)
   );
}

function tablePathOf(def: unknown): string | undefined {
   const d = def as { type?: unknown; tablePath?: unknown } | undefined;
   return d?.type === "table" && typeof d.tablePath === "string"
      ? d.tablePath
      : undefined;
}

/**
 * A plain column of a table: a field with no expression and no join, its
 * stored name (a rename's original).
 */
function tableColumnOf(field: unknown): string | undefined {
   const f = field as
      | { name?: unknown; e?: unknown; join?: unknown }
      | undefined;
   return f && f.e === undefined && f.join === undefined
      ? typeof f.name === "string"
         ? f.name
         : undefined
      : undefined;
}

/**
 * Each string column of an inlined join_one's key, as a build proves its two
 * sides compare under one collation (`InlineUniquenessCheck.collationKeys`),
 * or why it cannot (`unread`). Empty when no key column is a string. On a
 * dialect whose collation is read per instance (DuckDB), a key is proven by
 * the instance holding no collation, so either side may be any column, as
 * long as neither source's text writes a `COLLATE`; elsewhere (per column,
 * per dataset) both sides must be plain columns of tables, whose catalogs
 * the build reads.
 */
function stringKeyColumns(
   join: SourceJoin,
   map: SourceMap,
   own: unknown,
   dialect: unknown,
):
   | { keys: InlineCollationKey[] }
   | { unread: { column: string; why: string } } {
   if (!("components" in join.keyComponents)) return { keys: [] };
   const joinedDef = join.sourceID ? map.node(join.sourceID)?.def : undefined;
   const strings = join.keyComponents.components.filter(
      (c) => c.joined?.type === "string",
   );
   if (capabilitiesOf(dialect).stringCollation === "instance") {
      // Each source as compiled, its SQL text included (`duckdb.sql`).
      const writes = [own, joinedDef, join.fields].some((d) =>
         /\bcollate\b/i.test(JSON.stringify(d) ?? ""),
      );
      if (writes && strings.length > 0) {
         return {
            unread: {
               column: strings[0].column,
               why: "a `COLLATE` is written in the sources it reads",
            },
         };
      }
      return {
         keys: strings.map((c) => ({ column: c.column, scope: "instance" })),
      };
   }
   const ownTable = tablePathOf(own);
   const joinedTable = tablePathOf(joinedDef);
   const keys: InlineCollationKey[] = [];
   for (const c of strings) {
      const joinedColumn = tableColumnOf(c.joinedField);
      if (!joinedTable || !joinedColumn) {
         return {
            unread: {
               column: c.column,
               why:
                  `${backtickedName(`${join.name}.${c.column}`)} is not a column ` +
                  "of a table, whose collation Publisher reads",
            },
         };
      }
      const joiningColumn = tableColumnOf(c.joiningField);
      if (!ownTable || !joiningColumn) {
         const label = c.joining.label;
         return {
            unread: {
               column: c.column,
               why:
                  `${"field" in label ? backtickedName(label.field) : "its other side"} ` +
                  "is not a column of a table, whose collation Publisher reads",
            },
         };
      }
      keys.push({
         column: c.column,
         scope: "column",
         joinedTable,
         joinedColumn,
         joiningTable: ownTable,
         joiningColumn,
      });
   }
   return { keys };
}

/**
 * Why an inlined join_one's string key column may be compared under
 * another collation than its uniqueness check groups it by, or undefined
 * when a build can prove it is not. The check groups the joined column
 * under its own collation; the join's `=` compares under the collation the
 * two sides resolve to, which, when they differ, can be coarser (MySQL
 * compares two charsets under the superset's, often case-blind), so two
 * rows the check tells apart (`'A'`, `'a'`) can match one source row. A
 * build reads the collations ({@link stringKeyColumns}) and fails unless
 * they are one (`assertInlinedJoinsUnique`); here a key is refused when
 * that read cannot be made: a dialect whose string collations Publisher
 * does not read, a side that is not a plain column of a table where
 * collations are read per column, or a `COLLATE` written in a DuckDB
 * source.
 */
function stringKeyRefusal(
   name: string,
   join: SourceJoin,
   map: SourceMap,
   dialect: unknown,
   own: unknown,
): string | undefined {
   if (!("components" in join.keyComponents)) return undefined;
   const strings = join.keyComponents.components.filter(
      (c) => c.joined?.type === "string",
   );
   if (strings.length === 0) return undefined;
   const refused = (column: string, why: string) =>
      `inline= names ${backtickedName(name)}, whose key ` +
      `${backtickedName(`${name}.${column}`)} is a string the two sides may ` +
      "compare under different collations, so two of its rows can match one " +
      `source row, and ${why}; the join answers live. Key it on a column ` +
      "that is not a string to inline it";
   if (dialectReadsCollations(dialect) !== true) {
      return refused(
         strings[0].column,
         "Publisher does not read string collations on " +
            (typeof dialect === "string" ? dialect : "this connection"),
      );
   }
   const read = stringKeyColumns(join, map, own, dialect);
   return "unread" in read
      ? refused(read.unread.column, read.unread.why)
      : undefined;
}

/**
 * Why an inlined join_one's key may be grouped by its check otherwise than
 * the join compares it, on this dialect, or undefined when no component's
 * type is unproven. The one guard is the dialect's `unprovenKeyGrouping`
 * (`domain/dialect.ts`: Snowflake's `TIMESTAMP_TZ`, until the
 * real-warehouse nightly proves GROUP BY groups one instant written at two
 * offsets as `=` matches it); if it does not, the check is finer than the
 * join and passes a fan-out. Applies to a single key and to each column of
 * a key of several.
 */
function unprovenGroupingRefusal(
   name: string,
   join: SourceJoin,
   dialect: unknown,
): string | undefined {
   const unproven = capabilitiesOf(dialect).unprovenKeyGrouping;
   if (!unproven || !("components" in join.keyComponents)) return undefined;
   for (const c of join.keyComponents.components) {
      const t = c.joined;
      if (
         t &&
         (unproven.malloy.includes(t.type) ||
            (t.rawType !== undefined && unproven.native.test(t.rawType)))
      ) {
         return (
            `inline= names ${backtickedName(name)}, whose key ` +
            `${backtickedName(`${name}.${c.column}`)} is ${unproven.what}, which ` +
            "its uniqueness check may not group as the join compares it; the " +
            "join answers live. Key it on a UTC timestamp to inline it"
         );
      }
   }
   return undefined;
}

/**
 * The joined columns an inlined join_one's uniqueness check groups: the
 * one {@link SourceJoin.keyColumn} of a whole-`on:` equality, or the
 * distinct columns of a conjunction of equalities. Empty when the
 * condition is neither, which {@link inlineRefusal} has refused.
 */
function inlineKeyColumns(join: SourceJoin): string[] {
   if (join.keyColumn !== undefined) return [join.keyColumn];
   return "components" in join.keyComponents
      ? keyColumnsOf(join.keyComponents.components)
      : [];
}

/**
 * Why an inlined join_one's condition is not a key its uniqueness check can
 * group, or undefined when it is. A whole-`on:` single equality is the key
 * {@link SourceJoin.keyColumn} names. Otherwise the
 * condition must be equalities joined by `and` ({@link
 * SourceJoin.keyComponents}): each pins one joined column to one value per
 * source row, or to NULL, which matches nothing, so at most one joined row
 * matches a source row exactly when no combination of those columns with
 * no NULL in it repeats, which is what the check groups. Each shape that is
 * not one is named; a message shows field paths only, never a literal.
 */
function keyShapeRefusal(name: string, join: SourceJoin): string | undefined {
   if (join.keyColumn !== undefined) return undefined;
   const subject = `inline= names ${backtickedName(name)}, whose condition`;
   const k = join.keyComponents;
   if ("problem" in k) {
      const reading = (reads: readonly string[]) =>
         reads.length > 0
            ? ` (reading ${reads.map(backtickedName).join(", ")})`
            : "";
      switch (k.problem.shape) {
         case "or":
            return (
               `${subject} has an \`or\`, so a source row can match more than ` +
               "one row of it; the join answers live. Inline only a join keyed " +
               "by equalities joined by `and`"
            );
         case "not":
            return (
               `${subject} has a \`not\` or \`!=\`${reading(k.problem.reads)}, ` +
               "which is not a key: a source row can match every row of it the " +
               "term lets through; the join answers live. Key it by equalities " +
               "joined by `and`, and move a filter on the joined source into a " +
               "`where:` of its own"
            );
         case "joined_expression":
            return (
               `${subject} compares an expression of ${backtickedName(name)} rather ` +
               `than one of its fields${reading(k.problem.reads)}, which its ` +
               "uniqueness check cannot group; the join answers live. Compare " +
               "a field of the joined source, or declare the expression as a " +
               "dimension of it"
            );
         case "term":
            return (
               `${subject} has a term that is not an equality between a field ` +
               `of ${backtickedName(name)} and a field of this source` +
               `${reading(k.problem.reads)}, so its uniqueness cannot be ` +
               "checked; the join answers live. Move a filter on the joined " +
               "source into a `where:` of its own, or reference the join " +
               "instead of inlining it"
            );
      }
   }
   return undefined;
}

/**
 * Why a join_one keyed by several columns ({@link keyShapeRefusal}) may
 * match one source row to two joined rows its check tells apart, or
 * undefined when it cannot: each component compares the joined column to a
 * plain field of this source, or a cast to a Malloy type, of exactly its
 * type ({@link keyTypeRefusal}, the single key's rule, per component). Any
 * other expression records no type to compare. A condition naming one
 * column, parenthesised or repeated (`(j.k = k)`, `j.k = a and j.k = b`),
 * is that one column's key, under the single key's rule for each term.
 */
function compositeKeyRefusal(
   name: string,
   join: SourceJoin,
   dialect: unknown,
): string | undefined {
   if (!("components" in join.keyComponents)) return undefined;
   const several = keyColumnsOf(join.keyComponents.components).length > 1;
   for (const c of join.keyComponents.components) {
      if (several && "expression" in c.joining.label) {
         const key = backtickedName(`${name}.${c.column}`);
         return (
            `inline= names ${backtickedName(name)}, whose condition compares ` +
            `${key} to an expression; a key of several columns compares each ` +
            "column to a field of this source, or a cast to its type, so the " +
            "two provably compare in one type; the join answers live. Declare " +
            "the expression as a dimension of this source and compare to that"
         );
      }
      const typed = keyTypeRefusal(name, join, false, dialect, c);
      if (typed) return typed;
   }
   return undefined;
}

/**
 * Why an inlined join's key equality may match one row on one side to two
 * rows the build tells apart on the other, or undefined when it cannot. A
 * join_one's uniqueness check groups the joined column in its own type, so
 * it proves one row per value of that type; a pair table's levels and key
 * checks take each joined row to meet the rows of one value of its key. The
 * join's `=` compares in that type only when the other side has exactly that
 * type too ({@link keyTypeProblem}). Otherwise the warehouse converts a side
 * first, and two bigints the build keeps apart can both equal one double. A
 * key of a type the checks are not proven on is refused too. `entry` is the
 * `inline=` entry, `hop` set when `join` is a join past its first.
 * `component` is one column of a join_one keyed by several, checked by the
 * same rule in place of the join's single key.
 */
function keyTypeRefusal(
   entry: string,
   join: SourceJoin,
   hop: boolean,
   dialect: unknown,
   component?: {
      column: string;
      joined: KeyType | undefined;
      joining: KeySide;
   },
): string | undefined {
   const keyColumn = component ? component.column : join.keyColumn;
   const sides = component ?? join.keySides;
   if (keyColumn === undefined || sides === undefined) return undefined;
   const problem = keyTypeProblem(sides.joined, sides.joining.type);
   if (!problem) return undefined;
   const name = backtickedName(join.name);
   const one = join.relationship === "one";
   const key = backtickedName(`${join.name}.${keyColumn}`);
   const joinedType = sides.joined
      ? describeKeyType(sides.joined)
      : "of no recorded type";
   const named = hop
      ? `inline= names ${backtickedName(entry)}, whose ${name}`
      : `inline= names ${name},`;
   if (problem.problem === "unsupported") {
      return (
         `${named} ${hop ? "is keyed on" : "whose key"} ${key} (${joinedType}) ` +
         "is not a string, number, boolean, date, timestamp or timestamptz, " +
         `the types its ${one ? "uniqueness check is" : "pair table's key checks are"} ` +
         "proven for, so the join answers live. Key it on a column of one of " +
         "those types to inline it"
      );
   }
   const { label, type } = sides.joining;
   const other =
      "field" in label
         ? `${backtickedName(label.field)} (${type ? describeKeyType(type) : "of no recorded type"})`
         : "cast" in label
           ? `a cast to ${type ? describeKeyType(type) : label.cast}`
           : "an expression whose type the model does not record";
   const why = problem.proven
      ? "so the warehouse converts one to the other's type before " +
        "comparing, and " +
        (one
           ? `two rows of ${name} its uniqueness check tells apart can match one source row`
           : `one row of ${name} can match two rows its pair table keeps apart`)
      : `so its ${one ? "uniqueness check" : "pair table"} cannot prove the two compare in one type`;
   const ownSide = hop ? "the joined source before it" : "this source";
   const advice =
      "noWidth" in problem && problem.noWidth
         ? noWidthAdvice(problem.noWidth, {
              key,
              keyColumn,
              join,
              label,
              ownSide,
              joined: sides.joined,
              joining: type,
              dialect,
           })
         : `Compare ${key} to a field of exactly its type, such as a dimension ` +
           `of ${ownSide} that casts to it`;
   return (
      `${named} ${hop ? "has a condition that compares" : "whose condition compares"} ` +
      `${key} (${joinedType}) to ${other}, ${why}; the join answers live. ` +
      `${advice}, to inline it`
   );
}

/**
 * The advice for a key equality whose number side records no width: which
 * side, and the native cast (in the dialect's own type name) that records
 * one. A `::number` cast never does, so it is never the advice. The joined
 * side's width is declared in the joined source, which is where it is said.
 * The cast is a bigint whatever the other side's integer width (the wider
 * of the two). When the other side is not an integer, no cast of this side
 * matches it: a string says to compare like with like, and a fractional
 * number, which no key is proven on, to key on integers or strings.
 */
function noWidthAdvice(
   noWidth: readonly ("joined" | "joining")[],
   at: {
      key: string;
      keyColumn: string;
      join: SourceJoin;
      label: KeySide["label"];
      ownSide: string;
      joined: KeyType | undefined;
      joining: KeyType | undefined;
      dialect: unknown;
   },
): string {
   const never = "which a `::number` cast never does";
   const cast = `\`::"${nativeBigintCast(at.dialect)}"\``;
   const joinedSource = backtickedName(
      parseSourceID(at.join.sourceID ?? "")?.name ?? at.join.name,
   );
   const declare = `declare ${backtickedName(at.keyColumn)} in ${joinedSource}`;
   const fractional = (name: string, t: KeyType) =>
      `, and ${name} is fractional (${describeKeyType(t)}), which no key is ` +
      "proven on: key the join on integer or string columns";
   if (noWidth.includes("joined") && noWidth.includes("joining")) {
      return (
         `Neither side records a number width, ${never}: ${declare}, and ` +
         `compare ${at.key} to a dimension of ${at.ownSide}, each through the ` +
         `same native cast, such as ${cast}`
      );
   }
   const otherName =
      "field" in at.label
         ? backtickedName(at.label.field)
         : "cast" in at.label
           ? "the cast"
           : "the expression";
   if (noWidth.includes("joined")) {
      const head = `The joined side ${at.key} records no number width, ${never}`;
      const other = at.joining;
      if (other && other.type !== "number") {
         return (
            `${head}, and ${otherName} is a ${other.type}: compare it to a ` +
            `number instead, declaring ${backtickedName(at.keyColumn)} in ` +
            `${joinedSource} and a dimension of ${at.ownSide} each through the ` +
            `same native integer cast, such as ${cast}`
         );
      }
      if (other?.numberType === "float") {
         return head + fractional(otherName, other);
      }
      return `${head}: ${declare} through a native integer cast, ${cast}`;
   }
   const head =
      ("field" in at.label
         ? otherName
         : otherName.charAt(0).toUpperCase() + otherName.slice(1)) +
      ` records no number width, ${never}`;
   const joined = at.joined;
   if (joined && joined.type !== "number") {
      return (
         `${head}, and ${at.key} is a ${joined.type}: compare ${at.key} to a ` +
         `${joined.type} dimension of ${at.ownSide}`
      );
   }
   if (joined?.numberType === "float") {
      return head + fractional(at.key, joined);
   }
   return (
      `${head}: compare ${at.key} to a dimension of ${at.ownSide} through a ` +
      `native integer cast, ${cast}`
   );
}

/**
 * Why a join invoking its source with arguments cannot be inlined, or
 * undefined when it invokes it with none, or with the ones its declaration
 * reads anyway (a parameter's default). A build checks the joined source's
 * keys (an inlined join_one's uniqueness, a pair table's keys) over the
 * source as declared, imported by its name, so at its defaults: with other
 * arguments the check reads other rows than the join, and can pass while
 * the join matches a parent twice. Fail closed: an argument whose default
 * cannot be read counts as other. `subject` opens the reason (`inline= names
 * \`j\`, which`).
 */
function boundArgumentsRefusal(
   subject: string,
   join: SourceJoin,
   map: SourceMap,
): string | undefined {
   const bound = argumentsOtherThanDefaults(
      join.arguments,
      join.sourceID ? map.node(join.sourceID)?.def : undefined,
   );
   if (bound.length === 0) return undefined;
   const source = backtickedName(
      parseSourceID(join.sourceID ?? "")?.name ?? join.name,
   );
   const params = bound.map(backtickedName).join(", ");
   return (
      `${subject} joins ${source} with arguments (${params}), and the build ` +
      `checks the uniqueness of its key on ${source} as declared, at its ` +
      "default arguments, so the check could pass while the rows the join " +
      "reads repeat a key; the join answers live. Remove the arguments to " +
      "inline it"
   );
}

/**
 * Why an inlined path of join_manys cannot be stored as a pair table, or its
 * layout (see the module comment for each rule). `path` is the path's joins,
 * the source's own first; `columns` are the source's own stored columns;
 * `joined` every inlined join's columns.
 */
function pairRefusal(
   path: readonly SourceJoin[],
   def: SourceDefLike,
   map: SourceMap,
   columns: readonly MaterializeColumn[],
   joined: readonly MaterializeColumn[],
): { pair: MaterializePair } | { reason: string } {
   const join = path[0];
   const names = path.map((j) => j.name);
   const name = backtickedName(names.join("."));
   const parentKey =
      typeof def.primaryKey === "string" ? def.primaryKey : undefined;
   if (!parentKey || !columns.some((c) => c.column === parentKey)) {
      return {
         reason:
            `inline= names ${name}, a join_many, and a pair table needs the ` +
            "source's own primary key, declared and stored (a public " +
            "dimension), to keep one row per parent",
      };
   }
   for (let k = 0; k < path.length; k++) {
      const key = path[k].primaryKey;
      const prefix = names.slice(0, k + 1).join("__");
      if (!key || !joined.some((c) => c.column === `${prefix}__${key}`)) {
         return {
            reason:
               `inline= names ${name}, a join_many, and a pair table needs the ` +
               (path.length > 1
                  ? `primary key of ${backtickedName(names[k])}'s joined source, `
                  : "joined source's primary key, ") +
               "declared and stored (a public dimension), to keep one row per " +
               (k === path.length - 1 ? "child" : "row of that level"),
         };
      }
      const own = map.joinedReadsOf(path[k]).joins;
      const others = own.filter((j) => j.name !== names[k + 1]);
      if (others.length > 0) {
         return {
            reason:
               path.length === 1
                  ? `inline= names ${name}, a join_many whose joined source has joins ` +
                    "of its own; a pair table stores one hop, so inline only a " +
                    "join_many to a source with no joins"
                  : `inline= names ${name}, and ${backtickedName(names[k])}'s joined ` +
                    `source has joins off the path (${others.map((j) => backtickedName(j.name)).join(", ")}); ` +
                    "a pair table stores only the joins it names",
         };
      }
   }
   const taken = new Set([...columns, ...joined].map((c) => c.column));
   const flags = [
      PAIR_PARENT_ROW,
      ...path.slice(1).map((_, k) => pairLevelRowColumn(k + 1)),
   ];
   const clash = flags.find((c) => taken.has(c));
   if (clash) {
      return {
         reason:
            `the pair table's \`${clash}\` column has the name of one of the ` +
            "source's dimensions",
      };
   }
   // A middle level whose join, and every join above it, is keyed on its
   // parent level's primary key: each of its rows has one parent row.
   const oneParentLevels: number[] = [];
   for (let k = 1; k < path.length; k++) {
      const parentLevelKey = k === 1 ? parentKey : path[k - 2].primaryKey;
      const keyed =
         path[k - 1].baseKey !== undefined &&
         path[k - 1].baseKey === parentLevelKey;
      if (!keyed) break;
      oneParentLevels.push(k);
   }
   return {
      pair: {
         join: join.name,
         parentKey,
         childKey: join.primaryKey as string,
         childSourceID: join.sourceID as string,
         parentRowColumn: PAIR_PARENT_ROW,
         ...(oneParentLevels.length > 0 ? { oneParentLevels } : {}),
         ...(path.length > 1
            ? {
                 hops: path.slice(1).map((j, k) => ({
                    join: j.name,
                    key: j.primaryKey as string,
                    sourceID: j.sourceID as string,
                    rowColumn: pairLevelRowColumn(k + 1),
                 })),
              }
            : {}),
      },
   };
}

/**
 * The blocks of a pair table that stores more than one inlined path, or why
 * it cannot: every block's columns stored on every row (the other blocks' as
 * typed nulls, so each joined column needs a type a null can take), no block
 * column or level flag named like a stored column, and no incremental
 * refresh.
 */
function pairBlocksOf(
   pairs: readonly MaterializePair[],
   paths: readonly (readonly SourceJoin[])[],
   columns: readonly MaterializeColumn[],
   connection: unknown,
): { blocks: MaterializePairBlocks } | { reason: string } {
   const listed = paths.map((p) =>
      backtickedName(p.map((j) => j.name).join(".")),
   );
   if (typeof connection !== "string") {
      return {
         reason:
            `inline= names more than one join_many (${listed.join(", ")}), and ` +
            "the source's connection is unknown, which the pair table's build reads",
      };
   }
   const columnTypes: Record<string, string> = {};
   for (const path of paths) {
      for (let k = 0; k < path.length; k++) {
         const prefix = path.slice(0, k + 1).map((j) => j.name);
         for (const c of columns) {
            if (c.join !== prefix[0]) continue;
            const at = c.path ?? [c.join];
            if (at.join(".") !== prefix.join(".")) continue;
            const type = joinedColumnType(path[k], c.dimension);
            if (!NULLABLE_TYPES.has(type)) {
               return {
                  reason:
                     `inline= names more than one join_many (${listed.join(", ")}), ` +
                     "so each one's columns are stored as nulls on the other's " +
                     `rows, and \`${c.column}\` has a type no null can take` +
                     (type ? ` (${type})` : ""),
               };
            }
            columnTypes[c.column] = type;
         }
      }
   }
   const levels = Math.max(...pairs.map((p) => 1 + (p.hops?.length ?? 0)));
   const taken = new Set(columns.map((c) => c.column));
   const clash = [
      PAIR_LANE_COLUMN,
      ...Array.from({ length: levels - 1 }, (_, k) =>
         pairLevelRowColumn(k + 1),
      ),
   ].find((c) => taken.has(c));
   if (clash) {
      return {
         reason:
            `the pair table's \`${clash}\` column has the name of one of the ` +
            "source's dimensions",
      };
   }
   return {
      blocks: {
         blocks: [...pairs],
         laneColumn: PAIR_LANE_COLUMN,
         connection,
         columnTypes,
         levels,
      },
   };
}

function joinedColumnType(join: SourceJoin, dimension: string): string {
   for (const raw of join.fields) {
      const field = raw as FieldLike;
      const name = typeof field.as === "string" ? field.as : field.name;
      if (name === dimension && typeof field.type === "string") {
         return field.type;
      }
   }
   return "";
}

/**
 * Plan the `#(materialize)` sources a compiled model's `contents` declares,
 * sorted by source name so the generated text does not depend on declaration
 * order. Only a source DECLARED in this model is planned (`declaredHere`
 * decides from its `sourceID`'s file): a source another model imports or
 * re-exports through `index.malloy` is that file's to build, so a source has
 * one build source, one address and one table however many models import it.
 * Without `declaredHere` every source with a declaration is planned. Only a
 * source whose own statement declares `#(materialize)` is planned, never an
 * extension or rename that merely inherits its base's (see
 * {@link declaredNotes}).
 */
export function planModelMaterialize(
   contents: Record<string, unknown>,
   declaredHere?: (declaringURL: string) => boolean,
   givens?: Record<string, unknown>,
   /**
    * The probe compiler's answers for each source's computed dimensions, by
    * `sourceID` then dimension. Absent: the IR walks alone decide, and
    * no stored dimension is cleared of the time zone.
    */
   probed?: ReadonlyMap<string, ReadonlyMap<string, FieldDependence>>,
   /**
    * The sources, by `sourceID`, whose rows the probe compiler found the same
    * in every query time zone. Absent, or a source not in it: a
    * `timezone:` query over its table is answered live.
    */
   zoneFreeRows?: ReadonlySet<string>,
): {
   plans: MaterializePlan[];
   refused: MaterializeRefusal[];
} {
   const plans: MaterializePlan[] = [];
   const refused: MaterializeRefusal[] = [];
   const map = SourceMap.of({ contents });
   const ctx: PlanContext = { contents, map, givens, probed, zoneFreeRows };
   // A plain code-unit order, not localeCompare: the generated text must not
   // depend on the host's locale.
   for (const [name, object] of Object.entries(contents).sort(([a], [b]) =>
      a < b ? -1 : a > b ? 1 : 0,
   )) {
      if (!object || typeof object !== "object") continue;
      const def = object as SourceDefLike;
      if (typeof def.sourceID !== "string") continue;
      const declaredIn = parseSourceID(def.sourceID)?.url;
      if (declaredHere && declaredIn && !declaredHere(declaredIn)) continue;
      const planned = planSource(name, def as PlannedDef, ctx);
      if (planned instanceof Declined) {
         refused.push({
            ...materializeRefusal(
               { sourceName: name, sourceID: def.sourceID },
               planned.reason,
               planned.outcome,
            ),
            ...(planned.at ? { at: planned.at } : {}),
         });
      } else if (planned) {
         if (readMaterializeDeclaration(def, contents)?.persistSynonym) {
            plans.push(asPersistSynonym(planned, def));
         } else {
            plans.push(planned);
         }
      }
   }
   const unbuilt = new Map(
      refused.flatMap((r) => {
         const why =
            "refused" in r.outcome
               ? UNBUILT_BY_REASON[r.outcome.refused.reason]
               : undefined;
         return why === undefined
            ? []
            : [[r.sourceID, { name: r.sourceName, why }] as const];
      }),
   );
   const zoned = new Set(
      plans.flatMap((p) =>
         readsInATimeZone(map.node(p.sourceID)?.def, { contents }, map)
            ? [p.sourceID]
            : [],
      ),
   );
   const chained = chainExtensionTables(plans, map, zoned, unbuilt);
   refused.push(...chained.refused);
   recordJoinedStored(chained.plans, map, zoned);
   const linked = withOriginalsPassedOn(chained.plans);
   const cycles = storedJoinCycleRefusals(linked);
   refused.push(...cycles);
   const onCycle = new Set(cycles.map((r) => r.sourceID));
   return {
      plans: linked.filter((p) => !onCycle.has(p.sourceID)),
      refused,
   };
}

/**
 * A refusal, `stored_join_cycle`, of each plan whose build reads, through
 * the parent it extends and the stored sources it joins, a table built from
 * its own ({@link storedJoinCycles}): no order builds any of them first, so
 * each is answered live. Its message lists the cycle.
 */
export function storedJoinCycleRefusals(
   plans: readonly MaterializePlan[],
): MaterializeRefusal[] {
   return [...storedJoinCycles(plans)].map(([sourceID, cycle]) =>
      materializeRefusal(
         {
            sourceName: plans.find((p) => p.sourceID === sourceID)
               ?.sourceName as string,
            sourceID,
         },
         `its build reads stored sources that read its own table ` +
            `(${cycle.map(backtickedName).join(" reads ")}), so no order builds ` +
            `any of them first; it is not built and is answered live. Break ` +
            `the cycle: drop #(materialize) from one of them, or stop reading ` +
            `one through a join`,
         { refused: "stored_join_cycle" },
      ),
   );
}

/** What planning one source reads beyond the source itself. */
interface PlanContext {
   contents: Record<string, unknown>;
   map: SourceMap;
   givens?: Record<string, unknown>;
   probed?: ReadonlyMap<string, ReadonlyMap<string, FieldDependence>>;
   zoneFreeRows?: ReadonlySet<string>;
}

/** A source def the planner has checked carries its `sourceID`. */
type PlannedDef = SourceDefLike & { sourceID: string };

/**
 * Why one source is not planned: an invalid declaration's malformed code,
 * which a publish refuses it with, or a valid one's refusal reason.
 */
class Declined {
   constructor(
      readonly reason: string,
      readonly outcome: { malformed: string } | { refused: RefusedReason },
      /** The declaration's note, so the load names its line. */
      readonly at?: DocumentLocation,
   ) {}
}

type Staged<T> = T | Declined;

/**
 * Plan one source, stage by stage, each of which may decline it: its
 * declaration, its inlined joins, its stored columns, its read-time terms,
 * its placement and table name, and a pair table's layout. Undefined for a
 * source that declares no `#(materialize)`.
 */
function planSource(
   name: string,
   def: PlannedDef,
   ctx: PlanContext,
): Staged<MaterializePlan> | undefined {
   const declaration = materializeDeclarationOf(def, ctx.contents);
   if (declaration === undefined || declaration instanceof Declined) {
      return declaration;
   }
   const invalid = invalidValuesOf(declaration);
   if (invalid) return invalid;
   // An unbound parameter refuses the source, but only once every stage that
   // can find the declaration invalid has run: an invalid declaration fails
   // the load whatever else refuses it.
   const free =
      freeParameterRefusal(name, def) ?? boundInvocationRefusal(name, def, ctx);
   // A refused source has no build source to judge its incremental
   // declaration by later, so its keys as written are judged here.
   const incoherent = free ? incoherentIncrementalOf(declaration) : undefined;
   if (incoherent) return incoherent;
   const declined = (d: Declined): Declined =>
      free && !("malformed" in d.outcome) ? free : d;
   const inlined = inlinedJoinsOf(def, declaration, ctx.map);
   if (inlined instanceof Declined) return declined(inlined);
   const foldsCase = foldsColumnCase(def.dialect);
   const stored = storedColumnsOf(def, inlined, ctx, foldsCase);
   if (stored instanceof Declined) return declined(stored);
   const { columns } = stored;
   const terms = readTermsOf(def, columns, inlined.inline, ctx.givens);
   if (terms instanceof Declined) return declined(terms);
   const placed = placedPersistOf(name, def, declaration);
   if (placed instanceof Declined) return declined(placed);
   const { persist } = placed;
   const layout = pairLayoutOf(def, ctx.map, {
      paths: inlined.paths,
      columns,
      joinedColumns: stored.joinedColumns,
      persist,
      watermarks: placed.watermarks,
      windowFields: terms.window.terms.map((t) => t.window.field),
   });
   if (layout instanceof Declined) return declined(layout);
   if (free) return free;
   // Last, so an invalid declaration still fails the load first.
   const folded = foldsCase
      ? caseFoldedInheritedDecline(def, columns, ctx.map)
      : undefined;
   if (folded) return folded;
   const { pair, pairBlocks, pairFullRefresh } = layout;
   const build = buildSourceName(name);
   const uniquenessChecks = [
      ...inlined.ones.map((j): InlineUniquenessCheck => {
         const join = inlined.joins.find((x) => x.name === j) as SourceJoin;
         const strings = stringKeyColumns(join, ctx.map, def, def.dialect);
         return {
            join: j,
            keyColumns: inlineKeyColumns(join),
            queryName: `${build}__unique__${j}`,
            joinedSourceID: join.sourceID as string,
            ...(join.connection ? { connectionName: join.connection } : {}),
            ...("keys" in strings && strings.keys.length > 0
               ? { collationKeys: strings.keys }
               : {}),
         };
      }),
      ...(pair
         ? pairKeyChecks(
              pair,
              pairBlocks,
              def.sourceID,
              build,
              typeof def.connection === "string" ? def.connection : undefined,
           )
         : []),
   ];
   const keyTypeProbe = keyTypeProbeOf(build, inlined, def.dialect);
   if (keyTypeProbe instanceof Declined) return keyTypeProbe;
   const { window, readTime } = terms;
   const { inline } = inlined;
   const { dependence } = stored;
   return {
      sourceName: name,
      sourceID: def.sourceID,
      buildSourceName: build,
      ...(relationReadsCurrentTime(def)
         ? { buildReadsCurrentTime: true as const }
         : {}),
      columns,
      persist,
      // A pair table rebuilt in full has its incremental keys removed.
      ...(placed.mergeKeys && !pairFullRefresh
         ? { mergeKeys: placed.mergeKeys }
         : {}),
      ...(window.terms.length + readTime.terms.length > 0
         ? { readTimeTerms: [...window.terms, ...readTime.terms] }
         : {}),
      ...(readTime.terms.length > 0
         ? {
              declaration: readTime.declaration,
              givenDeclarations: readTime.givenDeclarations,
           }
         : columns.some((c) => c.access)
           ? withDeclaration(declarationOf(def))
           : {}),
      ...(inline.length > 0 ? { inline } : {}),
      ...(dependence.leftOut.length > 0 ? { leftOut: dependence.leftOut } : {}),
      ...(ctx.zoneFreeRows?.has(def.sourceID)
         ? { zoneFreeRows: true as const }
         : {}),
      ...(uniquenessChecks.length > 0 ? { uniquenessChecks } : {}),
      ...(keyTypeProbe ? { keyTypeProbe } : {}),
      ...(pair ? { pair } : {}),
      ...(pairBlocks ? { pairBlocks } : {}),
      ...(pairFullRefresh ? { pairFullRefresh } : {}),
      ...(declaration.keys.includes("name") ? {} : { nameDefaulted: true }),
   };
}

/**
 * The inlined joins' bigint key equalities whose native types a build reads
 * ({@link KeyTypeProbe}), on a dialect where two integer types Malloy
 * records alike compare through a DOUBLE; undefined elsewhere, or when no
 * key compares a bigint to a bigint. A join_one's every key column, and each
 * join of an inlined path, the other side read on the joined source before
 * it. Declined when a bigint key's other side is not a field, which the
 * probe cannot select.
 */
function keyTypeProbeOf(
   build: string,
   inlined: InlinedJoins,
   dialect: unknown,
): KeyTypeProbe | Declined | undefined {
   if (!capabilitiesOf(dialect).mixedBigintKeys) return undefined;
   const entries = [
      ...inlined.ones.flatMap((name) =>
         inlined.joins.filter((j) => j.name === name).map((j) => [j]),
      ),
      ...inlined.paths,
   ];
   const keys: KeyTypeProbe["keys"][number][] = [];
   for (const path of entries) {
      for (const [k, join] of path.entries()) {
         const before = path.slice(0, k).map((j) => j.name);
         const name = [...before, join.name].join(".");
         const components =
            "components" in join.keyComponents
               ? join.keyComponents.components
               : join.keyColumn !== undefined && join.keySides
                 ? [{ column: join.keyColumn, ...join.keySides }]
                 : [];
         for (const c of components) {
            const { label, type } = c.joining;
            if (!bigintKeySides(c.joined, type)) continue;
            // A bigint side the probe cannot name: its native type cannot
            // be read, so the join is not inlined.
            if (!("field" in label)) {
               return new Declined(
                  `inline= names ${backtickedName(name)}, whose bigint key ` +
                     `${backtickedName(`${join.name}.${c.column}`)} is compared ` +
                     "to something other than a field, whose native type a " +
                     "build cannot read to rule out a HUGEINT against a " +
                     "UHUGEINT; the join answers live",
                  { refused: "inline_unsupported" },
               );
            }
            keys.push({
               join: name,
               column: c.column,
               joined: [...before, join.name, c.column],
               joining: [...before, label.field],
            });
         }
      }
   }
   if (keys.length === 0) return undefined;
   return { queryName: `${build}__key_types`, keys };
}

type ReadDeclaration = NonNullable<
   ReturnType<typeof readMaterializeDeclaration>
>;

/**
 * The source's own `#(materialize)` declaration, read and checked for what
 * refuses it before anything else: a declaration that does not parse, a
 * retired or unknown key (malformed, failing publish and every load), a source that also
 * carries or inherits `#@ persist`, and a deferred key.
 */
function materializeDeclarationOf(
   def: PlannedDef,
   contents: Record<string, unknown>,
): Staged<ReadDeclaration> | undefined {
   let declaration;
   try {
      declaration = readMaterializeDeclaration(def, contents);
   } catch (error) {
      return new Declined(
         `#(materialize) does not parse: ${error instanceof Error ? error.message : String(error)}`,
         { malformed: MATERIALIZE_UNPARSEABLE_CODE },
      );
   }
   if (!declaration) return undefined;
   if (declaration.errors.length > 0) {
      return new Declined(
         `#(materialize) does not parse: ${declaration.errors.join("; ")}`,
         { malformed: MATERIALIZE_UNPARSEABLE_CODE },
      );
   }
   // Before any other refusal: a retired key, or one outside the closed
   // set, is malformed (it fails the load), whatever else the source would
   // be refused for.
   // A synonym's keys were judged by the `#@` route's own closed key set
   // (`persistAnnotationFindings`), so they are not judged twice.
   const key = declaration.persistSynonym ? undefined : declaration.keyFinding;
   if (key) {
      return new Declined(
         `${key.message}${key.rewrite ? `; ${key.rewrite}` : ""}`,
         { malformed: key.code },
      );
   }
   // Before anything else is read: the line's directives were dropped, so
   // building it would put a table where its author did not say.
   if (declaration.readsEnv) {
      return new Declined(ENV_REFERENCE_REASON, {
         malformed: MATERIALIZE_INVALID_CODE,
      });
   }
   if (tableOwnerOf(def, contents) === "both") {
      return new Declined(
         "the source also carries its own #@ persist, which is retired; remove the #@ persist line",
         { malformed: MATERIALIZE_INVALID_CODE },
      );
   }
   // A source whose `#@ persist` cannot be attributed to its own statement
   // or to a source it is built on: the persist leg refuses it alone
   // (`inherited_persist`), so it is not this leg's to plan.
   if (tableOwnerOf(def, contents) === "ambiguous") return undefined;
   return declaration;
}

/**
 * Why the values a declaration carries make it invalid, read before any
 * refusal of a valid declaration so an invalid one always fails the load: an
 * `inline=` that is not a list of names, a carried key of the wrong shape, a
 * `storage=` that names nothing, a `name=` no table can take, and a list of
 * watermarks off an incremental pair table.
 */
function invalidValuesOf(declaration: ReadDeclaration): Declined | undefined {
   if (declaration.keys.includes("inline")) {
      const items = declaration.tag.array("inline")?.map((i) => i.text());
      if (!items || items.some((i) => typeof i !== "string" || i === "")) {
         return new Declined(
            'inline= must be a list of join names, such as inline=["carriers"]',
            { malformed: MATERIALIZE_INVALID_CODE },
         );
      }
   }
   const carried = carriedPersistKeys(declaration);
   if ("reason" in carried) {
      return new Declined(
         carried.reason,
         { malformed: carried.code ?? MATERIALIZE_INVALID_CODE },
         declaration.at,
      );
   }
   if ("refused" in placementOf(declaration.tag)) {
      return new Declined(EMPTY_STORAGE_REASON, {
         malformed: MATERIALIZE_INVALID_CODE,
      });
   }
   const namedTable = carried.persist.name?.trim();
   const nameProblem =
      writtenNameProblem(declaration.tag, namedTable) ??
      (namedTable ? tableNameProblem(namedTable) : undefined);
   if (nameProblem) {
      return new Declined(
         nameProblem,
         { malformed: MATERIALIZE_INVALID_CODE },
         declaration.at,
      );
   }
   // A list of watermarks is a pair table's: it needs an incremental refresh
   // and an inlined join (the pair, checked once laid out).
   const inlines =
      (declaration.tag.array("inline")?.length ?? 0) > 0 &&
      declaration.keys.includes("inline");
   if (
      carried.watermarks &&
      !(carried.persist.refresh === "incremental" && inlines)
   ) {
      return new Declined(WATERMARK_LIST_REASON, {
         malformed: MATERIALIZE_INVALID_CODE,
      });
   }
   return undefined;
}

/**
 * Why a declaration's incremental keys, as written, are incoherent (a refresh
 * mode that is not one, a malformed value, or a broken link of merge_key ⇒
 * watermark ⇒ incremental), as a malformed decline; undefined when they are
 * not. Read off the tag alone, for a source refused before it has a build
 * source to resolve the names against.
 */
function incoherentIncrementalOf(
   declaration: ReadDeclaration,
): Declined | undefined {
   const rejections = incrementalDeclarationRejections(
      "it",
      writtenIncrementalKeys(declaration.tag, { watermarkList: true }),
   );
   if (rejections.length === 0) return undefined;
   return new Declined(rejections.join(" ").replace(/\.$/, ""), {
      malformed: MATERIALIZE_INVALID_CODE,
   });
}

/**
 * Why `def`'s `#(materialize)` declaration is malformed by its incremental
 * keys as written, judged without a build source: for a source set aside
 * before it has one (an unexported source, one under a dot-directory), so
 * an invalid declaration still fails the load. Undefined when it is not.
 */
export function incoherentIncrementalReason(
   def: unknown,
   contents: Record<string, unknown>,
): string | undefined {
   const declaration = materializeDeclarationOf(def as PlannedDef, contents);
   if (declaration === undefined || declaration instanceof Declined) {
      return undefined;
   }
   return incoherentIncrementalOf(declaration)?.reason;
}

/**
 * The refusal of a source with a parameter left unbound (`free_parameter`):
 * a parameterized source is a template instantiated per query, so there is
 * no single relation to store. Fail-closed: a parameter surface that cannot
 * be read refuses it too. A valid declaration that cannot be built, so it is
 * refused, never malformed.
 */
function freeParameterRefusal(
   name: string,
   def: PlannedDef,
): Declined | undefined {
   let unbound: string[];
   try {
      unbound = unboundParameterNamesOf(def);
   } catch (error) {
      return new Declined(
         `its parameter surface could not be determined (${error instanceof Error ? error.message : String(error)}), ` +
            "so it cannot be proven to have no free parameter",
         { refused: "free_parameter" },
      );
   }
   if (unbound.length === 0) return undefined;
   return new Declined(unboundParameterReason(name, unbound), {
      refused: "free_parameter",
   });
}

/**
 * The refusal of a source that extends a bound invocation of a source that
 * reads the parameter it binds (`bound_invocation_unkeyable`): Malloy
 * cannot key its build, which was dropped from the plan with no warning
 * (`unkeyable`). Refused by name instead, so it reads as every refusal.
 */
function boundInvocationRefusal(
   name: string,
   def: PlannedDef,
   ctx: Pick<PlanContext, "map">,
): Declined | undefined {
   const at =
      typeof def.sourceID === "string"
         ? unkeyableInChain(ctx.map, def.sourceID)
         : readsBoundArgument(def)
           ? def.sourceID
           : undefined;
   if (at === undefined) return undefined;
   // Over a #(materialize) parent refused for its unbound parameter or its
   // own unkeyable build, the parent's refusal explains it
   // (upstream_table_unusable, never built from raw): chainExtensionTables.
   const model = ctx.map.model() as Parameters<
      typeof materializedUnbuiltReason
   >[0];
   if (
      ctx.map
         .chainOf(def)
         .slice(1)
         .some((id) => materializedUnbuiltReason(model, id) !== undefined)
   ) {
      return undefined;
   }
   const via =
      at === def.sourceID
         ? ""
         : `it extends '${ctx.map.node(at)?.name ?? at}', which `;
   return new Declined(
      via
         ? `${via}${boundInvocationReason(name).replace(/^it /, "")}`
         : boundInvocationReason(name),
      { refused: "bound_invocation_unkeyable" },
   );
}

/** The joins a declaration's `inline=` names, resolved against the source. */
interface InlinedJoins {
   /** The entries of `inline=`, deduplicated. */
   inline: string[];
   /** Every join the source declares. */
   joins: SourceJoin[];
   /** The inlined join_ones, by name. */
   ones: string[];
   /** One path of join_manys below each join_many inlined (a pair table). */
   paths: SourceJoin[][];
   joinAccess: Map<string, "private" | "internal">;
}

function inlinedJoinsOf(
   def: PlannedDef,
   declaration: ReadDeclaration,
   map: SourceMap,
): Staged<InlinedJoins> {
   let inline: string[] = [];
   if (declaration.keys.includes("inline")) {
      const items = declaration.tag.array("inline")?.map((i) => i.text());
      if (!items || items.some((i) => typeof i !== "string" || i === "")) {
         return new Declined(
            'inline= must be a list of join names, such as inline=["carriers"]',
            { malformed: MATERIALIZE_INVALID_CODE },
         );
      }
      inline = [...new Set(items as string[])];
   }
   const joins = map.joinsOf(def.sourceID);
   // Each entry's joins from the source down: a join, or a path of
   // join_manys (`items.options`).
   const resolved = inline.map((entry) =>
      inlinedPathOf(entry, joins, map, def.connection, def.dialect, def),
   );
   const inlineProblem = resolved.find(
      (r): r is { reason: string; invalid?: true } => "reason" in r,
   );
   if (inlineProblem) {
      return new Declined(
         inlineProblem.reason,
         inlineProblem.invalid
            ? { malformed: MATERIALIZE_INVALID_CODE }
            : { refused: "inline_unsupported" },
      );
   }
   // Its build reads the join through the build copy's lift, and its joined columns carry
   // the modifier: the served copy declares an inlined join_one's record,
   // and a pair table's (an inlined join_many's), under it, and renames
   // the stored columns behind it `private` in the record's own block.
   const joinAccess = new Map<string, "private" | "internal">();
   for (const raw of def.fields ?? []) {
      const f = raw as FieldLike;
      const access = hiddenAccess(f);
      const fieldName = f.as ?? f.name;
      if (access && typeof fieldName === "string" && f.join !== undefined) {
         joinAccess.set(fieldName, access);
      }
   }
   const entries = (resolved as { path: SourceJoin[] }[]).map((r) => r.path);
   const ones = entries
      .filter((p) => p[0].relationship !== "many")
      .map((p) => p[0].name);
   // An inlined join_many is a pair table: one path of join_manys
   // below each one inlined. A path that is the start of a longer one is
   // stored by the longer one's (its level flag answers it).
   const byFirst = new Map<string, SourceJoin[][]>();
   for (const p of entries.filter((e) => e[0].relationship === "many")) {
      byFirst.set(p[0].name, [...(byFirst.get(p[0].name) ?? []), p]);
   }
   const pathKey = (p: readonly SourceJoin[]) => p.map((j) => j.name).join(".");
   const paths: SourceJoin[][] = [];
   for (const group of byFirst.values()) {
      const longest = group.reduce((a, b) => (b.length > a.length ? b : a));
      const apart = group.find(
         (p) =>
            !pathKey(longest).startsWith(pathKey(p) + ".") &&
            pathKey(p) !== pathKey(longest),
      );
      if (apart) {
         return new Declined(
            `inline= names two paths through ${backtickedName(longest[0].name)} that ` +
               `part (${backtickedName(pathKey(apart))}, ${backtickedName(pathKey(longest))}); ` +
               "a pair table stores one path below each join it inlines",
            { refused: "inline_unsupported" },
         );
      }
      paths.push(longest);
   }
   return { inline, joins, ones, paths, joinAccess };
}

type Dependence = Exclude<
   ReturnType<typeof callerDependentDimensions>,
   { reason: string }
>;

/**
 * The source's stored columns, its own and its inlined joins', and the
 * computed dimensions left out because each depends on the caller.
 */
function storedColumnsOf(
   def: PlannedDef,
   inlined: InlinedJoins,
   ctx: Pick<PlanContext, "map" | "probed">,
   foldsCase: boolean,
): Staged<{
   columns: MaterializeColumn[];
   joinedColumns: MaterializeColumn[];
   dependence: Dependence;
}> {
   const { map } = ctx;
   const { inline, joins, ones, paths, joinAccess } = inlined;
   // A dimension that depends on the caller is left out and computed at
   // read.
   const dependence = callerDependentDimensions(
      def,
      ctx.probed?.get(def.sourceID),
      inline,
   );
   if ("reason" in dependence) {
      return new Declined(dependence.reason, { refused: dependence.refusal });
   }
   // What reads through an inlined join_many has one value per pair, not
   // per parent, so it is computed at read through the served join.
   const columns = materializeColumns(def, {
      joinReads: map.fieldJoinsOf(def.sourceID),
      inline: new Set(ones),
      hasJoins: joins.length > 0,
      leftOut: new Set(dependence.leftOut.map((d) => d.dimension)),
      zoneFree: dependence.zoneFree,
      foldsCase,
   });
   // Names compare as the table compares them.
   const nameOf = (column: string) =>
      foldsCase ? column.toLowerCase() : column;
   const ownColumns = new Set(columns.map((c) => nameOf(c.column)));
   const joinedColumns = [
      ...ones.flatMap((j) =>
         inlinedJoinColumns(
            map,
            joins.find((x) => x.name === j) as SourceJoin,
            undefined,
            joinAccess.get(j),
            foldsCase,
         ),
      ),
      ...paths.flatMap((p) =>
         p.flatMap((j, k) =>
            inlinedJoinColumns(
               map,
               j,
               p.slice(0, k + 1).map((x) => x.name),
               joinAccess.get(p[0].name),
               foldsCase,
            ),
         ),
      ),
   ];
   const clash = joinedColumns.find((c) => ownColumns.has(nameOf(c.column)));
   if (clash) {
      const own = columns.find(
         (c) => nameOf(c.column) === nameOf(clash.column),
      );
      // Say when only case makes them one name, or the message reads as
      // a clash the author cannot see.
      const byCase =
         own !== undefined && own.column !== clash.column
            ? ` (\`${own.column}\`): a ` +
              `${describeDialects(new Set([String(def.dialect)]))} table ` +
              "ignores the case of a column's name"
            : "";
      return new Declined(
         `the inlined column \`${clash.column}\` has the name of one of the ` +
            `source's own dimensions${byCase}`,
         { refused: "inline_unsupported" },
      );
   }
   columns.push(...joinedColumns);
   if (columns.length === 0) {
      return new Declined("the source has no dimension to store", {
         refused: "no_stored_columns",
      });
   }
   return { columns, joinedColumns, dependence };
}

type WindowTerms = Extract<ReturnType<typeof rollingWindowTerms>, { ok: true }>;
type ReadTimeTerms = Extract<ReturnType<typeof readTimeTermsOf>, { ok: true }>;

/**
 * The source's read-time terms: its rolling windows and its given-reading
 * `where:` terms, each left out of the build and applied again at read.
 */
function readTermsOf(
   def: PlannedDef,
   columns: MaterializeColumn[],
   inline: readonly string[],
   givens: Record<string, unknown> | undefined,
): Staged<{ window: WindowTerms; readTime: ReadTimeTerms }> {
   const classified = classifyWhereTerms(def);
   const window = rollingWindowTerms(
      classified,
      new Map(columns.map((c) => [c.column, columnType(def, c.dimension)])),
   );
   if (!window.ok) {
      return new Declined(window.detail, { refused: "current_time" });
   }
   // Only an inlined join's columns are stored; any other join is read
   // through the served join, over its own source, at read.
   const joinedWindow = leftOutTermReadElsewhere(
      (def.fields ?? []).filter((raw) =>
         inline.includes(
            String((raw as FieldLike).as ?? (raw as FieldLike).name),
         ),
      ),
      window.terms,
   );
   if (joinedWindow !== undefined) {
      return new Declined(
         `the \`where:\` term \`${joinedWindow}\` keeps rows older than a ` +
            "moving cut-off and is also applied by a join `inline=` names, so " +
            "leaving it out of the build would store joined rows the read " +
            "cannot take back out",
         { refused: "current_time" },
      );
   }
   // A join whose rows read the current time (its `where:`, its `on`, or the
   // query of a query-shaped source it joins), at any level of an inlined
   // path: its stored columns would hold the rows as of the build.
   const timed = currentTimeFields(def.fields);
   const timedInline = inline.find((j) =>
      j
         .split(".")
         .some((_, i, all) => timed.has(all.slice(0, i + 1).join("."))),
   );
   if (timedInline !== undefined) {
      return new Declined(
         `inline= names ${backtickedName(timedInline)}, whose joined rows ` +
            "read the current time, so its stored columns would hold the " +
            "rows as of the build; reference the join instead",
         { refused: "current_time" },
      );
   }
   const readTime = readTimeTermsOf(def, classified, columns, givens, {
      deferInherited: true,
   });
   if (!readTime.ok) {
      return new Declined(readTime.reason, { refused: readTime.refusal });
   }
   return { window, readTime };
}

/**
 * The `#@ persist` keys the declaration carries onto its build source, with
 * its place (by the one placement rule, declaration.ts) and its table's name.
 */
function placedPersistOf(
   name: string,
   def: PlannedDef,
   declaration: ReadDeclaration,
): Staged<{
   persist: Record<string, string>;
   watermarks?: string[];
   mergeKeys?: string[];
}> {
   const carried = carriedPersistKeys(declaration);
   if ("reason" in carried) {
      return new Declined(carried.reason, {
         malformed: carried.code ?? MATERIALIZE_INVALID_CODE,
      });
   }
   const { persist } = carried;
   const placed = placementOf(declaration.tag);
   if ("refused" in placed) {
      return new Declined(EMPTY_STORAGE_REASON, {
         malformed: MATERIALIZE_INVALID_CODE,
      });
   }
   // Without `name=`, the source's own name (made plain when it is not, see
   // materializeTableName) is only a placeholder: the self-instructed run
   // replaces it with the readable `<package>__<file>__<source>__p<8 hex>`
   // name (selfTableName, run_instructions.ts). A
   // source is planned in the model that declares it (see
   // `declaredHere`), so its name here is the name its author gave it.
   // With `name=`, the table is the author's: written at that name (its
   // schema or dataset included) by an unversioned or `scope: package`
   // run, under that name's container with the version's suffix on its
   // leaf by a `scope: version` run, and under the host's name, in that
   // container, by an orchestrated one. No view is made at it.
   const nameDefaulted = persist.name === undefined;
   // A BigQuery table needs a dataset, which only a `name=` can give a
   // table built into the source's own warehouse: without one the build
   // would fail on BigQuery's own error, so the source is not built.
   if (
      capabilitiesOf(def.dialect).needsQualifiedTable &&
      !persist.name?.includes(".")
   ) {
      return new Declined(
         "a #(materialize) source built into BigQuery needs a " +
            "dataset-qualified name= (`dataset.table`), which places its table",
         { refused: "needs_qualified_name" },
      );
   }
   if (nameDefaulted) persist.name = materializeTableName(name);
   return {
      persist,
      ...(carried.watermarks ? { watermarks: carried.watermarks } : {}),
      ...(carried.mergeKeys ? { mergeKeys: carried.mergeKeys } : {}),
   };
}

/**
 * A pair table's layout: one block per inlined path, its key checks'
 * inputs, and, for an incremental one, its per-parent watermark or the
 * reason it is rebuilt in full. Nothing for a source that inlines no
 * join_many. Sets the watermark and merge key on `persist`, or removes its
 * incremental keys, as the layout decides.
 */
function pairLayoutOf(
   def: PlannedDef,
   map: SourceMap,
   args: {
      paths: SourceJoin[][];
      columns: MaterializeColumn[];
      joinedColumns: MaterializeColumn[];
      persist: Record<string, string>;
      watermarks?: string[];
      windowFields: string[];
   },
): Staged<{
   pair?: MaterializePair;
   pairBlocks?: MaterializePairBlocks;
   pairFullRefresh?: string;
}> {
   const { paths, columns, persist } = args;
   let pair: MaterializePair | undefined;
   let pairBlocks: MaterializePairBlocks | undefined;
   if (paths.length > 0) {
      const laid = paths.map((p) =>
         pairRefusal(
            p,
            def,
            map,
            columns.filter((c) => c.join === undefined),
            args.joinedColumns,
         ),
      );
      const problem = laid.find((l): l is { reason: string } => "reason" in l);
      if (problem) {
         return new Declined(problem.reason, { refused: "inline_unsupported" });
      }
      const ungrouped = ungroupablePairColumn(def, map, columns);
      if (ungrouped) {
         return new Declined(ungrouped, { refused: "inline_unsupported" });
      }
      const pairs = (laid as { pair: MaterializePair }[]).map((l) => l.pair);
      pair = pairs[0];
      if (pairs.length > 1) {
         const blocks = pairBlocksOf(pairs, paths, columns, def.connection);
         if ("reason" in blocks) {
            return new Declined(blocks.reason, {
               refused: "inline_unsupported",
            });
         }
         pairBlocks = blocks.blocks;
      }
   }
   if (args.watermarks && !(pair && persist.refresh === "incremental")) {
      return new Declined(WATERMARK_LIST_REASON, {
         malformed: MATERIALIZE_INVALID_CODE,
      });
   }
   // A pair table has no delta: a refresh would replace whole parents by
   // key, which no database build applies. It is rebuilt in full every
   // refresh, which the package says.
   let pairFullRefresh: string | undefined;
   if (pair && persist.refresh === "incremental") {
      pairFullRefresh =
         `a pair table has no incremental delta (a refresh would replace ` +
         `whole parents by their key), so each refresh rebuilds it`;
      for (const key of INCREMENTAL_KEYS) delete persist[key];
   }
   return {
      ...(pair ? { pair } : {}),
      ...(pairBlocks ? { pairBlocks } : {}),
      ...(pairFullRefresh ? { pairFullRefresh } : {}),
   };
}

/**
 * Why a pair table cannot be built in its source's dialect: its build groups
 * by every stored column (build_file_generator.ts, `pairBody`), and one of
 * them has a type that dialect's `GROUP BY` refuses (BigQuery: GEOGRAPHY,
 * JSON, ARRAY, STRUCT; Postgres: json, xml, the geometric types, and arrays
 * of them). Undefined when every column can be grouped.
 */
function ungroupablePairColumn(
   def: PlannedDef,
   map: SourceMap,
   columns: readonly MaterializeColumn[],
): string | undefined {
   const refused = capabilitiesOf(def.dialect).ungroupableTypes;
   if (!refused) return undefined;
   for (const c of columns) {
      const type = ungroupedTypeOf(storedFieldOf(def, map, c), refused);
      if (type === undefined) continue;
      return (
         `inline= names a join_many, whose pair table's build groups by every ` +
         `stored column, and \`${c.column}\` is a ${type.toUpperCase()} column, ` +
         `which ${describeDialects(new Set([String(def.dialect)]))} cannot ` +
         "group by; leave the column out of the source (and of the joined " +
         "source's public dimensions), or inline no join_many"
      );
   }
   return undefined;
}

/**
 * The type of `field` a dialect's `GROUP BY` refuses (`refused`), as named
 * in the refusal, or undefined when it groups: a `sql native` field by its
 * raw type in lower case, an array by the Malloy type `array` or by its
 * element (`json[]`), any other by its Malloy type.
 */
function ungroupedTypeOf(
   field: FieldLike | undefined,
   refused: { malloy: readonly string[]; native: readonly string[] },
): string | undefined {
   if (field?.type === "sql native") {
      const raw =
         typeof field.rawType === "string" ? field.rawType.toLowerCase() : "";
      return refused.native.includes(raw) ? raw : undefined;
   }
   if (typeof field?.type !== "string") return undefined;
   if (refused.malloy.includes(field.type)) return field.type;
   if (field.type === "array") {
      const element = ungroupedTypeOf(
         field.elementTypeDef as FieldLike | undefined,
         refused,
      );
      return element === undefined ? undefined : `${element}[]`;
   }
   return undefined;
}

/**
 * The compiled field a stored column reads: the source's own, or the field
 * of the joined source at the end of the column's join path.
 */
function storedFieldOf(
   def: PlannedDef,
   map: SourceMap,
   c: MaterializeColumn,
): FieldLike | undefined {
   let fields = def.fields ?? [];
   let joins = map.joinsOf(def.sourceID);
   for (const name of c.join === undefined ? [] : (c.path ?? [c.join])) {
      const join = joins.find((j) => j.name === name);
      if (!join) return undefined;
      fields = join.fields;
      joins = map.joinedReadsOf(join).joins;
   }
   return fields.find((raw) => {
      const f = raw as FieldLike;
      return (typeof f.as === "string" ? f.as : f.name) === c.dimension;
   }) as FieldLike | undefined;
}

/**
 * The `#(materialize)` keys that make a table incremental.
 */
const INCREMENTAL_KEYS = ["refresh", "watermark", "merge_key", "lookback"];

/**
 * Give each plan that extends a materialized ancestor in its own file its
 * `buildsOver`, or refuse it. The ancestor is the first planned source up
 * the chain, reached through `extend` and renames only (a query-shaped hop
 * starts a new segment, which the build cannot re-root on a table), declared
 * in the same file (the build copy re-roots it in that file's text; one in
 * another file is the companion compiler's, `crossFileEntries`), as is
 * every declaration between them (`path`). Whether the pair links, and how,
 * is {@link chainVerdict}'s: a pair it refuses is refused here
 * (`upstream_table_unusable`), never built over the raw chain.
 */
function chainExtensionTables(
   plans: MaterializePlan[],
   map: SourceMap,
   /** The sources a time zone makes read the original data, never a table. */
   zoned: ReadonlySet<string>,
   /**
    * The `#(materialize)` sources refused for an unbound parameter or an
    * unkeyable build, by sourceID, with why: no table is built for one, so
    * an extension of it is refused too, never built over the raw chain.
    */
   unbuilt: ReadonlyMap<string, { name: string; why: string }> = new Map(),
): { plans: MaterializePlan[]; refused: MaterializeRefusal[] } {
   const byID = new Map(plans.map((p) => [p.sourceID, p]));
   const declarationOfID = (sourceID: string) =>
      declarationOf(map.node(sourceID)?.def as SourceDefLike);
   const overOriginal = (plan: MaterializePlan, parentID: string) =>
      zoned.has(plan.sourceID) ||
      readsWithOtherArguments(map.node(plan.sourceID)?.def, map.model(), map, {
         sourceID: parentID,
         def: map.node(parentID)?.def,
      });
   const refused: MaterializeRefusal[] = [];
   for (const plan of plans) {
      // A query over a stored source (`b is a -> { … }`) reads its table:
      // a `#(materialize)` parent re-rooted on its build source, a
      // `#@ persist` one whose table is its own output on the bare re-root,
      // which keeps its build's SQL, so its address. Not when the parent's
      // build leaves a current-time term out: the query would consume rows
      // that term excludes (an aggregate keeps no column to apply it to
      // again at read), so it builds from the warehouse.
      const found = queryOverStored(plan, map, byID);
      if (found) {
         const over = found.parent;
         const declaration = declarationOfID(over.sourceID);
         const own = declarationOfID(plan.sourceID);
         // The sources between them are carried in the build copy as
         // written, so each must be declared in the same file.
         const path = [...found.between].reverse().map(declarationOfID);
         const verdict = chainVerdict(plan, storedParentOf(over), {
            own: map.node(plan.sourceID)?.def,
            parent: map.node(over.sourceID)?.def,
         });
         if (
            declaration &&
            own?.url === declaration.url &&
            path.every((d) => d !== undefined && d.url === declaration.url) &&
            !("refuse" in verdict) &&
            !verdict.link.leftOutParentTerms?.length
         ) {
            if (overOriginal(plan, over.sourceID)) {
               plan.readsOriginals = true;
               continue;
            }
            plan.buildsOver = {
               sourceID: over.sourceID,
               sourceName: over.sourceName,
               declaration,
               mode: verdict.link,
               path: path as TermUse[],
            };
         }
         continue;
      }
      // A `#@ persist` extension is its own build from the warehouse, as its
      // `#@ persist` table always was.
      if (plan.persistSynonym) continue;
      const chain = map.refinementChain(plan.sourceID);
      let parent: StoredParent | undefined;
      let unbuiltParent: { name: string; why: string } | undefined;
      // The sources from the extension up to just below the parent.
      const below: string[] = [];
      for (let i = 1; i < chain.length && !parent; i++) {
         const baseID = chain[i];
         below.push(chain[i - 1]);
         unbuiltParent = unbuilt.get(baseID);
         if (unbuiltParent !== undefined) break;
         const planned = byID.get(baseID);
         // A source between the extension and its parent that opts out with
         // `#@ -persist` keeps everything built on it on the warehouse.
         if (!planned && optsOutOwn(map, baseID)) break;
         parent = planned ? storedParentOf(planned) : undefined;
      }
      if (unbuiltParent !== undefined) {
         refused.push(
            extensionRefusal(plan, unbuiltParent.name, unbuiltParent.why),
         );
         continue;
      }
      if (!parent || parent.sourceID === plan.sourceID) continue;
      const declaration = declarationOfID(parent.sourceID);
      const path = below.reverse().map(declarationOfID);
      if (
         !declaration ||
         path.some((d) => d === undefined || d.url !== declaration.url)
      ) {
         continue;
      }
      const verdict = chainVerdict(plan, parent, {
         own: map.node(plan.sourceID)?.def,
         parent: map.node(parent.sourceID)?.def,
      });
      if ("refuse" in verdict) {
         refused.push(
            extensionRefusal(plan, parent.sourceName, verdict.refuse),
         );
         continue;
      }
      if (overOriginal(plan, parent.sourceID)) {
         plan.readsOriginals = true;
         continue;
      }
      plan.buildsOver = {
         sourceID: parent.sourceID,
         sourceName: parent.sourceName,
         declaration,
         mode: verdict.link,
         path: path as TermUse[],
      };
   }
   // A given-reading term inherited by a source with no materialized parent
   // is refused: nothing re-applies it at read.
   for (const plan of plans) {
      if (
         plan.buildsOver ||
         refused.some((r) => r.sourceID === plan.sourceID)
      ) {
         continue;
      }
      const stray = givenReadTerms(plan).find((t) => t.inherited);
      if (!stray) continue;
      const reason = givenWhereNotOwnReason(`\`where: ${stray.code}\``);
      refused.push(
         materializeRefusal(plan, reason, {
            refused: "inherited_where_with_given",
         }),
      );
   }
   const ids = new Set(refused.map((r) => r.sourceID));
   return { plans: plans.filter((p) => !ids.has(p.sourceID)), refused };
}

/** How deep {@link recordJoinedStored} follows joins of joined sources. */
const MAX_JOIN_DEPTH = 16;

/**
 * Give each plan the planned sources its build reaches through a join, at
 * any depth (`joinedStored`), so its build copy re-roots each on its build
 * source and the build reads that side's table rather than recomputing it
 * from its origin. The joins a build reads are {@link joinsTheBuildReads}'s;
 * a join it does not read is no input of its build, so its side neither
 * orders the build nor moves its address. Within a
 * join it reads, every join of the joined side counts. A side is recorded
 * when it is planned, declared in the
 * plan's own file (the copy re-roots it in that file's text), not the plan
 * itself or the parent it builds over (re-rooted already), not a pair table
 * (whose re-root puts its join back, which only an extension's leaf check
 * covers), and joined without arguments. A cross-file extension's copy
 * re-roots only its parent, so it records none. Every other join is read
 * from its origin.
 *
 * A source whose build source is the source itself ({@link storesOwnOutput},
 * `daily__mat is daily`) also carries its reference joins: its own build
 * never reads them, but every build that reads its table reads them through
 * that build source, which is compiled from its copy. So their stored sides
 * are re-rooted in its copy too, marked `carried`: no input of its
 * own build, so no edge of it (build_plan.ts). Each is declared before the
 * source, as Malloy requires, so carrying one closes no cycle.
 */
function recordJoinedStored(
   plans: MaterializePlan[],
   map: SourceMap,
   zoned: ReadonlySet<string>,
): void {
   const byID = new Map(plans.map((p) => [p.sourceID, p]));
   for (const plan of plans) {
      delete plan.joinedStored;
      const sides = joinedSidesOf(plan, map, byID);
      if (sides.length === 0) continue;
      if (zoned.has(plan.sourceID)) {
         if (sides.some((j) => !j.carried)) plan.readsOriginals = true;
         continue;
      }
      plan.joinedStored = sides;
   }
}

/**
 * `plans` with their joined stored sides ({@link recordJoinedStored}) taken
 * again, now that the stored sources other files declare are known
 * (`foreign`, each plan with the file that plans it): a side declared in a
 * file the plan's own file imports is recorded too, with that file
 * (`crossFile`), and its build copy imports that file's copy with the side
 * re-rooted on its build source, as an extension's copy imports its
 * parent's. Every other rule is the in-file one. A plan whose sides do not
 * change is returned as it is.
 */
export function withCrossFileJoinedStored(
   plans: readonly MaterializePlan[],
   map: SourceMap,
   foreign: ReadonlyMap<string, { plan: MaterializePlan; modelFile: string }>,
   /** Whether a plan with those sides reads the original data ({@link readsInATimeZone}). */
   zoned: (
      plan: MaterializePlan,
      sides: readonly JoinedStoredSide[],
   ) => boolean = () => false,
): MaterializePlan[] {
   const byID = new Map<string, MaterializePlan>([
      ...[...foreign].map(([id, f]) => [id, f.plan] as const),
      ...plans.map((p) => [p.sourceID, p] as const),
   ]);
   const fileOf = (id: string) => foreign.get(id)?.modelFile;
   return plans.map((plan) => {
      const sides = joinedSidesOf(plan, map, byID, fileOf);
      if (!sides.some((j) => j.crossFile)) return plan;
      if (zoned(plan, sides)) {
         return sides.some((j) => !j.carried) ? overOriginals(plan) : plan;
      }
      return { ...plan, joinedStored: sides };
   });
}

/** `plan`, building from the original data: no link to a stored table. */
function overOriginals(plan: MaterializePlan): MaterializePlan {
   const { buildsOver: _over, joinedStored: _joined, ...rest } = plan;
   return { ...rest, readsOriginals: true };
}

/**
 * `plans` with each that builds over one of them that reads the original
 * data reading it too, through a chain of any length: its parent's address
 * moved, and so must its own. A zone in one file already marks both; an
 * argument (`readsWithOtherArguments`) or another file's mark does not.
 */
export function withOriginalsPassedOn(
   plans: readonly MaterializePlan[],
): MaterializePlan[] {
   const marked = new Set(
      plans.flatMap((p) => (p.readsOriginals ? [p.sourceID] : [])),
   );
   const over = (p: MaterializePlan) =>
      (p.buildsOver !== undefined && marked.has(p.buildsOver.sourceID)) ||
      !!p.joinedStored?.some((j) => !j.carried && marked.has(j.sourceID));
   for (let size = -1; size !== marked.size; ) {
      size = marked.size;
      for (const p of plans) if (over(p)) marked.add(p.sourceID);
   }
   return plans.map((p) =>
      marked.has(p.sourceID) && !p.readsOriginals ? overOriginals(p) : p,
   );
}

/**
 * The sourceIDs of the sources `plans`' builds (and, for one that stores its
 * own output, the builds reading its table) reach through a join, declared
 * in another file than the plan's: the candidates
 * {@link withCrossFileJoinedStored} asks their files' companions about.
 */
export function crossFileJoinedCandidates(
   plans: readonly MaterializePlan[],
   map: SourceMap,
): Set<string> {
   const out = new Set<string>();
   for (const plan of plans) {
      const own = declarationOf(map.node(plan.sourceID)?.def as SourceDefLike);
      if (!own) continue;
      const reached = new Set<string>();
      joinedSidesOf(plan, map, {
         get: (id) => {
            reached.add(id);
            return undefined;
         },
      });
      for (const id of reached) {
         const declaration = declarationOf(map.node(id)?.def as SourceDefLike);
         if (declaration && declaration.url !== own.url) out.add(id);
      }
   }
   return out;
}

/** The plans a join's side is looked up in. */
type PlansByID = Pick<ReadonlyMap<string, MaterializePlan>, "get">;

/** One plan's joined stored sides ({@link recordJoinedStored}). */
function joinedSidesOf(
   plan: MaterializePlan,
   map: SourceMap,
   byID: PlansByID,
   crossFileOf?: (sourceID: string) => string | undefined,
): JoinedStoredSide[] {
   const reads = joinsTheBuildReads(plan, map);
   const sides = joinedStoredSides(plan, reads, map, byID, crossFileOf);
   if (!storesOwnOutput(plan)) return sides;
   // Both sets at once, so a side either set joins with arguments stays on
   // its origin for both.
   const read = new Set(sides.map((j) => j.sourceID));
   return joinedStoredSides(
      plan,
      [...reads, ...map.joinsOf(plan.sourceID)],
      map,
      byID,
      crossFileOf,
   ).map((j) => (read.has(j.sourceID) ? j : { ...j, carried: true }));
}

/**
 * The planned sides `plan`'s build copy re-roots for `joins`, at any depth
 * ({@link recordJoinedStored}): each declared in the plan's own file, or,
 * given `crossFileOf`, in the file it names for the side.
 */
function joinedStoredSides(
   plan: MaterializePlan,
   joins: readonly SourceJoin[],
   map: SourceMap,
   byID: PlansByID,
   crossFileOf?: (sourceID: string) => string | undefined,
): JoinedStoredSide[] {
   if (plan.buildsOver?.crossFile) return [];
   const own = declarationOf(map.node(plan.sourceID)?.def as SourceDefLike);
   if (!own) return [];
   const sides = new Map<string, JoinedStoredSide>();
   // A side any join reads with arguments stays on its origin for every
   // join of it: the copy re-roots its whole declaration, so a join with
   // arguments would read the table built with the defaults.
   const withArguments = new Set<string>();
   const seen = new Set<SourceJoin>();
   const visit = (joins: readonly SourceJoin[], depth: number) => {
      if (depth > MAX_JOIN_DEPTH) return;
      for (const join of joins) {
         if (seen.has(join)) continue;
         seen.add(join);
         visit(map.joinedReadsOf(join).joins, depth + 1);
         const side =
            join.sourceID === undefined ? undefined : byID.get(join.sourceID);
         if (side && Object.keys(join.arguments).length > 0) {
            withArguments.add(side.sourceID);
         }
         if (
            !side ||
            side.sourceID === plan.sourceID ||
            side.sourceID === plan.buildsOver?.sourceID ||
            side.pair !== undefined ||
            side.pairBlocks !== undefined ||
            Object.keys(join.arguments).length > 0 ||
            sides.has(side.sourceID)
         ) {
            continue;
         }
         const declaration = declarationOf(
            map.node(side.sourceID)?.def as SourceDefLike,
         );
         if (!declaration) continue;
         const modelFile =
            declaration.url === own.url
               ? undefined
               : crossFileOf?.(side.sourceID);
         if (declaration.url !== own.url && modelFile === undefined) continue;
         sides.set(side.sourceID, {
            sourceID: side.sourceID,
            sourceName: side.sourceName,
            declaration,
            ...(modelFile !== undefined ? { crossFile: { modelFile } } : {}),
         });
      }
   };
   visit(joins, 0);
   for (const id of withArguments) sides.delete(id);
   return [...sides.values()];
}

/**
 * The joins `plan`'s build reads. A query source's build runs its query, so
 * it reads the joins of the source its query reads from (its input), named
 * or written in place (`t extend { join_one: s … } -> { … }`), and of the
 * joins its trailing `extend` adds only those it stores (`inline=`) or its
 * own `where:` reads, since a query over its table reads the rest. Any other
 * source's build reads the joins its stored columns read through (`inline=`)
 * and those its `where:` reads, or all of its joins when the compiler did not
 * record what its `where:` reads.
 */
function joinsTheBuildReads(
   plan: MaterializePlan,
   map: SourceMap,
): readonly SourceJoin[] {
   const joins = map.joinsOf(plan.sourceID);
   const stored = new Set([
      ...(plan.inline ?? []).map((path) => path.split(".")[0]),
      ...plan.columns.flatMap((c) =>
         c.join === undefined ? [] : [c.path?.[0] ?? c.join],
      ),
   ]);
   const node = map.node(plan.sourceID);
   const filtered = map.filterJoinsOf(plan.sourceID);
   if (node?.base?.hop === "query") {
      // The build runs the source's own `where:` too, so a join it reads is
      // read by the build.
      const read = new Set([...(filtered?.joins ?? []), ...stored]);
      return [
         ...map.queryInputJoinsOf(plan.sourceID),
         ...joins.filter((j) => read.has(j.name)),
      ];
   }
   if (!filtered) return joins;
   const read = new Set([...filtered.joins, ...stored]);
   return joins.filter((j) => read.has(j.name));
}

/**
 * Why the source `sourceID` of `modelDef`, which declares `#(materialize)`,
 * builds no table that an extension of it could build over: it has a
 * parameter left unbound (an unreadable parameter surface counts as
 * unbound), or its build cannot be keyed (readsBoundArgument). Undefined
 * when it is not such a source.
 */
export function materializedUnbuiltReason(
   modelDef: { contents?: unknown; sourceRegistry?: unknown },
   sourceID: string,
   /**
    * Whether its file's `export { … }` lists name a source, when the file has
    * lists: an unexported stored source is refused, so it builds no table.
    */
   exported?: (name: string) => boolean,
): string | undefined {
   const map = SourceMap.of(modelDef);
   const def = map.node(sourceID)?.def as PlannedDef | undefined;
   if (!def) return undefined;
   const contents = (modelDef.contents ?? {}) as Record<string, unknown>;
   try {
      if (readMaterializeDeclaration(def, contents) === undefined) {
         return undefined;
      }
   } catch {
      return undefined;
   }
   if (freeParameterRefusal("", def) !== undefined) return UNBUILT_PARENT;
   const name = parseSourceID(sourceID)?.name;
   if (exported && name !== undefined && !exported(name)) {
      return UNEXPORTED_PARENT;
   }
   return unkeyableInChain(map, sourceID) !== undefined
      ? UNKEYABLE_PARENT
      : undefined;
}

const UNEXPORTED_PARENT =
   "whose table is not built because its file's `export { … }` list leaves it out";

const UNBUILT_PARENT =
   "whose table is not built because it has an unbound parameter";

const UNKEYABLE_PARENT =
   "whose table is not built because it extends a bound invocation that cannot be keyed";

/** The parent refusals an extension is refused over, with why. */
const UNBUILT_BY_REASON: Partial<Record<string, string>> = {
   free_parameter: UNBUILT_PARENT,
   bound_invocation_unkeyable: UNKEYABLE_PARENT,
};

/**
 * Whether an extension's plan links to its stored parent's table, and how
 * ({@link ChainMode}), or why it is refused: there is no third outcome, so
 * an extension is never built by recomputing its parent from raw.
 * Whichever file declares the parent.
 */
type ChainVerdict = { link: ChainMode } | { refuse: string };

/**
 * The {@link StoredParent} a `#(materialize)` parent's plan gives the chain
 * rules: its tier, stored columns, incremental declaration, the terms its
 * build leaves out or that read a given, and its pair layout.
 */
export function storedParentOf(plan: MaterializePlan): StoredParent {
   const pairParent = plan.pair !== undefined || plan.pairBlocks !== undefined;
   const mergeKeys = plan.mergeKeys;
   return {
      sourceID: plan.sourceID,
      sourceName: plan.sourceName,
      columns: plan.columns.map((c) => ({
         dimension: c.dimension,
         column: c.column,
         computed: c.computed,
         ...(c.join !== undefined ? { join: c.join } : {}),
      })),
      ...(isIncremental(plan)
         ? {
              incremental: {
                 ...(plan.persist.watermark !== undefined
                    ? { watermark: plan.persist.watermark }
                    : {}),
                 ...(mergeKeys !== undefined ? { mergeKeys } : {}),
              },
           }
         : {}),
      givenTerms: givenReadTerms(plan).map((t) => t.code),
      leftOutTerms: leftOutWindowTerms(plan.readTimeTerms),
      ...(pairParent ? { pair: { leafKeys: pairLeafContractKeys(plan) } } : {}),
   };
}

/**
 * The planned stored source a stored source's query reads (`b is a -> { … }`,
 * a query over an extension of `a`, named or written in
 * place as `b is a extend { … } -> { … }`), whose table `b`'s build reads in
 * place of `a`'s query. A `#(materialize)` parent is re-rooted on its build
 * source; a `#@ persist` parent only when it stores its own output, as
 * Malloy's own persistence read it. The query may read it through sources between them that are
 * not stored (`mid is a -> { select: * }`, `b is mid -> { … }`): each such
 * hop, a query or a refinement, is carried as written into the build copy,
 * where it reads the re-rooted `a`, so `b` builds over `a`'s table as the
 * direct form does (`between`, their sourceIDs, nearest first, when the
 * walk crossed a query hop; empty for the direct form). Undefined
 * for any other declaration, and when a `#@ persist` source that is not such
 * a table, or a `#@ -persist`, sits between them.
 */
function queryOverStored(
   plan: MaterializePlan,
   map: SourceMap,
   byID: ReadonlyMap<string, MaterializePlan>,
): { parent: MaterializePlan; between: string[] } | undefined {
   const between: string[] = [];
   let from = map.queryInputSourceID(plan.sourceID);
   for (let hops = 0; hops < MAX_QUERY_HOPS; hops++) {
      if (from === undefined) return undefined;
      if (queryHopOptsOut(map, from)) return undefined;
      const chain = map.refinementChain(from);
      for (const id of chain) {
         const planned = byID.get(id);
         if (!planned) {
            between.push(id);
            continue;
         }
         // `between` is the path only past a query hop: the direct form
         // (`b is a -> …`, `b is a_ext -> …`) keeps the path it had.
         return !planned.persistSynonym || storesOwnOutput(planned)
            ? { parent: planned, between: hops === 0 ? [] : between }
            : undefined;
      }
      // No stored source on this segment: carry it, and follow its query.
      from = map.queryInputSourceID(chain[chain.length - 1]);
   }
   return undefined;
}

/** How many query hops {@link queryOverStored} follows to a stored parent. */
const MAX_QUERY_HOPS = 16;

/**
 * Whether a source on the chain a query reads, from `sourceID` up, opts out
 * of its stored table with its own `#@ -persist`: the query, and every
 * source built on that one, recomputes from the warehouse, never reading a
 * stored parent beyond it.
 */
export function queryHopOptsOut(map: SourceMap, sourceID: string): boolean {
   return map.refinementChain(sourceID).some((id) => optsOutOwn(map, id));
}

/**
 * {@link ChainVerdict} for one extension and its stored parent. Linked:
 * a pair whose build reads the parent's table in its own warehouse,
 * an incremental side as {@link chainIncremental} coordinates it, and the
 * parent with no given-reading `where:` and no current-time `where:` its
 * build leaves out. A pair-table parent (an inlined join_many, a path, or
 * blocks) links with `pair`: the build reads it back one row per parent
 * (text/pair_reroot.ts), relying on its leaf key checks; it stays refused
 * with an incremental side. Every other pair is refused, each with why.
 */
export function chainVerdict(
   plan: MaterializePlan,
   parent: StoredParent,
   defs: ChainDefs = {},
): ChainVerdict {
   const incrementalMode = chainIncremental(plan, parent, defs);
   if ("refuse" in incrementalMode) return incrementalMode;
   const terms = parentTermsLeftOut(plan, parent);
   if ("refuse" in terms) return terms;
   return {
      link: {
         ...(incrementalMode.incremental
            ? { incremental: incrementalMode.incremental }
            : {}),
         ...(terms.leftOut.length > 0
            ? { leftOutParentTerms: terms.leftOut }
            : {}),
         // The build re-roots a pair parent on its join put back, which
         // counts each level by its key: it relies on the leaf checks.
         ...(parent.pair ? { pair: { leafKeys: parent.pair.leafKeys } } : {}),
      },
   };
}

/**
 * The terms the parent's build leaves out, which the extension's re-root of
 * the parent leaves out too (`ChainMode.leftOutParentTerms`), or why the
 * extension is refused: the parent's current-time terms holding an upper
 * bound, wherever its build finds them (the re-root edits those inside the
 * parent's declaration; one a base of the parent writes is not in the
 * re-root at all), each applied again at read from its parts.
 *
 * A parent whose `where:` reads a given refuses the extension. The
 * extension's own rows depend on the caller's given: built over the parent's
 * unfiltered table with the term applied again at read, it would be right
 * only where its table keeps every column the term reads, and one that
 * aggregates such a column away would give every caller the all-values
 * answer. One shared table cannot serve every caller, so it answers live.
 */
function parentTermsLeftOut(
   plan: MaterializePlan,
   parent: StoredParent,
): { leftOut: { code: string; at: TermUse[] }[] } | { refuse: string } {
   // The parent's own term, or one the extension inherits from a source
   // between them: either way its rows depend on the caller's given.
   const given =
      parent.givenTerms[0] ??
      givenReadTerms(plan).find((t) => t.inherited)?.code;
   if (given !== undefined) {
      return {
         refuse:
            `whose \`where: ${given}\` reads a given, so the extension's ` +
            `own rows depend on the caller's given and one shared table cannot ` +
            `serve every caller; it answers live`,
      };
   }
   return { leftOut: parent.leftOutTerms };
}

function isIncremental(p: MaterializePlan): boolean {
   return (
      p.mergeKeys !== undefined ||
      Object.keys(p.persist).some((k) => INCREMENTAL_KEYS.includes(k))
   );
}

/**
 * How an incremental extension's refresh follows its parent's table, decided
 * at plan ({@link ChainMode.incremental}), or why the pair is refused. A
 * full extension of an incremental parent needs nothing recorded: the run
 * rebuilds a reader whenever its parent's table moves (`rebuildReaders`).
 *  - `delta`: the extension's watermark is its parent's, the same stored
 *    column, or the parent is refreshed in full: its delta reads the
 *    parent's table, starting no later than the parent's own delta this run.
 *  - `reseed_on_parent_change`: both incremental on different watermarks,
 *    so a range of the extension's cannot be told which rows of the parent's
 *    moved: it is rebuilt in full over the parent's table whenever that
 *    table changed, and the package warns.
 */
function chainIncremental(
   plan: MaterializePlan,
   parent: StoredParent,
   defs: ChainDefs,
): { incremental?: ChainMode["incremental"] } | { refuse: string } {
   const own = isIncremental(plan);
   const theirs = parent.incremental !== undefined;
   if (!own && !theirs) return {};
   // A pair delta replaces whole parents and is open above; a watermark range
   // through a pair's re-root is unproven.
   if (parent.pair || plan.pair || plan.pairBlocks) {
      return {
         refuse:
            "and a pair table (an inlined join_many) on either side cannot " +
            "have its incremental refresh coordinated with the other, so " +
            "neither may be incremental",
      };
   }
   if (!own) return {};
   if (!parent.incremental) return { incremental: { coordinate: "delta" } };
   const { watermark: parentWatermark, mergeKeys: parentMergeKeys } =
      parent.incremental;
   const ownWatermark = plan.persist.watermark;
   return {
      incremental: {
         coordinate:
            parentWatermark !== undefined &&
            sameStoredColumn(plan, parent, ownWatermark, parentWatermark, defs)
               ? "delta"
               : "reseed_on_parent_change",
         ...(parentWatermark !== undefined ? { parentWatermark } : {}),
         ...(parentMergeKeys !== undefined ? { parentMergeKeys } : {}),
      },
   };
}

/**
 * The compiled sources a chain's incremental rule compares a computed
 * watermark on ({@link sameStoredColumn}): the extension's and its
 * parent's. One that is missing proves no computed watermark the same.
 */
export interface ChainDefs {
   own?: unknown;
   parent?: unknown;
}

/**
 * Whether the extension's field `own` is its parent's field `theirs` read
 * through: one name, stored under it on both tables, computed on both or
 * neither, and, when computed, defined alike ({@link sameComputedDefinition}).
 * An extension that renames the parent's field away and declares another of
 * the name computes it from whatever it likes: `loaded_at is event_time`
 * over a parent's `loaded_at is ingest_time` is another column, and a delta
 * coordinated on the parent's start would not re-read the rows the parent's
 * refresh restated, so a late event below the extension's own start would
 * be missed. A watermark renamed on the way, or one whose definition cannot
 * be read, is not proven the same column, so it reseeds: correct, at a full
 * rebuild's cost.
 */
function sameStoredColumn(
   plan: MaterializePlan,
   parent: StoredParent,
   own: string | undefined,
   theirs: string,
   defs: ChainDefs,
): boolean {
   if (own !== theirs) return false;
   const ours = plan.columns.find((c) => c.dimension === own && !c.join);
   const parents = parent.columns.find(
      (c) => c.dimension === theirs && !c.join,
   );
   if (
      ours === undefined ||
      parents === undefined ||
      ours.column !== parents.column ||
      ours.computed !== parents.computed
   ) {
      return false;
   }
   if (!ours.computed) return true;
   return sameComputedDefinition(defs.own, defs.parent, own);
}

/**
 * Whether `a` and `b` each compute the field `name` alike: the same type
 * and expression, less where the source text wrote it, and the same for
 * every computed field it reads by a bare name, down to the columns they
 * read, and for every join it reads through (`j.ts`), compared whole, so a
 * redefined input or join differs too. Each field and join is compared
 * once, by its own definition with each field it reads named rather than
 * unfolded, so a definition that reads one input many ways costs no more
 * than its fields. False when either is not a computed field there.
 */
export function sameComputedDefinition(
   a: unknown,
   b: unknown,
   name: string,
): boolean {
   const left = computedFields(a);
   const right = computedFields(b);
   if (left === undefined || right === undefined) return false;
   if (left.get(name)?.e === undefined) return false;
   const compared = new Set<string>();
   const joinsCompared = new Set<string>();
   const pending = [name];
   while (pending.length > 0) {
      const field = pending.pop()!;
      if (compared.has(field)) continue;
      compared.add(field);
      const ours = localDefinition(left, field);
      const theirs = localDefinition(right, field);
      if (ours.text !== theirs.text) return false;
      pending.push(...ours.reads);
      const joins = [...ours.joins];
      while (joins.length > 0) {
         const join = joins.pop()!;
         if (joinsCompared.has(join)) continue;
         joinsCompared.add(join);
         const oursJoin = joinDefinition(left, join);
         if (oursJoin.text !== joinDefinition(right, join).text) return false;
         // What its condition reads by name is the extension's own field
         // or join, which may be defined differently under the same text.
         pending.push(...oursJoin.reads);
         joins.push(...oursJoin.joins);
      }
   }
   return true;
}

/**
 * A join's whole definition as text, less where the source text wrote it,
 * or one marked unknown when `name` is no join of the source; with the
 * source's fields (`reads`), computed or plain, and other joins (`joins`)
 * it names anywhere in it, such as a condition's `j.k = key_dim`, which the
 * caller compares by their own definitions (a plain one by the column it
 * reads, so a rename that points the name at another column differs). A
 * name the joined source's own fields happen to share is compared too: at
 * worst a reseed, never a wrong delta.
 */
function joinDefinition(
   fields: ReadonlyMap<string, FieldLike>,
   name: string,
): { text: string; reads: string[]; joins: string[] } {
   const reads: string[] = [];
   const joins: string[] = [];
   const f = fields.get(name);
   if (f === undefined || f.join === undefined) {
      return { text: JSON.stringify({ unknown: name }), reads, joins };
   }
   const walk = (node: unknown): void => {
      if (Array.isArray(node)) {
         node.forEach(walk);
         return;
      }
      if (node === null || typeof node !== "object") return;
      const n = node as Record<string, unknown>;
      const path = n.node === "field" && Array.isArray(n.path) ? n.path : [];
      const head = path[0];
      if (typeof head === "string" && head !== name) {
         const target = fields.get(head);
         // Plain or computed: either is the extension's own field, which
         // a rename can point at another column under the same name.
         if (path.length === 1 && target !== undefined) reads.push(head);
         if (path.length > 1 && target?.join !== undefined) joins.push(head);
      }
      Object.values(n).forEach(walk);
   };
   walk(f);
   return { text: JSON.stringify(locationless(f)), reads, joins };
}

function locationless(node: unknown): unknown {
   if (Array.isArray(node)) return node.map(locationless);
   if (node === null || typeof node !== "object") return node;
   const n = node as Record<string, unknown>;
   const out: Record<string, unknown> = {};
   for (const key of Object.keys(n).sort()) {
      if (key === "at" || key === "location") continue;
      out[key] = locationless(n[key]);
   }
   return out;
}

/** `def`'s fields by the name a query reads each by. */
function computedFields(def: unknown): Map<string, FieldLike> | undefined {
   const fields = (def as SourceDefLike | undefined)?.fields;
   if (!Array.isArray(fields)) return undefined;
   const byName = new Map<string, FieldLike>();
   for (const raw of fields) {
      const field = raw as FieldLike;
      const as = typeof field.as === "string" ? field.as : field.name;
      if (typeof as === "string") byName.set(as, field);
   }
   return byName;
}

/**
 * One field's definition as text, with each field it reads by a bare name
 * left named, the computed fields among those (`reads`), and the joins it
 * reads through by a longer path (`joins`), which the caller compares
 * whole: a plain field is the column it reads, a missing one is marked
 * unknown.
 */
function localDefinition(
   fields: ReadonlyMap<string, FieldLike>,
   name: string,
): { text: string; reads: string[]; joins: string[] } {
   const reads: string[] = [];
   const joins: string[] = [];
   const f = fields.get(name);
   if (f === undefined) {
      return { text: JSON.stringify({ unknown: name }), reads, joins };
   }
   if (f.e === undefined) {
      return { text: JSON.stringify({ column: f.name }), reads, joins };
   }
   const canonical = (node: unknown): unknown => {
      if (Array.isArray(node)) return node.map(canonical);
      if (node === null || typeof node !== "object") return node;
      const n = node as Record<string, unknown>;
      const path = n.node === "field" && Array.isArray(n.path) ? n.path : [];
      if (path.length > 1 && typeof path[0] === "string") {
         joins.push(path[0]);
         return { field: path };
      }
      if (path.length === 1 && typeof path[0] === "string") {
         const read = path[0];
         const target = fields.get(read);
         if (target?.e !== undefined) {
            reads.push(read);
            return { field: read };
         }
         return {
            field:
               target === undefined
                  ? { unknown: read }
                  : { column: target.name },
         };
      }
      const out: Record<string, unknown> = {};
      for (const key of Object.keys(n).sort()) {
         if (key === "at" || key === "location") continue;
         out[key] = canonical(n[key]);
      }
      return out;
   };
   const text = JSON.stringify({ type: f.type, e: canonical(f.e) });
   return { text, reads, joins };
}

/**
 * The refusal of an extension table `plan` that cannot be built over its
 * parent's table (`parentName`, when known), as `upstream_table_unusable`
 * with `why`: it answers live and is never built over the raw chain.
 */
export function extensionRefusal(
   plan: Pick<MaterializePlan, "sourceName" | "sourceID" | "persist">,
   parentName: string | undefined,
   why: string,
): MaterializeRefusal {
   return materializeRefusal(
      plan,
      `it extends ${parentName ? `'${parentName}'` : "a #(materialize) parent"}, ${why}; ` +
         `an extension table is built over its parent's table or not at all, ` +
         `never by recomputing its parent from the warehouse`,
      { refused: UPSTREAM_TABLE_UNUSABLE_REASON },
   );
}

/**
 * For each plan with no parent in its own file, where its chain enters
 * another file (across files): the first source it is built on, through
 * `extend` and renames only as {@link chainExtensionTables} walks a chain,
 * that is declared in another file, with the declarations from just below
 * it down to the plan's own, all in the plan's file. The walk stops at a
 * declaration of the plan's own file that declares `#(materialize)`: that
 * one is this file's to chain on. Which source of the other file the plan
 * builds over is that file's to say ({@link chainWithinFile}). Plans whose
 * chain never enters another file are not listed.
 */
export function crossFileEntries(
   plans: readonly MaterializePlan[],
   contents: Record<string, unknown>,
   /**
    * The rest of the model's compile: an imported base of a table-backed
    * source is resolved through its source registry and imports (Malloy
    * records no `extends` for one, see `inferredExtendedSource`).
    */
   model: ModelContext = {},
): {
   plan: MaterializePlan;
   entry: { sourceID: string; url: string };
   path: TermUse[];
   /** A query's base, chained only over a table of its own output. */
   queryHop?: true;
}[] {
   const map = SourceMap.of({ ...model, contents });
   const declarationOfID = (sourceID: string) => {
      const def = map.node(sourceID)?.def as SourceDefLike | undefined;
      return def ? declarationOf(def) : undefined;
   };
   const declares = (sourceID: string) =>
      declaresMaterialize(map, contents, sourceID);
   const out: ReturnType<typeof crossFileEntries> = [];
   for (const plan of plans) {
      if (plan.buildsOver || plan.readsOriginals) continue;
      const own = declarationOfID(plan.sourceID);
      if (!own) continue;
      // A `#@ persist` source is its own build (see chainExtensionTables): it
      // reads another file's source's table only through its query.
      // A query's base in another file: chained over a `#(materialize)`
      // source, or a `#@ persist` one whose table is its own output
      // (crossFileParents), never refused for it.
      const input = map.queryInputSourceID(plan.sourceID);
      if (input !== undefined) {
         // The query may read it through unstored query-shaped sources of
         // this file (`mid is a -> { select: * }`), carried in the copy as
         // written (queryOverStored): the walk goes on through each one,
         // and they are the path when it does.
         const walked: (TermUse | undefined)[] = [];
         let from: string | undefined = input;
         walk: for (
            let hops = 0;
            from !== undefined && hops < MAX_QUERY_HOPS;
            hops++
         ) {
            // A `#@ -persist` anywhere on the chain from the query's base, in
            // this file or beyond it, keeps the query on the warehouse.
            if (queryHopOptsOut(map, from)) break;
            const segment = map.refinementChain(from);
            for (const id of segment) {
               const url = parseSourceID(id)?.url;
               if (url === undefined) break walk;
               if (url !== own.url) {
                  out.push({
                     plan,
                     entry: { sourceID: id, url },
                     path:
                        hops === 0 ? [] : ([...walked].reverse() as TermUse[]),
                     queryHop: true,
                  });
                  break walk;
               }
               if (declares(id)) break walk;
               walked.push(declarationOfID(id));
            }
            from = map.queryInputSourceID(segment[segment.length - 1]);
            // A source carried past a query hop is written in the copy, so
            // it must be found in this file's text.
            if (walked.some((d) => d === undefined)) break;
         }
         continue;
      }
      if (plan.persistSynonym) continue;
      const chain = map.refinementChain(plan.sourceID);
      const below: string[] = [];
      for (let i = 1; i < chain.length; i++) {
         const baseID = chain[i];
         below.push(chain[i - 1]);
         const url = parseSourceID(baseID)?.url;
         if (url === undefined) break;
         if (url !== own.url) {
            const path = below.reverse().map(declarationOfID);
            // An opt-out from the entry up to the first stored source there
            // keeps the extension on the warehouse.
            const optedOut = (() => {
               for (const id of map.refinementChain(baseID)) {
                  if (declares(id)) return false;
                  if (optsOutOwn(map, id)) return true;
               }
               return false;
            })();
            if (
               !optedOut &&
               path.every((d) => d !== undefined && d.url === own.url)
            ) {
               out.push({
                  plan,
                  entry: { sourceID: baseID, url },
                  path: path as TermUse[],
               });
            }
            break;
         }
         if (declares(baseID)) break;
         if (optsOutOwn(map, baseID)) break;
      }
   }
   return out;
}

export interface ModelContext {
   sourceRegistry?: unknown;
   imports?: unknown;
}

/**
 * Whether the chain from `fromSourceID` (itself included), through `extend`
 * and renames in any file, reaches a source that declares `#(materialize)`
 * or its own `#@ persist`: a persisted upstream an extension of it would
 * otherwise recompute. Read in the importing model's compile (`contents`),
 * which holds every source on the chain.
 */
export function chainReachesPersisted(
   contents: Record<string, unknown>,
   fromSourceID: string,
   model: ModelContext = {},
): boolean {
   const map = SourceMap.of({ ...model, contents });
   const chain = map.refinementChain(fromSourceID);
   for (const sourceID of chain) {
      const def = map.node(sourceID)?.def as PlannedDef | undefined;
      if (!def) return false;
      if (declaresMaterialize(map, contents, sourceID)) return true;
   }
   // Fails closed: a refinement the walk did not follow (past the hop limit,
   // or around a cycle) may reach one.
   const end = map.node(chain[chain.length - 1])?.base;
   return end !== undefined && end.hop !== "query";
}

/**
 * Whether the source `sourceID` declares `#(materialize)` itself, planned or
 * refused; an unreadable declaration counts as one. A chain walk stops at
 * such a source: whether it is a parent is its own file's plan to say.
 */
function declaresMaterialize(
   map: SourceMap,
   contents: Record<string, unknown>,
   sourceID: string,
): boolean {
   const def = map.node(sourceID)?.def as PlannedDef | undefined;
   if (!def) return false;
   try {
      return readMaterializeDeclaration(def, contents) !== undefined;
   } catch {
      return true;
   }
}

/**
 * The sources of one file a chain entering it at `entrySourceID` is built
 * on (across files), nearest first, read in that file's own compile:
 * the entry, then each source it is built on through `extend` and renames
 * only, declared in the same file. Each with its declaration and the
 * declarations from just below it down to the entry (root first), which
 * the chain's path in the importing file continues.
 *
 * With `throughQueries`, for a query over a `#@ persist` source, the walk
 * also goes on through each query-shaped source of the file that is not
 * stored (`mid is daily -> { select: * }`), to the source its query reads,
 * as {@link queryOverStored} walks one file: the sources between are
 * carried in the parent file's copy as written.
 */
export function chainWithinFile(
   modelDef: { contents?: unknown; sourceRegistry?: unknown },
   entrySourceID: string,
   options: { throughQueries?: boolean } = {},
): { sourceID: string; declaration: TermUse; path: TermUse[] }[] {
   const map = SourceMap.of(modelDef);
   const declarationOfID = (sourceID: string) => {
      const def = map.node(sourceID)?.def as SourceDefLike | undefined;
      return def ? declarationOf(def) : undefined;
   };
   const out: ReturnType<typeof chainWithinFile> = [];
   const url = parseSourceID(entrySourceID)?.url;
   const below: TermUse[] = [];
   let from: string | undefined = entrySourceID;
   for (let hops = 0; from !== undefined && hops < MAX_QUERY_HOPS; hops++) {
      const segment = map.refinementChain(from);
      for (const sourceID of segment) {
         const declaration = declarationOfID(sourceID);
         if (!declaration || declaration.url !== url) return out;
         // A source that opts out with `#@ -persist` keeps everything built
         // on it on the warehouse: the walk never passes it to a stored
         // parent.
         if (optsOutOwn(map, sourceID)) return out;
         out.push({ sourceID, declaration, path: [...below].reverse() });
         below.push(declaration);
      }
      if (!options.throughQueries) break;
      from = map.queryInputSourceID(segment[segment.length - 1]);
   }
   return out;
}

/**
 * A file a chain passes through on its way to a parent in a file beyond it
 * (across files), read in that file's own compile from the source the
 * chain enters it at: the declarations of the sources it walks there
 * ({@link chainWithinFile}), root first; whether any of them declares
 * `#(materialize)` itself (`declares`), planned or refused, so the file is no
 * pass-through; and the source the walk leaves the file at, by `extend` or a
 * rename, when it does (`next`). No `next` means the chain ends in the file,
 * at a table or a query-shaped hop.
 */
export function chainThroughFile(
   modelDef: { contents?: unknown; sourceRegistry?: unknown },
   entrySourceID: string,
): {
   declarations: TermUse[];
   declares: boolean;
   next?: { sourceID: string; url: string };
} {
   const walked = chainWithinFile(modelDef, entrySourceID);
   const map = SourceMap.of(modelDef);
   const contents = (modelDef.contents ?? {}) as Record<string, unknown>;
   const declarations = walked.map((w) => w.declaration).reverse();
   const declares = walked.some((w) =>
      declaresMaterialize(map, contents, w.sourceID),
   );
   const last = walked[walked.length - 1];
   const base = last ? map.node(last.sourceID)?.base : undefined;
   const url =
      base && base.hop !== "query" && base.sourceID !== undefined
         ? parseSourceID(base.sourceID)?.url
         : undefined;
   return {
      declarations,
      declares,
      ...(url !== undefined && url !== last?.declaration.url
         ? { next: { sourceID: base!.sourceID!, url } }
         : {}),
   };
}

/**
 * A pair table whose `refresh="incremental"` is not honoured, as a package
 * warning: it is built, served, and rebuilt in full on every refresh (the
 * `unservable` tier: well-formed, not honoured here).
 */
export function pairFullRefreshFinding(
   plan: Pick<MaterializePlan, "sourceName">,
   reason: string,
   model: string,
): PackageAnnotationFinding {
   return {
      route: MATERIALIZE_ROUTE,
      outcome: "unservable",
      code: MATERIALIZE_PAIR_FULL_REFRESH_CODE,
      message:
         `#(materialize) on source "${plan.sourceName}" declares ` +
         `refresh="incremental", but its pair table is rebuilt in full on ` +
         `every refresh: ${reason}.`,
      subject: plan.sourceName,
      model,
   };
}

/**
 * An inlined join_one whose stored columns include one live types as
 * warehouse-native or JSON, as a package warning: it builds and serves, but
 * no stored declaration reads that column back as live's, so the served
 * copy leaves it out of the join's record and only a query reading it
 * answers live; a source whose own field (a measure, say) reads it cannot
 * compile its copy without it, so that source answers live as a whole
 * (the `unservable` tier: well-formed, not honoured here).
 * `contents` is the author's compiled model's.
 */
export function inlineColumnLiveFinding(
   plan: Pick<MaterializePlan, "sourceName" | "sourceID" | "columns">,
   contents: Readonly<Record<string, unknown>>,
   model: string,
): PackageAnnotationFinding | undefined {
   const joined = plan.columns.filter(
      (c) => c.join !== undefined && c.path === undefined,
   );
   if (joined.length === 0) return undefined;
   const joins = SourceMap.of({ contents }).joinsOf(plan.sourceID);
   const named: string[] = [];
   for (const c of joined) {
      const join = joins.find(
         (j) => j.name === c.join && j.relationship === "one",
      );
      if (!join) continue;
      const type = joinedColumnType(join, c.dimension);
      if (type !== "sql native" && type !== "json") continue;
      const field = join.fields.find((raw) => {
         const f = raw as FieldLike;
         return (typeof f.as === "string" ? f.as : f.name) === c.dimension;
      }) as { accessModifier?: unknown; rawType?: unknown } | undefined;
      const raw = field?.rawType;
      named.push(
         c.access !== undefined || field?.accessModifier !== undefined
            ? "a hidden column"
            : `${backtickedName(`${c.join}.${c.dimension}`)} (${
                 typeof raw === "string" ? raw : type
              })`,
      );
   }
   if (named.length === 0) return undefined;
   return {
      route: MATERIALIZE_ROUTE,
      outcome: "unservable",
      code: MATERIALIZE_INLINE_COLUMN_LIVE_CODE,
      message:
         `#(materialize) on source "${plan.sourceName}" stores ${named.join(", ")} ` +
         "of an inlined join, whose type no stored column reads back as live " +
         "answers it, so a query that reads " +
         (named.length === 1 ? "it" : "one of them") +
         " is answered live, or every query on the source when one of its " +
         "own fields reads " +
         (named.length === 1 ? "it" : "one") +
         "; other queries are answered from its table.",
      subject: plan.sourceName,
      model,
   };
}

/**
 * An incremental extension that refreshes by range replace (no `merge_key=`)
 * over a parent that merges by key, following it by delta, as a package
 * warning: a row whose watermark the parent's merge moves leaves its old copy
 * in the extension, whose range replace deletes only the range it reads. Not
 * refused: it is the extension's own contract over raw, which keeps a moved
 * row's old copy the same way.
 */
export function extensionKeepsMovedRowsFinding(
   plan: Pick<MaterializePlan, "sourceName" | "mergeKeys" | "buildsOver">,
   model: string,
): PackageAnnotationFinding | undefined {
   const parent = plan.buildsOver;
   const incremental = parent?.mode.incremental;
   if (
      incremental?.coordinate !== "delta" ||
      incremental.parentMergeKeys === undefined ||
      plan.mergeKeys !== undefined
   ) {
      return undefined;
   }
   const parentKey = `merge_key=${JSON.stringify(incremental.parentMergeKeys)}`;
   return {
      route: MATERIALIZE_ROUTE,
      outcome: "unservable",
      code: MATERIALIZE_EXTENSION_KEEPS_MOVED_ROWS_CODE,
      message:
         `#(materialize) on source "${plan.sourceName}" refreshes by range ` +
         `replace (it declares no merge_key=), over its parent ` +
         `"${parent!.sourceName}", which merges by ${parentKey}: a row ` +
         `whose watermark the parent's ` +
         `merge moves keeps its old copy in "${plan.sourceName}", since a ` +
         `range replace deletes only the range it reads. That is its own ` +
         `contract over raw too; declare ${parentKey} on it to replace ` +
         `such a row instead.`,
      subject: plan.sourceName,
      model,
   };
}

/**
 * An incremental extension whose watermark is not its incremental parent's,
 * as a package warning: its refresh cannot tell which of its rows a parent's
 * delta moved, so it is rebuilt in full over the parent's table whenever
 * that table changed (`reseed_on_parent_change`), and served.
 */
export function extensionFullRefreshFinding(
   plan: Pick<
      MaterializePlan,
      "sourceName" | "persist" | "buildsOver" | "columns"
   >,
   model: string,
   defs: ChainDefs = {},
): PackageAnnotationFinding | undefined {
   const parent = plan.buildsOver;
   const incremental = parent?.mode.incremental;
   if (incremental?.coordinate !== "reseed_on_parent_change") return undefined;
   const own = plan.persist.watermark;
   // The extension stores a computed watermark of the parent's name, which
   // the parent computes too, defined differently: it declares it again,
   // or redefines a field or join it reads (sameStoredColumn). Anything
   // else of one name (a watermark it does not store, say) is the generic
   // case. Worked out here from the compiled sources, so the plan carries
   // nothing more for it.
   const redefined =
      own !== undefined &&
      own === incremental.parentWatermark &&
      plan.columns.some((c) => c.dimension === own && !c.join && c.computed) &&
      computedFields(defs.parent)?.get(own)?.e !== undefined &&
      !sameComputedDefinition(defs.own, defs.parent, own);
   const why = redefined
      ? `its watermark "${own}" has the name of the parent's watermark but ` +
        `not its definition (the extension defines "${own}", or a field ` +
        `or join it reads, differently), so it is another column and a ` +
        `delta of its own cannot tell which of its rows the parent's ` +
        `refresh moved. To refresh it by delta, its watermark must read as ` +
        `the parent's "${own}" does: inherit "${own}", and the fields and ` +
        `joins it reads, as the parent defines them, keeping any other ` +
        `computation under another name.`
      : `its watermark ${own !== undefined ? `"${own}"` : "(none)"} is not ` +
        `the same stored column as the parent's watermark ` +
        `"${incremental.parentWatermark ?? "(none)"}", so a delta of its own ` +
        `cannot tell which of its rows the parent's refresh moved. Declare ` +
        `the parent's watermark on the extension, unrenamed, to refresh it ` +
        `by delta.`;
   return {
      route: MATERIALIZE_ROUTE,
      outcome: "unservable",
      code: MATERIALIZE_EXTENSION_FULL_REFRESH_CODE,
      message:
         `#(materialize) on source "${plan.sourceName}" declares ` +
         `refresh="incremental", but it is rebuilt in full over its parent ` +
         `"${parent!.sourceName}"'s table whenever that table changes: ` +
         why,
      subject: plan.sourceName,
      model,
   };
}
