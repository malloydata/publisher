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

import { refusalKey, tierOf } from "./refusal_key";
import { freshnessValueProblem } from "../../annotation_reader";
import { createHash } from "crypto";
import {
   CARRIED_KEYS,
   MATERIALIZE_ROUTE,
   PAIR_PARENT_ROW,
   PAIR_WATERMARK,
   PAIR_LANE_COLUMN,
   PAIR_BLOCK_WATERMARK,
   buildSourceName,
   pairKeyChecks,
   givenReadTerms,
   type SourceDefLike,
   type FieldLike,
} from "./build_file_generator";
import {
   readNotes,
   placementOf,
   persistAnnotationFields,
   tableOwnerOf,
   EMPTY_STORAGE_REASON,
   type RouteTag,
} from "./declaration";
import { incrementalDeclarationRejections } from "./incremental_policy";
import { writtenIncrementalKeys } from "./incremental_declaration";
import {
   ENV_REFERENCE_REASON,
   tableNameProblem,
} from "./persist_annotation_validation";
import {
   boundInvocationReason,
   readsBoundArgument,
   unkeyableInChain,
   unboundParameterNamesOf,
   unboundParameterReason,
} from "./persist_source_fields";
import { declaredNotes } from "../../governance/ir/declared_notes";
import {
   routeOfNote,
   PUBLISHER_ROUTES,
   MATERIALIZE_INVALID_CODE,
   MATERIALIZE_KEYS,
   MATERIALIZE_NOT_BUILT_CODE,
   nearestKey,
   type PackageAnnotationFinding,
} from "../../annotation_reader";
import { Annotations, isAtomic } from "@malloydata/malloy";
import { hiddenAccess } from "../../governance/ir/compiled_model";
import {
   describeKeyType,
   keyTypeProblem,
   nativeBigintCast,
   type KeySide,
   type KeyType,
} from "../../governance/ir/key_type";
import {
   argumentsOtherThanDefaults,
   keyColumnsOf,
} from "../../governance/ir/source_graph";
import { persistBuildSourceName } from "../text/persist_companion";
import {
   SourceMap,
   type FieldJoinReads,
   type SourceJoin,
} from "../text/source_map";
import {
   pairLeafContractKeys,
   pairLevelRowColumn,
   splitSourceID,
   type MaterializeColumn,
   type LeftOutDimension,
   type CallerInput,
   type MaterializePair,
   type MaterializePairBlocks,
   type MaterializePlan,
   type InlineCollationKey,
   type InlineUniquenessCheck,
   type ChainMode,
   type StoredParent,
   type PersistRerootParent,
} from "../domain/table_plans";
import { UPSTREAM_TABLE_UNUSABLE_REASON } from "./downstream_upstreams";
import {
   currentTimeFields,
   givenReadingFields,
   withinDeclaration,
   classifyWhereTerms,
} from "./persist_dynamic_terms";
import { callerIndependent, type FieldDependence } from "../../probe_compiler";
import {
   declarationOf,
   givenWhereNotOwnReason,
   readTimeTermsOf,
   withDeclaration,
} from "./materialize_read_time";
import type { MalloyRange, TermUse } from "../domain/read_time_terms";
import { capabilitiesOf, describeDialects } from "../domain/dialect";
import { dialectReadsCollations } from "../domain/column_contract";
import type { RefusedReason } from "../domain/types";
import {
   rollingWindowTerms,
   leftOutTermReadElsewhere,
   leftOutWindowTerms,
} from "./rolling_window";

/**
 * The keys carried as a group of string properties (`freshness.window="24h"`,
 * `queryMetadata.team="ops"`), as `#@ persist` reads them.
 */
const CARRIED_GROUPS = ["freshness", "queryMetadata"] as const;

/** The keys of a `freshness` group. */
const FRESHNESS_PROPERTIES: ReadonlySet<string> = new Set([
   "window",
   "fallback",
]);

/** A property name inside a carried group that the persist line can hold bare. */
const PLAIN_PROPERTY = /^[A-Za-z_][A-Za-z0-9_]*$/;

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
   const hash = createHash("sha256").update(sourceName).digest("hex");
   return `${folded || "source"}_${hash.slice(0, 8)}`;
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
/**
 * The code on the warning for an incremental extension that rebuilds in full
 * whenever its parent's table changes ({@link extensionFullRefreshFinding}).
 */
const MATERIALIZE_EXTENSION_FULL_REFRESH_CODE =
   "materialize-extension-full-refresh";
/**
 * The code on the warning for a range-replace extension of a `merge_key=`
 * parent ({@link extensionKeepsMovedRowsFinding}).
 */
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

/** The code of a `#(materialize)` key outside the route's closed set. */
const MATERIALIZE_UNKNOWN_KEY_CODE = "materialize-unknown-key";

/** What a `watermark=[…]` list anywhere but an incremental pair table is told. */
const WATERMARK_LIST_REASON =
   "#(materialize) `watermark=` takes a list only on an incremental pair " +
   "table (an inlined join_many); name one dimension";

/** The code of a `#(materialize)` key the route no longer reads. */
const MATERIALIZE_RETIRED_KEY_CODE = "materialize-retired-key";

/** The code of a `#(materialize)` line that does not parse. */
const MATERIALIZE_UNPARSEABLE_CODE = "materialize-unparseable";

/** A declaration the generator could not plan, and why. */
export interface MaterializeRefusal {
   sourceName: string;
   sourceID?: string;
   reason: string;
   /**
    * `malformed`: the declaration is invalid (it does not parse, has an
    * unknown or retired key, a bad value or a contradictory combination), so
    * the finding is `malformed` under this code and fails the publish and the
    * load; `whenRelaxed` is the refusal record it carries.
    * `refused`: a valid declaration Publisher cannot build, its reason and
    * tier in `refusedSources`.
    */
   outcome:
      | { malformed: string; whenRelaxed?: TierRefusal }
      | { refused: TierRefusal };
}

/** A refusal's reason, and the tier the table would have been built in. */
interface TierRefusal {
   reason: RefusedReason;
   tier: "database" | "storage";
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
 * The source's own `#(materialize)` declaration, read from the notes its own
 * statement declares (not inherited: an extension of a materialized source is
 * planned only when it declares its own). `contents` is the compiled model's
 * `contents`, `def` among them (see {@link declaredNotes}). Undefined when the
 * source declares none.
 */
function readMaterializeDeclaration(
   def: SourceDefLike,
   contents: Readonly<Record<string, unknown>> = {},
):
   | {
        tag: RouteTag;
        keys: string[];
        /** Parse errors: a declaration with any is not read at all. */
        errors: string[];
        /** A line read `@env.`, which the reader dropped. */
        readsEnv: boolean;
     }
   | undefined {
   const notes = declaredNotes(def, contents).filter(
      (note) => routeOfNote(note.text) === MATERIALIZE_ROUTE,
   );
   if (notes.length === 0) return undefined;
   const { tag, log } = readNotes(notes, MATERIALIZE_ROUTE);
   return {
      tag,
      keys: [...tag.entries()].map(([key]) => key),
      errors: log
         .filter((entry) => entry.severity === "error")
         .map((entry) => entry.message),
      readsEnv: log.some((entry) => entry.code === "env-reference-dropped"),
   };
}

/**
 * The declaration's retired key (`PUBLISHER_ROUTES.materialize.retiredKeys`),
 * with what to do instead, as a malformed refusal, or undefined.
 */
function retiredKeyRefusal(
   declaration: NonNullable<ReturnType<typeof readMaterializeDeclaration>>,
): string | undefined {
   const retired = PUBLISHER_ROUTES.materialize?.retiredKeys ?? {};
   const key = declaration.keys.find((k) => Object.hasOwn(retired, k));
   if (key === undefined) return undefined;
   return `#(materialize) no longer reads \`${key}=\`; ${retired[key]}`;
}

/**
 * The declaration's key outside the route's closed set, as a malformed
 * refusal, or undefined. A misspelt key must never fall back to a default
 * (a misspelt `storage=` would build into the source's own warehouse), so
 * the source is not built, and the publish is refused.
 */
function unknownKeyRefusal(
   declaration: NonNullable<ReturnType<typeof readMaterializeDeclaration>>,
): string | undefined {
   const unknown = declaration.keys.filter((key) => !MATERIALIZE_KEYS.has(key));
   if (unknown.length === 0) return undefined;
   const near = unknown
      .map((k) => nearestKey(k, MATERIALIZE_KEYS))
      .find((k) => k !== undefined);
   return (
      `#(materialize) does not accept ${unknown.map((k) => `\`${k}=\``).join(", ")}; ` +
      `it reads ${[...CARRIED_KEYS, ...CARRIED_GROUPS, ...PLANNED_KEYS].join(", ")}` +
      (near ? ` (did you mean \`${near}=\`?)` : "")
   );
}

/**
 * The declaration's `#@ persist` keys by key path, or why one cannot be
 * carried: a value of the wrong shape (an array where a string goes would
 * otherwise be dropped silently). Unknown keys are refused first
 * ({@link unknownKeyRefusal}).
 */
function carriedPersistKeys(
   declaration: NonNullable<ReturnType<typeof readMaterializeDeclaration>>,
):
   | { persist: Record<string, string>; watermarks?: string[] }
   | { reason: string; code?: string } {
   const persist: Record<string, string> = {};
   let watermarks: string[] | undefined;
   for (const key of CARRIED_KEYS) {
      if (!declaration.keys.includes(key)) continue;
      // A list of watermark fields is a pair table's (see pairIncremental);
      // the caller refuses it on any other source.
      const list = key === "watermark" ? declaration.tag.array(key) : undefined;
      if (list !== undefined) {
         const names = list.map((i) => i.text());
         if (names.some((n) => typeof n !== "string" || n.trim() === "")) {
            return {
               reason:
                  "#(materialize) `watermark=` must be a string, or a list of " +
                  'field names such as watermark=["updated_at", "items.loaded_at"]',
            };
         }
         watermarks = [...new Set((names as string[]).map((n) => n.trim()))];
         continue;
      }
      const value = declaration.tag.text(key);
      if (value === undefined) {
         return { reason: `#(materialize) \`${key}=\` must be a string` };
      }
      persist[key] = value;
   }
   for (const group of CARRIED_GROUPS) {
      if (!declaration.keys.includes(group)) continue;
      const properties = [...(declaration.tag.tag(group)?.entries() ?? [])];
      if (properties.length === 0) {
         return {
            reason: `#(materialize) \`${group}\` takes properties, as \`${group}.<name>="…"\``,
         };
      }
      if (group === "freshness") {
         const problem = freshnessValueProblem(declaration.tag.tag(group)!);
         if (problem !== undefined)
            return { reason: `#(materialize) ${problem}` };
      }
      for (const [property, value] of properties) {
         const text = value.text();
         // `freshness` is a closed group: `window` and `fallback`.
         if (group === "freshness" && !FRESHNESS_PROPERTIES.has(property)) {
            return {
               reason: `#(materialize) \`freshness.${property}\` is not a key it reads; use freshness.window= or freshness.fallback=`,
               code: MATERIALIZE_UNKNOWN_KEY_CODE,
            };
         }
         if (!PLAIN_PROPERTY.test(property) || text === undefined) {
            return {
               reason: `#(materialize) \`${group}.${property}\` must be a plain name with a string value`,
            };
         }
         persist[`${group}.${property}`] = text;
      }
   }
   return watermarks ? { persist, watermarks } : { persist };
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
 * when the source has no join. `inline` names the inlined joins; `joins` comes
 * from the source map.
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
   return options.foldsCase
      ? withoutCaseFoldedDuplicates(out, (c) => leavable.has(c.dimension))
      : out;
}

/**
 * Whether the table a source builds cannot hold two column names that differ
 * only by case: a `storage=` destination (DuckLake) never can, and on the
 * database tier the dialect says ({@link Capabilities.caseBlindColumnNames}:
 * BigQuery refuses the second, DuckDB renames it to `name_1`, so reading
 * the name reads the other column). A Postgres or Snowflake table holds
 * both, and stores them as before.
 */
function foldsColumnCase(storage: boolean, dialect: unknown): boolean {
   return storage || capabilitiesOf(dialect).caseBlindColumnNames;
}

/**
 * `columns` less each one `leavable` allows whose name another column's
 * equals once case is ignored (`scientific_name is SCIENTIFIC_NAME`).
 * DuckDB, a `storage=` destination and BigQuery ignore the case of a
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
 * A publish failure for a source that inherits a computed dimension named
 * like one of its stored columns but for case (`scientific_name is
 * SCIENTIFIC_NAME` declared in a source it extends), where its table cannot
 * hold both names. The source's own such dimension is left out and computed
 * at read ({@link withoutCaseFoldedDuplicates}), but an inherited one is
 * not in the served copy's text, so the build would fail: the publish fails
 * first, saying how to rename it.
 */
function caseFoldedInheritedDecline(
   def: PlannedDef,
   columns: readonly MaterializeColumn[],
   persist: { storage?: string },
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
   const renames =
      persist.storage === undefined &&
      capabilitiesOf(def.dialect).renamesCaseFoldedColumn;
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
      const where =
         persist.storage !== undefined
            ? `storage destination "${persist.storage}"`
            : `a ${describeDialects(new Set([String(def.dialect)]))} table`;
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
         { malformed: MATERIALIZE_INVALID_CODE },
      );
   }
   return undefined;
}

/** Whether `field` is `column` itself under another name (`x is COLUMN`). */
function isBareReferenceTo(field: FieldLike, column: string): boolean {
   const e = (field as { e?: { node?: unknown; path?: unknown } }).e;
   return (
      e?.node === "field" &&
      Array.isArray(e.path) &&
      e.path.length === 1 &&
      e.path[0] === column
   );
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
 * Which of a materialized source's computed dimensions depend on the caller
 *, from the probe compiler's answers (`probed`, by dimension; absent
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
               `inline= names ${quotedName(j)}, through which a given is read, ` +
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

/** {@link givenWhereNotOwnReason}, for a dimension that reads a given or the current time. */
function dimensionNotOwnReason(
   dimension: string,
   reads: "a given" | "the current time",
): string {
   return (
      `the dimension ${quotedName(dimension)} reads ${reads} and is not ` +
      "declared on this source, so it could not be computed over the " +
      "stored table at read; the source is answered live. To serve it " +
      `from a table, declare the ${reads === "a given" ? "given-reading" : "current-time"} ` +
      "dimension on the materialized source itself"
   );
}

/** A dimension's Malloy type on a compiled source, or "" when unknown. */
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
   const quoted = quotedName(entry);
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
            reason: `inline= names ${quoted}, and ${quotedName(names[k])} is not a join of the source ${quotedName(prev.name)} joins`,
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
               `inline= names ${quoted}, whose ${quotedName(names[k])} is not ` +
               `public on the source ${quotedName(prev.name)} joins, so no ` +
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
               `inline= names ${quoted}, whose ${quotedName(names[k])} reads ` +
               "another connection than the source, so one build query cannot read both",
         };
      }
      const through = next.condition
         ? [...next.condition.joins].filter((j) => j !== next.name)
         : undefined;
      if (!through || through.length > 0 || next.condition?.nested) {
         return {
            reason:
               `inline= names ${quoted}, whose ${quotedName(names[k])} is keyed ` +
               "on another join than the one before it; inline only a path " +
               "whose every join is keyed on the joined source before it",
         };
      }
      if (!next.sourceID || !splitSourceID(next.sourceID)) {
         return {
            reason:
               `inline= names ${quoted}, whose ${quotedName(names[k])} joins a ` +
               "source defined in place; declare it as a source so the served " +
               "copy can read it from the pair table",
         };
      }
      const bound = boundArgumentsRefusal(
         `inline= names ${quoted}, whose ${quotedName(names[k])}`,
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

/** A name as a refusal message shows it, in backticks. */
function quotedName(name: string): string {
   return "`" + name + "`";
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
            ? `another join (${through.map(quotedName).join(", ")})`
            : "another join") +
         ", so a source row could be stored once per row of that join; " +
         "inline only a join keyed on the source's own columns"
      );
   }
   if (join.relationship === "one") {
      const shape = keyShapeRefusal(name, join);
      if (shape) return shape;
   }
   if (!join.sourceID || !splitSourceID(join.sourceID)) {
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

/** A source's table path, when it reads a table (not a query or SQL). */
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
                  `${quotedName(`${join.name}.${c.column}`)} is not a column ` +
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
                  `${"field" in label ? quotedName(label.field) : "its other side"} ` +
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
      `inline= names ${quotedName(name)}, whose key ` +
      `${quotedName(`${name}.${column}`)} is a string the two sides may ` +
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
            `inline= names ${quotedName(name)}, whose key ` +
            `${quotedName(`${name}.${c.column}`)} is ${unproven.what}, which ` +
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
export function inlineKeyColumns(join: SourceJoin): string[] {
   if (join.keyColumn !== undefined) return [join.keyColumn];
   return "components" in join.keyComponents
      ? keyColumnsOf(join.keyComponents.components)
      : [];
}

/**
 * Why an inlined join_one's condition is not a key its uniqueness check can
 * group, or undefined when it is. A whole-`on:` single equality is the key
 * {@link SourceJoin.keyColumn} names, as it always was. Otherwise the
 * condition must be equalities joined by `and` ({@link
 * SourceJoin.keyComponents}): each pins one joined column to one value per
 * source row, or to NULL, which matches nothing, so at most one joined row
 * matches a source row exactly when no combination of those columns with
 * no NULL in it repeats, which is what the check groups. Each shape that is
 * not one is named; a message shows field paths only, never a literal.
 */
function keyShapeRefusal(name: string, join: SourceJoin): string | undefined {
   if (join.keyColumn !== undefined) return undefined;
   const subject = `inline= names ${quotedName(name)}, whose condition`;
   const k = join.keyComponents;
   if ("problem" in k) {
      const reading = (reads: readonly string[]) =>
         reads.length > 0
            ? ` (reading ${reads.map(quotedName).join(", ")})`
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
               `${subject} compares an expression of ${quotedName(name)} rather ` +
               `than one of its fields${reading(k.problem.reads)}, which its ` +
               "uniqueness check cannot group; the join answers live. Compare " +
               "a field of the joined source, or declare the expression as a " +
               "dimension of it"
            );
         case "term":
            return (
               `${subject} has a term that is not an equality between a field ` +
               `of ${quotedName(name)} and a field of this source` +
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
         const key = quotedName(`${name}.${c.column}`);
         return (
            `inline= names ${quotedName(name)}, whose condition compares ` +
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
   const name = quotedName(join.name);
   const one = join.relationship === "one";
   const key = quotedName(`${join.name}.${keyColumn}`);
   const joinedType = sides.joined
      ? describeKeyType(sides.joined)
      : "of no recorded type";
   const named = hop
      ? `inline= names ${quotedName(entry)}, whose ${name}`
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
         ? `${quotedName(label.field)} (${type ? describeKeyType(type) : "of no recorded type"})`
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
   const joinedSource = quotedName(
      splitSourceID(at.join.sourceID ?? "")?.name ?? at.join.name,
   );
   const declare = `declare ${quotedName(at.keyColumn)} in ${joinedSource}`;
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
         ? quotedName(at.label.field)
         : "cast" in at.label
           ? "the cast"
           : "the expression";
   if (noWidth.includes("joined")) {
      const head = `The joined side ${at.key} records no number width, ${never}`;
      const other = at.joining;
      if (other && other.type !== "number") {
         return (
            `${head}, and ${otherName} is a ${other.type}: compare it to a ` +
            `number instead, declaring ${quotedName(at.keyColumn)} in ` +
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
   const source = quotedName(
      splitSourceID(join.sourceID ?? "")?.name ?? join.name,
   );
   const params = bound.map(quotedName).join(", ");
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
   const name = quotedName(names.join("."));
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
                  ? `primary key of ${quotedName(names[k])}'s joined source, `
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
                  : `inline= names ${name}, and ${quotedName(names[k])}'s joined ` +
                    `source has joins off the path (${others.map((j) => quotedName(j.name)).join(", ")}); ` +
                    "a pair table stores only the joins it names",
         };
      }
   }
   const taken = new Set([...columns, ...joined].map((c) => c.column));
   const flags = [
      PAIR_PARENT_ROW,
      PAIR_WATERMARK,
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
   const listed = paths.map((p) => quotedName(p.map((j) => j.name).join(".")));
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
      PAIR_BLOCK_WATERMARK,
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

/** A joined source's field's Malloy type, or "" when it has none. */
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

/** The Malloy types a pair table's watermark can be built over. */
const PAIR_WATERMARK_TYPES: ReadonlySet<string> = new Set([
   "date",
   "timestamp",
   "number",
   "string",
]);

/**
 * How an incremental pair table refreshes, or why it is rebuilt in full.
 *
 * The unit a refresh replaces is a whole parent: every pair row of each
 * parent whose watermark moved is deleted by the parent key and written
 * again, so `__parent_row` stays exactly one row per parent. The watermark
 * is {@link PAIR_WATERMARK}, per parent the greatest of the named fields
 * over the parent's row and all its child rows: the same value on every row
 * of one parent, so a watermark range selects whole parents, and the flag
 * the build's window writes over them is the full build's. A child-only
 * change (a child added to a stored parent, a late-arriving child, a child
 * restated in place) is seen only through a child field that moves with it,
 * so the declaration must name one: `watermark=["updated_at",
 * "segments.loaded_at"]`. Without one, or without a field of the source's own
 * (a new childless parent would not move it), the table is rebuilt in full,
 * with a warning. So too for a `merge_key=` other than the source's primary
 * key (the unit is the parent), and a rolling window over a child field
 * (its delete would remove part of a parent).
 *
 * A path or a table of several blocks needs a field at every level of every
 * path: a row added at a level with nothing below it moves its parent only
 * through its own level's field. Each level's row flag partitions on the keys
 * from the parent down, so replacing whole parents keeps it exact too.
 *
 * Returns nothing to do when no watermark is named: the incremental gate
 * refuses that as it refuses it on any source.
 */
function pairIncremental(args: {
   /** The table's paths: one, or one per block of a table of several. */
   pairs: readonly MaterializePair[];
   persist: Readonly<Record<string, string>>;
   /**
    * The watermark fields as declared: a source field, or a path to a field
    * of a level of the inlined path (`items.loaded_at`,
    * `items.options.loaded_at`).
    */
   names: readonly string[];
   columns: readonly MaterializeColumn[];
   columnTypeOf: (c: MaterializeColumn) => string;
   /** The stored columns the source's rolling windows read. */
   windowFields: readonly string[];
}):
   | { watermark: { column: string; parts: string[] } }
   | { fullRefresh: string }
   | { none: true } {
   const { pairs, names, columns } = args;
   const [pair] = pairs;
   if (names.length === 0 || !pair) return { none: true };
   const paths = pairs.map((p) => [
      p.join,
      ...(p.hops ?? []).map((h) => h.join),
   ]);
   const join = quotedName(pairs.map((p) => p.join).join("`, `"));
   const pathName = paths.map((p) => quotedName(p.join("."))).join(", ");
   // The level a stored column sits at: 0 for the source's own, k for a
   // path's k-th join's joined source.
   const levelOf = (c: MaterializeColumn): number => {
      if (c.join === undefined) return 0;
      const at = c.path ?? [c.join];
      return paths.some((path) => at.every((n, i) => path[i] === n))
         ? at.length
         : -1;
   };
   const parts: MaterializeColumn[] = [];
   for (const name of names) {
      const segments = name.split(".");
      const field = segments[segments.length - 1];
      const at = segments.slice(0, -1);
      const column = columns.find(
         (c) =>
            c.dimension === field &&
            (at.length === 0
               ? c.join === undefined
               : levelOf(c) === at.length &&
                 (c.path ?? [c.join]).join(".") === at.join(".")),
      );
      if (!column) {
         return {
            fullRefresh:
               `watermark= names \`${name}\`, which is not a stored dimension ` +
               `of the source or of a level of the inlined path ${pathName}`,
         };
      }
      parts.push(column);
   }
   if (!parts.some((c) => c.join !== undefined)) {
      return {
         fullRefresh:
            `watermark= names only the source's own fields, so a child added ` +
            `to a stored parent through ${join} would not move it and would ` +
            `never be stored; name a field of ${join} that moves with each ` +
            `child as well, such as watermark=["${names[0]}", ` +
            `"${pair.join}.loaded_at"]`,
      };
   }
   if (!parts.some((c) => c.join === undefined)) {
      return {
         fullRefresh:
            `watermark= names only fields of ${join}, so a new parent with ` +
            `no children would not move it; name one of the source's own ` +
            `fields as well`,
      };
   }
   // A row added at a level moves its parent only through a field of that
   // level: a new middle row with no rows below it carries nulls in every
   // deeper column. Each block's path, each of its levels.
   for (const path of paths) {
      for (let level = 1; level <= path.length; level++) {
         const at = path.slice(0, level).join(".");
         if (parts.some((c) => (c.path ?? [c.join]).join(".") === at)) continue;
         return {
            fullRefresh:
               `watermark= names no field of \`${at}\`, so a row added there ` +
               `under a stored parent would not move the parent's watermark and ` +
               `would never be stored; name one of its fields as well, such as ` +
               `"${at}.loaded_at"`,
         };
      }
   }
   const types = new Set(parts.map((c) => args.columnTypeOf(c)));
   const [type] = [...types];
   if (types.size !== 1 || !PAIR_WATERMARK_TYPES.has(type)) {
      return {
         fullRefresh:
            `the watermark= fields must all be of one type, a date, ` +
            `timestamp, number or string (they are ${[...types]
               .map((t) => t || "unknown")
               .join(", ")})`,
      };
   }
   const mergeKey = args.persist.merge_key;
   if (mergeKey !== undefined && mergeKey.trim() !== pair.parentKey) {
      return {
         fullRefresh:
            `merge_key= names \`${mergeKey}\`; a pair table replaces whole ` +
            `parents, by the source's primary key \`${pair.parentKey}\`, so ` +
            `name that or leave merge_key= out`,
      };
   }
   const childWindow = args.windowFields.find((f) =>
      columns.some((c) => c.column === f && c.join !== undefined),
   );
   if (childWindow !== undefined) {
      return {
         fullRefresh:
            `its rolling window reads \`${childWindow}\` of ${join}, and ` +
            `deleting below it would remove part of a parent`,
      };
   }
   return {
      watermark: {
         column: PAIR_WATERMARK,
         parts: [...new Set(parts.map((c) => c.column))],
      },
   };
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
   // The joins each source has, read through the source map.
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
      const declaredIn = splitSourceID(def.sourceID)?.url;
      if (declaredHere && declaredIn && !declaredHere(declaredIn)) continue;
      const planned = planSource(name, def as PlannedDef, ctx);
      if (planned instanceof Declined) {
         refused.push({
            sourceName: name,
            sourceID: def.sourceID,
            reason: planned.reason,
            outcome:
               "malformed" in planned.outcome
                  ? planned.outcome
                  : {
                       refused: {
                          reason: planned.outcome.refused,
                          tier: declaredTier(def, ctx.contents),
                       },
                    },
         });
      } else if (planned) {
         plans.push(planned);
      }
   }
   const unbuilt = new Map(
      refused.flatMap((r) => {
         const why =
            "refused" in r.outcome
               ? UNBUILT_BY_REASON[r.outcome.refused.reason]
               : undefined;
         return r.sourceID === undefined || why === undefined
            ? []
            : [[r.sourceID, { name: r.sourceName, why }] as const];
      }),
   );
   const chained = chainExtensionTables(plans, map, ctx.contents, unbuilt);
   refused.push(...chained.refused);
   return { plans: chained.plans, refused };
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
   ) {}
}

/** Where a declaration that is not planned would have built its table. */
function declaredTier(
   def: SourceDefLike,
   contents: Record<string, unknown>,
): "database" | "storage" {
   try {
      const declaration = readMaterializeDeclaration(def, contents);
      const placed = declaration ? placementOf(declaration.tag) : undefined;
      return tierOf(
         placed && !("refused" in placed) && placed.placement.tier === "storage"
            ? placed.placement.destination
            : undefined,
      );
   } catch {
      return "database";
   }
}

/** One stage of planning a source: its value, or why the source is not planned. */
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
   const foldsCase = foldsColumnCase(
      declaredTier(def, ctx.contents) === "storage",
      def.dialect,
   );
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
   // Recorded, not returned: a source a later stage refuses is answered
   // live, so the clash fails the publish only once the plan is settled.
   const folded = foldsCase
      ? caseFoldedInheritedDecline(def, columns, persist, ctx.map)
      : undefined;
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
   const { window, readTime } = terms;
   const { inline } = inlined;
   const { dependence } = stored;
   return {
      sourceName: name,
      sourceID: def.sourceID,
      buildSourceName: build,
      columns,
      persist,
      ...(folded ? { caseFoldClash: folded.reason } : {}),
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
      ...(pair ? { pair } : {}),
      ...(pairBlocks ? { pairBlocks } : {}),
      ...(pairFullRefresh ? { pairFullRefresh } : {}),
      ...(declaration.keys.includes("name") ? {} : { nameDefaulted: true }),
   };
}

type ReadDeclaration = NonNullable<
   ReturnType<typeof readMaterializeDeclaration>
>;

/**
 * The source's own `#(materialize)` declaration, read and checked for what
 * refuses it before anything else: a declaration that does not parse, a
 * retired or unknown key (malformed, refused at publish), a source that also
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
   const retiredKey = retiredKeyRefusal(declaration);
   if (retiredKey)
      return new Declined(retiredKey, {
         malformed: MATERIALIZE_RETIRED_KEY_CODE,
      });
   const unknownKey = unknownKeyRefusal(declaration);
   if (unknownKey)
      return new Declined(unknownKey, {
         malformed: MATERIALIZE_UNKNOWN_KEY_CODE,
      });
   // Before anything else is read: the line's directives were dropped, so
   // building it would put a table where its author did not say.
   if (declaration.readsEnv) {
      return new Declined(ENV_REFERENCE_REASON, {
         malformed: MATERIALIZE_INVALID_CODE,
      });
   }
   if (tableOwnerOf(def, contents) === "both") {
      return new Declined(
         "the source also carries its own #@ persist; declare one or the other",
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
      return new Declined(carried.reason, {
         malformed: carried.code ?? MATERIALIZE_INVALID_CODE,
      });
   }
   if ("refused" in placementOf(declaration.tag)) {
      return new Declined(EMPTY_STORAGE_REASON, {
         malformed: MATERIALIZE_INVALID_CODE,
      });
   }
   const namedTable = carried.persist.name?.trim();
   const nameProblem = namedTable ? tableNameProblem(namedTable) : undefined;
   if (nameProblem)
      return new Declined(nameProblem, { malformed: MATERIALIZE_INVALID_CODE });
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
   /** A private or internal join's access, by name. */
   joinAccess: Map<string, "private" | "internal">;
}

/** The joins `inline=` names, or why they cannot be inlined. */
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
   // A private or internal join's access, by name. Its build reads the
   // join through the build copy's lift, and its joined columns carry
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
            `inline= names two paths through ${quotedName(longest[0].name)} that ` +
               `part (${quotedName(pathKey(apart))}, ${quotedName(pathKey(longest))}); ` +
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
      return new Declined(
         `the inlined column \`${clash.column}\` has the name of one of the ` +
            "source's own dimensions",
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
         `inline= names ${quotedName(timedInline)}, whose joined rows ` +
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
): Staged<{ persist: Record<string, string>; watermarks?: string[] }> {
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
   if (placed.placement.tier === "storage") {
      persist.storage = placed.placement.destination;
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
      persist.storage === undefined &&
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
   let pairFullRefresh: string | undefined;
   if (pair && persist.refresh === "incremental") {
      let incremental = pairIncremental({
         pairs: pairBlocks?.blocks ?? [pair],
         persist,
         names:
            args.watermarks ??
            (persist.watermark !== undefined ? [persist.watermark] : []),
         columns,
         // A column of a path's k-th join is typed on that join's joined
         // source.
         columnTypeOf: (c) => {
            if (c.join === undefined) return columnType(def, c.dimension);
            const at = c.path ?? [c.join];
            const path = paths.find((p) =>
               at.every((n, i) => p[i]?.name === n),
            );
            const hop = path?.[at.length - 1];
            return hop ? joinedColumnType(hop, c.dimension) : "";
         },
         windowFields: args.windowFields,
      });
      // A pair table's delta replaces whole parents in DuckDB only
      // (pairDeltaStatements): the target of every `storage=` table, and of a
      // database one in a DuckDB warehouse. A database one anywhere else is
      // rebuilt in full every refresh, which the package says.
      if (
         "watermark" in incremental &&
         persist.storage === undefined &&
         !capabilitiesOf(def.dialect).pairDelta
      ) {
         incremental = {
            fullRefresh:
               `its table is in its source's warehouse (dialect ` +
               `${String(def.dialect)}), and a pair table's delta is applied only in DuckDB ` +
               `(a \`storage=\` destination, or a DuckDB warehouse); declare ` +
               `storage= to refresh it incrementally`,
         };
      }
      if ("watermark" in incremental) {
         if (pairBlocks) {
            pairBlocks = { ...pairBlocks, watermark: incremental.watermark };
         } else {
            pair = { ...pair, watermark: incremental.watermark };
         }
         persist.watermark = incremental.watermark.column;
         persist.merge_key = pair.parentKey;
      } else if ("fullRefresh" in incremental) {
         pairFullRefresh = incremental.fullRefresh;
         for (const key of INCREMENTAL_KEYS) delete persist[key];
      }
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
   contents: Readonly<Record<string, unknown>>,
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
   const refused: MaterializeRefusal[] = [];
   for (const plan of plans) {
      const chain = map.refinementChain(plan.sourceID);
      let parent: StoredParent | undefined;
      let persistParent: PersistRerootParent | undefined;
      let unbuiltParent: { name: string; why: string } | undefined;
      // The sources from the extension up to just below the parent.
      const below: string[] = [];
      for (let i = 1; i < chain.length && !parent; i++) {
         const baseID = chain[i];
         below.push(chain[i - 1]);
         unbuiltParent = unbuilt.get(baseID);
         if (unbuiltParent !== undefined) break;
         const planned = byID.get(baseID);
         const persisted = planned
            ? undefined
            : persistParentOf(map.node(baseID)?.def, contents);
         parent = planned ? storedParentOf(planned) : persisted?.stored;
         persistParent = persisted?.reroot;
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
      const verdict = chainVerdict(plan, parent);
      if ("refuse" in verdict) {
         refused.push(
            extensionRefusal(plan, parent.sourceName, verdict.refuse),
         );
         continue;
      }
      plan.buildsOver = {
         sourceID: parent.sourceID,
         sourceName: parent.sourceName,
         declaration,
         mode: verdict.link,
         path: path as TermUse[],
         ...(persistParent ? { persistParent } : {}),
      };
   }
   // A given-reading term inherited by a source with no materialized parent
   // is refused, as it always was: nothing re-applies it at read.
   for (const plan of plans) {
      if (
         plan.buildsOver ||
         refused.some((r) => r.sourceID === plan.sourceID)
      ) {
         continue;
      }
      const stray = givenReadTerms(plan).find((t) => t.inherited);
      if (!stray) continue;
      refused.push({
         sourceName: plan.sourceName,
         sourceID: plan.sourceID,
         reason: givenWhereNotOwnReason(`\`where: ${stray.code}\``),
         outcome: {
            refused: {
               reason: "inherited_where_with_given",
               tier: tierOf(plan.persist.storage),
            },
         },
      });
   }
   const ids = new Set(refused.map((r) => r.sourceID));
   return { plans: plans.filter((p) => !ids.has(p.sourceID)), refused };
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
   return unkeyableInChain(map, sourceID) !== undefined
      ? UNKEYABLE_PARENT
      : undefined;
}

/**
 * Why an extension of a `#(materialize)` parent refused for an unbound
 * parameter is refused: the parent has no table to build over.
 */
export const UNBUILT_PARENT =
   "whose table is not built because it has an unbound parameter";

/**
 * Why an extension of a `#(materialize)` parent refused
 * `bound_invocation_unkeyable` is refused: the parent has no table.
 */
export const UNKEYABLE_PARENT =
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
   const mergeKey = plan.persist.merge_key?.trim() || undefined;
   return {
      sourceID: plan.sourceID,
      sourceName: plan.sourceName,
      ...(plan.persist.storage !== undefined
         ? { storage: plan.persist.storage }
         : {}),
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
                 ...(mergeKey !== undefined ? { mergeKey } : {}),
              },
           }
         : {}),
      givenTerms: givenReadTerms(plan).map((t) => t.code),
      leftOutTerms: leftOutWindowTerms(plan.readTimeTerms),
      ...(pairParent ? { pair: { leafKeys: pairLeafContractKeys(plan) } } : {}),
   };
}

/**
 * The {@link StoredParent} a `#@ persist` parent gives the chain rules, and
 * how a stored chain re-roots it, when `def` is a source the persist leg
 * owns (the one ownership rule); undefined otherwise. Its table holds its
 * query's output: the fields its `extend` blocks add are computed at read,
 * so they are no column of it. It builds its query whole, so it leaves no
 * term out and reads no given at build, and it is never a pair table.
 */
export function persistParentOf(
   def: unknown,
   contents: Readonly<Record<string, unknown>>,
): { stored: StoredParent; reroot: PersistRerootParent } | undefined {
   const source = def as
      | (SourceDefLike & {
           name?: unknown;
           sourceID?: unknown;
           type?: unknown;
           fields?: unknown;
        })
      | undefined;
   if (!source || typeof source.sourceID !== "string") return undefined;
   if (tableOwnerOf(source, contents) !== "persist") return undefined;
   const at = splitSourceID(source.sourceID);
   if (!at) return undefined;
   const fields = new Annotations(
      (source.annotations ?? {}) as ConstructorParameters<
         typeof Annotations
      >[0],
   );
   const declared = persistAnnotationFields(fields);
   const columnTypes = (
      Array.isArray(source.fields) ? source.fields : []
   ).flatMap((f: unknown) => {
      const field = f as {
         name?: unknown;
         as?: unknown;
         e?: unknown;
         type?: unknown;
      };
      const name = typeof field.as === "string" ? field.as : field.name;
      if (typeof name !== "string" || field.e !== undefined) return [];
      if (!isAtomic(f as Parameters<typeof isAtomic>[0])) return [];
      return [{ name, type: String(field.type) }];
   });
   const columns: MaterializeColumn[] = columnTypes.map(({ name }) => ({
      dimension: name,
      column: name,
      computed: false,
   }));
   const incremental = INCREMENTAL_KEYS.some((k) => k in declared);
   const mergeKey = declared.merge_key?.trim() || undefined;
   const storage = declared.storage?.trim() || undefined;
   return {
      stored: {
         sourceID: source.sourceID,
         sourceName: at.name,
         ...(storage !== undefined ? { storage } : {}),
         columns,
         ...(incremental
            ? {
                 incremental: {
                    ...(declared.watermark !== undefined
                       ? { watermark: declared.watermark }
                       : {}),
                    ...(mergeKey !== undefined ? { mergeKey } : {}),
                 },
              }
            : {}),
         givenTerms: [],
         leftOutTerms: [],
      },
      reroot: {
         buildSourceName: persistBuildSourceName(at.name),
         columns,
         columnTypes,
      },
   };
}

/**
 * {@link ChainVerdict} for one extension and its stored parent. Linked
 * today: a pair on one tier (both database, whose build reads the parent's
 * table in its own warehouse, or one storage destination, whose build reads
 * the parent's table there, see `overStored`), or a `storage=` extension of
 * a database parent or of a parent in another destination, an incremental
 * side as {@link chainIncremental} coordinates it, and the parent with no
 * given-reading `where:` and no current-time `where:` its build leaves out.
 * A pair-table parent (an inlined join_many, a path, or blocks) links with
 * `pair`: the build reads it back one row per parent (text/pair_reroot.ts),
 * relying on its leaf key checks; it stays refused with an incremental side,
 * as does a `storage=` extension of several inlined paths. Every other pair
 * is refused, each with why.
 */
export function chainVerdict(
   plan: MaterializePlan,
   parent: StoredParent,
): ChainVerdict {
   const tiers = chainTiers(plan, parent);
   if ("refuse" in tiers) return tiers;
   const incrementalMode = chainIncremental(plan, parent);
   if ("refuse" in incrementalMode) return incrementalMode;
   // A table of several inlined paths unions its blocks with a `conn.sql`
   // on the source connection, which a build in a destination over the
   // parent's stored table cannot run.
   if (plan.pairBlocks && plan.persist.storage !== undefined) {
      return {
         refuse:
            "and a storage= table of several inlined paths is not built over " +
            "another table in its destination",
      };
   }
   const terms = parentTermsLeftOut(plan, parent);
   if ("refuse" in terms) return terms;
   return {
      link: {
         ...tiers.link,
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

/** Whether a materialized plan declares an incremental refresh. */
function isIncremental(p: MaterializePlan): boolean {
   return Object.keys(p.persist).some((k) => INCREMENTAL_KEYS.includes(k));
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
 * The same on every tier the chain links (`ChainMode.tier`): a `storage=`
 * extension of a database parent computes its delta in the warehouse over
 * the parent's table and applies it in its destination, as any `storage=`
 * table does; one of a parent in its own or another destination runs its
 * delta in the destination session over the parent's table, attached
 * read-only when it is another destination's.
 */
function chainIncremental(
   plan: MaterializePlan,
   parent: StoredParent,
): { incremental?: ChainMode["incremental"] } | { refuse: string } {
   const own = isIncremental(plan);
   const theirs = parent.incremental !== undefined;
   if (!own && !theirs) return {};
   // A pair delta replaces whole parents and is open above; a watermark range
   // through a pair's re-root is unproven (extension chains, cases 3 and 4).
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
   const { watermark: parentWatermark, mergeKey: parentMergeKey } =
      parent.incremental;
   const ownWatermark = plan.persist.watermark;
   return {
      incremental: {
         coordinate:
            parentWatermark !== undefined &&
            sameStoredColumn(plan, parent, ownWatermark, parentWatermark)
               ? "delta"
               : "reseed_on_parent_change",
         ...(parentWatermark !== undefined ? { parentWatermark } : {}),
         ...(parentMergeKey !== undefined ? { parentMergeKey } : {}),
      },
   };
}

/**
 * Whether the extension's field `own` is its parent's field `theirs` read
 * through: one name, stored under it on both tables, computed on both or
 * neither (an extension that renames the parent's field away and declares
 * another of the name computes it). A watermark renamed on the way is not
 * proven the same column, so it reseeds: correct, at a full rebuild's cost.
 */
function sameStoredColumn(
   plan: MaterializePlan,
   parent: StoredParent,
   own: string | undefined,
   theirs: string,
): boolean {
   if (own !== theirs) return false;
   const ours = plan.columns.find((c) => c.dimension === own && !c.join);
   const parents = parent.columns.find(
      (c) => c.dimension === theirs && !c.join,
   );
   return (
      ours !== undefined &&
      parents !== undefined &&
      ours.column === parents.column &&
      ours.computed === parents.computed
   );
}

/**
 * Where the parent's table is, seen from the extension's build, or why the
 * extension cannot read it there:
 *
 *  - one tier: the build reads the parent's table where both are;
 *  - a `storage=` extension of a database parent: its build runs in the
 *    warehouse over the parent's table, as any `storage=` build reads a
 *    database upstream, and is copied into its destination;
 *  - a `storage=` extension of a parent in another destination: its build
 *    runs in its own destination's session with the parent's destination
 *    attached read-only, both DuckDB;
 *  - a database extension of a `storage=` parent: refused, since a warehouse
 *    cannot read a destination and nothing copies a stored table back.
 */
function chainTiers(plan: MaterializePlan, parent: StoredParent): ChainVerdict {
   const own = plan.persist.storage;
   const theirs = parent.storage;
   if (own === theirs) return { link: { tier: "same" } };
   if (theirs === undefined) return { link: { tier: "storage_over_database" } };
   if (own !== undefined) {
      return {
         link: { tier: "across_destinations", parentDestination: theirs },
      };
   }
   return {
      refuse:
         `whose table is in storage destination '${theirs}', which a ` +
         `database build cannot read (declare the extension with ` +
         `storage=, or its parent without it)`,
   };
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
   return {
      sourceName: plan.sourceName,
      sourceID: plan.sourceID,
      reason:
         `it extends ${parentName ? `'${parentName}'` : "a #(materialize) parent"}, ${why}; ` +
         `an extension table is built over its parent's table or not at all, ` +
         `never by recomputing its parent from the warehouse`,
      outcome: {
         refused: {
            reason: UPSTREAM_TABLE_UNUSABLE_REASON,
            tier: tierOf(plan.persist.storage),
         },
      },
   };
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
      if (plan.buildsOver) continue;
      const own = declarationOfID(plan.sourceID);
      if (!own) continue;
      const chain = map.refinementChain(plan.sourceID);
      const below: string[] = [];
      for (let i = 1; i < chain.length; i++) {
         const baseID = chain[i];
         below.push(chain[i - 1]);
         const url = splitSourceID(baseID)?.url;
         if (url === undefined) break;
         if (url !== own.url) {
            const path = below.reverse().map(declarationOfID);
            if (path.every((d) => d !== undefined && d.url === own.url)) {
               out.push({
                  plan,
                  entry: { sourceID: baseID, url },
                  path: path as TermUse[],
               });
            }
            break;
         }
         if (declares(baseID)) break;
      }
   }
   return out;
}

/** A compiled model's source registry and imports, beside its contents. */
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
      if (
         declaresMaterialize(map, contents, sourceID) ||
         tableOwnerOf(def, contents) === "persist"
      ) {
         return true;
      }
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
 */
export function chainWithinFile(
   modelDef: { contents?: unknown; sourceRegistry?: unknown },
   entrySourceID: string,
): { sourceID: string; declaration: TermUse; path: TermUse[] }[] {
   const map = SourceMap.of(modelDef);
   const declarationOfID = (sourceID: string) => {
      const def = map.node(sourceID)?.def as SourceDefLike | undefined;
      return def ? declarationOf(def) : undefined;
   };
   const out: ReturnType<typeof chainWithinFile> = [];
   const url = splitSourceID(entrySourceID)?.url;
   const below: TermUse[] = [];
   for (const sourceID of map.refinementChain(entrySourceID)) {
      const declaration = declarationOfID(sourceID);
      if (!declaration || declaration.url !== url) break;
      out.push({ sourceID, declaration, path: [...below].reverse() });
      below.push(declaration);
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
         ? splitSourceID(base.sourceID)?.url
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
 * A refused declaration as a package warning: the source is not materialized
 * and serves live, which is the `unservable` tier, or `malformed` (it fails
 * the publish and the load) when the declaration is invalid.
 */
export function materializeRefusalFinding(
   refusal: MaterializeRefusal,
   model: string,
): PackageAnnotationFinding {
   const { outcome, sourceName, sourceID } = refusal;
   const key = "malformed" in outcome ? outcome.whenRelaxed : outcome.refused;
   return {
      route: MATERIALIZE_ROUTE,
      ...("malformed" in outcome
         ? {
              tier: "malformed" as const,
              code: outcome.malformed,
              message: `#(materialize) on source "${sourceName}" is invalid: ${refusal.reason}.`,
           }
         : {
              tier: "unservable" as const,
              code: MATERIALIZE_NOT_BUILT_CODE,
              message: `#(materialize) on source "${sourceName}" is not built, so the source is served live: ${refusal.reason}.`,
           }),
      subject: sourceName,
      model,
      ...(key && sourceID
         ? { refused: refusalKey(sourceID, sourceName, key.reason, key.tier) }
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
      tier: "unservable",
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
 * Undefined when there is none. `contents` is the author's compiled model's.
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
            : `${quotedName(`${c.join}.${c.dimension}`)} (${
                 typeof raw === "string" ? raw : type
              })`,
      );
   }
   if (named.length === 0) return undefined;
   return {
      route: MATERIALIZE_ROUTE,
      tier: "unservable",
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
   plan: Pick<MaterializePlan, "sourceName" | "persist" | "buildsOver">,
   model: string,
): PackageAnnotationFinding | undefined {
   const parent = plan.buildsOver;
   const incremental = parent?.mode.incremental;
   if (
      incremental?.coordinate !== "delta" ||
      incremental.parentMergeKey === undefined ||
      plan.persist.merge_key?.trim()
   ) {
      return undefined;
   }
   return {
      route: MATERIALIZE_ROUTE,
      tier: "unservable",
      code: MATERIALIZE_EXTENSION_KEEPS_MOVED_ROWS_CODE,
      message:
         `#(materialize) on source "${plan.sourceName}" refreshes by range ` +
         `replace (it declares no merge_key=), over its parent ` +
         `"${parent!.sourceName}", which merges by merge_key="` +
         `${incremental.parentMergeKey}": a row whose watermark the parent's ` +
         `merge moves keeps its old copy in "${plan.sourceName}", since a ` +
         `range replace deletes only the range it reads. That is its own ` +
         `contract over raw too; declare merge_key="` +
         `${incremental.parentMergeKey}" on it to replace such a row instead.`,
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
   plan: Pick<MaterializePlan, "sourceName" | "persist" | "buildsOver">,
   model: string,
): PackageAnnotationFinding | undefined {
   const parent = plan.buildsOver;
   const incremental = parent?.mode.incremental;
   if (incremental?.coordinate !== "reseed_on_parent_change") return undefined;
   const own = plan.persist.watermark;
   return {
      route: MATERIALIZE_ROUTE,
      tier: "unservable",
      code: MATERIALIZE_EXTENSION_FULL_REFRESH_CODE,
      message:
         `#(materialize) on source "${plan.sourceName}" declares ` +
         `refresh="incremental", but it is rebuilt in full over its parent ` +
         `"${parent!.sourceName}"'s table whenever that table changes: its ` +
         `watermark ${own !== undefined ? `"${own}"` : "(none)"} is not the ` +
         `same stored column as the parent's watermark ` +
         `"${incremental.parentWatermark ?? "(none)"}", so a delta of its own ` +
         `cannot tell which of its rows the parent's refresh moved. Declare ` +
         `the parent's watermark on the extension, unrenamed, to refresh it ` +
         `by delta.`,
      subject: plan.sourceName,
      model,
   };
}
