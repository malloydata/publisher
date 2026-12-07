// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Resolves a persist source's INCREMENTAL declaration — the `refresh=`,
 * `watermark=`, `merge_key=` and `lookback=` keys of its `#@ persist` tag —
 * into a structure the publish gates and the build path both read: which
 * names are real output columns, the watermark's type, the implied strategy,
 * the lookback's duration, and every malformation.
 * The strategy it implies is the one the ledger records.
 *
 * Surface: `resolveIncrementalDeclaration`, read by the build plan's
 * `collectIncrementalDeclarations`, which feeds the incremental gate
 * (`incremental_policy.ts`) and the run's incremental build.
 *
 * Three compiler facts shape the module (pinned in
 * incremental_compiler_contract.spec.ts):
 *
 *  1. Rules read the EFFECTIVE MERGED tag. A source that `extend`s a persisted
 *     parent inherits its persist tag; checking only local declarations would let
 *     an inherited `refresh="incremental"` through ungated.
 *  2. An array-valued key (`watermark=["a","b"]`) is ABSENT from the scalar map,
 *     so the raw tag is read too — otherwise it is misreported as undeclared.
 *  3. On the compiled OUTPUT schema an `aggregate:` column is indistinguishable
 *     from a dimension, so the aggregate check reads the QUERY DEFINITION.
 */

import { sourceDefOf } from "../../governance/ir/compiled_model";
import type { PersistSource } from "@malloydata/malloy";
import {
   OLD_FORM_KEYS,
   RECOGNIZED_PERSIST_KEYS,
} from "../../annotation_reader";
import { readRoute } from "./declaration";
import type { AnnotationFields } from "../domain/types";
import type { Tag } from "@malloydata/malloy-tag";

import {
   REFRESH_MODES,
   type IncrementalDeclaration,
   type MalformedValue,
   type ResolvedName,
} from "../domain/incremental";
import type { IncrementalStrategy } from "../domain/types";
import { durationSeconds } from "../domain/freshness";
import { STORED_WATERMARK_TYPES } from "../domain/watermark";
import { deriveColumns } from "./persist_source_fields";
import { readTimeDynamicTerms } from "./persist_dynamic_terms";

/** The source's `#@` tag, or undefined when it does not parse. */
function safeTag(source: PersistSource): Tag | undefined {
   try {
      return readRoute(source.annotations, "@").tag;
   } catch {
      return undefined;
   }
}

/** How many query-shaped sources up {@link queryDefinitionFieldKinds} reads. */
const MAX_UPSTREAM_DEPTH = 50;

/** A query field's output column name, or undefined when it has none. */
// eslint-disable-next-line @typescript-eslint/no-explicit-any
function outputName(field: any): string | undefined {
   const name =
      field?.type === "fieldref"
         ? // A path's output column takes the LAST segment's name
           // (`group_by: joined.region` outputs `region`).
           field.path?.[field.path.length - 1]
         : field?.name;
   return typeof name === "string" && name.length > 0 ? name : undefined;
}

/**
 * Field kinds read from the QUERY DEFINITION (contract fact 3). `aggregates`
 * covers the FINAL segment — the output columns. `analytics` covers EVERY
 * segment: an earlier `calculate:` still feeds the rows a delta rewrites. A
 * table-backed source has no query definition, so both are empty.
 */
function queryDefinitionFieldKinds(source: PersistSource): {
   aggregates: Set<string>;
   analytics: string[];
} {
   const aggregates = new Set<string>();
   const analytics: string[] = [];
   try {
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      const def = sourceDefOf(source) as any;
      const pipeline: unknown[] = def?.query?.pipeline ?? [];
      // The window fields of each query-shaped source the query reads, at
      // any depth: a `#(materialize)` build is a select over the author's
      // source, whose own query holds them.
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      let upstream: any = def?.query?.structRef;
      for (let depth = 0; depth < MAX_UPSTREAM_DEPTH; depth++) {
         const query = upstream?.query;
         if (query === null || typeof query !== "object") break;
         for (const segment of query.pipeline ?? []) {
            for (const field of segment?.queryFields ?? []) {
               const name = outputName(field);
               if (
                  name !== undefined &&
                  String(field?.expressionType ?? "").includes("analytic")
               ) {
                  analytics.push(name);
               }
            }
         }
         upstream = query.structRef;
      }
      pipeline.forEach((rawSegment, index) => {
         // eslint-disable-next-line @typescript-eslint/no-explicit-any
         const segment = rawSegment as any;
         const isFinalSegment = index === pipeline.length - 1;
         for (const field of segment?.queryFields ?? []) {
            const expressionType = String(field?.expressionType ?? "");
            const name = outputName(field);
            if (name === undefined) continue;
            if (expressionType.includes("analytic")) {
               analytics.push(name);
            } else if (expressionType === "aggregate" && isFinalSegment) {
               aggregates.add(name);
            }
         }
      });
   } catch {
      // Fail open on an unrecognized IR shape: only the aggregate and window
      // gates are lost. The gates that protect the TABLE (name resolution,
      // dialect allowlist, shape check) do not depend on this read.
   }
   return { aggregates, analytics };
}

/**
 * Output columns as name -> Malloy type: the list the seed CTAS materializes, so
 * a name absent here is absent from the physical table.
 */
function outputColumnTypes(source: PersistSource): Map<string, string> {
   const columns = new Map<string, string>();
   for (const column of deriveColumns(source)) {
      if (column.name && column.type) columns.set(column.name, column.type);
   }
   return columns;
}

/** Resolve one declared name against the compiled output schema. */
function resolveName(
   name: string,
   columns: Map<string, string>,
   aggregates: Set<string>,
): ResolvedName {
   const malloyType = columns.get(name);
   if (malloyType === undefined) return { name, kind: "unresolved" };
   return {
      name,
      kind: aggregates.has(name) ? "aggregate" : "dimension",
      malloyType,
   };
}

/** Read one persist-tag key: its scalar text, or why there is none. */
function readKey(
   tag: Tag | undefined,
   key: "refresh" | "watermark" | "merge_key" | "lookback",
): { declared: boolean; text?: string; malformed?: MalformedValue } {
   if (!tag || !tag.has(key)) return { declared: false };
   // The array form vanishes from the scalar read; name it or it looks absent.
   if (tag.array(key) !== undefined) {
      return { declared: true, malformed: { key, problem: "array" } };
   }
   const text = tag.text(key);
   if (text === undefined) {
      return { declared: true, malformed: { key, problem: "empty" } };
   }
   if (text.trim().length === 0) {
      return { declared: true, malformed: { key, problem: "empty" } };
   }
   return { declared: true, text: text.trim() };
}

/**
 * `merge_key=` read as a list of names: `merge_key=["order_id","region"]`,
 * or a scalar standing for a one-item list. A comma inside a scalar is not a
 * separator: that spelling is an old key form the load refuses with its
 * rewrite (old_key_forms.ts), so here it is one (unresolvable) name.
 */
function readMergeKeyNames(tag: Tag | undefined): {
   declared: boolean;
   names: string[];
   malformed: MalformedValue[];
} {
   if (!tag || !tag.has("merge_key")) {
      return { declared: false, names: [], malformed: [] };
   }
   const list = tag.array("merge_key");
   const read = readKey(tag, "merge_key");
   const written =
      list !== undefined
         ? list.map((item) => item.text())
         : read.text !== undefined
           ? [read.text]
           : undefined;
   if (written === undefined || written.length === 0) {
      return {
         declared: true,
         names: [],
         malformed: [{ key: "merge_key", problem: "empty" }],
      };
   }
   const names: string[] = [];
   const malformed: MalformedValue[] = [];
   for (const entry of written) {
      const name = entry?.trim() ?? "";
      if (name.length === 0) {
         // `merge_key=["id", ""]` would otherwise silently narrow row identity.
         if (!malformed.some((m) => m.problem === "empty-entry")) {
            malformed.push({ key: "merge_key", problem: "empty-entry" });
         }
         continue;
      }
      if (names.includes(name)) {
         malformed.push({
            key: "merge_key",
            problem: "duplicate",
            detail: name,
         });
         continue;
      }
      names.push(name);
   }
   return { declared: true, names, malformed };
}

/**
 * An incremental declaration's keys as written, read off its tag alone, with
 * no compiled source: the mode, which keys are present, the malformed values,
 * and the names it gives, unresolved. Enough to judge the declaration's own
 * coherence (`incrementalDeclarationRejections`) on a source that has no
 * build source to resolve names against, such as one with an unbound
 * parameter.
 */
interface WrittenIncrementalKeys
   extends Pick<
      IncrementalDeclaration,
      | "refresh"
      | "incremental"
      | "invalidRefresh"
      | "declaredWatermark"
      | "declaredMergeKey"
      | "declaredLookback"
      | "malformed"
   > {
   /** `watermark=` as written, when it is one usable string. */
   watermarkName?: string;
   /** `merge_key=` as a list (a scalar is one name), empty and repeated entries left out. */
   mergeKeyNames: string[];
   lookback?: { text: string; seconds?: number };
}

/**
 * {@link WrittenIncrementalKeys} of `tag`. `refresh` is the scalar map's
 * value where it has one (it is authoritative); `watermarkList` reads a list
 * of watermarks as declared and well-formed, as a pair table writes it.
 */
export function writtenIncrementalKeys(
   tag: Tag | undefined,
   options: { refresh?: string; watermarkList?: boolean } = {},
): WrittenIncrementalKeys {
   const malformed: MalformedValue[] = [];
   const readRefresh = readKey(tag, "refresh");
   if (readRefresh.malformed) malformed.push(readRefresh.malformed);
   const refresh = options.refresh ?? readRefresh.text;
   const invalidRefresh =
      refresh !== undefined &&
      !(REFRESH_MODES as readonly string[]).includes(refresh)
         ? refresh
         : undefined;

   const listed =
      options.watermarkList === true && tag?.array("watermark") !== undefined;
   const readWatermark: ReturnType<typeof readKey> = listed
      ? { declared: true }
      : readKey(tag, "watermark");
   if (readWatermark.malformed) malformed.push(readWatermark.malformed);

   const readMergeKey = readMergeKeyNames(tag);
   malformed.push(...readMergeKey.malformed);
   const mergeKeyNames = readMergeKey.names;

   const readLookback = readKey(tag, "lookback");
   if (readLookback.malformed) malformed.push(readLookback.malformed);
   const seconds =
      readLookback.text === undefined
         ? undefined
         : durationSeconds(readLookback.text);

   return {
      refresh,
      incremental: refresh === "incremental",
      invalidRefresh,
      declaredWatermark: readWatermark.declared,
      declaredMergeKey: readMergeKey.declared,
      declaredLookback: readLookback.declared,
      malformed,
      ...(readWatermark.text !== undefined
         ? { watermarkName: readWatermark.text }
         : {}),
      mergeKeyNames,
      ...(readLookback.text !== undefined
         ? {
              lookback: {
                 text: readLookback.text,
                 ...(seconds !== undefined ? { seconds } : {}),
              },
           }
         : {}),
   };
}

/**
 * Turn a source's persist-tag strings into a gate-ready declaration. Pure: runs
 * no query and decides nothing — the gate composes every rejection from the
 * result (see `incrementalPolicyRejections`).
 */
export function resolveIncrementalDeclaration(
   source: PersistSource,
   annotationFields: AnnotationFields,
): IncrementalDeclaration {
   const tag = safeTag(source);
   const columns = outputColumnTypes(source);
   // Read off the source's own filters, not the positional classification: a
   // classifier refusal yields no terms, which would be indistinguishable from
   // "not caller-scoped" and emit an unscoped merge.
   const dynamicTerms = readTimeDynamicTerms(source);
   // Resolved against the STORED schema: a term may name a read-time
   // `dimension:` the build never materializes, and an unresolved name in the
   // merge's `ON` would fail every refresh.
   const scopeColumns = [
      ...new Set(dynamicTerms.flatMap((term) => term.columns)),
   ].filter((name) => columns.has(name));
   const scopeIncomplete =
      dynamicTerms.some((term) => term.columns.length === 0) ||
      dynamicTerms.some((term) =>
         term.columns.some((name) => !columns.has(name)),
      );
   const { aggregates, analytics } = queryDefinitionFieldKinds(source);
   // The scalar map is authoritative; the raw read reports an array value as
   // malformed rather than as an unrecognized mode.
   const written = writtenIncrementalKeys(tag, {
      ...(annotationFields.refresh !== undefined
         ? { refresh: annotationFields.refresh }
         : {}),
   });
   const { refresh, incremental, invalidRefresh, malformed, lookback } =
      written;
   const watermark =
      written.watermarkName === undefined
         ? undefined
         : resolveName(written.watermarkName, columns, aggregates);
   const watermarkOrderable =
      watermark !== undefined &&
      watermark.kind !== "unresolved" &&
      STORED_WATERMARK_TYPES.has(watermark.malloyType);
   const mergeKeys = written.mergeKeyNames.map((name) =>
      resolveName(name, columns, aggregates),
   );

   const watermarkInMergeKeys =
      watermark !== undefined &&
      mergeKeys.some((k) => k.name === watermark.name);

   // Undefined for anything incoherent, which the gates reject.
   const strategy: IncrementalStrategy | undefined =
      incremental && watermark !== undefined && watermark.kind === "dimension"
         ? mergeKeys.length > 0
            ? "merge"
            : "range_replace"
         : undefined;

   const unknownKeys: string[] = [];
   if (tag) {
      try {
         for (const [key] of tag.entries()) {
            if (!RECOGNIZED_PERSIST_KEYS.has(key) && !OLD_FORM_KEYS.has(key)) {
               unknownKeys.push(key);
            }
         }
      } catch {
         // Degrade to no unknown keys — mirrors deriveAnnotationFields.
      }
   }

   return {
      refresh,
      incremental,
      invalidRefresh,
      declaredWatermark: written.declaredWatermark,
      declaredMergeKey: written.declaredMergeKey,
      declaredLookback: written.declaredLookback,
      ...(lookback ? { lookback } : {}),
      watermark,
      watermarkOrderable,
      mergeKeys,
      scopeColumns,
      scopeIncomplete,
      watermarkInMergeKeys,
      strategy,
      malformed,
      unknownKeys,
      calculateFields: analytics,
      outputColumns: [...columns.keys()],
   };
}
