// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `query_metadata` key group a declaration writes (`#(materialize)` and
 * `#(extract)`), read strictly: the one reader both routes share, so their
 * grammar and their refusals cannot drift. Pure, no effects; the lenient
 * layer reader the build path uses is plan/plan_layers.ts.
 */

import type { QueryMetadata } from "@malloydata/malloy";
import type { Tag } from "@malloydata/malloy-tag";

/**
 * The one code a `query_metadata` property fails the load with, on every
 * route that declares one (`#(materialize)`, `#(extract)`, `##`, `#@`) and
 * in publisher.json: a name that is not plain, or a value that is not a
 * string.
 *
 * Reserved: `annotation-bad-value` is this finding's code and no other's.
 * build_plan.ts, extract_scan.ts and annotation_near_miss.ts dispatch on it
 * (to de-duplicate the one query_metadata finding a note makes on several
 * paths), so a check across routes with a different bad value takes a code
 * of its own route instead. annotation_code_grammar.spec.ts holds this file
 * to being its one producer.
 */
export const QUERY_METADATA_BAD_VALUE_CODE = "annotation-bad-value";

/** The problem with `query_metadata.<property>`, on every route. */
export function queryMetadataValueProblem(property: string): string {
   return `\`query_metadata.${property}\` must be a plain name with a string value`;
}

/** A property name a `query_metadata.<name>=` annotation key holds bare. */
export const PLAIN_PROPERTY = /^[A-Za-z_][A-Za-z0-9_]*$/;

/**
 * An annotation's `query_metadata` group as `#(materialize)` and `#(extract)`
 * read it: at least one property, each a plain name with a string value
 * (quoted or a bare word; a number, a boolean or a date is not one). Or
 * the problem, its message starting with the key it is about.
 */
export function readQueryMetadataGroup(
   group: Tag | undefined,
): { queryMetadata: QueryMetadata } | { problem: string; code?: string } {
   const written = [...(group?.entries() ?? [])];
   // A deleted property (`-query_metadata.team`) is not written.
   const properties = written.filter(([property]) => group?.has(property));
   if (properties.length === 0) {
      if (written.length > 0) return { queryMetadata: {} };
      return {
         problem:
            '`query_metadata` takes properties, as `query_metadata.<name>="…"`',
      };
   }
   const queryMetadata: QueryMetadata = {};
   for (const [property, value] of properties) {
      // A number, a boolean or a date (`=42`, `=@true`) reads as text too,
      // but the grammar holds strings only.
      const text = value.scalarType() === "string" ? value.text() : undefined;
      if (!PLAIN_PROPERTY.test(property) || text === undefined) {
         return {
            problem: queryMetadataValueProblem(property),
            code: QUERY_METADATA_BAD_VALUE_CODE,
         };
      }
      queryMetadata[property] = text;
   }
   return { queryMetadata };
}

/**
 * Every property of an annotation's merged `query_metadata` group (the
 * value in effect, as MOTLY merges the notes: last write wins, `-` deletes)
 * that is not a plain name with a string value, in order. Empty when every
 * one is, or when there is no group.
 */
export function invalidQueryMetadataProperties(
   group: Tag | undefined,
): string[] {
   const out: string[] = [];
   for (const [property, value] of group?.entries() ?? []) {
      // A deleted property (`-query_metadata.team`) is not written.
      if (!group?.has(property)) continue;
      const text = value.scalarType() === "string" ? value.text() : undefined;
      if (!PLAIN_PROPERTY.test(property) || text === undefined) {
         out.push(property);
      }
   }
   return out;
}
