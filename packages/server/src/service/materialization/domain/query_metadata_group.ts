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
): { queryMetadata: QueryMetadata } | { problem: string } {
   const properties = [...(group?.entries() ?? [])];
   if (properties.length === 0) {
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
            problem: `\`query_metadata.${property}\` must be a plain name with a string value`,
         };
      }
      queryMetadata[property] = text;
   }
   return { queryMetadata };
}
