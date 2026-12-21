// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The key predicate an incremental merge and the admin API's table load
 * match rows by. Pure SQL text, so both reach it through domain/.
 */

/**
 * The predicate matching `left` to `right` on every key (already quoted),
 * where a key NULL on both sides is a match: with plain `=` a NULL key never
 * matches its own copy, so a merge would write its row again and a delete by
 * key would miss it.
 */
export function nullSafeKeyMatch(
   keys: readonly string[],
   left: string,
   right: string,
): string {
   return keys
      .map(
         (key) =>
            `(${left}.${key} = ${right}.${key} OR (${left}.${key} IS NULL AND ${right}.${key} IS NULL))`,
      )
      .join(" AND ");
}
