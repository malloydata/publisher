// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where a rollup's table is placed. A leaf: the `#(rollup)` reader and the
 * inheritance from a base's `name=` both apply it.
 *
 * A rollup's `name=` places and prefixes its table: everything before its
 * last dot is the schema or dataset the table is created in, and its leaf
 * takes the place of the readable prefix of the name Publisher gives the
 * table, as a `name=` does under `scope: "version"`; the name's identity and
 * tail stay Publisher's. `namespace=`, the container's older spelling, is
 * retired: it fails the load with the `name=` to write instead.
 */
import {
   hasReservedTableSuffix,
   isPlainNamePath,
   isReadablePrefix,
   rollupLeafOfGrain,
} from "../domain/table_name";

/**
 * The container of a `name=`: everything before its LAST dot.
 *
 * `analytics.orders` yields `analytics`; `proj.analytics.orders` yields
 * `proj.analytics`; a bare `orders` yields undefined. Split on the last dot
 * because BigQuery names can carry a project as well as a dataset.
 *
 * **A quoted name yields nothing, deliberately.** `"My.Schema"` is one
 * identifier the last-dot rule would tear apart, and even `"A"."B"` would join
 * a quoted prefix to an unquoted segment, which the CREATE and bind sides quote
 * differently. A trailing dot yields nothing either: the leaf is empty, so the
 * name is malformed and inventing a container from it would hide that.
 */
export function nameContainer(name: string | undefined): string | undefined {
   if (!name) return undefined;
   const lastDot = name.lastIndexOf(".");
   if (lastDot <= 0) return undefined;
   if (name.slice(lastDot + 1).trim() === "") return undefined;
   const candidate = name.slice(0, lastDot);
   return isPlainNamePath(candidate) ? candidate : undefined;
}

/** A rollup line's placement key, read: its container, or why it is invalid. */
type RollupContainer =
   | {
        container?: string;
        /** The `name=`'s leaf: the readable prefix of the table's name. */
        prefix?: string;
     }
   | { invalid: string };

/**
 * Where one rollup line places its table and what its name starts with,
 * from its `name=` (its container, if any, and its leaf, the readable
 * prefix); or why the line is invalid: a `name=` whose container is not
 * plain names, an empty leaf, or a leaf ending the way Publisher's own names
 * do; or the retired `namespace=`, with the `name=` to write for `grain`.
 * Neither key: nothing of its own.
 */
export function readRollupContainer(keys: {
   name?: string;
   namespace?: string;
   /** The rollup's grain, which the rewrite of a `namespace=` is named by. */
   grain?: readonly string[];
}): RollupContainer {
   const { name, namespace } = keys;
   if (namespace !== undefined) {
      return {
         invalid:
            name !== undefined
               ? `has namespace="${namespace}", which is retired: remove it, since name= places the table`
               : `has namespace="${namespace}", which is retired: ${namespaceRewrite(namespace, keys.grain ?? [])}`,
      };
   }
   if (name !== undefined) {
      const written = name.trim();
      const dot = written.lastIndexOf(".");
      const prefix = written.slice(dot + 1).trim();
      const container = dot > 0 ? nameContainer(written) : undefined;
      if (prefix === "" || (dot >= 0 && container === undefined)) {
         return {
            invalid: `has name="${name}", which is not a plain name: write a table name, with the schema or dataset to place it in before a dot if any (name="analytics.orders_rollup")`,
         };
      }
      if (!isReadablePrefix(prefix)) {
         return {
            invalid: `has name="${name}", whose table name is not a plain name: use letters, digits and single underscores, starting with a letter (it is lowercased in the table's name)`,
         };
      }
      if (hasReservedTableSuffix(prefix)) {
         return {
            invalid: `has name="${name}", whose table name ends the way Publisher's own table names do (\`__p<8 hex>\`); choose another`,
         };
      }
      return { ...(container ? { container } : {}), prefix };
   }
   return {};
}

/**
 * The `name=` to write for a retired `namespace=` on a rollup at `grain`,
 * and what switching does: no `name=` leaf spells the readable name
 * `namespace=` gave the table, so it is renamed.
 */
export function namespaceRewrite(
   namespace: string,
   grain: readonly string[],
): string {
   const container = namespace.trim();
   if (!isPlainNamePath(container)) {
      return 'write name="<schema>.<table>" in its place, its schema or dataset the one to create the table in';
   }
   return (
      `write name="${container}.${rollupLeafOfGrain(grain)}" in its place. ` +
      "A name= leaf cannot spell the readable name namespace= gave the table, so the table is renamed: " +
      "it is rebuilt once under the new name, and the old one is dropped once the new one serves"
   );
}
