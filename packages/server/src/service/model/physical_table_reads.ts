// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The package warning `physical-table-read-by-name`: a model reads a table
 * Publisher wrote (a stored table of `#(materialize)`, `#@ persist` or
 * `#(rollup)`, or an extract) by the physical name Publisher gave it. The read
 * is allowed, as any read of a table its connection reaches is, but the name
 * is not stable: a rebuild writes a new table under a new name, and
 * reclaiming drops the old one, so the read breaks or goes stale without a
 * change to the model. The model that declares the table is the stable way to
 * read it.
 *
 * Told by the name alone, read from the author's compiled IR (never a served
 * copy's): a `.table()` path, and every identifier in a `.sql()` source's text
 * or a raw SQL expression, on any connection. A package's own readers, which
 * compile to its extracts' addresses as `.table()` sources, are not reads by
 * name; its own address written in SQL is one, since it reads the copy
 * without the gates of the target's source.
 */

import {
   namesExtractAddress,
   namesExtractGeneration,
} from "../materialization/domain/extract_generation";
import { hasReservedTableSuffix } from "../materialization/domain/table_name";

/** `PackageWarning.code` of a read of a Publisher-written table by its physical name. */
export const PHYSICAL_TABLE_READ_BY_NAME = "physical-table-read-by-name";

/**
 * A stored table's readable name (materialization/domain/table_name.ts):
 * `<pkg>__<file>__<source>[__v<ver>]` then `__p<8 hex>` standalone or
 * `__g<seq>__<12 hex>` hosted. At least three readable segments, so an
 * author's `events__p20231231` or `events__v2_20231231` is not one.
 */
const STORED_TABLE_NAME =
   /^[a-z0-9]+(?:_[a-z0-9]+)*__[a-z0-9]+(?:_[a-z0-9]+)*__[a-z0-9_]+__(?:p[0-9a-f]{8}|g[0-9]+__[0-9a-f]{12})$/i;

/** The 8-hex hash a reserved stored-table suffix ends with (`__p<hash>`, `__v<ver>_<hash>`). */
const RESERVED_HASH = /[0-9a-f]{8}$/i;

/**
 * Whether `name`, one identifier, may be a name Publisher gives a table it
 * writes: an extract's, a readable stored name, or any name ending the way
 * Publisher ends its own (`__p<8 hex>`, `__v<ver>_<8 hex>`, a rollup's
 * `name=` prefix or a legacy table's included). What a model's IR is
 * scanned for; {@link isPublisherTableName} decides.
 */
export function mayBePublisherTableName(name: string): boolean {
   return (
      namesExtractAddress(name) ||
      namesExtractGeneration(name) ||
      STORED_TABLE_NAME.test(name) ||
      hasReservedTableSuffix(name)
   );
}

/**
 * Whether `name` is a name Publisher gave a table it writes: an extract's or
 * a readable stored name; or a name with a reserved suffix whose hash has a
 * letter, which a date or a counter does not (`events__v2_20231231`), or
 * that `known` (tables Publisher holds, lower case) lists.
 */
export function isPublisherTableName(
   name: string,
   known: ReadonlySet<string> = new Set(),
): boolean {
   if (
      namesExtractAddress(name) ||
      namesExtractGeneration(name) ||
      STORED_TABLE_NAME.test(name)
   ) {
      return true;
   }
   if (!hasReservedTableSuffix(name)) return false;
   const hash = RESERVED_HASH.exec(name)?.[0] ?? "";
   return /[a-f]/i.test(hash) || known.has(name.toLowerCase());
}

/** One read of a Publisher-written table by name. */
export interface PhysicalTableRead {
   /** The connection it is read on. */
   connection: string;
   /** The table's name as the model wrote it, its last identifier. */
   table: string;
   /** `A .table() source`, `A .sql() source` or `A raw SQL expression`. */
   what: string;
}

/**
 * Every read in `modelDef` (a compiled model's IR) of a table by a name
 * Publisher gives one it writes, once per connection, table and form.
 */
export function physicalTableReads(modelDef: unknown): PhysicalTableRead[] {
   const found = new Map<string, PhysicalTableRead>();
   const add = (connection: string | undefined, what: string, text: string) => {
      for (const token of text.match(/[A-Za-z0-9_]+/g) ?? []) {
         if (!mayBePublisherTableName(token)) continue;
         const read = { connection: connection ?? "", table: token, what };
         found.set(`${read.connection}\u0000${token}\u0000${what}`, read);
      }
   };
   const seen = new Set<object>();
   const walk = (
      node: unknown,
      connection: string | undefined,
      depth: number,
   ) => {
      if (depth > 400 || node === null || typeof node !== "object") return;
      if (seen.has(node)) return;
      seen.add(node);
      if (Array.isArray(node)) {
         for (const child of node) walk(child, connection, depth + 1);
         return;
      }
      const record = node as Record<string, unknown>;
      const on =
         typeof record.connection === "string" ? record.connection : connection;
      if (record.type === "table" && typeof record.tablePath === "string") {
         const last = record.tablePath.split(".").pop() ?? "";
         add(on, "A .table() source", last.replace(/"/g, ""));
      }
      if (
         record.type === "sql_select" &&
         typeof record.selectStr === "string"
      ) {
         add(on, "A .sql() source", record.selectStr);
      }
      if (record.node === "genericSQLExpr" && Array.isArray(record.src)) {
         add(on, "A raw SQL expression", record.src.map(String).join(" "));
      }
      for (const [key, child] of Object.entries(record)) {
         if (record.node === "function_call" && key === "overload") continue;
         walk(child, on, depth + 1);
      }
   };
   walk(modelDef, undefined, 0);
   return [...found.values()];
}

/** The warning's message for `read`. */
export function physicalTableReadMessage(read: PhysicalTableRead): string {
   return (
      `${read.what} on '${read.connection}' reads ${read.table} by its ` +
      `physical name, a table Publisher wrote (a stored table or an ` +
      `extract). The read is allowed, but the name is not stable: a rebuild ` +
      `writes a new table under a new name, and reclaiming drops the old ` +
      `one. Read it through the model that declares it.`
   );
}
