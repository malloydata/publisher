// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A build's read of a key type probe (`domain/key_type_probe.ts`): the
 * compiled probe described, never run, on the source's connection.
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { runAsInternalStatement } from "../../duckdb_lockdown";
import { mixedWideIntegers, probeColumn } from "../domain/key_type_probe";

/**
 * What a probe of `keys` keys found: the first key whose two sides are one
 * `HUGEINT` and one `UHUGEINT`, with the joined side's type first; `unread`
 * when the describe fails or misses a column; undefined when every key
 * compares in an integer type.
 */
export async function mixedKeyTypes(
   connection: Pick<MalloyConnection, "runSQL">,
   sql: string,
   keys: number,
): Promise<
   { index: number; types: readonly [string, string] } | "unread" | undefined
> {
   const describe = `DESCRIBE SELECT * FROM (${sql})`;
   let rows: Record<string, unknown>[];
   try {
      rows = (
         await runAsInternalStatement(describe, () =>
            connection.runSQL(describe),
         )
      ).rows as Record<string, unknown>[];
   } catch {
      return "unread";
   }
   const typeOf = new Map(
      rows.map((r) => [String(r.column_name), String(r.column_type).trim()]),
   );
   for (let index = 0; index < keys; index++) {
      const joined = typeOf.get(probeColumn(index, "joined"));
      const joining = typeOf.get(probeColumn(index, "joining"));
      if (joined === undefined || joining === undefined) return "unread";
      if (mixedWideIntegers(joined, joining)) {
         return {
            index,
            types: [joined.toUpperCase(), joining.toUpperCase()],
         };
      }
   }
   return undefined;
}
