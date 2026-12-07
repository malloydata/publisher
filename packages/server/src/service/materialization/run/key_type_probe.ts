// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A build's read of a key type probe (`domain/key_type_probe.ts`): the
 * compiled probe described, never run, on the source's connection.
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { runAsInternalStatement } from "../../duckdb_lockdown";
import { mixedWideIntegers, probeColumn } from "../domain/key_type_probe";

/** The native type of each column of `sql` described on `connection`; `unread` when the describe fails. */
async function describedTypes(
   connection: Pick<MalloyConnection, "runSQL">,
   sql: string,
): Promise<ReadonlyMap<string, string> | "unread"> {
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
   return new Map(
      rows.map((r) => [String(r.column_name), String(r.column_type).trim()]),
   );
}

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
   const typeOf = await describedTypes(connection, sql);
   if (typeOf === "unread") return "unread";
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

/**
 * The native type the joining side of a one-key probe reads as, upper case;
 * `unread` when the describe fails or misses the column.
 */
export async function joiningKeyType(
   connection: Pick<MalloyConnection, "runSQL">,
   sql: string,
): Promise<string | "unread"> {
   const typeOf = await describedTypes(connection, sql);
   if (typeOf === "unread") return "unread";
   const joining = typeOf.get(probeColumn(0, "joining"));
   return joining === undefined || joining === ""
      ? "unread"
      : joining.toUpperCase();
}
