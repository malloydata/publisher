// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The rows of an extract's staged read from a Trino origin
 * (staged_origin_read.ts), from the extract's own session (trino_session.ts),
 * pinned to UTC at full time precision, page by page as they arrive, every
 * number as its source text, each `row` (written by position) an object of
 * the field names the protocol's type signature gives. Every scalar then
 * reaches the staged file as text DuckDB reads exactly into the described
 * type: decimals and timestamps already are text, and a `bigint` past 2^53
 * stays exact. The SQL it reads is the Trino read's
 * (materialization/run/trino_origin_read.ts).
 */

import type { Connection } from "@malloydata/malloy";
import type { components } from "../../api";
import { trinoSessionOfConnection } from "./trino_describe";
import {
   type TrinoTypeSignature,
   trinoPages,
   trinoSessionOf,
} from "./trino_session";

type ApiConnection = components["schemas"]["Connection"];

/**
 * `value`, of the type `sig` describes as the protocol writes it, with each
 * `row` (written by position) an object of its field names; throws for a
 * row whose field has no name.
 */
export function namedValue(value: unknown, sig: TrinoTypeSignature): unknown {
   if (value === null || value === undefined) return null;
   const args = sig.arguments ?? [];
   switch (sig.rawType) {
      case "array": {
         const element = args[0]?.value as TrinoTypeSignature;
         return Array.isArray(value)
            ? value.map((e) => namedValue(e, element))
            : value;
      }
      case "row": {
         if (!Array.isArray(value)) return value;
         const out: Record<string, unknown> = {};
         args.forEach((a, i) => {
            const field = a.value as {
               fieldName?: { name?: string };
               typeSignature: TrinoTypeSignature;
            };
            const name = field.fieldName?.name;
            if (name === undefined) {
               throw new Error("Trino answered a row field with no name");
            }
            out[name] = namedValue(value[i], field.typeSignature);
         });
         return out;
      }
      default:
         return value;
   }
}

/**
 * The rows of `sql` on a Trino origin, from the extract's own session
 * (`config`, else the configuration `connection` was resolved from), each
 * an object of its column names, as they arrive.
 */
export async function* trinoRowStream(
   connection: Connection,
   config: ApiConnection | undefined,
   sql: string,
   signal?: AbortSignal,
): AsyncGenerator<Record<string, unknown>> {
   const session =
      config !== undefined
         ? trinoSessionOf(config)
         : trinoSessionOfConnection(connection);
   let columns: { name: string; sig: TrinoTypeSignature }[] | undefined;
   for await (const page of trinoPages(session, sql, {
      ...(signal ? { signal } : {}),
   })) {
      if (columns === undefined && page.columns) {
         columns = page.columns.map((c) => {
            if (c.typeSignature === undefined) {
               throw new Error(
                  `Trino described ${c.name} with no type signature`,
               );
            }
            return { name: c.name, sig: c.typeSignature };
         });
      }
      for (const row of page.rows) {
         if (columns === undefined) {
            throw new Error("Trino answered rows before their columns");
         }
         const out: Record<string, unknown> = {};
         columns.forEach((c, i) => {
            out[c.name] = namedValue(row[i], c.sig);
         });
         yield out;
      }
   }
}
