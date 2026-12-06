// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which stored sources a served copy cannot re-root because a `.sql()`
 * source embeds them bare, `%{ x }`.
 *
 * `conn.sql("""select … from %{ x -> { select: * } }""")` compiles `x`'s
 * query into the SQL text, which runs on `conn`. The served copy re-roots `x`
 * on its table, on `x`'s own connection, which is `conn` (Malloy refuses a
 * `%{}` whose query is on another connection than its SQL when it compiles
 * the author's file), so that embed reads the table. A bare `%{ x }` compiles
 * only of a persistable source, which a re-root is not, so such a source is
 * left as written, alone, with its own reason, and the rest of the copy still
 * compiles.
 *
 * What an embed reads is read as the load's gate check reads it
 * (`sql_embed_gates.ts`), and followed as the reach walk follows a source
 * (`reachableSourceIDs`): its base, its joins, its pipeline.
 *
 * Pure.
 */

import type { ModelDef } from "@malloydata/malloy";
import { labelOf, sqlSelectsWithin } from "../../governance/ir/sql_embeds";
import { reachableSourceIDs } from "../text/source_map";

/** One `.sql()` whose text embeds stored sources. */
interface SqlEmbedRead {
   /** The `.sql()` source, as the author named it (or `<inline sql()>`). */
   via: string;
   /** The connection its SQL runs on. */
   connection: string;
   /** The `.sql()` source's own `sourceID`, when it has one. */
   sourceID?: string;
   /**
    * Every `sourceID` its bare embeds (`%{ x }`) read. Malloy embeds a
    * source bare only when it is persistable (a table, SQL or query source),
    * which a re-root, a `virtual()` source, is not.
    */
   bareReaches: ReadonlySet<string>;
}

/**
 * Every `.sql()` with a `%{}` in `modelDefs` (a model and the models of the
 * files it imports, which its copy compiles whole), with what its embeds
 * read. One `.sql()` seen in several models is listed once.
 */
export function sqlEmbedReads(modelDefs: readonly unknown[]): SqlEmbedRead[] {
   const out = new Map<string, SqlEmbedRead>();
   for (const modelDef of modelDefs) {
      for (const select of sqlSelectsWithin(modelDef)) {
         const connection = select.connection;
         if (typeof connection !== "string") continue;
         const segments = (select.selectSegments as unknown[]).filter(
            (s) =>
               typeof s === "object" &&
               s !== null &&
               !("sql" in s && (s as { type?: unknown }).type === undefined),
         );
         if (segments.length === 0) continue;
         const isQuery = (s: unknown) =>
            (s as { type?: unknown }).type === "query";
         const read: SqlEmbedRead = {
            via: labelOf(select),
            connection,
            ...(typeof select.sourceID === "string"
               ? { sourceID: select.sourceID }
               : {}),
            bareReaches: reachableSourceIDs(
               segments.filter((s) => !isQuery(s)),
               modelDef as ModelDef,
            ),
         };
         // An extension of a `.sql()` source carries its SQL again.
         const key = [
            read.via,
            connection,
            [...read.bareReaches].sort().join(","),
         ].join("\u0000");
         if (!out.has(key)) out.set(key, read);
      }
   }
   return [...out.values()];
}

/**
 * The `.sql()` sources whose text the copy cannot compile with `sourceID`
 * re-rooted: each that embeds it bare, `%{ x }`. Empty when none. A `.sql()`
 * source the copy re-roots itself (`rerooted`, by its `sourceID`, or one it
 * is built from) is replaced by its table, so its text is not compiled and it
 * is not counted.
 */
export function conflictingSqlEmbeds(
   reads: readonly SqlEmbedRead[],
   sourceID: string,
   rerooted: (sqlSourceID: string) => boolean,
): SqlEmbedRead[] {
   return reads.filter(
      (read) =>
         !(read.sourceID !== undefined && rerooted(read.sourceID)) &&
         read.bareReaches.has(sourceID),
   );
}

/**
 * Every `sourceID` the queried source's own `%{}` embeds read, when it is a
 * `.sql()` source (or an extension of one); empty otherwise. The tables
 * these name are the ones a served union reads in its own place.
 */
export function ownSqlEmbedReach(
   struct: unknown,
   modelDef: unknown,
): ReadonlySet<string> {
   const select = struct as { type?: unknown; selectSegments?: unknown };
   if (select?.type !== "sql_select" || !Array.isArray(select.selectSegments)) {
      return new Set();
   }
   return reachableSourceIDs(
      select.selectSegments.filter(
         (s: unknown) =>
            typeof s === "object" &&
            s !== null &&
            !("sql" in s && (s as { type?: unknown }).type === undefined),
      ),
      modelDef as ModelDef,
   );
}
