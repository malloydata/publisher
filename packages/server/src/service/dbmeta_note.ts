// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `#(dbmeta)` route's key check. The route reads one key, `description=`,
 * the database's description of a table or column (retrieval/model/
 * package_entities.ts), so any other key, or a path under `description`
 * (`description.lang=`), fails the load as `dbmeta-unknown-key`: a key that is
 * silently not read is an invalid annotation. A payload that does not parse
 * is the placement check's `dbmeta-unparseable` (annotation_placement.ts), and
 * one that reads the environment is dropped with a warning, as the reader
 * drops it; neither is checked here.
 */

import type { DocumentLocation } from "@malloydata/malloy";
import {
   payloadsOnRoute,
   unreadRouteKeys,
   type AnnotationFinding,
} from "./annotation_reader";
import { hasEnvReference, parseBounded } from "./motly";

export const DBMETA_UNKNOWN_KEY_CODE = "dbmeta-unknown-key";

/** Where Malloy places the `#(dbmeta)` note a connection writes (`dbmetaAnnotations`). */
export const DBMETA_CONNECTION_NOTE_URL = "internal://dbmeta";

const REMOVE_IT = "remove it: #(dbmeta) reads only description=";

/** A `dbmeta-unknown-key` finding for each key one `#(dbmeta)` note sets that is not read. */
export function dbmetaNoteFindings(
   text: string,
   at?: DocumentLocation,
): AnnotationFinding[] {
   if (hasEnvReference(text)) return [];
   const [payload] = payloadsOnRoute([text.trimStart()], "dbmeta");
   if (payload === undefined) return [];
   const { tag, messages } = parseBounded([`# ${payload}`]);
   if (!tag || messages.length > 0) return [];
   const written = text.trim().split(/[\r\n]/, 1)[0] ?? "";
   const unknown = (path: string, near: string | undefined) => ({
      route: "dbmeta",
      outcome: "malformed" as const,
      code: DBMETA_UNKNOWN_KEY_CODE,
      message: `\`${written}\`: \`${path}=\` is not a key \`#(dbmeta)\` reads, so it does nothing${near ? ` (did you mean \`${near}=\`?)` : ""}`,
      rewrite: REMOVE_IT,
      ...(at ? { at } : {}),
   });
   const unread = unreadRouteKeys(tag, "dbmeta", {
      countDeleted: true,
      countOldForms: true,
   });
   const findings: AnnotationFinding[] = [];
   for (const [key, value] of tag.entries()) {
      const top = unread.find((u) => !u.group && u.path === key);
      if (top) {
         findings.push(unknown(key, top.near));
         continue;
      }
      // `description` takes a value, so a key under it is never read.
      for (const [nested] of value.entries()) {
         findings.push(unknown(`${key}.${nested}`, undefined));
      }
   }
   return findings;
}
