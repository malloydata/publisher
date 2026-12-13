// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `#(materialize)` on a view or a named query: the same stored result
 * `#@ persist` declares there, spelled as on a source.
 *
 *     source: ops is duckdb.table('flights') extend {
 *       #(materialize) name="ops_by_carrier"
 *       view: by_carrier is { group_by: carrier; aggregate: flight_count }
 *     }
 *
 * What a note does is decided by where it sits, never by which route spells
 * it: a view or query declared this way is planned, built, keyed, served and
 * refused exactly as one declared with `#@ persist` (`persisted_view.ts`).
 * This module reads the note and writes the `#@ persist` line its build
 * companion carries in place of the author's.
 *
 * Invalid, failing the publish and the load: a note that does not parse
 * (`materialize-<view|query>-unparseable`); an unknown or retired key
 * (`materialize-unknown-key`, `materialize-retired-key`), `storage=` among
 * the retired ones here; `inline=`, which lays a source's joins into its
 * table; an incremental key, since a result is rebuilt whole; an `@env.`
 * reference, a value of the wrong shape and an unusable `name=`
 * (`materialize-<view|query>-invalid`).
 */

import { Annotations } from "@malloydata/malloy";
import {
   MATERIALIZE_QUERY_INVALID_CODE,
   MATERIALIZE_QUERY_UNPARSEABLE_CODE,
   MATERIALIZE_VIEW_INVALID_CODE,
   MATERIALIZE_VIEW_UNPARSEABLE_CODE,
   readRouteTag,
   writesPath,
   routeOfNote,
} from "../../annotation_reader";
import type { AnnotationNote } from "../../annotations";
import type { ResultLeg } from "../domain/vocabulary";
import { readNotes } from "./declaration";
import { carriedPersistKeys } from "./materialize_plan";
import { persistLineOf } from "./build_file_generator";
import { ENV_REFERENCE_REASON } from "./persist_annotation_validation";
import { tableNameProblem } from "../domain/table_name";

/** Where a stored result is declared. */
type ResultPosition = ResultLeg;

/** One reason a `#(materialize)` result declaration is invalid, with its code. */
export interface ResultProblem {
   code: string;
   problem: string;
}

/** The rewrite for `storage=` on a view or named query. */
const RESULT_STORAGE_RETIRED =
   'write #(extract) into="<connection>.<table>" in place of #(materialize) ' +
   "to copy the result into a managed database: storage= is retired, and a " +
   "view or named query never read it";

/** `#@ persist` keys that make a build incremental: a result rebuilds whole. */
export const INCREMENTAL_KEYS = ["watermark", "merge_key", "lookback"] as const;

/** The `#(materialize)` notes among `notes`. */
export function materializeNotes(
   notes: readonly AnnotationNote[],
): AnnotationNote[] {
   return notes.filter((n) => routeOfNote(n.text) === "materialize");
}

/**
 * The `#@ persist` line a `#(materialize)` result declaration builds with,
 * or why the declaration is invalid. `notes` are its `#(materialize)` notes.
 */
export function readMaterializeResult(
   notes: readonly AnnotationNote[],
   position: ResultPosition,
): { persistLine: string } | { problems: ResultProblem[] } {
   const invalid = (problem: string): { problems: ResultProblem[] } => ({
      problems: [
         {
            code:
               position === "view"
                  ? MATERIALIZE_VIEW_INVALID_CODE
                  : MATERIALIZE_QUERY_INVALID_CODE,
            problem,
         },
      ],
   });
   const unparseable = (why: string): { problems: ResultProblem[] } => ({
      problems: [
         {
            code:
               position === "view"
                  ? MATERIALIZE_VIEW_UNPARSEABLE_CODE
                  : MATERIALIZE_QUERY_UNPARSEABLE_CODE,
            problem: `it does not parse (${why})`,
         },
      ],
   });
   let parsed;
   try {
      parsed = readNotes(notes, "materialize");
   } catch (error) {
      return unparseable(
         error instanceof Error ? error.message : String(error),
      );
   }
   const errors = parsed.log.filter((m) => m.severity === "error");
   if (errors.length > 0) {
      return unparseable(errors.map((m) => m.message).join("; "));
   }
   if (parsed.log.some((m) => m.code === "env-reference-dropped")) {
      return invalid(ENV_REFERENCE_REASON);
   }
   const { tag } = parsed;
   // The keys it sets: a deleted key (`-name`) is not one.
   const keys = [...tag.entries()]
      .map(([key]) => key)
      .filter((key) => writesPath(tag, key));
   const keyProblems: ResultProblem[] = readRouteTag(
      new Annotations({ notes } as ConstructorParameters<
         typeof Annotations
      >[0]),
      "materialize",
   ).findings.map((f) => ({
      code: f.code,
      problem: f.rewrite ? `${f.message}; ${f.rewrite}` : f.message,
   }));
   if (keys.includes("storage")) {
      keyProblems.push({
         code: "materialize-retired-key",
         problem: `\`storage=\` is not read on \`#(materialize)\` on a ${position === "view" ? "view" : "named query"}; ${RESULT_STORAGE_RETIRED}`,
      });
   }
   if (keyProblems.length > 0) return { problems: keyProblems };
   const subject = position === "view" ? "a view's" : "a query's";
   if (keys.includes("inline")) {
      return invalid(
         `${subject} result is stored as it is written, so it takes no inline= (which lays a source's joins into its table)`,
      );
   }
   const incremental = [
      ...(tag.text("refresh") === "incremental"
         ? ['refresh="incremental"']
         : []),
      ...INCREMENTAL_KEYS.filter((k) => keys.includes(k)),
   ];
   if (incremental.length > 0) {
      return invalid(
         `${subject} result is rebuilt whole, so it takes no incremental key (${incremental.join(", ")})`,
      );
   }
   const carried = carriedPersistKeys({ tag, keys });
   if ("reason" in carried) {
      return {
         problems: [
            {
               code:
                  carried.code ??
                  (position === "view"
                     ? MATERIALIZE_VIEW_INVALID_CODE
                     : MATERIALIZE_QUERY_INVALID_CODE),
               problem: carried.reason,
            },
         ],
      };
   }
   const name = carried.persist.name?.trim();
   const nameProblem = name ? tableNameProblem(name) : undefined;
   if (nameProblem) return invalid(nameProblem);
   return { persistLine: persistLineOf(carried.persist) };
}

/** Why a declaration writes both spellings, which is invalid. */
export function bothSpellingsProblem(position: ResultPosition): ResultProblem {
   return {
      code:
         position === "view"
            ? MATERIALIZE_VIEW_INVALID_CODE
            : MATERIALIZE_QUERY_INVALID_CODE,
      problem: `the ${position === "view" ? "view" : "query"} also carries #@ persist; declare one or the other`,
   };
}
