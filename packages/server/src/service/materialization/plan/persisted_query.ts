// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `#@ persist` on a top-level `query:`: reading the declarations.
 *
 *     #@ persist
 *     query: top_carriers is flights -> { group_by: carrier; aggregate: n }
 *
 * `#(materialize)` there declares the same thing (`materialize_result.ts`):
 * the query is read with the `#@ persist` line its note stands for, and its
 * findings carry the `materialize-query-*` codes.
 *
 * Malloy's own persistence planner walks sources only, so a named query never
 * reaches its build plan. Every reader here keys a declaration by the file that
 * declares the query (its `location.url`) and the query's name there, and reads
 * only the notes the `query:` statement itself wrote (never one a query it
 * derives from carries).
 *
 * The planning and the build companion are in `persisted_view.ts`, beside
 * persisted views'.
 */

import { mkSourceID } from "../../source_identity";
import { Annotations } from "@malloydata/malloy";
import {
   byCodepoint,
   sigilLineOpens,
   PERSIST_QUERY_INVALID_CODE,
   PERSIST_QUERY_UNPARSEABLE_CODE,
   MATERIALIZE_QUERY_NOT_BUILT_CODE,
   persistAnnotationFindings,
   persistKeysRetiredFindings,
   routeOfNote,
   type PackageAnnotationFinding,
   type RefusalKey,
} from "../../annotation_reader";
import { ownLevelNotes, type AnnotationNote } from "../../annotations";
import { declares, readNotes, readNotesIfAny } from "./declaration";
import { persistDeclarationProblems } from "./persist_annotation_validation";
import {
   bothSpellingsProblem,
   INCREMENTAL_KEYS,
   materializeNotes,
   readMaterializeResult,
   type ResultProblem,
} from "./materialize_result";

/** The package warning for a persisted query that is not built, or not served. */
export const PERSIST_QUERY_NOT_BUILT = "persist-query-not-built";

/** A named query a model file declares with `#@ persist` on its own statement. */
export interface DeclaredPersistQuery {
   /** The query's name in its declaring file. */
   name: string;
   /** The declaring file's URL. */
   declaringURL: string;
   /** The compiled `NamedQueryDef`. */
   def: NamedQueryLike;
   /** The `#@` notes the `query:` statement wrote, in order. */
   notes: AnnotationNote[];
   /** Why its `#@ persist` line does not parse, when it does not. */
   unparseable?: string;
   /**
    * `materialize` when the query is declared with `#(materialize)`: then
    * `notes` hold the one `#@ persist` line it stands for, when it is valid.
    */
   spelling?: "materialize";
   /** Why a `#(materialize)` declaration is invalid. */
   materializeProblems?: ResultProblem[];
}

/** How a declaration is spelled in a message. */
export function spellingText(spelling: "materialize" | undefined): string {
   return spelling === "materialize" ? "#(materialize)" : "#@ persist";
}

/**
 * Why `#@` notes do not parse, or undefined when they do. A line that reads
 * the environment is dropped before parsing, so it is not reported here.
 */
export function unparseableNotes(
   notes: readonly unknown[],
): string | undefined {
   try {
      const errors = readNotes(notes, "@")
         .log.filter((entry) => entry.severity === "error")
         .map((entry) => entry.message);
      return errors.length > 0 ? errors.join("; ") : undefined;
   } catch (error) {
      return error instanceof Error ? error.message : String(error);
   }
}

/**
 * Whether any of `notes` is written as a `#@ persist` line, told from its
 * text when it cannot be parsed.
 */
export function writesPersistLine(notes: readonly { text: string }[]): boolean {
   return notes.some((n) => sigilLineOpens(n.text, "@", "persist"));
}

/** What the readers use of a compiled `NamedQueryDef`. */
interface NamedQueryLike {
   type?: unknown;
   name?: unknown;
   structRef?: unknown;
   pipeline?: unknown;
   location?: { url?: unknown };
   annotations?: Parameters<typeof ownLevelNotes>[0];
}

/**
 * The named queries in a compiled model whose own statement declares
 * `#@ persist` or `#(materialize)`, the `#@` line read as Malloy reads it (presence, any spelling a parser
 * accepts, an `@env.` line included). With `declaredHere`, only those whose
 * declaring file it admits; every query is listed once, under the name its
 * declaring file gives it. Fail-open: an unreadable entry is skipped.
 */
export function declaredPersistQueries(
   modelDef: unknown,
   declaredHere?: (declaringURL: string) => boolean,
): DeclaredPersistQuery[] {
   const contents = (modelDef as { contents?: Record<string, unknown> })
      ?.contents;
   const out = new Map<string, DeclaredPersistQuery>();
   for (const [key, raw] of Object.entries(contents ?? {})) {
      const def = raw as NamedQueryLike;
      if (!def || def.type !== "query") continue;
      const url = def.location?.url;
      if (typeof url !== "string") continue;
      if (declaredHere && !declaredHere(url)) continue;
      const name = typeof def.name === "string" ? def.name : key;
      const own = ownLevelNotes(def.annotations);
      const notes = own.filter((n) => routeOfNote(n.text) === "@");
      const materialize = materializeNotes(own);
      if (notes.length === 0 && materialize.length === 0) continue;
      // A `#@ persist` line that does not parse is an invalid declaration,
      // reported by the planner, never dropped silently.
      const unparseable = writesPersistLine(notes)
         ? unparseableNotes(notes)
         : undefined;
      let persisted = unparseable !== undefined;
      if (!persisted && notes.length > 0) {
         try {
            persisted = declares(
               new Annotations({ blockNotes: notes }),
               "@",
               "persist",
            );
         } catch {
            continue;
         }
      }
      const id = mkSourceID(name, url);
      if (materialize.length > 0) {
         const read = readMaterializeResult(materialize, "query");
         const problems = persisted
            ? [bothSpellingsProblem("query")]
            : "problems" in read
              ? read.problems
              : [];
         if (!out.has(id)) {
            out.set(id, {
               name,
               declaringURL: url,
               def,
               notes:
                  "persistLine" in read && problems.length === 0
                     ? [{ ...materialize[0], text: read.persistLine }]
                     : materialize,
               spelling: "materialize",
               ...(problems.length > 0
                  ? { materializeProblems: problems }
                  : {}),
            });
         }
         continue;
      }
      if (!persisted) continue;
      if (!out.has(id)) {
         out.set(id, {
            name,
            declaringURL: url,
            def,
            notes,
            ...(unparseable !== undefined ? { unparseable } : {}),
         });
      }
   }
   return [...out.values()].sort((a, b) => byCodepoint(a.name, b.name));
}

/**
 * The key findings on a persisted query's `#@` line: an unknown key (a typo,
 * which does nothing) and a retired one, as a persist source's are reported.
 */
export function persistQueryKeyFindings(
   query: DeclaredPersistQuery,
   model: string,
): PackageAnnotationFinding[] {
   // A line that does not parse has no keys to read; the planner reports it.
   // A `#(materialize)` declaration's keys are among its problems.
   if (query.unparseable !== undefined || query.spelling) return [];
   try {
      return persistAnnotationFindings(
         new Annotations({ blockNotes: query.notes }),
         query.name,
         model,
         { subjectKind: "query" },
      );
   } catch {
      return [];
   }
}

/**
 * Why a persisted query's `#@ persist` declaration is invalid, beyond its
 * keys ({@link persistQueryKeyFindings}), each with its code: a line that does
 * not parse, one that reads `@env.`, an incremental declaration (a query's
 * result is rebuilt whole, so `refresh="incremental"` and the incremental
 * keys are refused alike), a `storage=` that names nothing, or an unusable
 * `name=`. Empty when valid.
 */
export function persistQueryProblems(
   query: DeclaredPersistQuery,
): { problem: string; code: string }[] {
   if (query.spelling === "materialize") return query.materializeProblems ?? [];
   if (query.unparseable !== undefined) {
      return [
         {
            problem: `its \`#@\` line does not parse (${query.unparseable})`,
            code: PERSIST_QUERY_UNPARSEABLE_CODE,
         },
      ];
   }
   const invalid = (problem: string) => ({
      problem,
      code: PERSIST_QUERY_INVALID_CODE,
   });
   const problems = persistDeclarationProblems(
      new Annotations({ blockNotes: query.notes }),
   );
   if (problems.length > 0) return problems.map(invalid);
   const tag = readNotesIfAny(query.notes, "@");
   const incremental = [
      ...(tag?.text("refresh") === "incremental"
         ? ['refresh="incremental"']
         : []),
      ...INCREMENTAL_KEYS.filter((k) => tag?.has(k)),
   ];
   return incremental.length > 0
      ? [
           invalid(
              `a query's result is rebuilt whole, so it takes no incremental key (${incremental.join(", ")})`,
           ),
        ]
      : [];
}

/** {@link persistQueryProblems} as findings, which fail the publish and the load. */
export function persistQueryInvalidFindings(
   query: DeclaredPersistQuery,
   model: string,
): PackageAnnotationFinding[] {
   // A keyed `#@ persist` line is `persist-retired-key` alone
   // (persistQueryKeyFindings): what its keys say is not judged again.
   if (
      query.spelling === undefined &&
      query.unparseable === undefined &&
      persistKeysRetiredFindings(
         new Annotations({ blockNotes: query.notes }),
         "query",
      ).length > 0
   ) {
      return [];
   }
   return persistQueryProblems(query).map(({ problem, code }) => ({
      route: query.spelling ?? "@",
      outcome: "malformed",
      code,
      message: `${spellingText(query.spelling)} on query "${query.name}" is invalid: ${problem}`,
      subject: query.name,
      model,
   }));
}

/** The workaround a not-built persisted query's warning names. */
function workaround(name: string, spelling?: "materialize"): string {
   return (
      `To store its result, persist a source over it instead ` +
      `(\`${spellingText(spelling)}\` on \`source: ${name}_result is ${name}\`) and query ` +
      `that source.`
   );
}

/**
 * A persisted query that is not built, as a package finding (unservable: the
 * query is answered live) carrying its refusal record. `reason` says why;
 * absent, the feature is off.
 */
export function persistQueryNotBuiltFinding(
   name: string,
   model: string,
   refused: RefusalKey,
   reason?: string,
   spelling?: "materialize",
   /** What answers it, in place of "live" (`so the query is answered live`). */
   answered = "so the query is answered live",
): PackageAnnotationFinding {
   const on = `${spellingText(spelling)} on query "${name}"`;
   return {
      route: spelling ?? "@",
      outcome: "unservable",
      code: spelling
         ? MATERIALIZE_QUERY_NOT_BUILT_CODE
         : PERSIST_QUERY_NOT_BUILT,
      message:
         reason === undefined
            ? `${on} is not built, ${answered}. ${workaround(name, spelling)}`
            : `${on} is not built, ${answered}: ${reason}. ${workaround(name, spelling)}`,
      subject: name,
      model,
      refused,
   };
}
