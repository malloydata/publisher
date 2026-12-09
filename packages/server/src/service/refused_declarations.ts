// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The stored-table declarations a tolerant load refused with their source,
 * as build-plan `refusedSources` entries (docs/schema-drift.md). A host reads
 * a declaration absent from a complete plan as removed, and retires its
 * table; a source refused because its database changed is not removed, so
 * its declaration stays listed, its `reason` the refusing finding's code.
 * The entries are on the served plan only: nothing builds from them.
 *
 * Notes are found by the lexer and routed by the annotation registry
 * (`isOnRoute`, `sigilLineOpens`), so a block note, a bracket and every
 * other route form reads as the compiler reads it.
 */
import * as path from "path";
import { pathToFileURL } from "url";
import type { components } from "../api";
import { isOnRoute, sigilLineOpens } from "./annotation_reader";
import type { LoadFinding } from "./load_findings";
import {
   annotationNotesIn,
   definitionNotesIn,
   lexAll,
   type Token,
} from "./malloy_lexer_core";
import { rollupSourceIDOfNote } from "./materialization";
import { topLevelStatements, type TopLevelStatement } from "./refusal_text";

type RefusedSource = components["schemas"]["RefusedSource"];
type Origin = NonNullable<RefusedSource["origin"]>;

/** What declared a stored table, as a message names it. */
const KIND: Record<Origin, string> = {
   materialize: "that the #(materialize) source",
   persist: "that the #@ persist source",
   view: "that the #@ persist view",
   query: "that the #@ persist query",
   rollup: "that the rollup of",
};

const isPersist = (note: string) => sigilLineOpens(note, "@", "persist");

/** A persisted view's generated build source name, as the plan keys it. */
function viewBuildName(source: string, view: string): string {
   return [source, view, "view"].join("__");
}

/** A persisted query's generated build source name, as the plan keys it. */
function queryBuildName(query: string): string {
   return [query, "query"].join("__");
}

/**
 * The name a note tags: the first name after it, past a `view:` or
 * `measure:` keyword and its colon.
 */
function taggedName(
   tokens: readonly Token[],
   after: number,
): string | undefined {
   const next = tokens.filter((t) => t.start >= after).slice(0, 3);
   const [first, second, third] = next;
   if (!first) return undefined;
   if (
      first.kind === "word" &&
      second?.text === ":" &&
      third?.kind === "word"
   ) {
      return third.text;
   }
   return first.kind === "word" ? first.text : undefined;
}

/**
 * The refusal entries for one model file's refused parts: each refused
 * source declared `#(materialize)` or `#@ persist`, each `#@ persist` view
 * and `#(rollup)` measure in its body, and each refused `#@ persist` named
 * query, keyed by the sourceID the plan gives it. A file refused whole lists
 * every such declaration in it. A file the lexer cannot read lists, from
 * its lines, every source a stored-table note tags: listed and refused,
 * never absent.
 */
export function refusedStoredDeclarations(
   packagePath: string,
   modelPath: string,
   text: string,
   findings: readonly LoadFinding[],
): Record<string, RefusedSource> {
   const url = pathToFileURL(path.join(packagePath, modelPath)).href;
   const whole = findings.find((f) => f.scope === "model");
   const entries: Record<string, RefusedSource> = {};
   const add = (
      name: string,
      sourceID: string,
      origin: Origin,
      code: string,
      /** The declaration as the model names it: a source, `source.view`, or a query. */
      declared: string,
   ) => {
      entries[sourceID] ??= {
         name,
         sourceID,
         modelPath,
         tier: "database",
         reason: code as RefusedSource["reason"],
         origin,
         message: `The stored table ${KIND[origin]} "${declared}" declares is not built here: the source was refused when this version loaded (${code}), and a query on it is refused until a load serves it again. Its declaration is unchanged.`,
      };
   };
   const tokens = lexAll(text);
   const statements = tokens ? topLevelStatements(text) : undefined;
   if (!tokens || !statements) {
      listFromLines(text, url, whole?.code ?? findings[0]?.code, add);
      return entries;
   }
   const refused: { st: TopLevelStatement; name: string; code: string }[] = [];
   for (const st of statements) {
      for (const name of st.names) {
         const finding = whole
            ? whole
            : findings.find(
                 (f) =>
                    f.scope === "source" &&
                    (f.location?.sourceName ?? f.location?.queryName) === name,
              );
         if (finding) refused.push({ st, name, code: finding.code });
      }
   }
   for (const { st, name, code } of refused) {
      // The statement's notes and the definition's own, as the compiler
      // attaches them (`source:\n #(materialize) …\n gone is …`).
      const notes =
         definitionNotesIn(text, tokens, st.from, st.head, st.end, name) ??
         annotationNotesIn(text, tokens, st.from, st.head).map((n) => n.text);
      if (st.keyword === "query") {
         if (notes.some(isPersist)) {
            const build = queryBuildName(name);
            add(build, `${build}@${url}`, "query", code, name);
         }
         continue;
      }
      if (st.keyword !== "source") continue;
      if (notes.some((n) => isOnRoute(n, "materialize"))) {
         add(name, `${name}@${url}`, "materialize", code, name);
      } else if (notes.some(isPersist)) {
         add(name, `${name}@${url}`, "persist", code, name);
      }
      // The body's notes: after the definition's name, so its own notes
      // (read above) are not read as a view's or a measure's.
      const nameToken = tokens.find(
         (t) =>
            t.kind === "word" &&
            t.text === name &&
            t.start > st.head &&
            t.start < st.end,
      );
      const bodyFrom = nameToken?.end ?? st.head;
      for (const note of annotationNotesIn(text, tokens, bodyFrom, st.end)) {
         const field = taggedName(tokens, note.to);
         if (!field) continue;
         if (isPersist(note.text)) {
            const build = viewBuildName(name, field);
            add(build, `${build}@${url}`, "view", code, `${name}.${field}`);
         } else if (isOnRoute(note.text, "rollup")) {
            const rollup = rollupSourceIDOfNote(
               note.text,
               field,
               name,
               modelPath,
               url,
            );
            add(rollup.name, rollup.sourceID, "rollup", code, name);
         }
      }
   }
   return entries;
}

/**
 * Every source a `#(materialize)` or `#@ persist` note tags, read line by
 * line, for a file the lexer cannot read: refused with the file's code.
 */
function listFromLines(
   text: string,
   url: string,
   code: string | undefined,
   add: (
      name: string,
      sourceID: string,
      origin: Origin,
      code: string,
      declared: string,
   ) => void,
): void {
   if (!code) return;
   const lines = text.split("\n");
   let pending: Origin | undefined;
   for (const line of lines) {
      const trimmed = line.trim();
      if (trimmed.startsWith("#")) {
         if (isOnRoute(trimmed, "materialize")) pending = "materialize";
         else if (isPersist(trimmed)) pending ??= "persist";
         continue;
      }
      if (trimmed === "") continue;
      if (pending) {
         const words = trimmed.split(/[\s:]+/);
         if (words[0]?.toLowerCase() === "source" && words[1]) {
            add(words[1], `${words[1]}@${url}`, pending, code, words[1]);
         }
      }
      pending = undefined;
   }
}
