// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The stored-table declarations a tolerant load refused with their source,
 * as build-plan `refusedSources` entries (docs/schema-drift.md). A host reads
 * a declaration absent from a complete plan as removed, and retires its
 * table; a source refused because its database changed is not removed, so
 * its declaration stays listed, its `reason` the refusing finding's code.
 * The entries are on the served plan only: nothing builds from them.
 */
import { pathToFileURL } from "url";
import * as path from "path";
import type { components } from "../api";
import type { LoadFinding } from "./load_findings";
import { topLevelStatements } from "./refusal_text";

type RefusedSource = components["schemas"]["RefusedSource"];

const PERSIST = /#@\s*persist\b/;
const MATERIALIZE = /#\(\s*materialize\b/;
/** A `#@ persist` annotation on a `view:` (possibly after other annotations). */
const PERSISTED_VIEW =
   /#@\s*persist\b[^\n]*\n(?:\s*#[^\n]*\n)*\s*view:\s*([A-Za-z_][A-Za-z0-9_]*)/g;

/** What declared a stored table, as a message names it. */
const KIND: Record<NonNullable<RefusedSource["origin"]>, string> = {
   materialize: "that the #(materialize) source",
   persist: "that the #@ persist source",
   view: "that the #@ persist view",
   query: "that the #@ persist query",
   rollup: "that the rollup of",
};

/** A persisted view's generated build source name, as the plan keys it. */
function viewBuildName(source: string, view: string): string {
   return [source, view, "view"].join("__");
}

/** A persisted query's generated build source name, as the plan keys it. */
function queryBuildName(query: string): string {
   return [query, "query"].join("__");
}

/**
 * The refusal entries for one model file's refused parts: each refused
 * source declared `#(materialize)` or `#@ persist`, each `#@ persist` view
 * in its body, and each refused `#@ persist` named query, keyed by the
 * sourceID the plan gives it. A file refused whole lists every such
 * declaration in it.
 */
export function refusedStoredDeclarations(
   packagePath: string,
   modelPath: string,
   text: string,
   findings: readonly LoadFinding[],
): Record<string, RefusedSource> {
   const statements = topLevelStatements(text) ?? [];
   const url = pathToFileURL(path.join(packagePath, modelPath)).href;
   const whole = findings.find((f) => f.scope === "model");
   const refused: { name: string; code: string }[] = whole
      ? statements.flatMap((st) =>
           st.names.map((name) => ({ name, code: whole.code })),
        )
      : findings.flatMap((f) => {
           const name = f.location?.sourceName ?? f.location?.queryName;
           return f.scope === "source" && name ? [{ name, code: f.code }] : [];
        });
   const entries: Record<string, RefusedSource> = {};
   const add = (
      name: string,
      origin: NonNullable<RefusedSource["origin"]>,
      code: string,
      /** The declaration as the model names it: a source, `source.view`, or a query. */
      declared: string,
   ) => {
      const sourceID = `${name}@${url}`;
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
   for (const { name, code } of refused) {
      const st = statements.find((s) => s.names.includes(name));
      if (!st) continue;
      const notes = text.slice(st.from, st.head);
      const body = text.slice(st.head, st.end);
      if (st.keyword === "source") {
         if (MATERIALIZE.test(notes)) {
            add(name, "materialize", code, name);
         } else if (PERSIST.test(notes)) {
            add(name, "persist", code, name);
         }
         for (const match of body.matchAll(PERSISTED_VIEW)) {
            const view = match[1];
            add(viewBuildName(name, view), "view", code, `${name}.${view}`);
         }
      } else if (st.keyword === "query" && PERSIST.test(notes)) {
         add(queryBuildName(name), "query", code, name);
      }
   }
   return entries;
}
