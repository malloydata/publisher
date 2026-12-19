// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A declaring file's own `#@` lines on its sources, before anything is
 * compiled. `#@ persist` on a source is a synonym of `#(materialize)`
 * (`materializeNotes`, declaration.ts), which plans its table; what is left
 * here is what only the `#@` route says: a line that does not parse, a
 * source whose `#@ persist` cannot be attributed to its own statement
 * (refused alone), and the `#@ persist` keys that warn
 * `deprecated-persist-keys` (or fail on that route's closed key set).
 *
 * Pure: it reads a compiled model's contents.
 */

import { parseSourceID } from "../../core/source_identity";
import { Annotations } from "@malloydata/malloy";
import type { Tag } from "@malloydata/malloy-tag";
import {
   PERSIST_NOT_BUILT_CODE,
   persistAnnotationFindings,
   persistDirectiveDeprecated,
   persistUnparseableFinding,
   routeDeletesKey,
   routeOfNote,
   type PackageAnnotationFinding,
} from "../../core/annotations/annotation_reader";
import { declaredNotes } from "../../model/ir/declared_notes";
import { refusalKey } from "./refusal";
import {
   materializeNotes,
   notesDeclarePersist,
   persistNoteAt,
   readNotes,
   readNotesIfAny,
   readRouteIfAny,
   tableOwnerOf,
} from "./declaration";
import { SourceMap } from "../text/source_map";

/**
 * The findings of the `#@` lines on the sources one file declares, read in
 * that file's compile (`contents`). `inFile` says whether a declaring URL is
 * that file; `modelPath` is the file's package-relative path, which names
 * findings.
 */
export function persistLineFindings(
   contents: Readonly<Record<string, unknown>>,
   inFile: (url: string) => boolean,
   modelPath: string,
   /** Only the sources these sourceIDs name (a dot-directory file's reached ones). */
   only?: ReadonlySet<string>,
): PackageAnnotationFinding[] {
   const findings: PackageAnnotationFinding[] = [];
   const seen = new Set<string>();
   const entries = Object.entries(contents).sort(([a], [b]) =>
      a < b ? -1 : a > b ? 1 : 0,
   );
   for (const [name, object] of entries) {
      if (!object || typeof object !== "object") continue;
      const def = object as Record<string, unknown> & { type?: unknown };
      const sourceID = def.sourceID;
      if (typeof sourceID !== "string" || def.type === "query") continue;
      const at = parseSourceID(sourceID);
      if (!at || !inFile(at.url) || at.name !== name || seen.has(sourceID)) {
         continue;
      }
      if (only && !only.has(sourceID)) continue;
      seen.add(sourceID);
      const owner = tableOwnerOf(def, contents);
      const own = declaredNotes(
         def as Parameters<typeof declaredNotes>[0],
         contents,
      );
      const synonym =
         owner === "materialize" &&
         !own.some((note) => routeOfNote(note.text) === "materialize");
      findings.push(...unparseableFindings(own, name, modelPath, synonym));
      if (synonym) {
         const annotations = new Annotations(
            (def.annotations ?? {}) as ConstructorParameters<
               typeof Annotations
            >[0],
         );
         const keyFindings = persistAnnotationFindings(
            annotations,
            name,
            modelPath,
            {
               incremental:
                  readRouteIfAny(annotations, "@")?.text("refresh") ===
                  "incremental",
               materializeTag: effectiveTag(
                  def as { annotations?: unknown },
                  own,
               ),
            },
         );
         // A deprecation points at the `#@ persist` line it is about.
         const at = persistNoteAt(own);
         findings.push(
            ...keyFindings.map((f) =>
               f.code === "deprecated-persist-keys" && !f.at && at
                  ? { ...f, at }
                  : f,
            ),
         );
         // Its own bare positive `#@ persist`, deprecated. A line that writes
         // another key says so with its own code (deprecated-persist-keys),
         // or fails the load.
         if (notesDeclarePersist(own) && writesOnlyPersist(own)) {
            const finding = persistDirectiveDeprecated("source", at);
            findings.push({
               ...finding,
               message: `#@ persist source "${name}": ${finding.message}`,
               subject: name,
               model: modelPath,
            });
         }
      } else if (owner === "ambiguous") {
         findings.push({
            route: "@",
            outcome: "unservable",
            code: PERSIST_NOT_BUILT_CODE,
            message:
               `#@ persist source "${name}" is not built: whether its own ` +
               `statement or a source it is built on wrote its #@ persist ` +
               `cannot be told, so it gets no table of its own and answers ` +
               `live`,
            subject: name,
            model: modelPath,
            refused: refusalKey(
               sourceID,
               name,
               "inherited_persist",
               "database",
            ),
         });
      }
   }
   return findings;
}

/**
 * Whether a source's own `#@` notes write no key but `persist` (a deletion,
 * `#@ -name`, writes none). False when they do not parse.
 */
function writesOnlyPersist(own: readonly { text: string }[]): boolean {
   const tag = readNotesIfAny(
      own.filter((note) => routeOfNote(note.text) === "@"),
      "@",
   );
   if (!tag) return false;
   return [...tag.entries()].every(
      ([key]) => key === "persist" || !tag.has(key),
   );
}

function unparseableFindings(
   notes: readonly { text: string; at?: unknown }[],
   name: string,
   modelPath: string,
   planned: boolean,
): PackageAnnotationFinding[] {
   const own = notes.filter((note) => routeOfNote(note.text) === "@");
   const out: PackageAnnotationFinding[] = [];
   for (const note of own) {
      const { log } = readNotes([note], "@");
      const error = log.find(
         (entry) =>
            entry.severity === "error" &&
            entry.code !== "env-reference-dropped",
      );
      if (!error) continue;
      out.push(
         persistUnparseableFinding(
            {
               message: error.message,
               ...(note.at ? { at: note.at as never } : {}),
            },
            modelPath,
            planned ? { subject: name, line: note.text } : undefined,
         ),
      );
   }
   return out;
}

/**
 * The source whose `#(materialize)` table `sourceID` reads as its own, in
 * the compile of `modelDef`: itself when it owns one, or, for an extension
 * or rename that owns no table, the source it is a chain over that does.
 * Undefined when no such source is reached, an invalid declaration claims a
 * source on the way, or a source on the way opts out with its own
 * `#@ -persist` (it, and every source built on it, reads no stored table).
 */
export function materializeOwnerAlongChain(
   modelDef: unknown,
   sourceID: string,
): string | undefined {
   const map = SourceMap.of(modelDef);
   const contents = ((modelDef as { contents?: unknown } | undefined)
      ?.contents ?? {}) as Readonly<Record<string, unknown>>;
   for (const at of map.refinementChain(sourceID)) {
      const def = map.node(at)?.def as
         | Parameters<typeof tableOwnerOf>[0]
         | undefined;
      if (!def) return undefined;
      const owner = tableOwnerOf(def, contents);
      if (owner === "materialize") return at;
      if (owner !== "none") return undefined;
      if (optsOut(def)) return undefined;
   }
   return undefined;
}

/**
 * The keys of the `#(materialize)` line a source's `#@ persist` is read as
 * ({@link materializeNotes}), undefined when it cannot be read.
 */
function effectiveTag(
   def: { annotations?: unknown },
   own: readonly { text: string }[],
): Tag | undefined {
   try {
      const notes = materializeNotes(def, own);
      if (notes.length === 0) return undefined;
      const { tag, log } = readNotes(notes, "materialize");
      return log.some((m) => m.severity === "error") ? undefined : tag;
   } catch {
      return undefined;
   }
}

/** Whether a source's own notes opt it out of a stored table (`#@ -persist`). */
function optsOut(def: { annotations?: unknown }): boolean {
   const { blockNotes = [], notes = [] } = (def.annotations ?? {}) as {
      blockNotes?: { text?: unknown }[];
      notes?: { text?: unknown }[];
   };
   return routeDeletesKey(
      [...blockNotes, ...notes].flatMap((n) =>
         typeof n?.text === "string" ? [n.text] : [],
      ),
      "@",
      "persist",
   );
}
