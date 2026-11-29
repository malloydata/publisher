// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Planning a declaring file's `#@ persist` sources, before anything is
 * compiled: which sources the persist leg owns (the one ownership rule,
 * `tableOwnerOf`), the findings that follow from that alone, and the `#@`
 * lines that do not parse. A source is planned only in the file that
 * declares it. The companion that gives each its `BuildTarget` is
 * `persist_compile.ts`'s; the build plan records the rest, read off the
 * author's source.
 *
 * Pure: it reads a compiled model's contents.
 */

import {
   PERSIST_NOT_BUILT_CODE,
   persistUnparseableFinding,
   type PackageAnnotationFinding,
} from "../../annotation_reader";
import { routeOfNote } from "../../annotation_reader";
import { declaredNotes } from "../../governance/ir/declared_notes";
import { refusalKey } from "./refusal_key";
import { readNotes, tableOwnerOf } from "./declaration";
import { splitSourceID } from "../domain/table_plans";
import { reachPersisted, SourceMap } from "../text/source_map";
import { authorModelReachContext } from "../text/author_model";

/** The message `persist-not-materializable` carries for `name`. */
function notMaterializableMessage(name: string): string {
   return (
      `#@ persist source "${name}" is not a source Malloy can ` +
      `materialize: only a query or aggregate source builds, and a ` +
      `filtered pass-through, a table with only added fields, or an ` +
      `unbound parameterized source does not. ` +
      // `#(materialize)` stores a table-shaped source too, but not an
      // unbound parameterized one, which has no single relation.
      `Mark a table-shaped source \`#(materialize)\` instead, ` +
      `which stores a table-shaped source as well as a ` +
      `query-shaped one; or persist a query source over it, ` +
      `invoke a parameterized source with a bound argument, or ` +
      `remove the annotation`
   );
}

/** One source the persist leg owns, declared in the file planned. */
interface SelectedPersistSource {
   sourceID: string;
   sourceName: string;
   def: Record<string, unknown>;
}

/** What selection decided for one declaring file. */
interface PersistSelection {
   selected: SelectedPersistSource[];
   /** Findings selection alone raises: malformed, unparseable, ambiguous. */
   findings: PackageAnnotationFinding[];
}

/**
 * The sources of one file the persist leg owns, and the findings selection
 * raises there, read in that file's compile (`contents`). `inFile` says
 * whether a declaring URL is that file; `modelPath` is the file's
 * package-relative path, which names findings.
 */
export function selectPersistSources(
   contents: Readonly<Record<string, unknown>>,
   inFile: (url: string) => boolean,
   modelPath: string,
): PersistSelection {
   const selected: SelectedPersistSource[] = [];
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
      const at = splitSourceID(sourceID);
      if (!at || !inFile(at.url) || at.name !== name || seen.has(sourceID)) {
         continue;
      }
      seen.add(sourceID);
      const owner = tableOwnerOf(def, contents);
      findings.push(
         ...unparseableFindings(
            def,
            contents,
            name,
            modelPath,
            owner === "persist",
         ),
      );
      if (owner === "persist") {
         selected.push({ sourceID, sourceName: name, def });
      } else if (owner === "not_materializable") {
         findings.push({
            route: "@",
            tier: "malformed",
            code: "persist-not-materializable",
            message: notMaterializableMessage(name),
            subject: name,
            model: modelPath,
         });
      } else if (owner === "ambiguous") {
         findings.push({
            route: "@",
            tier: "unservable",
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
   return { selected, findings };
}

/** Each of a source's own `#@` lines that does not parse, as a finding. */
function unparseableFindings(
   def: Record<string, unknown>,
   contents: Readonly<Record<string, unknown>>,
   name: string,
   modelPath: string,
   planned: boolean,
): PackageAnnotationFinding[] {
   const own = declaredNotes(
      def as Parameters<typeof declaredNotes>[0],
      contents,
   ).filter((note) => routeOfNote(note.text) === "@");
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
 * The stored upstreams `sourceID`'s build reads, in the compile of
 * `modelDef`: each nearest stored source on a path out of its build that
 * the persist leg owns, or that the materialize leg owns and `materialized`
 * accepts (a `#(materialize)` table in the source's own `storage=`
 * destination, which its build there stacks on). `owns` says which leg owns
 * a source, if any.
 *
 * Its build is its query: a source that extends or renames another builds
 * that one's query, so the walk starts at the source whose query it is and
 * never stops at a base it only extends. A path stops at the first stored
 * source: one a leg owns, or one with no table of its own that extends or
 * renames one (an extension that only inherits `#@ persist`), which stands
 * for the source it is a chain over, at the same address; what such an
 * extension adds (its own joins) is still followed.
 */
export function nearestPersistUpstreams(
   modelDef: unknown,
   sourceID: string,
   owns: (sourceID: string) => "persist" | "materialize" | undefined,
   materialized: (sourceID: string) => boolean = () => false,
): string[] {
   const map = SourceMap.of(modelDef);
   /** The stored source `id` stands for, if any: itself, or what it is a chain over. */
   const storedOf = (id: string): string | undefined => {
      let at: string | undefined = id;
      for (let hops = 0; at !== undefined && hops < 64; hops++) {
         if (owns(at) !== undefined) return at;
         const edge: { hop: string; sourceID: string | undefined } | undefined =
            map.node(at)?.base;
         if (!edge || edge.hop === "query") return undefined;
         at = edge.sourceID;
      }
      return undefined;
   };
   let start = sourceID;
   for (let hops = 0; hops < 64; hops++) {
      const base = map.node(start)?.base;
      if (!base || base.hop === "query" || base.sourceID === undefined) break;
      start = base.sourceID;
   }
   const ctx = authorModelReachContext(modelDef);
   const name =
      ctx.sourceNameById.get(start) ?? ctx.sourceNameById.get(sourceID);
   if (name === undefined) return [];
   const reached = reachPersisted(
      ctx,
      name,
      (_n, id) => storedOf(id) !== undefined,
   );
   const out = new Set<string>();
   for (const p of reached.persisted) {
      const stored = storedOf(p.sourceID);
      if (stored === undefined || stored === sourceID) continue;
      const owner = owns(stored);
      if (
         owner === "persist" ||
         (owner === "materialize" && materialized(stored))
      ) {
         out.add(stored);
      }
   }
   return [...out].sort();
}

/**
 * The source whose `#@ persist` table `sourceID` reads as its own, in the
 * compile of `modelDef`: itself when the persist leg owns it, or, for an
 * extension or rename that only inherits `#@ persist`, the source it is a
 * chain over that the persist leg owns, at the same address. Undefined when
 * no such source is reached, or another leg (or an invalid declaration)
 * claims a source on the way.
 */
export function persistOwnerAlongChain(
   modelDef: unknown,
   sourceID: string,
): string | undefined {
   const map = SourceMap.of(modelDef);
   const contents = ((modelDef as { contents?: unknown } | undefined)
      ?.contents ?? {}) as Readonly<Record<string, unknown>>;
   let at: string | undefined = sourceID;
   for (let hops = 0; at !== undefined && hops < 64; hops++) {
      const node = map.node(at);
      const def = node?.def as Parameters<typeof tableOwnerOf>[0] | undefined;
      if (!def) return undefined;
      const owner = tableOwnerOf(def, contents);
      if (owner === "persist") return at;
      if (owner !== "none") return undefined;
      const edge: { hop: string; sourceID: string | undefined } | undefined =
         node?.base;
      if (!edge || edge.hop === "query") return undefined;
      at = edge.sourceID;
   }
   return undefined;
}
