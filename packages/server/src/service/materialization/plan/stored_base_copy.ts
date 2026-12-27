// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A database `#(materialize)` upstream a downstream (a rollup, a persisted
 * view or named query) builds from the stored table of: whether one
 * qualifies, and the copy of its declaring model that re-roots it on its
 * generated build source, which the downstream's second compile imports so
 * Malloy's planner reads the upstream's table through a run's build
 * manifest (rollup_compile.ts, persisted_view_compile.ts).
 */

import { parseSourceID } from "../../core/source_identity";
import * as path from "path";
import { fileURLToPath, pathToFileURL } from "url";
import type { PersistSource } from "@malloydata/malloy";
import {
   ownLevelNotes,
   type AnnotationsDef,
} from "../../core/annotations/annotations";
import { declaredNotes } from "../../model/ir/declared_notes";
import { SourceMap, reachableSourceIDs } from "../text/source_map";
import {
   optedOutBeyond,
   reachedSourceIDsOf,
   readsInATimeZone,
   readsWithOtherArguments,
} from "./downstream_upstreams";
import { overlayKey } from "../../core/overlay_key";
import {
   type MaterializePlan,
   type OverStoredBase,
} from "../domain/table_plans";
import type { TermUse } from "../domain/read_time_terms";
import { rollupStoredBaseCopyName } from "../text/read_text";
import {
   chainLevels,
   levelFileName,
   MATERIALIZE_COMPANION_SUFFIX,
} from "./build_file_generator";
import {
   materializeNotes,
   placementOf,
   readNotesIfAny,
   tableOwnerOf,
} from "./declaration";
import { storedSourcesCopyText } from "./materialize_build_copy";
import { importRewrites } from "../text/declaration_text";
import { declarationOf } from "./materialize_read_time";

/**
 * A model's `#(materialize)` companion, as its downstreams read it: its plans
 * and its generated files, which a downstream over one of its sources
 * imports to build from that source's stored table; and the companions of
 * the other model files whose stored sources its downstreams reach.
 */
export interface MaterializedBases {
   plans: readonly MaterializePlan[];
   files: ReadonlyMap<string, string>;
   /** Each other model file's companion, by the file's absolute path. */
   others?: ReadonlyMap<string, OtherFileBases>;
   /**
    * What each source declared in another file reaches in that file's own
    * compile, by sourceID (`crossFileReach`): how a stored base several
    * files away is found.
    */
   crossFileReach?: ReadonlyMap<string, readonly string[]>;
   /**
    * The stored sources declared under a dot-directory that a reached file
    * declares: none is planned, so none has a table a downstream could read.
    */
   unplannedStored?: ReadonlySet<string>;
}

/** Another model file's `#(materialize)` companion, as a downstream here reads it. */
export interface OtherFileBases {
   plans: readonly MaterializePlan[];
   files: ReadonlyMap<string, string>;
   /** Each plan's build source, presented as the author's source, by sourceID. */
   planned: ReadonlyMap<string, PersistSource>;
}

/** A `#(materialize)` upstream a downstream may build from the stored table of. */
export interface StoredMaterializeBase {
   plan: MaterializePlan;
   /** The base's declaration in its model file: what the copy re-roots. */
   declaration: TermUse;
   /** The generated file that declares its build source, beside its model file. */
   importFrom: string;
   /** The model file that declares the base, as an absolute path. */
   modelFile: string;
   /**
    * Declared in another model file: that file's companion's files, and its
    * planned table's source, which this model's plan does not hold.
    */
   other?: {
      files: ReadonlyMap<string, string>;
      plannedSource?: PersistSource;
   };
}

/**
 * The base `baseSourceID` as a `#(materialize)` base whose stored table a
 * downstream may build from, or undefined: its own notes declare a database
 * `#(materialize)` (read by declaration.ts), and the companion planned it as
 * a table in its own warehouse, declared in this model. A table with
 * read-time terms holds rows its source filters again at read, and is not
 * read. A pair table holds a row per pair, not the base's rows: it is read
 * only with `pairs` (a persisted view or query, whose copy puts the join
 * back, pair_reroot.ts), never by a rollup.
 */
function storedMaterializeBase(
   notes: readonly { text: string }[],
   def: unknown,
   baseSourceID: string,
   modelFile: string,
   materialized: MaterializedBases | undefined,
   pairs: boolean,
): StoredMaterializeBase | string {
   const own = materializeNotes(def ?? {}, notes);
   if (own.length === 0) return "it declares no #(materialize) of its own";
   const tag = readNotesIfAny(own, "materialize");
   const placed = tag ? placementOf(tag) : undefined;
   if (!placed || !("placement" in placed)) {
      return "its #(materialize) cannot be placed";
   }
   const declaration = declarationOf(
      def as Parameters<typeof declarationOf>[0],
   );
   if (!declaration) return "its declaration cannot be read";
   let declaringFile: string;
   try {
      declaringFile = path.resolve(fileURLToPath(declaration.url));
   } catch {
      return "it is declared outside the package";
   }
   const here =
      overlayKey(declaration.url) === overlayKey(pathToFileURL(modelFile).href);
   const other = here ? undefined : materialized?.others?.get(declaringFile);
   if (!here && !other) {
      return `no #(materialize) table is planned in its model '${path.basename(declaringFile)}'`;
   }
   if (!materialized?.plans.length && here) {
      return "no #(materialize) table is planned in its model";
   }
   const plans = other ? other.plans : materialized!.plans;
   const files = other ? other.files : materialized!.files;
   const plan = plans.find((p) => p.sourceID === baseSourceID);
   if (!plan) return "it is not planned in its model";
   if (!pairs && (plan.pair || plan.pairBlocks)) {
      return "its table is a pair table, one row per pair of an inlined join_many";
   }
   if ((plan.readTimeTerms ?? []).length > 0) {
      return "its source filters its table's rows again at read";
   }
   // Where the build source is declared: the companion, or, with a chain,
   // its level's file (build_file_generator.ts).
   const levels = chainLevels(plans);
   const modelName = path.basename(declaringFile);
   const importFrom = [...levels.values()].some((level) => level > 0)
      ? levelFileName(modelName, levels.get(plan.sourceID) ?? 0)
      : `${modelName}${MATERIALIZE_COMPANION_SUFFIX}`;
   const declaring = pathToFileURL(
      path.join(path.dirname(declaringFile), importFrom),
   ).href;
   if (!files.has(declaring)) return "its build source was not generated";
   const plannedSource = other?.planned.get(plan.sourceID);
   return {
      plan,
      declaration,
      importFrom,
      modelFile: declaringFile,
      ...(other
         ? {
              other: {
                 files: other.files,
                 ...(plannedSource ? { plannedSource } : {}),
              },
           }
         : {}),
   };
}

/** A downstream's second compile's copy of its model, and the files it overlays. */
export interface StoredBaseCopy {
   /** The copy of the model, beside it, that the downstream imports from. */
   url: string;
   text: string;
   /**
    * Each other model file a base is declared in, at its own URL, with its
    * bases re-rooted, and those files' companions: what the copy's imports
    * read in place of the author's.
    */
   overlay: ReadonlyMap<string, string>;
}

/**
 * The copy each downstream's stored bases are read through by the second
 * compile, by `bases`' key: `text`, the model as the companion reads it,
 * with each base it declares re-rooted on its build source
 * ({@link storedSourcesCopyText}), at its URL beside the model. A base
 * another model file declares is re-rooted in a copy of that file (its text
 * as `read` gives it) beside it, and the model's copy imports that copy
 * where the model imports the file. A key whose copy cannot be made (a
 * base's file the model does not import itself, say) is left out, so its
 * downstreams have no build over the stored tables, and are refused.
 */
export async function storedBaseCopies(
   bases: ReadonlyMap<string, readonly StoredMaterializeBase[]>,
   modelFile: string,
   read: (url: URL) => Promise<string | undefined>,
): Promise<Map<string, StoredBaseCopy>> {
   const text = await read(pathToFileURL(modelFile));
   const out = new Map<string, StoredBaseCopy>();
   if (text === undefined) return out;
   const own = path.resolve(modelFile);
   const copyURL = (file: string, key: string) =>
      pathToFileURL(
         path.join(
            path.dirname(file),
            rollupStoredBaseCopyName(path.basename(file), key),
         ),
      ).href;
   for (const [key, of] of bases) {
      const byFile = new Map<string, StoredMaterializeBase[]>();
      for (const b of of) {
         if (b.modelFile === own) continue;
         byFile.set(b.modelFile, [...(byFile.get(b.modelFile) ?? []), b]);
      }
      const overlay = new Map<string, string>();
      const copies = new Map<string, string>();
      for (const [file, inFile] of byFile) {
         const fileText = await read(pathToFileURL(file));
         const rerooted =
            fileText === undefined
               ? undefined
               : storedSourcesCopyText(fileText, inFile);
         if (rerooted === undefined) break;
         for (const [u, t] of inFile[0]!.other?.files ?? []) overlay.set(u, t);
         const url = copyURL(file, key);
         overlay.set(url, rerooted);
         copies.set(file, url);
      }
      if (copies.size !== byFile.size) continue;
      // The copies an import of the model itself was pointed at, by URL:
      // read from the callback, never back out of the generated literal.
      const rewritten = new Set<string>();
      // No other file's copy to point an import at: the model's imports
      // stay as written, whatever they spell.
      const rewrites =
         copies.size === 0
            ? []
            : importRewrites(text, (written) => {
                 const to = copies.get(
                    path.resolve(path.dirname(own), written),
                 );
                 if (to === undefined) return undefined;
                 rewritten.add(to);
                 return relativeImport(own, fileURLToPath(to));
              });
      if (rewrites === undefined) continue;
      // Every base's file is imported by the model itself; else its copy is
      // not reached.
      if ([...copies.values()].some((u) => !rewritten.has(u))) continue;
      const copy = storedSourcesCopyText(
         text,
         of.filter((b) => b.modelFile === own),
         rewrites,
      );
      if (copy === undefined) continue;
      out.set(key, { url: copyURL(own, key), text: copy, overlay });
   }
   return out;
}

/** The import path from `from`'s directory to `to`, in forward slashes. */
function relativeImport(from: string, to: string): string {
   const rel = path.relative(path.dirname(from), to).split(path.sep).join("/");
   return rel.startsWith(".") ? rel : `./${rel}`;
}

/**
 * The database `#(materialize)` upstreams `root` (a downstream's source)
 * reaches whose stored tables it builds from ({@link storedMaterializeBase}),
 * in this model file or another: the root's own when it has one (an
 * extension table chains on its parent's), else every one it reaches.
 * Undefined when it reaches none, or `unusable` with why when one does not
 * qualify, when it reaches a pair table beside another, or when a stage
 * between reads one in another time zone than its table was built in (its
 * stored truncations would be truncated again). `readsOriginals` when each
 * qualifies but a time zone is set in what it reads ({@link readsInATimeZone}),
 * or it reads one with an argument other than its default
 * ({@link readsWithOtherArguments}): its build reads the original data.
 */
export function storedMaterializeUpstreams(
   map: SourceMap,
   root: unknown,
   modelDef: unknown,
   modelFile: string,
   materialized: MaterializedBases | undefined,
   options: { pairs?: boolean } = {},
):
   | StoredMaterializeBase[]
   | { unusable: string }
   | { readsOriginals: true }
   | undefined {
   const contents = ((modelDef as { contents?: unknown } | undefined)
      ?.contents ?? {}) as Readonly<Record<string, unknown>>;
   // A `#(materialize)` source planned as one: an extension carries its
   // base's notes as its own, but its base's plan is the one it reads.
   const planned = new Set(
      [
         ...(materialized?.plans ?? []),
         ...[...(materialized?.others?.values() ?? [])].flatMap((o) => o.plans),
      ].map((p) => p.sourceID),
   );
   // A file whose companion is planned names its tables; any other's
   // `#(materialize)` sources are reached, to say why they cannot be read.
   const ownFile = overlayKey(pathToFileURL(modelFile).href);
   const companionPlanned = (id: string) => {
      const url = parseSourceID(id)?.url;
      if (url === undefined) return false;
      if (overlayKey(url) === ownFile) {
         return (materialized?.plans.length ?? 0) > 0;
      }
      try {
         return (
            materialized?.others?.has(path.resolve(fileURLToPath(url))) ?? false
         );
      } catch {
         return false;
      }
   };
   const reached = reachedSourceIDsOf(root, modelDef, map);
   // Beyond a source that opts out with its own `#@ -persist`, none is a
   // stored base: it is read from the warehouse.
   const blocked = optedOutBeyond(root, reached, map);
   const ids = [...reached].filter((id) => {
      if (blocked.has(id)) return false;
      if (planned.has(id)) return true;
      const def = map.node(id)?.def as
         | Parameters<typeof tableOwnerOf>[0]
         | undefined;
      if (def === undefined) return false;
      // A file whose companion planned names its tables: a source it did
      // not plan is reached only when its own statement declares one (the
      // companion refused it), never for the notes an extension carries
      // from its base.
      if (companionPlanned(id)) {
         return materializeNotes(def, declaredNotes(def, contents)).length > 0;
      }
      return tableOwnerOf(def, contents) === "materialize";
   });
   // A stored source another file plans that the root reads through a
   // further file's refinement or join (`m` imports `ord2` from `b`, whose
   // `ord2` extends `orders` from `a`): the downstream's build re-roots only
   // the files its own model imports, so it cannot read that table, and
   // never recomputes it. One rule for `#(materialize)` and its `#@ persist`
   // synonym, though Malloy shows this compile only the second.
   // A root whose own extend chain reaches a stored base before it leaves
   // the first other file it enters (its own table, or the nearest one it
   // extends) is built over that table, so what the chain reaches beneath it
   // is never read; the joins still are.
   const own = (root as { sourceID?: unknown } | undefined)?.sourceID;
   const ownTable = typeof own === "string" && ids.includes(own);
   const chainStored =
      typeof own === "string" &&
      directChain(map.refinementChain(own), ownFile).some((id) =>
         ids.includes(id),
      );
   // From the root, what it reaches includes what a named query's
   // `structRef` names (`reached`, resolved through the model's contents).
   const through = (from: unknown[]) =>
      throughOtherFiles(
         [
            ...reachableSourceIDs(from, modelDef),
            ...(from.length === 1 && from[0] === root ? reached : []),
         ],
         materialized?.crossFileReach,
         blocked,
         ownFile,
      );
   const beyond = [...through(chainStored ? joinsOf(root) : [root])].filter(
      (id) => !blocked.has(id),
   );
   const unbuilt = beyond.filter((id) =>
      materialized?.unplannedStored?.has(id),
   );
   if (unbuilt.length > 0) {
      return {
         unusable:
            `it reads persisted upstream ${unbuilt
               .map((id) => `'${parseSourceID(id)?.name ?? id}'`)
               .join(", ")}, declared under a dot-directory, which is in no ` +
            `model list, so it is not planned and has no table`,
      };
   }
   const unseen = beyond.filter((id) => planned.has(id));
   if (unseen.length > 0) {
      return {
         unusable:
            `it reads persisted upstream ${unseen
               .map((id) => `'${parseSourceID(id)?.name ?? id}'`)
               .join(", ")} only through another file's import, so its ` +
            `build cannot read that table; import the upstream's file and ` +
            `declare the source it reads over it`,
      };
   }
   if (chainStored) {
      // Beneath the chain's stored source, read through another file's
      // import (a `#@ persist` base this compile sees): never a base.
      const beneath = through([root]);
      const joined = reachableSourceIDs(joinsOf(root), modelDef);
      ids.splice(
         0,
         ids.length,
         ...ids.filter((id) => !beneath.has(id) || joined.has(id)),
      );
   }
   if (ids.length === 0) return undefined;
   // The root's own table when it has one (an extension table chains on
   // its parent's), else the sources it extends or joins that have one.
   if (ownTable) ids.splice(0, ids.length, own);
   const nameOf = (id: string) => parseSourceID(id)?.name ?? id;
   const bases: StoredMaterializeBase[] = [];
   for (const id of ids.sort()) {
      const def = map.node(id)?.def as
         | { annotations?: AnnotationsDef }
         | undefined;
      const base = storedMaterializeBase(
         ownLevelNotes(def?.annotations),
         def,
         id,
         modelFile,
         materialized,
         options.pairs ?? false,
      );
      if (typeof base === "string") {
         return {
            unusable: `its #(materialize) upstream '${nameOf(id)}' has no table it can build from: ${base}`,
         };
      }
      const zone = zoneOf(def);
      if ([...timezonesIn(root)].some((z) => z !== zone)) {
         return {
            unusable:
               `it reads its #(materialize) upstream '${nameOf(id)}' in ` +
               `another time zone than its table was built in, so a stored ` +
               `truncation would be truncated again`,
         };
      }
      bases.push(base);
   }
   if (
      bases.length > 1 &&
      bases.some((b) => b.plan.pair || b.plan.pairBlocks)
   ) {
      return {
         unusable:
            `it reaches several #(materialize) sources ` +
            `(${bases.map((b) => `'${b.plan.sourceName}'`).join(", ")}), ` +
            `one of them a pair table, which its build reads only alone`,
      };
   }
   if (
      bases.some(
         (b) =>
            b.plan.readsOriginals ||
            readsWithOtherArguments(root, modelDef, map, {
               sourceID: b.plan.sourceID,
               def: map.node(b.plan.sourceID)?.def,
            }),
      ) ||
      readsInATimeZone(root, modelDef, map)
   ) {
      return { readsOriginals: true };
   }
   return bases;
}

/** The joins a source declares or inherits, each a source of its own. */
function joinsOf(source: unknown): unknown[] {
   const fields = (source as { fields?: unknown } | undefined)?.fields;
   return Array.isArray(fields)
      ? fields.filter(
           (f) => typeof (f as { join?: unknown } | null)?.join === "string",
        )
      : [];
}

function fileKeyOf(id: string): string | undefined {
   const url = parseSourceID(id)?.url;
   return url === undefined ? undefined : overlayKey(url);
}

/**
 * `chain`, a refinement chain nearest first, up to the first source past the
 * first file other than `ownFile` it enters: a hop that leaves that file is
 * the file's own import, which a downstream of `ownFile` cannot re-root.
 */
function directChain(chain: readonly string[], ownFile: string): string[] {
   const out: string[] = [];
   let entered: string | undefined;
   for (const id of chain) {
      const file = fileKeyOf(id);
      if (file !== ownFile) {
         entered ??= file;
         if (file !== entered) break;
      }
      out.push(id);
   }
   return out;
}

/**
 * The sources `ids` reach through another file's own import, from file to
 * file through `reach` (unbounded, cycle-safe), not past a source in
 * `blocked`: each source a source of another file than `ownFile` reaches in
 * a third file, and everything that one reaches.
 */
function throughOtherFiles(
   ids: Iterable<string>,
   reach: ReadonlyMap<string, readonly string[]> | undefined,
   blocked: ReadonlySet<string>,
   ownFile: string,
): Set<string> {
   const out = new Set<string>();
   const queue: string[] = [];
   const add = (id: string) => {
      if (out.has(id)) return;
      out.add(id);
      queue.push(id);
   };
   for (const id of ids) {
      const file = fileKeyOf(id);
      if (file === ownFile || blocked.has(id)) continue;
      for (const next of reach?.get(id) ?? []) {
         if (fileKeyOf(next) !== file) add(next);
      }
   }
   while (queue.length > 0) {
      const id = queue.pop()!;
      if (blocked.has(id)) continue;
      for (const next of reach?.get(id) ?? []) add(next);
   }
   return out;
}

function zoneOf(def: unknown): string | undefined {
   const zone = (def as { queryTimezone?: unknown } | undefined)?.queryTimezone;
   return typeof zone === "string" ? zone : undefined;
}

/** Every query time zone a definition sets anywhere in it, bounded. */
function timezonesIn(def: unknown): Set<string> {
   const out = new Set<string>();
   const seen = new Set<unknown>();
   const walk = (node: unknown, depth: number): void => {
      if (depth > 64 || node === null || typeof node !== "object") return;
      if (seen.has(node)) return;
      seen.add(node);
      if (Array.isArray(node)) {
         for (const item of node) walk(item, depth + 1);
         return;
      }
      for (const [key, value] of Object.entries(node)) {
         if (key === "queryTimezone" && typeof value === "string") {
            out.add(value);
         } else {
            walk(value, depth + 1);
         }
      }
   };
   walk(def, 0);
   return out;
}

/** The key a downstream's stored bases share a copy and a compile by. */
export function storedKeyOf(bases: readonly StoredMaterializeBase[]): string {
   return bases.map((b) => b.plan.sourceName).join("__");
}

/**
 * The {@link OverStoredBase} fields for a compile over `first` and `rest`,
 * each base with its build source in that compile: the first as
 * `baseBuildSource`, the rest as `alsoOver`, and each one another model file
 * declares with its planned table's source.
 */
export function overStoredOf(
   first: { base: StoredMaterializeBase; buildSource?: PersistSource },
   rest: readonly {
      base: StoredMaterializeBase;
      buildSource?: PersistSource;
   }[],
): Pick<
   OverStoredBase,
   "baseBuildSource" | "rerootedSourceID" | "alsoOver" | "plannedBaseSource"
> {
   const planned = first.base.other?.plannedSource;
   return {
      baseBuildSource: first.buildSource!,
      rerootedSourceID: first.base.plan.sourceID,
      ...(planned ? { plannedBaseSource: planned } : {}),
      ...(rest.length
         ? {
              alsoOver: rest.map(({ base, buildSource }) => ({
                 baseBuildSource: buildSource!,
                 rerootedSourceID: base.plan.sourceID,
                 ...(base.other?.plannedSource
                    ? { plannedSource: base.other.plannedSource }
                    : {}),
              })),
           }
         : {}),
   };
}

/**
 * The build source of `base` among `sources`, the planned sources a compile
 * over its stored copy returned (`modelDef`, that compile's): its generated
 * build source in the materialize companion, or else the copy's own
 * declaration of the base when that is a rename of the build source
 * (`source: a is a__mat`), which Malloy names in its place, at the same
 * build. Undefined when the compile holds neither.
 */
export function storedBaseBuildSource<
   S extends { name: string; sourceID: string },
>(
   sources: readonly S[],
   base: StoredMaterializeBase,
   modelDef: unknown,
): S | undefined {
   const declaring = overlayKey(
      pathToFileURL(path.join(path.dirname(base.modelFile), base.importFrom))
         .href,
   );
   const isBuildSource = (sourceID: string | undefined) => {
      const at = sourceID === undefined ? undefined : parseSourceID(sourceID);
      return (
         at !== undefined &&
         at.name === base.plan.buildSourceName &&
         overlayKey(at.url) === declaring
      );
   };
   const generated = sources.find((s) => isBuildSource(s.sourceID));
   if (generated) return generated;
   const map = SourceMap.of(modelDef);
   return sources.find((s) => {
      // By the name it is declared under: a companion may import it under
      // another.
      if (parseSourceID(s.sourceID)?.name !== base.plan.sourceName) {
         return false;
      }
      const edge = map.node(s.sourceID)?.base;
      return edge?.hop === "rename" && isBuildSource(edge.sourceID);
   });
}
