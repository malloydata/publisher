// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(materialize)` source's build copy: the author's file as the build
 * reads it, with the source's given-reading terms replaced by `true`, its own
 * and its inherited `internal` fields' access modifiers lifted (the hidden-
 * field lift), and an extension's materialized parent re-rooted on the
 * parent's generated build source.
 *
 * Read by the companion compiler (`materialize_compile.ts`).
 *
 * Pure: text in, text out.
 */

import { type MaterializePlan } from "../domain/table_plans";
import {
   applyEdits,
   afterModelHeader,
   declarationSpans,
   accessLiftEdits,
   dropDimensions,
   dropExceptItems,
   importRewrites,
   inverseRenameBlocks,
   type TextEdit,
} from "../text/declaration_text";
import { offsetOf } from "../text/malloy_lexer";
import {
   NOT_FOUND,
   declarationOf,
   termSpans,
   writtenSpan,
   WINDOW_NOT_FOUND,
} from "./materialize_read_time";
import { identifier, stringLiteral } from "../../core/malloy_text";
import type { TermUse } from "../domain/read_time_terms";
import { storesOwnOutput } from "../domain/identity_build";
import { givenReadTerms, type SourceDefLike } from "./build_file_generator";
import { leftOutWindowTerms } from "./rolling_window";
import { pairRerootBase, pairRerootJoins } from "../text/pair_reroot";
import { dropJoinDefinition } from "../text/inlined_join_text";

const MATERIALIZE_BUILD_COPY_SUFFIX = ".materialize-build.malloy";

/**
 * The `index`th build copy of an author model, by its file name. One copy per
 * source with read-time terms, so each source's build leaves out its own
 * terms and no other's (see {@link buildCopyText}).
 */
export function buildCopyName(modelFileName: string, index: number): string {
   return `${modelFileName}.${index}${MATERIALIZE_BUILD_COPY_SUFFIX}`;
}

/**
 * The build copy of one planned source's declaring file: `text` with that
 * source's left-out read-time terms replaced by `true` (and a current-time
 * upper bound), so a query over the
 * copy's source applies every `where:` but those, or why a term cannot be
 * placed (see {@link termSpans}), which refuses the source rather than guess.
 *
 * With `liftAccess`, the source's own access modifiers are lifted too
 * ({@link accessLiftEdits}) and the declaration is wrapped in
 * `include { public: * }`, which lifts the `internal` fields it inherits, so
 * the build can select its hidden fields. A field private on a source it
 * extends stays private, and is never stored. The copy then needs the
 * `access_modifiers` flag, which its first line adds.
 *
 * One copy per source, never one for the file: a copy with two sources' terms
 * taken out would let the one source's build read the other (a join to it, a
 * query over it) without that other's term, and store its rows for every
 * caller. In a copy of its own, a source that reads another such source still
 * reads that one's given, and the eligibility gate refuses its build
 * (`reads_given`).
 *
 * For an extension table, `chain` names its parent's plan and the file
 * the parent's build source is imported from: the copy also re-roots the
 * parent's declaration on that build source ({@link rerootOnBuildSource}) and
 * imports it, so the extension, as written, reads the parent's table.
 * `options.joined` does the same for each planned source the build reaches
 * through a join (`joinedStored`), so the build reads that side's table.
 */
export function buildCopyText(
   text: string,
   plan: MaterializePlan,
   chain?: { parent: MaterializePlan; importFrom: string },
   options: CopyOptions = {},
): { copy: string } | { reason: string } {
   const parts = buildCopyParts(text, plan, chain, options);
   return "reason" in parts ? parts : { copy: parts.copy };
}

/**
 * A joined stored side as a build copy re-roots it: its plan as finally
 * kept, its declaration in the copied file, and the level file its build
 * source is imported from.
 */
export interface JoinedCopySide {
   plan: MaterializePlan;
   declaration: TermUse;
   importFrom: string;
}

/** What a build copy does beyond taking the plan's own terms out. */
interface CopyOptions {
   /** Lift the plan's access modifiers (see {@link buildCopyText}). */
   liftAccess?: boolean;
   joined?: readonly JoinedCopySide[];
   /**
    * The joined stored sides declared in files this one imports
    * (`joinedStored` with `crossFile`): each such file's `import` is pointed
    * at its copy, which re-roots the side ({@link storedSourcesCopyText}).
    * `importOf` answers, for an import's path as written, the path to write
    * in its place, or undefined to keep it; `files` is how many distinct
    * files must be rewritten, so a side whose file this one does not import
    * directly fails the copy rather than reading its origin unsaid.
    */
   crossFileJoined?: {
      importOf: (written: string) => string | undefined;
      files: number;
   };
}

/**
 * {@link buildCopyText}, with the edits it made to `text` and where it put
 * the parent's and joined sides' import lines, so a place in the copy can be traced back to the
 * author's text ({@link buildCopyDeclarationAt}).
 */
function buildCopyParts(
   text: string,
   plan: MaterializePlan,
   chain?: { parent: MaterializePlan; importFrom: string },
   options: CopyOptions = {},
):
   | {
        copy: string;
        edits: TextEdit[];
        imported?: { at: number; length: number };
     }
   | { reason: string } {
   const joined = options.joined ?? [];
   const rewritten = crossFileJoinedImports(text, options.crossFileJoined);
   if ("reason" in rewritten) return rewritten;
   const found = copyEdits(
      text,
      plan,
      chain?.parent,
      options.liftAccess,
      joined,
      rewritten.edits,
   );
   if ("reason" in found) return found;
   const edits = [...found.edits];
   if (chain) {
      for (const omitted of plan.buildsOver?.omit ?? []) {
         const from = offsetOf(text, omitted.range.start);
         const to = offsetOf(text, omitted.range.end);
         const stub =
            from >= 0 && to >= from
               ? emptySourceOver(text.slice(from, to), chain.parent)
               : undefined;
         if (stub === undefined) return { reason: PARENT_NOT_REROOTED };
         edits.push({ start: from, end: to, insert: stub });
      }
   }
   let copy = applyEdits(text, edits);
   if (copy === undefined) return { reason: NOT_FOUND };
   const imports = [
      ...(chain ? [chain.parent] : []).map((p) => ({
         name: p.buildSourceName,
         from: chain?.importFrom as string,
      })),
      ...joined.map((j) => ({
         name: j.plan.buildSourceName,
         from: j.importFrom,
      })),
   ];
   if (imports.length === 0) return { copy, edits };
   const at = afterModelHeader(copy);
   const lines = imports
      .map(
         ({ name, from }) =>
            `import { ${identifier(name)} } from ${stringLiteral(from)}\n`,
      )
      .join("");
   copy = `${copy.slice(0, at)}${lines}${copy.slice(at)}`;
   return { copy, edits, imported: { at, length: lines.length } };
}

/**
 * A declaration replaced by an empty source of the same name over the
 * parent's build source: every column taken away, so nothing can read a
 * field of it and compile. Undefined when the name cannot be read.
 */
function emptySourceOver(
   declaration: string,
   parent: MaterializePlan,
): string | undefined {
   const spans = declarationSpans(declaration);
   if (!spans) return undefined;
   const name = declaration.slice(0, spans.nameEnd).trimEnd();
   if (name === "") return undefined;
   const columns = parent.columns.map((c) => identifier(c.column));
   return (
      `${name} is ${identifier(parent.buildSourceName)}` +
      (columns.length > 0 ? ` extend { except: ${columns.join(", ")} }` : "")
   );
}

/**
 * Which of `candidates` (declarations in `text`, the author's file) the place
 * `at` in `plan`'s build copy (zero-based line and character, as Malloy
 * reports a problem) lies in, or undefined: one the copy edits (the plan's
 * own, its parent's, or one already omitted) or a place in none.
 */
export function buildCopyDeclarationAt(
   text: string,
   plan: MaterializePlan,
   chain: { parent: MaterializePlan; importFrom: string } | undefined,
   options: CopyOptions,
   contents: Record<string, unknown>,
   at: { line: number; character: number },
): { sourceID: string; declaration: TermUse } | undefined {
   const parts = buildCopyParts(text, plan, chain, options);
   if ("reason" in parts) return undefined;
   const own = plan.declaration;
   const onChain = [
      ...(own ? [own] : []),
      ...(plan.buildsOver ? [plan.buildsOver.declaration] : []),
      ...(plan.buildsOver?.path ?? []),
      ...(options.joined ?? []).map((j) => j.declaration),
   ];
   // The chain and the joined sides are all in one file (see
   // chainExtensionTables and recordJoinedStored).
   const chainURL =
      plan.buildsOver?.declaration.url ?? options.joined?.[0]?.declaration.url;
   const same = (a: TermUse, b: TermUse) =>
      a.url === b.url &&
      a.range.start.line === b.range.start.line &&
      a.range.start.character === b.range.start.character;
   const candidates = Object.values(contents).flatMap((def) => {
      const d = def as SourceDefLike | null;
      const declaration =
         d && typeof d === "object" && typeof d.sourceID === "string"
            ? declarationOf(d)
            : undefined;
      return declaration &&
         declaration.url === chainURL &&
         !onChain.some((c) => same(c, declaration))
         ? [{ sourceID: d?.sourceID as string, declaration }]
         : [];
   });
   const point = offsetOf(parts.copy, at);
   if (point < 0) return undefined;
   // An author offset outside every edit, where the copy has it.
   const inCopy = (offset: number) => {
      let out = offset;
      for (const e of parts.edits) {
         if (e.end <= offset) out += e.insert.length - (e.end - e.start);
      }
      if (parts.imported && parts.imported.at <= out) {
         out += parts.imported.length;
      }
      return out;
   };
   for (const { sourceID, declaration } of candidates) {
      const from = offsetOf(text, declaration.range.start);
      const to = offsetOf(text, declaration.range.end);
      if (from < 0 || to < from) continue;
      if (parts.edits.some((e) => e.start < to && from < e.end)) continue;
      if (inCopy(from) <= point && point <= inCopy(to)) {
         return { sourceID, declaration };
      }
   }
   return undefined;
}

/** Lifts the `internal` fields a build copy's source inherits. */
const LIFT_INHERITED = " include { public: * }";

/** The compiler flag `include { … }` needs, as the build copy's first line. */
const ACCESS_FLAG = "##! experimental.access_modifiers";

const ACCESS_NOT_LIFTED =
   "the source's declaration could not be read to lift its access " +
   "modifiers for the build";

/**
 * The edits {@link buildCopyText} makes to `text`. The lift edits only the
 * plan's own declaration, so a chained extension's build sees its hidden
 * fields lifted over its parent's re-root exactly as over the raw chain.
 */
function copyEdits(
   text: string,
   plan: MaterializePlan,
   parent?: MaterializePlan,
   liftAccess = false,
   joined: readonly JoinedCopySide[] = [],
   /** Import rewrites, which no other edit may overlap. */
   imports: readonly TextEdit[] = [],
): { edits: TextEdit[] } | { reason: string } {
   const found = ownAndParentEdits(text, plan, parent, liftAccess, joined);
   if ("reason" in found) return found;
   if (
      imports.some((i) =>
         found.edits.some((e) => e.start < i.end && i.start < e.end),
      )
   ) {
      return { reason: JOINED_IMPORT_NOT_REWRITTEN };
   }
   const edits = [...found.edits, ...imports];
   if (edits.length === 0) return { reason: NOT_FOUND };
   return { edits };
}

/**
 * The edits pointing `text`'s imports of the files that declare its
 * cross-file joined sides at their copies ({@link CopyOptions}), or why
 * they cannot be: an import the lexer cannot read, one written with an
 * escape, or a file `text` does not import itself.
 */
function crossFileJoinedImports(
   text: string,
   joined: CopyOptions["crossFileJoined"],
): { edits: TextEdit[] } | { reason: string } {
   if (!joined || joined.files === 0) return { edits: [] };
   const to = new Set<string>();
   const edits = importRewrites(text, (written) => {
      const copy = joined.importOf(written);
      if (copy !== undefined) to.add(copy);
      return copy;
   });
   if (edits === undefined || to.size < joined.files) {
      return { reason: JOINED_IMPORT_NOT_REWRITTEN };
   }
   return { edits };
}

const JOINED_IMPORT_NOT_REWRITTEN =
   "a joined stored source is declared in a file this one does not import " +
   "in a way its build copy can point at that file's re-rooted copy";

/** {@link copyEdits}, which may be none. */
function ownAndParentEdits(
   text: string,
   plan: MaterializePlan,
   parent?: MaterializePlan,
   liftAccess = false,
   joined: readonly JoinedCopySide[] = [],
): { edits: TextEdit[] } | { reason: string } {
   const edits: TextEdit[] = [];
   const given = givenReadTerms(plan);
   const range = parent ? plan.buildsOver?.declaration.range : undefined;
   const parentFrom = range ? offsetOf(text, range.start) : -1;
   const parentTo = range ? offsetOf(text, range.end) : -1;
   // A window the parent writes is left out of its re-root instead
   // (`leftOutParentTerms`).
   const inParent = (span: { start: number; end: number }) =>
      parentFrom >= 0 && span.start >= parentFrom && span.end <= parentTo;
   if (given.length > 0) {
      const found = termSpans(text, plan, given);
      if ("reason" in found) return found;
      for (const span of found.spans) edits.push({ ...span, insert: "true" });
   }
   for (const term of leftOutWindowTerms(plan.readTimeTerms)) {
      const span = writtenSpan(text, term);
      if (span !== undefined && inParent(span)) continue;
      if (
         span === undefined ||
         edits.some((e) => e.start < span.end && span.start < e.end)
      ) {
         return { reason: WINDOW_NOT_FOUND };
      }
      edits.push({ ...span, insert: "true" });
   }
   if (parent) {
      const reroot = parentRerootEdit(text, plan, parent);
      if (
         reroot === undefined ||
         edits.some((e) => e.start < reroot.end && reroot.start < e.end)
      ) {
         return { reason: PARENT_NOT_REROOTED };
      }
      edits.push(reroot);
   }
   for (const side of joined) {
      const reroot = joinedRerootEdit(text, side);
      if (
         reroot === undefined ||
         edits.some((e) => e.start < reroot.end && reroot.start < e.end)
      ) {
         return { reason: JOINED_NOT_REROOTED };
      }
      edits.push(reroot);
   }
   if (liftAccess) {
      const from = plan.declaration
         ? offsetOf(text, plan.declaration.range.start)
         : -1;
      const to = plan.declaration
         ? offsetOf(text, plan.declaration.range.end)
         : -1;
      const lifted =
         from >= 0 && to >= from
            ? accessLiftEdits(text.slice(from, to))
            : undefined;
      if (!lifted) return { reason: ACCESS_NOT_LIFTED };
      edits.push(
         ...lifted.map((e) => ({
            start: from + e.start,
            end: from + e.end,
            insert: e.insert,
         })),
         { start: to, end: to, insert: LIFT_INHERITED },
         { start: 0, end: 0, insert: `${ACCESS_FLAG}\n` },
      );
   }
   return { edits };
}

/**
 * The edit that re-roots `plan`'s parent's declaration in `text`, the file
 * that declares it, on the parent's build source ({@link rerootOnBuildSource});
 * undefined when it is not where the plan says or does not re-root.
 */
function parentRerootEdit(
   text: string,
   plan: MaterializePlan,
   parent: MaterializePlan,
): TextEdit | undefined {
   const over = plan.buildsOver;
   const range = over?.declaration.range;
   const from = range ? offsetOf(text, range.start) : -1;
   const to = range ? offsetOf(text, range.end) : -1;
   if (from < 0 || to < from) return undefined;
   // The terms the parent's build leaves out, left out of its re-root too,
   // so the extension's table holds every caller's and window's rows; one
   // a base of the parent writes is not in the declaration, nor the re-root.
   const leftOut: TextEdit[] = [];
   for (const term of over?.mode.leftOutParentTerms ?? []) {
      const span = writtenSpan(text, term);
      if (span === undefined) return undefined;
      if (span.start < from || span.end > to) continue;
      leftOut.push({
         start: span.start - from,
         end: span.end - from,
         insert: "true",
      });
   }
   const declaration = applyEdits(text.slice(from, to), leftOut);
   if (declaration === undefined) return undefined;
   // A pair parent is re-rooted on its join put back, so the extension
   // reads one row per parent, as a view over it does.
   const pair = parent.pair !== undefined || parent.pairBlocks !== undefined;
   const pairBase = pair ? pairRerootBase(parent) : undefined;
   if (pair && pairBase === undefined) return undefined;
   const rerooted = rerootOnBuildSource(
      declaration,
      parent,
      pairBase === undefined
         ? {}
         : { base: pairBase, dropJoinManys: pairRerootJoins(parent) },
   );
   return rerooted === undefined
      ? undefined
      : { start: from, end: to, insert: rerooted };
}

/**
 * The edit that re-roots a joined stored side's declaration in `text` on its
 * build source ({@link rerootOnBuildSource}), as a parent is re-rooted;
 * undefined when it is not where the plan says or does not re-root.
 */
function joinedRerootEdit(
   text: string,
   side: JoinedCopySide,
): TextEdit | undefined {
   const from = offsetOf(text, side.declaration.range.start);
   const to = offsetOf(text, side.declaration.range.end);
   if (from < 0 || to < from) return undefined;
   const rerooted = rerootOnBuildSource(text.slice(from, to), side.plan);
   return rerooted === undefined
      ? undefined
      : { start: from, end: to, insert: rerooted };
}

const JOINED_NOT_REROOTED =
   "a joined stored source's declaration could not be re-rooted on its " +
   "build source";

const CHAIN_COPY_SUFFIX = ".materialize-chain.malloy";

/**
 * The name of the `index`th copy of a parent's file (`parentFileName`) that a
 * build copy of `modelFileName` imports in its place, beside the parent's
 * file so the copy's own imports resolve as the file's do.
 */
export function chainCopyName(
   parentFileName: string,
   modelFileName: string,
   index: number,
): string {
   return `${parentFileName}.${modelFileName}.${index}${CHAIN_COPY_SUFFIX}`;
}

/**
 * The build copy of an extension table whose parent is declared in another
 * file (across files), as two texts:
 *
 *  - `parentCopy`, the parent's file with the parent re-rooted on its build
 *    source ({@link rerootOnBuildSource}), which it imports from
 *    `buildSourceFrom` (the parent's generated file, by its path from the
 *    parent's file);
 *  - `copy`, the extension's file with its own edits ({@link copyEdits}: its
 *    given-reading and left-out current-time terms, its lifted access) and
 *    every `import` of the parent's file pointed at `parentCopy` instead
 *    (`importOf` answers, for an import's path as written, the path to write
 *    in its place, or undefined to keep it);
 *  - `betweenCopies`, for a chain that passes through files between the
 *    extension's and the parent's (`between`, the extension's side first),
 *    each such file unedited but for its `import`s of the next file on the
 *    chain, pointed at that file's copy by its own `importOf`; the
 *    extension's `importOf` points at the first of them.
 *
 * So the extension, as written, reads the parent's table. Why not, when an
 * edit cannot be placed, the parent does not re-root, or no `import` of the
 * parent's file can be rewritten (an import the lexer cannot read, a path
 * with an escape in it): the compile then never sees a half-rewritten file.
 */
export function crossFileCopyTexts(args: {
   text: string;
   parentText: string;
   plan: MaterializePlan;
   parent: MaterializePlan;
   buildSourceFrom: string;
   importOf: (written: string) => string | undefined;
   between?: {
      text: string;
      importOf: (written: string) => string | undefined;
   }[];
   liftAccess?: boolean;
   /**
    * The stored sources the parent's own declaration joins, declared in its
    * file, each re-rooted in `parentCopy` on its build source, imported from
    * `importFrom` (a path from the parent's file): the reads a query over
    * the parent makes through those joins read their tables, as through a
    * parent whose build source is the source itself.
    */
   parentSides?: readonly {
      plan: MaterializePlan;
      declaration: TermUse;
      importFrom: string;
   }[];
   /**
    * For each `import` the parent's file writes of a file whose stored
    * sources the parent joins, the path to that file's copy with those
    * sources re-rooted; undefined keeps the import.
    */
   parentImportOf?: (written: string) => string | undefined;
}):
   | { copy: string; parentCopy: string; betweenCopies: string[] }
   | { reason: string } {
   const { plan, parent } = args;
   const reroot = parentRerootEdit(args.parentText, plan, parent);
   if (reroot === undefined) return { reason: PARENT_NOT_REROOTED };
   const sideEdits: TextEdit[] = [];
   for (const side of args.parentSides ?? []) {
      const from = offsetOf(args.parentText, side.declaration.range.start);
      const to = offsetOf(args.parentText, side.declaration.range.end);
      if (from < 0 || to < from) return { reason: PARENT_NOT_REROOTED };
      const rerooted = rerootOnBuildSource(
         args.parentText.slice(from, to),
         side.plan,
      );
      if (rerooted === undefined) return { reason: PARENT_NOT_REROOTED };
      sideEdits.push({ start: from, end: to, insert: rerooted });
   }
   const sideImports = args.parentImportOf
      ? importRewrites(args.parentText, args.parentImportOf)
      : [];
   if (sideImports === undefined)
      return { reason: PARENT_IMPORT_NOT_REWRITTEN };
   let parentCopy = applyEdits(args.parentText, [
      reroot,
      ...sideEdits,
      ...sideImports,
   ]);
   if (parentCopy === undefined) return { reason: PARENT_NOT_REROOTED };
   const at = afterModelHeader(parentCopy);
   const lines = [
      ...new Set([
         `import { ${identifier(parent.buildSourceName)} } from ${stringLiteral(args.buildSourceFrom)}\n`,
         ...(args.parentSides ?? []).map(
            (side) =>
               `import { ${identifier(side.plan.buildSourceName)} } from ${stringLiteral(side.importFrom)}\n`,
         ),
      ]),
   ].join("");
   parentCopy = `${parentCopy.slice(0, at)}${lines}${parentCopy.slice(at)}`;
   const own = ownAndParentEdits(
      args.text,
      plan,
      undefined,
      args.liftAccess ?? false,
   );
   if ("reason" in own) return own;
   const imports = importRewrites(args.text, args.importOf);
   if (imports === undefined || imports.length === 0) {
      return { reason: PARENT_IMPORT_NOT_REWRITTEN };
   }
   if (
      imports.some((i) =>
         own.edits.some((e) => e.start < i.end && i.start < e.end),
      )
   ) {
      return { reason: PARENT_IMPORT_NOT_REWRITTEN };
   }
   const copy = applyEdits(args.text, [...own.edits, ...imports]);
   if (copy === undefined) return { reason: NOT_FOUND };
   const betweenCopies: string[] = [];
   for (const file of args.between ?? []) {
      const rewrites = importRewrites(file.text, file.importOf);
      if (rewrites === undefined || rewrites.length === 0) {
         return { reason: PARENT_IMPORT_NOT_REWRITTEN };
      }
      const rewritten = applyEdits(file.text, rewrites);
      if (rewritten === undefined) return { reason: NOT_FOUND };
      betweenCopies.push(rewritten);
   }
   return { copy, parentCopy, betweenCopies };
}

const PARENT_IMPORT_NOT_REWRITTEN =
   "a file on the chain does not import the next one in a way its build " +
   "copy can point at that file's copy, which reaches the parent re-rooted";

const PARENT_NOT_REROOTED =
   "the parent's declaration could not be re-rooted on its build source";

/**
 * `text`, the file that declares each base's source, with each declaration
 * (`declaration`, a range in `text`) re-rooted on the source's own generated
 * build source as an extension's build copy re-roots its parent
 * ({@link rerootOnBuildSource}), and each build source imported from
 * `importFrom`: a query over the source in the copy reads its stored table
 * through a run's build manifest. Read by the rollup companion, so a
 * database rollup over a database `#(materialize)` base builds from the
 * base's table (rollup_compile.ts). A pair table's source is re-rooted on
 * its join put back ({@link pairRerootBase}), its inlined join_manys' own
 * definitions taken out. Undefined when the declaration is not
 * where `declaration` says or does not re-root, or an edit (`extra` holds
 * edits elsewhere in `text`) overlaps another.
 */
export function storedSourcesCopyText(
   text: string,
   bases: readonly {
      plan: MaterializePlan;
      declaration: TermUse;
      importFrom: string;
   }[],
   extra: readonly TextEdit[] = [],
): string | undefined {
   const edits: TextEdit[] = [...extra];
   for (const { plan, declaration } of bases) {
      const from = offsetOf(text, declaration.range.start);
      const to = offsetOf(text, declaration.range.end);
      if (from < 0 || to < from) return undefined;
      const pairBase =
         plan.pair || plan.pairBlocks ? pairRerootBase(plan) : undefined;
      if ((plan.pair || plan.pairBlocks) && pairBase === undefined) {
         return undefined;
      }
      const rerooted = rerootOnBuildSource(
         text.slice(from, to),
         plan,
         pairBase === undefined
            ? {}
            : { base: pairBase, dropJoinManys: pairRerootJoins(plan) },
      );
      if (rerooted === undefined) return undefined;
      edits.push({ start: from, end: to, insert: rerooted });
   }
   const copy = applyEdits(text, edits);
   if (copy === undefined) return undefined;
   const at = afterModelHeader(copy);
   const lines = [
      ...new Set(
         bases.map(
            ({ plan, importFrom }) =>
               `import { ${identifier(plan.buildSourceName)} } from ${stringLiteral(importFrom)}\n`,
         ),
      ),
   ].join("");
   return `${copy.slice(0, at)}${lines}${copy.slice(at)}`;
}

/**
 * A parent's declaration in an extension's build copy: `<name> is
 * <build source>`, then the blocks that undo its renames
 * ({@link inverseRenameBlocks}), then its own trailing `extend` run less each
 * computed dimension its table stores, so the stored column stands in for it,
 * as the served copy re-roots a source on its table. Its measures, joins,
 * views, its fields computed at read and its `where:` are kept as written, so
 * the extension reads every field it read from the parent. Undefined when
 * the declaration does not parse, or a join_many to drop is declared there by
 * another kind of join.
 */
function rerootOnBuildSource(
   declaration: string,
   parent: MaterializePlan,
   options: {
      /** The source expression to re-root on, in place of the build source. */
      base?: string;
      /** The join_manys the base declares, whose own definitions go. */
      dropJoinManys?: readonly string[];
   } = {},
): string | undefined {
   const spans = declarationSpans(declaration);
   if (!spans) return undefined;
   const name = declaration.slice(0, spans.nameEnd).trimEnd();
   // A build source that is the source itself already carries its `extend`
   // run, which it computes at read.
   if (storesOwnOutput(parent) && options.base === undefined) {
      return `${name} is ${identifier(parent.buildSourceName)}`;
   }
   const run =
      spans.extendStart === undefined
         ? ""
         : declaration.slice(spans.extendStart).trimEnd();
   const stored = parent.columns.filter((c) => c.join === undefined);
   const kept = dropDimensions(
      run,
      new Set(stored.filter((c) => c.computed).map((c) => c.dimension)),
   );
   if (!kept) return undefined;
   // An `except:` naming a column the table does not store has nothing to
   // exclude from the build source, as on the served copy's re-root.
   const storedNames = new Set(
      stored.flatMap((c) =>
         [c.column, c.dimension].map((n) => n.toLowerCase()),
      ),
   );
   const excepted = dropExceptItems(
      kept.text,
      (n) => !storedNames.has(n.toLowerCase()),
   );
   if (excepted === undefined) return undefined;
   const renames = inverseRenameBlocks(
      excepted.text,
      new Set(stored.map((c) => c.column)),
   );
   if (renames === undefined) return undefined;
   let text = excepted.text;
   for (const join of options.dropJoinManys ?? []) {
      const dropped = dropJoinDefinition(text, join, "join_many");
      if (dropped === undefined) return undefined;
      text = dropped;
   }
   const base = options.base ?? identifier(parent.buildSourceName);
   return `${name} is ${base}${renames}${text ? ` ${text}` : ""}`;
}
