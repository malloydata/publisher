// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The retired `storage=` declarations, rewritten at load into generated
 * extracts (docs/extracts.md, "Rewritten `storage=` declarations").
 *
 * `#(materialize) storage=` on a source and `#@ persist storage=` on a
 * source, a view or a named query each become an `#(extract)` note in place
 * of the declaration's own, so the extract scan reads a target re-rooted on
 * its copy, never answered live. The edits are to the text a compile reads,
 * never to the file: each replaces a note on its own line, or adds
 * `-> { select: * }` after the name a query-shaped source starts from (or
 * its own `.sql()` read), so no line moves.
 *
 * Whether a source is query-shaped is the compiler's answer, as Malloy reads
 * it for `persist` (`isQueryShaped`): its compiled root, through every
 * alias, `extend`, `include` and import, is a query or a `.sql()` read. A
 * source rooted on a table is refused (`extract-not-query`), and so is one
 * built on a named source (its head) whose compiled definition holds
 * anything a copy of its rows cannot carry: a measure, a view, a join, a
 * dimension read through a join, a primary_key, or an internal or private
 * field.
 *
 * - `into=` names the managed DuckLake connection over the destination's
 *   catalog, and the table `<file>__<target>__<4 hex of the model path>`, or
 *   `name=`'s leaf when one is declared.
 * - `freshness.window=`, `refresh=`, `watermark=`, `merge_key=` and
 *   `lookback=` carry over. A key the declaration's own route accepted in a
 *   form `#(extract)` writes otherwise is translated when it has one
 *   meaning: a `merge_key=` naming one column becomes a one-item list. A key
 *   an extract does not read is dropped (`freshness.fallback=`: an extract
 *   is never answered live). Each translation and drop is a
 *   `storage-rewritten-key` warning. `query_metadata` (or its camelCase
 *   spelling, translated) carries over, each property a plain name with a
 *   string value; any other is dropped, with that warning. `#@ -persist` on
 *   a source built on it is not applied, named in the declaration's
 *   `storage-rewritten` warning: it reads the copy.
 * - A finding the extract's own rules raise on the note names the
 *   declaration as its author wrote it (`#@ persist storage="lake"`, at its
 *   line), never the `#(extract)` nobody wrote.
 * - A `#(rollup) storage=` over a source that is not rewritten drops `storage=`, with a warning: it becomes a
 *   database-tier rollup in its base's warehouse.
 *
 * A declaration it cannot convert is a finding, and every finding fails the
 * package's load: a destination with no managed DuckLake connection over its
 * catalog, `inline=`, and a source rooted on a table.
 *
 * Pure: the scan gives it each file's definitions and notes as it parsed
 * them, each source's compiled root, and the managed connection over each
 * destination.
 */

import { freshnessFallbackProblem } from "../materialization/domain/freshness";
import { createHash } from "crypto";
import { Annotations } from "@malloydata/malloy";
import type { Tag } from "@malloydata/malloy-tag";
import {
   UNCARRIED_ORDER,
   type SourceRoot,
   type Uncarried,
} from "../governance/ir/source_root";
import { readRoute, storageOf } from "../materialization/plan/declaration";
import {
   PLAIN_PROPERTY,
   QUERY_METADATA_INVALID_CODE,
   queryMetadataValueProblem,
} from "../materialization/domain/query_metadata_group";
import {
   declaresRoute,
   payloadOfNote,
   routeDeclarations,
   routeDeletesKey,
} from "../annotation_reader";
// A deep import: the statement parser, which keeps each statement's span, is
// not on the package's public index (see old_key_forms.ts).
import { parse as parseStatements } from "@malloydata/motly-ts-parser/build/parser/src/parser";

/** One note as the scan parsed it: its text, 0-based line and UTF-16 span (its line break excluded). */
export interface StorageNote {
   text: string;
   line: number;
   start: number;
   end: number;
}

/** A definition as the rewrite reads it. */
export interface StorageDefinition {
   name: string;
   kind: "query" | "source" | "view";
   /** A view's source. */
   parent?: string;
   /** 0-based line of its definition. */
   line: number;
   blockNotes: StorageNote[];
   notes: StorageNote[];
   /** Whether a source is written as a query (`… -> { … }`, through any `extend`, `include` or parentheses). */
   writtenAsQuery?: boolean;
   /** The name a source's expression starts from, when it starts from one. */
   head?: string;
   /** The UTF-16 offset just past that name (and its arguments). */
   headEnd?: number;
   /** The UTF-16 offset just past a source's own `.sql()` read, through any `extend`, `include` or parentheses. */
   sqlEnd?: number;
   /** Its UTF-16 span: the notes inside it are its fields' and views'. */
   span: { start: number; end: number };
}

/** One file as the rewrite reads it. */
export interface StorageFile {
   modelPath: string;
   text: string;
   definitions: StorageDefinition[];
   /** Every note in the file, nested ones included (a field's, a view's). */
   allNotes: StorageNote[];
}

/** `items` for a load line: up to three names, by kind, then how many more. */
function uncarriedText(items: readonly Uncarried[]): string {
   const shown = items.slice(0, 3);
   const groups = UNCARRIED_ORDER.flatMap((kind) => {
      const names = shown.filter((i) => i.kind === kind).map((i) => i.name);
      return names.length ? [`${kind} (${names.join(", ")})`] : [];
   });
   const more = items.length - shown.length;
   return more > 0
      ? `${groups.join(", ")} and ${more} more`
      : groups.join(", ");
}

/** Each source's root, by model path, then source name. */
export type SourceRoots = ReadonlyMap<
   string,
   | ReadonlyMap<string, SourceRoot>
   | { error: string }
   /** The origins its compile could not reach: the origin's state, not the file's. */
   | { unreachable: string }
   /** The origin reads that answered without what the file reads, and the compile's errors. */
   | { incompatible: string; error: string }
>;

/** A file whose sources declare `storage=`, as the compile of their roots reads it. */
export interface StorageSourceFile {
   url: string;
   modelPath: string;
   /** Each source, with the name it is built on when it is copied over one. */
   sources: { name: string; head?: string }[];
}

/** What the rewrite reads of the environment. */
export interface StorageRewriteContext {
   /**
    * The managed DuckLake connection over destination `destination`'s
    * catalog: its name, undefined when there is none, or the candidates
    * when the choice is ambiguous.
    */
   managedOver(
      destination: string,
   ): string | { candidates: string[]; destinations: string[] } | undefined;
   /**
    * Each listed source's root in its file's compiled model, the files read
    * as they are before the rewrite through `read`; for a file that does
    * not compile, why. A declaration whose file is not compiled fails the
    * load: whether it converts is never decided from its text.
    */
   sourceRoots?(
      files: readonly StorageSourceFile[],
      read: (url: string) => Promise<string | undefined>,
   ): Promise<SourceRoots>;
}

/** The retired declaration a generated extract comes from (`ExtractPlan.generatedFrom`). */
export interface GeneratedFrom {
   modelPath: string;
   annotation: "materialize" | "persist";
   queryName?: string;
   sourceName?: string;
   viewName?: string;
}

/**
 * The 0-based line of the note of `r` that writes top-level key `key`, the
 * first that does; the line of its `storage=` when none does (a key the
 * rewrite wrote itself, `into=`).
 */
export function keyLineOf(
   r: Pick<StorageRewritten, "keyLines" | "annotationLine">,
   key: string,
): number {
   return Object.hasOwn(r.keyLines, key) ? r.keyLines[key] : r.annotationLine;
}

/** One rewritten declaration. */
export interface StorageRewritten {
   modelPath: string;
   /** 0-based line of its definition. */
   line: number;
   name: string;
   /** The target as a message names it: `q`, `s.v` or `s`. */
   subject: string;
   destination: string;
   /** The `into=` value: `<managed connection>.<table>`. */
   into: string;
   /** The `#(extract)` note it is rewritten to: what its author writes in its place. */
   note: string;
   /** The declaration as its author wrote it, for a message: `#@ persist storage="<dest>"`. */
   authored: string;
   /** 0-based line of its note that declares `storage=`. */
   annotationLine: number;
   /** The 0-based line of the note that writes each of its top-level keys, as parsed ({@link keyLineOf}). */
   keyLines: Record<string, number>;
   generatedFrom: GeneratedFrom;
   /** What its warning says of what it declared beside the note, each a part. */
   notApplied: string[];
   /**
    * Why its file's compile could not decide it: an origin it could not
    * reach, or one that answered without what the file reads. It was
    * rewritten from its text alone, undecided: it keeps serving a generation
    * bound at its address (built when it was decided), and is never built.
    */
   undecided?: { kind: "unreachable" | "incompatible"; reason: string };
}

/** A finding that fails the load, in the extract scan's shape. */
export interface StorageFinding {
   code: string;
   modelPath: string;
   line: number;
   message: string;
}

/** A load warning the rewrite raises on its own (a rollup's dropped `storage=`). */
export interface StorageWarning {
   code: string;
   modelPath: string;
   subject: string;
   message: string;
}

export interface StorageRewriteResult {
   /** Each changed file's edits, in its text's UTF-16 offsets. */
   edits: Map<string, { start: number; end: number; text: string }[]>;
   rewritten: StorageRewritten[];
   findings: StorageFinding[];
   warnings: StorageWarning[];
}

/** Cheap: whether a file's text could hold a `storage=` declaration at all. */
export const MAY_DECLARE_STORAGE = /\bstorage\s*=/;

/** What every `storage-rewritten` warning ends its own text with. */
const FAILS_IN_FUTURE = "This will fail the load in a future release.";

/** The code of a key the rewrite translated or dropped. */
export const STORAGE_REWRITTEN_KEY_CODE = "storage-rewritten-key";

/**
 * The keys whose value the rewrite reads (`storage=`, `name=`) or carries
 * onto the extract as written, in the order the note writes them.
 */
const VALUE_KEYS = [
   "storage",
   "name",
   "refresh",
   "watermark",
   "merge_key",
   "lookback",
] as const;

/** The `freshness.*` keys an extract carries. */
const CARRIED_FRESHNESS = ["window", "max"] as const;

function annotationsOf(notes: StorageNote[]): Annotations {
   return new Annotations({
      notes: notes.map((n) => ({
         text: n.text,
         at: {
            url: "internal://storage.malloy",
            range: {
               start: { line: n.line, character: 0 },
               end: { line: n.line, character: 0 },
            },
         },
      })),
   } as unknown as ConstructorParameters<typeof Annotations>[0]);
}

/** Whether `note` belongs to `route` (`materialize`, or `@` for a `#@` note). */
function onRoute(note: StorageNote, route: string): boolean {
   return declaresRoute([note], route);
}

/** `route`'s tag over `notes`, or undefined when none is on it or it does not parse. */
function routeTag(notes: StorageNote[], route: string): Tag | undefined {
   const on = notes.filter((n) => onRoute(n, route));
   if (on.length === 0) return undefined;
   try {
      const parsed = readRoute(annotationsOf(on), route);
      if (parsed.log.some((m) => m.severity === "error")) return undefined;
      return parsed.tag;
   } catch {
      return undefined;
   }
}

/** A name part as `into=` reads it: letters, digits and underscores, never a leading digit. */
function plainPart(text: string): string {
   const plain = text.replace(/[^A-Za-z0-9_]/g, "_");
   return /^[A-Za-z_]/.test(plain) ? plain : `_${plain}`;
}

/** The table a declaration with no `name=` extracts into: `<file>__<target>__<4 hex of the model path>`. */
export function generatedTableName(
   modelPath: string,
   target: { name: string; parent?: string },
): string {
   const base = modelPath.replace(/^.*\//, "").replace(/\.malloy$/, "");
   const named = target.parent
      ? `${plainPart(target.parent)}__${plainPart(target.name)}`
      : plainPart(target.name);
   const hex = createHash("sha256").update(modelPath).digest("hex").slice(0, 4);
   return `${plainPart(base)}__${named}__${hex}`;
}

/** A tag value as `#(extract)` takes it: a double-quoted string. */
const quoted = (value: string) => JSON.stringify(value);

/**
 * A key's value as the style rule writes it: a list as `["a","b"]`, a number
 * unquoted, anything else a quoted string; undefined when it has no value.
 * An old form a string carries (`merge_key="a,b"`, `lookback="2 days"`) is
 * carried as written, so the load refuses it on the extract with its rewrite.
 */
function written(node: Tag | undefined): string | undefined {
   if (!node) return undefined;
   const list = node.array();
   if (list !== undefined) {
      const texts = list.map((item) => item.text());
      if (!texts.every((t): t is string => t !== undefined)) return undefined;
      return `[${texts.map(quoted).join(",")}]`;
   }
   const text = node.text();
   if (text === undefined) return undefined;
   return node.scalarType() === "number" ? text : quoted(text);
}

/** What one definition declares on `storage=`, or undefined when it declares none. */
function storageDeclaration(def: StorageDefinition):
   | {
        annotation: "materialize" | "persist";
        route: string;
        /** Where its keys are: the tag itself, or `persist { … }` inside it. */
        at: (key: string, ...rest: string[]) => string | undefined;
        has: (key: string, ...rest: string[]) => boolean;
        destination: string;
     }
   | undefined {
   const notes = [...def.blockNotes, ...def.notes];
   // `#(materialize)` on a view or named query refuses `storage=` itself
   // (plan/materialize_result.ts): never rewritten.
   const materialize =
      def.kind === "source" ? routeTag(notes, "materialize") : undefined;
   if (materialize) {
      const destination = storageOf(materialize);
      if (destination) {
         return {
            annotation: "materialize",
            route: "materialize",
            at: (...path) => materialize.text(...path),
            has: (...path) => materialize.has(...path),
            destination,
         };
      }
   }
   // `#@ persist storage=` on a view or named query fails the load
   // (persist-retired-key, annotation_reader.ts): never rewritten. On a
   // source it is rewritten written inside `persist { … }` too, the form
   // inside winning, even when it names nothing.
   const persist = def.kind === "source" ? routeTag(notes, "@") : undefined;
   if (persist?.has("persist")) {
      const destination = (
         persist.has("persist", "storage")
            ? persist.text("persist", "storage")
            : persist.text("storage")
      )?.trim();
      if (destination) {
         const at = (...path: string[]) =>
            persist.text("persist", ...path) ?? persist.text(...path);
         const has = (...path: string[]) =>
            persist.has("persist", ...path) || persist.has(...path);
         return {
            annotation: "persist",
            route: "@",
            at,
            has,
            destination,
         };
      }
   }
   return undefined;
}

/** Each annotation on `def` that declares `storage=`, as written. */
function storageAnnotations(def: StorageDefinition): string[] {
   const notes = [...def.blockNotes, ...def.notes];
   const out: string[] = [];
   const materialize =
      def.kind === "source" ? routeTag(notes, "materialize") : undefined;
   if (materialize && storageOf(materialize)) out.push("#(materialize)");
   const persist = routeTag(notes, "@");
   // Inside `persist` when it is text there, else beside it: which
   // annotations a warning names, not where the table goes.
   if (
      persist?.has("persist") &&
      (persist.text("persist", "storage") ?? persist.text("storage"))?.trim()
   ) {
      out.push("#@ persist");
   }
   return out;
}

/**
 * The other definitions of `def`'s statement (`source: a is …  b is …`)
 * that its block note on `route` covers too: one note, one rewrite, so the
 * statement is refused rather than edited twice.
 */
function sharingStatement(
   file: StorageFile,
   def: StorageDefinition,
   route: string,
): string[] {
   const shared = new Set(
      def.blockNotes.filter((n) => onRoute(n, route)).map((n) => n.start),
   );
   if (shared.size === 0) return [];
   return file.definitions
      .filter(
         (other) =>
            other !== def &&
            other.kind === def.kind &&
            other.blockNotes.some((n) => shared.has(n.start)),
      )
      .map((other) => other.name);
}

/** The sources in `file` that declare `storage=`. */
export function storageSources(
   file: StorageFile,
): StorageSourceFile["sources"] {
   return file.definitions
      .filter((def) => def.kind === "source" && storageDeclaration(def))
      .map((def) =>
         def.head !== undefined && !def.writtenAsQuery
            ? { name: def.name, head: def.head }
            : { name: def.name },
      );
}

/**
 * The sources in `file` that carry an `#(extract)` note but are not written
 * as a query, and start from a name or their own `.sql()` read: whether each
 * is query-shaped is the compiler's answer (`queryRootedExtracts`).
 */
export function extractSources(
   file: StorageFile,
): StorageSourceFile["sources"] {
   return file.definitions
      .filter(
         (def) =>
            def.kind === "source" &&
            !def.writtenAsQuery &&
            (def.headEnd !== undefined || def.sqlEnd !== undefined) &&
            !storageDeclaration(def) &&
            [...def.blockNotes, ...def.notes].some((n) =>
               onRoute(n, "extract"),
            ),
      )
      .map((def) =>
         def.head !== undefined
            ? { name: def.name, head: def.head }
            : { name: def.name },
      );
}

/** A hand-written extract source whose shape its origin's state left undecided. */
export interface UndecidedExtract {
   modelPath: string;
   name: string;
   code: "extract-origin-unreachable" | "extract-origin-incompatible";
   message: string;
}

/**
 * A hand-written `#(extract)` source not written as a query, copied as a
 * query over the name it starts from or its own `.sql()` read when its
 * compiled root is a query or a `.sql()` read, as a rewritten `storage=`
 * declaration is: `-> { select: * }` is added after that name or read, so
 * no line moves. A `.sql()` read with no name before it is a query by its
 * text. A source built on a name whose root could not be compiled for its
 * origin's state is copied from its text and undecided: refused until its
 * origin answers, or held on a generation bound at its address. One built
 * on a table is left for the scan to refuse (`extract-not-query`).
 */
export function queryRootedExtracts(
   files: readonly StorageFile[],
   roots: SourceRoots,
): Pick<StorageRewriteResult, "edits" | "findings"> & {
   undecided: UndecidedExtract[];
} {
   const out = {
      edits: new Map<string, { start: number; end: number; text: string }[]>(),
      findings: [] as StorageFinding[],
      undecided: [] as UndecidedExtract[],
   };
   for (const file of files) {
      const candidates = new Set(extractSources(file).map((s) => s.name));
      for (const def of file.definitions) {
         if (!candidates.has(def.name) || def.kind !== "source") continue;
         const fail = (code: string, message: string) =>
            out.findings.push({
               code,
               modelPath: file.modelPath,
               line: def.line,
               message,
            });
         const insert = (at: number) => {
            let list = out.edits.get(file.modelPath);
            if (!list) out.edits.set(file.modelPath, (list = []));
            list.push({ start: at, end: at, text: " -> { select: * }" });
         };
         if (def.headEnd === undefined) {
            insert(def.sqlEnd!);
            continue;
         }
         const compiled = roots.get(file.modelPath);
         if (compiled && "unreachable" in compiled) {
            insert(def.headEnd);
            out.undecided.push({
               modelPath: file.modelPath,
               name: def.name,
               code: "extract-origin-unreachable",
               message: `${compiled.unreachable}: whether ${def.name}, built on ${def.head}, is a query could not be decided at load`,
            });
            continue;
         }
         if (compiled && "incompatible" in compiled) {
            insert(def.headEnd);
            out.undecided.push({
               modelPath: file.modelPath,
               name: def.name,
               code: "extract-origin-incompatible",
               message: `${compiled.incompatible}${compiled.error ? `; ${file.modelPath} does not compile as written (${compiled.error})` : ""}: whether ${def.name}, built on ${def.head}, is a query could not be decided at load`,
            });
            continue;
         }
         if (!compiled || "error" in compiled) {
            fail(
               "extract-invalid",
               `#(extract) on source ${def.name}: ${file.modelPath} does not compile as written${compiled ? ` (${compiled.error})` : ""}, so whether ${def.name} is a query cannot be decided: fix the file`,
            );
            continue;
         }
         const root = compiled.get(def.name);
         if (!root || !("query" in root)) continue;
         if (root.uncarried?.length) {
            fail(
               "extract-not-query",
               `#(extract) on source ${def.name}: it builds on ${def.head}, whose ${uncarriedText(root.uncarried)} a copy of its rows cannot carry: write ${def.name} as a query that selects the columns it needs, then extend it`,
            );
            continue;
         }
         insert(def.headEnd);
      }
   }
   return out;
}

/** The read an `extract-not-query` message's example starts from. */
function exampleRead(root: SourceRoot | undefined): string {
   if (root && "table" in root)
      // malloy-text: a load line's example, never compiled: the root read as compiled
      return `${root.connection}.table('${root.table}')`;
   return "<connection>.table('x')";
}

/** One top-level key as a declaration's note wrote it, `persist { … }` unwrapped. */
interface WrittenKey {
   key: string;
   node: Tag;
   /** 0-based line of the note that writes it. */
   line: number;
   /** Written inside `persist { … }`. */
   inPersist: boolean;
}

/**
 * Every top-level key `own` writes on `route`, with the line of the note that
 * writes it. What is written is the route as the compiler merges it: a key a
 * deletion removed (`-refresh`, `-freshness.window`), however the notes
 * order it, is not written. Each note is parsed on its own only to say which
 * line wrote what; a write that a later note deletes, and `key:=` sets again,
 * is the later note's. A `#@` note's `persist { … }` is unwrapped: its keys
 * are the declaration's, marked as written inside it.
 */
function writtenKeys(own: readonly StorageNote[], route: string): WrittenKey[] {
   const merged = routeTag([...own], route);
   if (!merged) return [];
   const tags = own.map((n) => routeTag([n], route));
   /** Whether a note after the `i`th deletes `path` or a path above it. */
   const deletedAfter = (i: number, path: string[]) =>
      tags.slice(i + 1).some((t) =>
         path.some((key, j) => {
            const parent = j === 0 ? t : t?.tag(...path.slice(0, j));
            return (
               parent !== undefined &&
               [...parent.entries()].some(([k]) => k === key) &&
               !parent.has(key)
            );
         }),
      );
   /** `node`, written at `path` by the `i`th note, without what is not written. */
   const kept = (i: number, node: Tag, path: string[]): Tag => {
      const copy = node.clone();
      for (const sub of leafPaths(node)) {
         const full = [...path, ...sub];
         if (!merged.has(...full) || deletedAfter(i, full)) copy.delete(...sub);
      }
      return copy;
   };
   const out: WrittenKey[] = [];
   tags.forEach((tag, i) => {
      if (!tag) return;
      const walk = (t: Tag, at: string[], inPersist: boolean) => {
         for (const [key, node] of t.entries()) {
            const path = [...at, key];
            if (!t.has(key) || !merged.has(...path) || deletedAfter(i, path)) {
               continue;
            }
            if (route === "@" && key === "persist" && !inPersist) {
               // `persist`'s own value, if any, is a key nothing reads.
               if (written(node) !== undefined) {
                  out.push({ key, node, line: own[i].line, inPersist });
               }
               walk(node, path, true);
               continue;
            }
            out.push({
               key,
               node: kept(i, node, path),
               line: own[i].line,
               inPersist,
            });
         }
      };
      walk(tag, [], false);
   });
   return out;
}

/** The path below `node` of each property it sets or deletes, at every depth. */
function leafPaths(node: Tag): string[][] {
   return [...node.entries()].flatMap(([k, child]) => {
      const below = node.has(k) ? leafPaths(child) : [];
      return below.length > 0 ? below.map((sub) => [k, ...sub]) : [[k]];
   });
}

/** A path as written, with its value or `{ … }` when it has one: for a warning. */
function shown(w: WrittenKey, path: string[], node: Tag): string {
   const value = written(node);
   const name = `${w.inPersist ? "persist." : ""}${path.join(".")}`;
   return value !== undefined
      ? `${name}=${value}`
      : node.hasProperties()
        ? `${name} { … }`
        : name;
}

/**
 * A `merge_key=` naming one column, in the one-item list form `#(extract)`
 * writes, when the declaration wrote it otherwise (a string, or a name with
 * space around it, which its own route trimmed); undefined when it is
 * already in that form, or names more than one column, which an extract
 * refuses as written.
 */
function oneItemMergeKey(node: Tag | undefined): string | undefined {
   if (!node) return undefined;
   const list = node.array();
   const items = list ? list.map((i) => i.text()) : [node.text()];
   if (items.length !== 1 || items[0] === undefined) return undefined;
   const name = items[0].trim();
   if (name.length === 0 || name.includes(",")) return undefined;
   const canonical = `[${quoted(name)}]`;
   return list && items[0] === name ? undefined : canonical;
}

/** A key the rewrite translated or dropped: the line of the note that wrote it, and what became of it. */
interface KeyChange {
   line: number;
   text: string;
}

/** Why each kind of key is dropped. */
const DROPPED = {
   unread: "an extract does not read it, so remove it",
   valueless: "it has no value, so give it one or remove it",
   freshness:
      "an extract takes only freshness.window= and freshness.max=, so remove it",
   fallback: "an extract is never answered live, so remove it",
   metadata:
      'an extract\'s query metadata holds only name="value" properties, so write it as one',
   metadataName:
      "an extract's query metadata property is a plain name (a letter or underscore, then letters, digits and underscores), so rename it",
};

/**
 * The `#(extract)` note a declaration is rewritten to, and each key it
 * translated or dropped; or why it cannot be rewritten.
 *
 * Only what an allow-list names is carried: the value of `refresh=`,
 * `watermark=`, `merge_key=`, `lookback=`, `freshness.window=` and
 * `freshness.max=`, and each `name="value"` of `query_metadata`.
 * `storage=` and `name=` are read for `into=`, and `inline=` refuses the
 * rewrite. Every other path, at any depth, is dropped with a warning at its
 * own line; a carried path written twice (in `persist { … }` and beside it,
 * or in two notes) fails, naming each line.
 */
function extractNote(
   keys: readonly WrittenKey[],
   into: string,
):
   | {
        note: string;
        keyChanges: KeyChange[];
     }
   | { problem: string; line?: number; code?: string } {
   if (keys.some((k) => k.key === "inline")) {
      return {
         problem:
            "its inline= has no extract form: drop inline= and join the source to an extract of its own, or drop storage=",
      };
   }
   const keyChanges: KeyChange[] = [];
   const drop = (w: WrittenKey, path: string[], node: Tag, why: string) =>
      keyChanges.push({
         line: w.line,
         text: `${shown(w, path, node)} is dropped: ${why}`,
      });
   /** Each carried path, with every place it was written. */
   const carried = new Map<string, { node: Tag; at: WrittenKey[] }>();
   const carry = (w: WrittenKey, path: string, node: Tag) => {
      const seen = carried.get(path);
      if (seen) seen.at.push(w);
      else carried.set(path, { node, at: [w] });
   };
   /** A key whose value is carried: its sub-keys are read by nothing. */
   const valueKey = (w: WrittenKey, path: string[], node: Tag) => {
      if (written(node) !== undefined) carry(w, path.join("."), node);
      else if (!node.hasProperties()) drop(w, path, node, DROPPED.valueless);
      for (const [k, child] of node.entries()) {
         if (node.has(k)) drop(w, [...path, k], child, DROPPED.unread);
      }
   };
   const spellings = new Set<WrittenKey>();
   for (const w of keys) {
      const { key, node } = w;
      if ((VALUE_KEYS as readonly string[]).includes(key)) {
         valueKey(w, [key], node);
      } else if (key === "freshness") {
         if (written(node) !== undefined) {
            drop(w, [key], node, DROPPED.freshness);
         }
         for (const [k, child] of node.entries()) {
            if (!node.has(k)) continue;
            if ((CARRIED_FRESHNESS as readonly string[]).includes(k)) {
               valueKey(w, [key, k], child);
            } else {
               drop(
                  w,
                  [key, k],
                  child,
                  k === "fallback" ? DROPPED.fallback : DROPPED.freshness,
               );
            }
         }
      } else if (key === "query_metadata" || key === "queryMetadata") {
         spellings.add(w);
         if (written(node) !== undefined)
            drop(w, [key], node, DROPPED.metadata);
         for (const [k, child] of node.entries()) {
            if (!node.has(k)) continue;
            const text =
               child.array() === undefined && !child.hasProperties()
                  ? child.text()
                  : undefined;
            if (text === undefined) {
               drop(w, [key, k], child, DROPPED.metadata);
            } else if (!PLAIN_PROPERTY.test(k)) {
               drop(w, [key, k], child, DROPPED.metadataName);
            } else {
               if (child.scalarType() !== "string") {
                  // Query metadata holds strings, on every route: a number,
                  // a boolean or a date fails the load, never carried.
                  return {
                     line: w.line,
                     code: QUERY_METADATA_INVALID_CODE,
                     problem: queryMetadataValueProblem(k),
                  };
               }
               carry(w, `query_metadata.${k}`, child);
            }
         }
      } else {
         drop(w, [key], node, DROPPED.unread);
      }
   }
   const lines = (at: readonly WrittenKey[]) =>
      at
         .map(
            (w) => `${w.line + 1}${w.inPersist ? " (inside persist { })" : ""}`,
         )
         .join(" and ");
   const camel = [...spellings].filter((w) => w.key === "queryMetadata");
   const snake = [...spellings].filter((w) => w.key === "query_metadata");
   if (camel.length > 0 && snake.length > 0) {
      return {
         line: camel[0].line,
         problem: `it declares both query_metadata (line ${lines(snake)}) and queryMetadata (line ${lines(camel)}), so which labels its extract's reads carry cannot be decided: keep query_metadata`,
      };
   }
   for (const [path, { at }] of carried) {
      if (at.length > 1) {
         return {
            line: at[1].line,
            problem: `it declares ${path} more than once (lines ${lines(at)}), so which one its extract carries cannot be decided: keep one`,
         };
      }
   }
   if (camel.length > 0) {
      keyChanges.push({
         line: camel[0].line,
         text: "queryMetadata is read as query_metadata, its spelling now, and its labels ride its extract's origin reads: write query_metadata",
      });
   }
   const value = (path: string) => {
      const node = carried.get(path)?.node;
      return node ? written(node) : undefined;
   };
   const parts = [`#(extract) into=${quoted(into)}`];
   for (const k of CARRIED_FRESHNESS) {
      const v = value(`freshness.${k}`);
      if (v !== undefined) parts.push(`freshness.${k}=${v}`);
   }
   for (const key of ["refresh", "watermark", "merge_key", "lookback"]) {
      let v = value(key);
      if (v === undefined) continue;
      if (key === "merge_key") {
         const list = oneItemMergeKey(carried.get(key)!.node);
         if (list !== undefined) {
            keyChanges.push({
               line: carried.get(key)!.at[0].line,
               text: `merge_key=${v} is carried onto its extract as merge_key=${list}, the list form #(extract) takes: write it so`,
            });
            v = list;
         }
      }
      parts.push(`${key}=${v}`);
   }
   for (const path of carried.keys()) {
      const text = carried.get(path)?.node.text();
      if (path.startsWith("query_metadata.") && text !== undefined) {
         parts.push(`${path}=${quoted(text)}`);
      }
   }
   return {
      note: parts.join(" "),
      keyChanges: keyChanges.sort((a, b) => a.line - b.line),
   };
}

/** `text`'s span blanked, its line breaks kept. */
const blank = (text: string) => text.replace(/[^\r\n]/g, " ");

/** `note` replaced by `text`, padded with its own line breaks so no line moves. */
function replaceNote(file: StorageFile, note: StorageNote, text: string) {
   const old = file.text.slice(note.start, note.end);
   const breaks = old.match(/\r?\n/g)?.join("") ?? "";
   return { start: note.start, end: note.end, text: text + breaks };
}

/**
 * The `#(rollup)` notes in `span`, as the rollup planner reads them: each
 * run of notes with nothing but space between them is one field's, split
 * into its declarations (`routeDeclarations`).
 */
function rollupDeclarations(
   file: StorageFile,
   span: { start: number; end: number },
): StorageNote[][] {
   const runs: StorageNote[][] = [];
   let previous: StorageNote | undefined;
   for (const n of file.allNotes) {
      if (n.start < span.start || n.end > span.end) continue;
      if (!onRoute(n, "rollup")) {
         previous = undefined;
         continue;
      }
      const adjacent =
         previous !== undefined &&
         file.text.slice(previous.end, n.start).trim() === "";
      if (adjacent) runs[runs.length - 1].push(n);
      else runs.push([n]);
      previous = n;
   }
   return runs.flatMap((run) => routeDeclarations(run, "rollup"));
}

/**
 * Each top-level `storage=` statement of a rollup note, as an offset span in
 * its text, found by MOTLY's statement parser (never inside a quoted value).
 * None for a note whose payload is not the tail of its text (a dedented
 * block note) or that does not parse: those keep their text, and the warning
 * still says to remove the key.
 */
function storageStatements(text: string): { start: number; end: number }[] {
   const payload = payloadOfNote(text);
   if (!text.endsWith(payload)) return [];
   const offset = text.length - payload.length;
   try {
      return parseStatements(payload)
         .filter(
            (st) =>
               st.kind === "setEq" &&
               st.path.length === 1 &&
               st.path[0] === "storage",
         )
         .map((st) => ({
            start: offset + st.span.begin.offset,
            end: offset + st.span.end.offset,
         }));
   } catch {
      return [];
   }
}

/** Rewrite every `storage=` declaration in `files` (see the module comment). */
export function rewriteStorage(
   files: readonly StorageFile[],
   ctx: Pick<StorageRewriteContext, "managedOver">,
   roots: SourceRoots = new Map(),
): StorageRewriteResult {
   const result: StorageRewriteResult = {
      edits: new Map(),
      rewritten: [],
      findings: [],
      warnings: [],
   };
   const edit = (
      modelPath: string,
      e: { start: number; end: number; text: string },
   ) => {
      let list = result.edits.get(modelPath);
      if (!list) result.edits.set(modelPath, (list = []));
      list.push(e);
   };
   /** Rewritten sources, by file and name, for their readers' `#@ -persist`. */
   const rewrittenSources = new Map<string, StorageRewritten>();
   for (const file of files) {
      for (const def of file.definitions) {
         const decl = storageDeclaration(def);
         if (!decl) continue;
         const subject =
            def.kind === "view" ? `${def.parent}.${def.name}` : def.name;
         const fail = (code: string, message: string) =>
            result.findings.push({
               code,
               modelPath: file.modelPath,
               line: def.line,
               message,
            });
         const retired = `${subject}'s storage="${decl.destination}" is retired`;
         // A fallback the grammar refuses fails the load on its own route,
         // whatever the rewrite would make of the rest.
         const fallback = decl.at("freshness", "fallback");
         const fallbackProblem =
            fallback !== undefined || decl.has("freshness", "fallback")
               ? freshnessFallbackProblem(fallback)
               : undefined;
         if (fallbackProblem !== undefined) {
            fail(
               decl.annotation === "persist"
                  ? "persist-invalid"
                  : "materialize-invalid",
               `#${decl.annotation === "persist" ? "@ persist" : "(materialize)"} on ${subject}: ${fallbackProblem}`,
            );
            continue;
         }
         const declaring = storageAnnotations(def);
         if (declaring.length > 1) {
            fail(
               "extract-invalid",
               `${retired}, and it declares storage= in both ${declaring.join(" and ")}: keep one storage= declaration`,
            );
            continue;
         }
         const sharing = sharingStatement(file, def, decl.route);
         if (sharing.length > 0) {
            fail(
               "extract-invalid",
               `${retired}, and its note covers ${[def.name, ...sharing].join(", ")}, defined in one statement: give each its own statement and note, or drop storage=`,
            );
            continue;
         }
         const managed = ctx.managedOver(decl.destination);
         if (managed === undefined) {
            fail(
               "extract-destination-unconfigured",
               `${decl.destination} has no managed DuckLake connection over its catalog: add one`,
            );
            continue;
         }
         if (typeof managed === "object") {
            fail(
               "extract-destination-unconfigured",
               `${decl.destination} has more than one managed DuckLake connection or storage destination over its catalog (connections ${managed.candidates.join(", ")}; destinations ${managed.destinations.join(", ")}): name the managed connection to extract into ${decl.destination}`,
            );
            continue;
         }
         // A source not written as a query is copied as a query over the
         // name it starts from, or its own `.sql()` read, when its compiled
         // root is a query or a `.sql()` read.
         let headEnd: number | undefined;
         /** Why its rewrite could not be decided: an origin its file's compile could not read. */
         let undecided: StorageRewritten["undecided"];
         if (def.kind === "source" && !def.writtenAsQuery) {
            const compiled = roots.get(file.modelPath);
            if (
               compiled &&
               ("unreachable" in compiled || "incompatible" in compiled)
            ) {
               // Where the text settles its shape, it decides: its own
               // `.sql()` read is a query; with no name to start from and no
               // `.sql()` read (a `.table()` root, no `->` anywhere), it is
               // not one. Only a source built on a name needs the compiler,
               // and is undecided: the origin's state, never the author's,
               // rewritten from its text and served only from a generation
               // its decision digest still matches.
               if (def.headEnd === undefined && def.sqlEnd === undefined) {
                  fail(
                     "extract-not-query",
                     `${retired}, and ${subject} is not a query: write it as a query, e.g. source: ${def.name} is ${exampleRead(undefined)} -> { select: id, amount } extend { … }, naming the columns it needs (select: * also copies a column an extract cannot hold, such as a GEOGRAPHY), or drop storage=`,
                  );
                  continue;
               }
               headEnd = def.headEnd ?? def.sqlEnd;
               if (def.headEnd !== undefined) {
                  undecided =
                     "unreachable" in compiled
                        ? { kind: "unreachable", reason: compiled.unreachable }
                        : {
                             kind: "incompatible",
                             // The compile's own errors too: an author's
                             // error beside a read the origin could not
                             // answer is never dropped.
                             reason: `${compiled.incompatible}${compiled.error ? `; ${file.modelPath} does not compile as written (${compiled.error})` : ""}`,
                          };
               }
            } else {
               if (!compiled || "error" in compiled) {
                  fail(
                     "extract-invalid",
                     `${retired}, and ${file.modelPath} does not compile as written${compiled ? ` (${compiled.error})` : ""}, so whether ${subject} is a query cannot be decided: fix the file, or drop storage=`,
                  );
                  continue;
               }
               const root = compiled.get(def.name);
               const at = def.headEnd ?? def.sqlEnd;
               if (!root || !("query" in root) || at === undefined) {
                  fail(
                     "extract-not-query",
                     `${retired}, and ${subject} is not a query: write it as a query, e.g. source: ${def.name} is ${exampleRead(root)} -> { select: id, amount } extend { … }, naming the columns it needs (select: * also copies a column an extract cannot hold, such as a GEOGRAPHY), or drop storage=`,
                  );
                  continue;
               }
               const uncarried =
                  def.headEnd !== undefined ? (root.uncarried ?? []) : [];
               if (uncarried.length > 0) {
                  fail(
                     "extract-not-query",
                     `${retired}, and ${subject} builds on ${def.head}, whose ${uncarriedText(uncarried)} a copy of its rows cannot carry: write ${subject} as a query that selects the columns it needs, then extend it, or drop storage=`,
                  );
                  continue;
               }
               headEnd = at;
            }
         }
         const leaf = decl.at("name")?.split(".").pop();
         const into = `${managed}.${leaf || generatedTableName(file.modelPath, def)}`;
         // The declaration's own notes on its route: the first becomes the
         // extract's, the rest are blanked.
         const own = [...def.blockNotes, ...def.notes].filter((n) =>
            onRoute(n, decl.route),
         );
         const authored = `${decl.annotation === "persist" ? "#@ persist" : "#(materialize)"} storage="${decl.destination}"`;
         const keys = writtenKeys(own, decl.route);
         const keyLines: Record<string, number> = {};
         for (const k of keys) {
            if (!Object.hasOwn(keyLines, k.key)) keyLines[k.key] = k.line;
         }
         const annotationLine = keyLineOf(
            { keyLines, annotationLine: own[0]?.line ?? def.line },
            "storage",
         );
         const note = extractNote(keys, into);
         if ("problem" in note) {
            if (note.line === undefined) {
               fail("extract-invalid", `${retired}, and ${note.problem}`);
            } else {
               result.findings.push({
                  code: note.code ?? "extract-invalid",
                  modelPath: file.modelPath,
                  line: note.line,
                  message: `${authored} on ${subject} (${file.modelPath}:${note.line + 1}): ${note.problem}`,
               });
            }
            continue;
         }
         for (const change of note.keyChanges) {
            result.warnings.push({
               code: STORAGE_REWRITTEN_KEY_CODE,
               modelPath: file.modelPath,
               subject,
               message: `${file.modelPath}:${change.line + 1}: [${STORAGE_REWRITTEN_KEY_CODE}] ${subject}: on ${authored}, ${change.text}.`,
            });
         }
         own.forEach((n, i) =>
            edit(
               file.modelPath,
               i === 0
                  ? replaceNote(file, n, note.note)
                  : {
                       start: n.start,
                       end: n.end,
                       text: blank(file.text.slice(n.start, n.end)),
                    },
            ),
         );
         if (headEnd !== undefined) {
            edit(file.modelPath, {
               start: headEnd,
               end: headEnd,
               text: " -> { select: * }",
            });
         }
         const rewritten: StorageRewritten = {
            modelPath: file.modelPath,
            line: def.line,
            name: def.name,
            subject,
            destination: decl.destination,
            into,
            note: note.note,
            authored,
            annotationLine,
            keyLines,
            generatedFrom: {
               modelPath: file.modelPath,
               annotation: decl.annotation,
               ...(def.kind === "query"
                  ? { queryName: def.name }
                  : def.kind === "view"
                    ? { sourceName: def.parent!, viewName: def.name }
                    : { sourceName: def.name }),
            },
            notApplied: [],
            ...(undecided !== undefined ? { undecided } : {}),
         };
         result.rewritten.push(rewritten);
         if (def.kind === "source") {
            rewrittenSources.set(
               `${file.modelPath}\u0000${def.name}`,
               rewritten,
            );
         }
      }
   }
   for (const file of files) {
      for (const def of file.definitions) {
         if (def.kind !== "source") continue;
         const base = rewrittenSources.get(
            `${file.modelPath}\u0000${def.name}`,
         );
         // A reader's `#@ -persist`: it reads the copy all the same.
         const optOut = routeDeletesKey(
            [...def.blockNotes, ...def.notes].map((n) => n.text),
            "@",
            "persist",
         );
         const over =
            def.head !== undefined
               ? rewrittenSources.get(`${file.modelPath}\u0000${def.head}`)
               : undefined;
         if (optOut && over && !base) {
            over.notApplied.push(
               `#@ -persist on ${def.name} is not applied: ${def.name} reads the copy`,
            );
         }
         if (base) continue;
         // A rollup's storage= over a base that is not rewritten, read as
         // the planner reads the declaration: a later `-storage` deletes it.
         for (const declaration of rollupDeclarations(file, def.span)) {
            const destination = routeTag(declaration, "rollup")?.text(
               "storage",
            );
            // None, or an empty value that names nothing: left for the
            // rollup planner (an empty one is `rollup-invalid`).
            if (!destination) continue;
            for (const n of declaration) {
               const text = file.text.slice(n.start, n.end);
               const spans = storageStatements(text);
               if (spans.length === 0) continue;
               let kept = text;
               for (const { start, end } of [...spans].reverse()) {
                  kept = kept.slice(0, start) + kept.slice(end);
               }
               edit(file.modelPath, {
                  start: n.start,
                  end: n.end,
                  text: kept + " ".repeat(text.length - kept.length),
               });
            }
            const at =
               declaration.find((n) => storageStatements(n.text).length > 0) ??
               declaration[0];
            result.warnings.push({
               code: "storage-rewritten",
               modelPath: file.modelPath,
               subject: def.name,
               message: `${file.modelPath}:${at.line + 1}: [storage-rewritten] a rollup on ${def.name}: \`storage="${destination}"\` on a rollup is retired and is dropped: the rollup is built in its base's own warehouse. Remove it. ${FAILS_IN_FUTURE}`,
            });
         }
      }
   }
   return result;
}

/** What a generated extract infers from its origin's describe (docs/extracts.md). */
export interface StorageInference {
   /** Output columns given `compare="exact"`: case-insensitive at the origin, or unread. */
   exact: string[];
   /** Unconstrained numerics, each cast to the type its describe offers. */
   casts: { column: string; type: string }[];
   /** Columns whose ordering changes once extracted (`extract-collation-order`). */
   orderings: string[];
   /** What still refuses it: from the text, each fails the load; from the origin's state, the outcome rule decides it (extract_origin_state.ts). */
   refusals: { code: string; message: string; why?: string; detail?: string }[];
}

/** What the rewrite reads of an origin's describe (describe_extract.ts's `ExtractDescription`). */
export interface GeneratedDescription {
   readonly columns: readonly { readonly name: string }[];
   readonly findings: readonly {
      readonly code: string;
      readonly message: string;
      readonly why: string;
      /** For an operator: the connection, the query and the warehouse's error, in full. */
      readonly detail?: string;
      readonly location: { readonly column?: string };
      readonly fix: readonly {
         readonly edits: readonly {
            readonly kind: string;
            readonly column: string;
            readonly expression?: string;
         }[];
      }[];
   }[];
   readonly notices: readonly { readonly path: string }[];
}

/** An output column a finding or notice names, from its path (`rec.field`, `tags[]`). */
const rootColumn = (path: string) => path.split(/[.[]/)[0];

/**
 * What a generated extract infers from its describe: `compare="exact"` on
 * each column the describe would refuse as unacknowledged, a cast on each
 * unconstrained numeric (the cast the describe's fix offers), and every
 * other finding as a refusal. A column `gateReads` names (an access gate, or
 * a given-reading `where:` kept on the re-root) is never inferred exact: a
 * deny-list term would fail open over it, so it is a refusal.
 */
export function inferFromDescribe(
   description: Pick<GeneratedDescription, "findings" | "notices">,
   subject: string,
   /** What its gates read; `unreadable` when that cannot be resolved, which refuses every column it would infer exact. */
   gateReads: readonly string[] | "unreadable" = [],
): StorageInference {
   const out: StorageInference = {
      exact: [],
      casts: [],
      orderings: [],
      refusals: [],
   };
   const gated =
      gateReads === "unreadable"
         ? undefined
         : new Set(gateReads.map((g) => g.toLowerCase()));
   for (const f of description.findings) {
      const column = f.location.column
         ? rootColumn(f.location.column)
         : undefined;
      if (f.code === "extract-collation-unacknowledged" && column) {
         if (!gated || gated.has(column.toLowerCase())) {
            out.refusals.push({
               code: f.code,
               message: `${gated ? `${subject}'s access gate, or one on a source that reads it, reads ${column}` : `${subject}'s access gates, or those of a source that reads it, cannot be resolved to the columns they read, and ${column} may be one of them`}, which compares differently at the origin, or whose comparison could not be read: extracted, it compares exactly, so a deny-list term over it could fail open. Change ${column}'s collation at the origin, keep the gate off ${column}, or drop storage= from ${subject}`,
               why: f.why,
            });
         } else if (!out.exact.includes(column)) {
            out.exact.push(column);
         }
         continue;
      }
      const cast = f.fix
         .flatMap((x) => x.edits)
         .find((e) => e.kind === "set_query_column")
         ?.expression?.match(/::"([^"]+)"$/)?.[1];
      if (f.code === "extract-numeric-unconstrained" && column && cast) {
         out.casts.push({ column, type: cast });
         continue;
      }
      out.refusals.push({
         code: f.code,
         message: f.message,
         why: f.why,
         ...(f.detail !== undefined ? { detail: f.detail } : {}),
      });
   }
   for (const n of description.notices) {
      const column = rootColumn(n.path.replace(/^[^.]*\./, ""));
      if (!out.exact.includes(column) && !out.orderings.includes(column)) {
         out.orderings.push(column);
      }
   }
   return out;
}

/**
 * A rewritten declaration's `storage-rewritten` warning: `<file>:<line>:
 * [storage-rewritten] <subject>: \`storage="<dest>"\` is retired: write
 * \`<the #(extract) note>\`. It is served as that extract now, …`, then
 * each part that applies.
 */
export function storageRewrittenWarning(
   rewritten: StorageRewritten,
   inferred: Pick<StorageInference, "exact" | "casts" | "orderings"> & {
      /** BigQuery tables read without a project, each given the connection's. */
      projects?: { table: string; project: string }[];
      /** Outputs whose annotations (`#(doc)` and the like) the copy does not carry. */
      annotationsDropped?: string[];
   },
): string {
   const parts = [
      `${rewritten.modelPath}:${rewritten.line + 1}: [storage-rewritten] ${rewritten.subject}: \`storage="${rewritten.destination}"\` is retired: write \`${rewritten.note}\`. It is served as that extract now, so it never answers live and answers only once its extract is built; on a host that does not build extracts yet it will not answer. ${FAILS_IN_FUTURE}`,
   ];
   if (inferred.exact.length > 0) {
      parts.push(
         `compare="exact" is inferred on ${inferred.exact.join(", ")}: each compares case-insensitively at the origin, or its comparison could not be read, and the copy compares it exactly.`,
      );
   }
   if (inferred.orderings.length > 0) {
      parts.push(
         `${inferred.orderings.join(", ")} order${inferred.orderings.length === 1 ? "s" : ""} by code point in the copy, not by the origin's collation.`,
      );
   }
   for (const c of inferred.casts) {
      parts.push(
         `${c.column} is cast to ${c.type}: the origin gives it no fixed scale.`,
      );
   }
   for (const p of inferred.projects ?? []) {
      parts.push(
         `${p.table} is read in project ${p.project}, the connection's default.`,
      );
   }
   if (inferred.annotationsDropped?.length) {
      parts.push(
         `the annotations on ${inferred.annotationsDropped.join(", ")} (#(doc) and the like) are not applied: a copy of its rows holds columns only.`,
      );
   }
   parts.push(...rewritten.notApplied.map((n) => `${n}.`));
   return parts.join(" ");
}
