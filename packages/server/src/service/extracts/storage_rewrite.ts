// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The retired `storage=` declarations, refused at load (docs/extracts.md,
 * "Retired `storage=` declarations"), and the hand-written `#(extract)`
 * sources copied as a query.
 *
 * `#(materialize) storage=` and `#@ persist storage=` on a source, and
 * `storage=` on a `#(rollup)`, each fail the load as the route's
 * `-retired-key` (`materialize-retired-key`, `persist-retired-key`,
 * `rollup-retired-key`). The
 * message is the rewrite: the `#(extract)` note to write in the
 * declaration's place, its `into=` the managed DuckLake connection over the
 * destination's catalog and the table `<file>__<target>__<4 hex of the
 * model path>` (or `name=`'s leaf), carrying `freshness.window=`,
 * `freshness.max=`, `refresh=`, `watermark=`, `merge_key=`, `lookback=` and
 * `query_metadata`; each other key is named as one to drop. A source not
 * written as a query is told to write itself as one. A rollup is told to
 * drop `storage=`: it is built in its base's own warehouse.
 *
 * A hand-written `#(extract)` source not written as a query is copied as a
 * query over the name it starts from, or its own `.sql()` read, when the
 * compiler roots it on a query or a `.sql()` read (`queryRootedExtracts`).
 *
 * Pure: the scan gives it each file's definitions and notes as it parsed
 * them, each source's compiled root, and the managed connection over each
 * destination.
 */

import { Annotations } from "@malloydata/malloy";
import type { Tag } from "@malloydata/malloy-tag";
import {
   UNCARRIED_ORDER,
   type SourceRoot,
   type Uncarried,
} from "../model/ir/source_root";
import { readRoute, storageOf } from "../materialization/plan/declaration";
import {
   PLAIN_PROPERTY,
   QUERY_METADATA_BAD_VALUE_CODE,
   queryMetadataValueProblem,
} from "../materialization/domain/query_metadata_group";
import {
   declaresRoute,
   routeDeclarations,
   routeGroup,
   writesPath,
} from "../core/annotations/annotation_reader";
import { sha256Hex, short } from "../address/digest";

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

/** A finding that fails the load, in the extract scan's shape. */
export interface StorageFinding {
   code: string;
   modelPath: string;
   line: number;
   message: string;
}

/** Cheap: whether a file's text could hold a `storage=` (or `storage:=`) declaration at all. */
export const MAY_DECLARE_STORAGE = /\bstorage\s*:?=/;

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
   // Its own preimage, kept: it names a table.
   const hex = short(sha256Hex(modelPath), 4);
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
 * compiled root is a query or a `.sql()` read: `-> { select: * }` is added after that name or read, so
 * no line moves. A `.sql()` read with no name before it is a query by its
 * text. A source built on a name whose root could not be compiled for its
 * origin's state is copied from its text and undecided: refused until its
 * origin answers, or held on a generation bound at its address. One built
 * on a table is left for the scan to refuse (`extract-not-query`).
 */
export function queryRootedExtracts(
   files: readonly StorageFile[],
   roots: SourceRoots,
): {
   /** Each changed file's edits, in its text's UTF-16 offsets. */
   edits: Map<string, { start: number; end: number; text: string }[]>;
   findings: StorageFinding[];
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
               "extract-bad-value",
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
            const parent = j === 0 ? t : routeGroup(t, ...path.slice(0, j));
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
            if (
               !t.has(key) ||
               !writesPath(merged, ...path) ||
               deletedAfter(i, path)
            ) {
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
                     code: QUERY_METADATA_BAD_VALUE_CODE,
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

/** The code a retired `storage=` declaration fails the load with, by its route. */
export const STORAGE_RETIRED_CODES = {
   materialize: "materialize-retired-key",
   persist: "persist-retired-key",
   rollup: "rollup-retired-key",
} as const;

/**
 * A `<route>-retired-key` finding for every `storage=` declaration in `files`
 * (see the module comment): each names the `#(extract)` to write in its
 * place.
 */
export function retiredStorageFindings(
   files: readonly StorageFile[],
   ctx: Pick<StorageRewriteContext, "managedOver">,
): StorageFinding[] {
   const findings: StorageFinding[] = [];
   for (const file of files) {
      for (const def of file.definitions) {
         const decl = storageDeclaration(def);
         if (decl) {
            findings.push({
               code:
                  decl.annotation === "persist"
                     ? STORAGE_RETIRED_CODES.persist
                     : STORAGE_RETIRED_CODES.materialize,
               modelPath: file.modelPath,
               line: def.line,
               message: retiredMessage(file, def, decl, ctx),
            });
         }
         if (def.kind !== "source") continue;
         for (const declaration of rollupDeclarations(file, def.span)) {
            const destination = routeTag(declaration, "rollup")?.text(
               "storage",
            );
            // None, or an empty value that names nothing: left for the
            // rollup planner (an empty one is `rollup-bad-value`).
            if (!destination) continue;
            findings.push({
               code: STORAGE_RETIRED_CODES.rollup,
               modelPath: file.modelPath,
               line: declaration[0].line,
               message: `a rollup on ${def.name}: storage="${destination}" on a rollup is retired: remove it, and the rollup is built in its base's own warehouse`,
            });
         }
      }
   }
   return findings;
}

/** What one retired declaration is told: the `#(extract)` to write in its place. */
function retiredMessage(
   file: StorageFile,
   def: StorageDefinition,
   decl: NonNullable<ReturnType<typeof storageDeclaration>>,
   ctx: Pick<StorageRewriteContext, "managedOver">,
): string {
   const subject = def.kind === "view" ? `${def.parent}.${def.name}` : def.name;
   const authored = `${decl.annotation === "persist" ? "#@ persist" : "#(materialize)"} storage="${decl.destination}"`;
   const managed = ctx.managedOver(decl.destination);
   const connection =
      typeof managed === "string"
         ? managed
         : `<the managed DuckLake connection over ${decl.destination}>`;
   const leaf = decl.at("name")?.split(".").pop();
   const into = `${connection}.${leaf || generatedTableName(file.modelPath, def)}`;
   const own = [...def.blockNotes, ...def.notes].filter((n) =>
      onRoute(n, decl.route),
   );
   const note = extractNote(writtenKeys(own, decl.route), into);
   const parts = [
      `${authored} on ${subject} is retired: write ${
         "note" in note
            ? // malloy-text: a refusal message, which quotes the note to write
              `\`${note.note}\``
            : `\`#(extract) into=${quoted(into)}\` (${note.problem})`
      } in its place`,
   ];
   if (def.kind === "source" && !def.writtenAsQuery) {
      parts.push(
         def.head !== undefined
            ? `and write ${def.name} as a query, as source: ${def.name} is ${def.head} -> { select: * } …, naming the columns it needs`
            : `and write ${def.name} as a query that selects the columns it needs`,
      );
   }
   const sentences = [parts.join(", ")];
   if ("note" in note) {
      sentences.push(
         ...note.keyChanges.map((c) => `On line ${c.line + 1}, ${c.text}`),
      );
   }
   return `${sentences.join(". ")}.`;
}

/** What a binder reads of an origin's describe (describe_extract.ts's `ExtractDescription`). */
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
