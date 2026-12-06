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
 *   `lookback=` carry over. `freshness.fallback=` and `queryMetadata=` are
 *   not applied (an extract is never answered live), each named in the
 *   declaration's `storage-rewritten` warning, as is `#@ -persist` on a
 *   source built on it, which reads the copy.
 * - A `#(rollup) storage=` or `#@ preaggregate storage=` over a source that
 *   is not rewritten drops `storage=`, with a warning: it becomes a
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

import { createHash } from "crypto";
import { Annotations, expressionIsScalar } from "@malloydata/malloy";
import type { Tag } from "@malloydata/malloy-tag";
import { isQueryShaped } from "../materialization/domain/query_shaped";
import { parseRouteTag } from "../motly";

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

/**
 * What a compiled source is rooted on, through every alias, `extend`,
 * `include` and import: a query (or a `.sql()` read), a table on a
 * connection, or anything else (a composite, a virtual source).
 */
export type SourceRoot =
   | {
        query: true;
        /** What its head's compiled definition holds that a copy of its rows cannot carry. */
        uncarried?: Uncarried[];
     }
   | { connection: string; table: string }
   | { other: true };

/** One thing a head defines that `-> { select: * }` does not carry. */
export interface Uncarried {
   kind:
      | "measures"
      | "views"
      | "joins"
      | "dimensions read through a join"
      | "primary_key"
      | "timezone"
      | "internal fields"
      | "private fields"
      | "classified fields"
      | "access annotations";
   name: string;
}

const UNCARRIED_ORDER: Uncarried["kind"][] = [
   "measures",
   "views",
   "joins",
   "dimensions read through a join",
   "primary_key",
   "timezone",
   "internal fields",
   "private fields",
   "classified fields",
   "access annotations",
];

/** The join element types of a real join, as against a record or array column. */
const JOIN_TYPES = new Set([
   "composite",
   "table",
   "sql_select",
   "query_source",
   "virtual",
]);

/** Whether compiled expression `e` reads a field through one of `joins`. */
function readsThroughJoin(e: unknown, joins: ReadonlySet<string>): boolean {
   if (Array.isArray(e)) return e.some((x) => readsThroughJoin(x, joins));
   if (!e || typeof e !== "object") return false;
   const n = e as { node?: unknown; path?: unknown };
   if (
      n.node === "field" &&
      Array.isArray(n.path) &&
      n.path.length > 1 &&
      joins.has(String(n.path[0]))
   ) {
      return true;
   }
   return Object.values(e).some((x) => readsThroughJoin(x, joins));
}

/** The note texts of a compiled annotation, those it inherits included. */
export function annotationTexts(annotation: unknown): string[] {
   const a = (annotation ?? {}) as {
      notes?: { text?: unknown }[];
      blockNotes?: { text?: unknown }[];
      inherits?: unknown;
   };
   return [
      ...[...(a.blockNotes ?? []), ...(a.notes ?? [])].map((n) =>
         String(n.text ?? ""),
      ),
      ...(a.inherits ? annotationTexts(a.inherits) : []),
   ];
}

/** Whether `annotation` holds an access-relevant note: `#(classification)` or `#(carries)`. */
export function classifies(annotation: unknown): boolean {
   return annotationTexts(annotation).some((t) =>
      /^#\s*\(\s*(classification|carries)\s*\)/.test(t),
   );
}

/**
 * What compiled source `head` defines that a copy of its rows
 * (`head -> { select: * }`) cannot carry, in a stable order; empty for a
 * named query or anything that is not a source. A copy holds columns
 * only: no measure, view, join, primary_key, timezone, access modifier,
 * and no field or source annotation an access policy reads.
 */
export function uncarriedOf(head: unknown): Uncarried[] {
   const h = (head ?? {}) as {
      fields?: unknown;
      primaryKey?: unknown;
      queryTimezone?: unknown;
      annotations?: unknown;
   };
   if (!Array.isArray(h.fields)) return [];
   const fields = h.fields as {
      name: string;
      as?: string;
      type?: string;
      join?: unknown;
      e?: unknown;
      expressionType?: Parameters<typeof expressionIsScalar>[0];
      accessModifier?: string;
      annotations?: unknown;
   }[];
   const nameOf = (f: (typeof fields)[number]) => f.as ?? f.name;
   const isJoin = (f: (typeof fields)[number]) =>
      f.join !== undefined && JOIN_TYPES.has(f.type ?? "");
   const joins = new Set(fields.filter(isJoin).map(nameOf));
   const out: Uncarried[] = [];
   for (const f of fields) {
      const name = nameOf(f);
      if (f.type === "turtle") out.push({ kind: "views", name });
      else if (isJoin(f)) out.push({ kind: "joins", name });
      else if (f.expressionType && !expressionIsScalar(f.expressionType)) {
         out.push({ kind: "measures", name });
      } else if (readsThroughJoin(f.e, joins)) {
         out.push({ kind: "dimensions read through a join", name });
      } else if (classifies(f.annotations)) {
         out.push({ kind: "classified fields", name });
      } else if (f.accessModifier === "internal") {
         out.push({ kind: "internal fields", name });
      } else if (f.accessModifier === "private") {
         out.push({ kind: "private fields", name });
      }
   }
   if (typeof h.primaryKey === "string") {
      out.push({ kind: "primary_key", name: h.primaryKey });
   }
   if (typeof h.queryTimezone === "string") {
      out.push({ kind: "timezone", name: h.queryTimezone });
   }
   for (const text of annotationTexts(h.annotations)) {
      const route = /^#\s*\(\s*(classification|carries)\s*\)/.exec(text);
      if (route) {
         out.push({ kind: "access annotations", name: `#(${route[1]})` });
      }
   }
   return out.sort(
      (a, b) =>
         UNCARRIED_ORDER.indexOf(a.kind) - UNCARRIED_ORDER.indexOf(b.kind),
   );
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

/**
 * A compiled source's root (`SourceRoot`), by the check Malloy's `persist`
 * reads (`isQueryShaped`): Malloy compiles an alias, an `extend` or an
 * `include` of a query or `.sql()` source, here or imported, to one of
 * the same type. `head`, the compiled definition it is built on, decides
 * what a copy of its rows cannot carry: every such thing `head` holds, an
 * `include` that leaves one out included (it names a field the copy does
 * not have), but its primary_key or timezone only while `def` keeps it.
 */
export function sourceRootOf(def: unknown, head?: unknown): SourceRoot {
   const d = (def ?? {}) as {
      type?: unknown;
      connection?: unknown;
      tablePath?: unknown;
   };
   if (isQueryShaped(d)) {
      const own = def as { primaryKey?: unknown; queryTimezone?: unknown };
      const uncarried = (head === undefined ? [] : uncarriedOf(head)).filter(
         (u) =>
            u.kind === "primary_key"
               ? own.primaryKey === u.name
               : u.kind === "timezone"
                 ? own.queryTimezone === u.name
                 : true,
      );
      return uncarried.length ? { query: true, uncarried } : { query: true };
   }
   if (
      d.type === "table" &&
      typeof d.connection === "string" &&
      typeof d.tablePath === "string"
   ) {
      return { connection: d.connection, table: d.tablePath };
   }
   return { other: true };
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
   generatedFrom: GeneratedFrom;
   /** What it declared that the extract does not apply, each a warning part. */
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

/** The keys an extract carries over as written. */
const CARRIED = ["refresh", "watermark", "merge_key", "lookback"] as const;

/** The keys the rewrite reads itself, and never carries. */
const READ = new Set([
   "persist",
   "storage",
   "name",
   "freshness",
   "queryMetadata",
   "inline",
   ...CARRIED,
]);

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

/** Whether `note` belongs to `route` (`materialize`, or `@` for a `#@` line). */
function onRoute(note: StorageNote, route: string): boolean {
   if (route === "@") return /^#@/.test(note.text);
   return annotationsOf([note]).forRoute(route).length > 0;
}

/** `route`'s tag over `notes`, or undefined when none is on it or it does not parse. */
function routeTag(notes: StorageNote[], route: string): Tag | undefined {
   const on = notes.filter((n) => onRoute(n, route));
   if (on.length === 0) return undefined;
   try {
      const parsed = parseRouteTag(annotationsOf(on), route);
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

/** What one definition declares on `storage=`, or undefined when it declares none. */
function storageDeclaration(def: StorageDefinition):
   | {
        annotation: "materialize" | "persist";
        route: string;
        tag: Tag;
        /** Where its keys are: the tag itself, or `persist { … }` inside it. */
        at: (key: string, ...rest: string[]) => string | undefined;
        has: (key: string, ...rest: string[]) => boolean;
        destination: string;
     }
   | undefined {
   const notes = [...def.blockNotes, ...def.notes];
   const materialize = routeTag(notes, "materialize");
   if (materialize?.has("storage")) {
      const destination = materialize.text("storage")?.trim();
      if (destination) {
         return {
            annotation: "materialize",
            route: "materialize",
            tag: materialize,
            at: (...path) => materialize.text(...path),
            has: (...path) => materialize.has(...path),
            destination,
         };
      }
   }
   const persist = routeTag(notes, "@");
   if (persist?.has("persist")) {
      const nested = persist.has("persist", "storage");
      const destination = (
         nested ? persist.text("persist", "storage") : persist.text("storage")
      )?.trim();
      if (destination) {
         const at = (...path: string[]) =>
            persist.text("persist", ...path) ?? persist.text(...path);
         const has = (...path: string[]) =>
            persist.has("persist", ...path) || persist.has(...path);
         return {
            annotation: "persist",
            route: "@",
            tag: persist,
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
   const materialize = routeTag(notes, "materialize");
   if (materialize?.text("storage")?.trim()) out.push("#(materialize)");
   const persist = routeTag(notes, "@");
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

/** The keys of `tag` (and of its `persist { … }`) the rewrite does not read itself. */
function otherKeys(tag: Tag, annotation: "materialize" | "persist"): string[] {
   const keys = new Set<string>();
   const read = (t: Tag | undefined) => {
      if (!t) return;
      for (const [k] of t.entries()) if (t.has(k) && !READ.has(k)) keys.add(k);
   };
   read(tag);
   if (annotation === "persist") read(tag.tag("persist"));
   return [...keys].sort();
}

/**
 * The `#(extract)` note a declaration is rewritten to, and what it does not
 * apply; or why it cannot be rewritten.
 */
function extractNote(
   decl: NonNullable<ReturnType<typeof storageDeclaration>>,
   into: string,
): { note: string; notApplied: string[] } | { problem: string } {
   if (decl.has("inline")) {
      return {
         problem:
            "its inline= has no extract form: drop inline= and join the source to an extract of its own, or drop storage=",
      };
   }
   const parts = [`#(extract) into=${quoted(into)}`];
   const window = decl.at("freshness", "window");
   if (window !== undefined) parts.push(`freshness.window=${quoted(window)}`);
   for (const key of CARRIED) {
      const value = decl.at(key);
      if (value !== undefined) parts.push(`${key}=${quoted(value)}`);
   }
   // Anything else is carried as written, so #(extract) refuses what it
   // does not read (extract-unknown-key) rather than drop it unread.
   for (const key of otherKeys(decl.tag, decl.annotation)) {
      const value = decl.at(key);
      parts.push(value !== undefined ? `${key}=${quoted(value)}` : key);
   }
   const notApplied: string[] = [];
   const fallback = decl.at("freshness", "fallback");
   if (fallback !== undefined) {
      notApplied.push(
         `freshness.fallback="${fallback}" is not applied: an extract is never answered live`,
      );
   }
   if (decl.has("queryMetadata")) {
      notApplied.push(
         "queryMetadata= is not applied: an extract's build carries none",
      );
   }
   return { note: parts.join(" "), notApplied };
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
 * A rollup note's `storage=` key naming a destination (a quoted or bare
 * word), as written: what the rewrite drops. A list or block names none, and
 * is left for the rollup planner to refuse.
 */
const ROLLUP_STORAGE =
   /\s*\bstorage\s*=\s*(?:"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|[^\s)\]}[{"']+)/;

/** Whether `note` declares a rollup: `#(rollup)`, `#(preaggregate)` or `#@ preaggregate`. */
function isRollupNote(note: StorageNote): boolean {
   return (
      /^#@\s*preaggregate\b/.test(note.text) ||
      onRoute(note, "rollup") ||
      onRoute(note, "preaggregate")
   );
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
                     // malloy-text: a load line's example, never compiled
                     `${retired}, and ${subject} is not a query: write it as a query, e.g. source: ${def.name} is ${exampleRead(undefined)} -> { select: * } extend { … }, or drop storage=`,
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
                     // malloy-text: a load line's example, never compiled
                     `${retired}, and ${subject} is not a query: write it as a query, e.g. source: ${def.name} is ${exampleRead(root)} -> { select: * } extend { … }, or drop storage=`,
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
         const note = extractNote(decl, into);
         if ("problem" in note) {
            fail("extract-invalid", `${retired}, and ${note.problem}`);
            continue;
         }
         // The declaration's own notes on its route: the first becomes the
         // extract's, the rest are blanked.
         const own = [...def.blockNotes, ...def.notes].filter((n) =>
            onRoute(n, decl.route),
         );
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
            generatedFrom: {
               modelPath: file.modelPath,
               annotation: decl.annotation,
               ...(def.kind === "query"
                  ? { queryName: def.name }
                  : def.kind === "view"
                    ? { sourceName: def.parent!, viewName: def.name }
                    : { sourceName: def.name }),
            },
            notApplied: note.notApplied,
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
         const optOut = [...def.blockNotes, ...def.notes].some((n) =>
            /^#@\s*-persist\b/.test(n.text),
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
         // A rollup's storage= over a base that is not rewritten.
         for (const n of file.allNotes) {
            if (n.start < def.span.start || n.end > def.span.end) continue;
            if (!isRollupNote(n)) continue;
            const text = file.text.slice(n.start, n.end);
            const found = ROLLUP_STORAGE.exec(text);
            if (!found) continue;
            const kept =
               text.slice(0, found.index) +
               text.slice(found.index + found[0].length);
            edit(file.modelPath, {
               start: n.start,
               end: n.end,
               text: kept + " ".repeat(text.length - kept.length),
            });
            result.warnings.push({
               code: "storage-rewritten",
               modelPath: file.modelPath,
               subject: def.name,
               message: `${file.modelPath}:${n.line + 1}: [storage-rewritten] a rollup on ${def.name} declares storage=, which is retired: it is built in ${def.name}'s own warehouse instead`,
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
   /** What still refuses it: each fails the load (or, from the origin's state, outlasts a bound generation). */
   refusals: { code: string; message: string; why?: string }[];
}

/** What the rewrite reads of an origin's describe (describe_extract.ts's `ExtractDescription`). */
export interface GeneratedDescription {
   readonly columns: readonly { readonly name: string }[];
   readonly findings: readonly {
      readonly code: string;
      readonly message: string;
      readonly why: string;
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
      out.refusals.push({ code: f.code, message: f.message, why: f.why });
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
 * [storage-rewritten] <subject>'s storage="<dest>" is retired: it is read
 * only from its extract into <managed>.<target>, never live.`, then each
 * part that applies.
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
      `${rewritten.modelPath}:${rewritten.line + 1}: [storage-rewritten] ${rewritten.subject}'s storage="${rewritten.destination}" is retired: it is read only from its extract into ${rewritten.into}, never live.`,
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
