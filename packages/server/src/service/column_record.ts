// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Malloy type of each column a published version's text reads, recorded
 * when it is published, and the type changes a later load finds against that
 * record (docs/schema-drift.md, section 10, "Collation and type changes").
 *
 * A change of Malloy type that still compiles (a string column that became a
 * number, read only in a `group_by:`) refuses the sources that read the
 * table, as `load-type-changed`; one on a column a gate (`#(access_filter)`,
 * `#(authorize)`) compares refuses the gated source as
 * `load-gate-compare-changed`. A database type change within one Malloy type
 * (an `INT` widened to `BIGINT`) is the same Malloy type, so it is no
 * change. A dropped column is not here: text that reads it stops compiling.
 */
import { isOnRoute, payloadOfNote } from "./annotation_reader";
import { ACCESS_FILTER_ROUTE, AUTHORIZE_ROUTE } from "./authorize_routes";
import { boundedRows } from "./bounded_sql";
import { malloyPaths } from "./query_text";

/**
 * What a publish records of the columns its text reads: by `connection:table`,
 * each column's Malloy type, and (Postgres) each column's collation, `null`
 * for one with none.
 */
export interface ColumnRecord {
   types: Record<string, Record<string, string>>;
   collations?: Record<string, Record<string, string | null>>;
   /**
    * The tables (`connection:table`) whose entries no accepting publish took:
    * a load of this version read them, because the record it was given held
    * none for them (`baseline-from-first-load`, one finding per table). The
    * server's own mark; a placement request never sends it.
    */
   firstLoad?: string[];
}

interface FieldLike {
   name?: unknown;
   as?: unknown;
   type?: unknown;
   e?: unknown;
   join?: unknown;
   connection?: unknown;
   tablePath?: unknown;
   fields?: unknown;
}

/** Each table a struct reads (its own and its joins'), with its columns' Malloy types. */
function tablesOf(
   struct: FieldLike,
   into: Map<string, Record<string, string>> = new Map(),
): Map<string, Record<string, string>> {
   const fields = Array.isArray(struct.fields)
      ? (struct.fields as FieldLike[])
      : [];
   const key = relationKey(struct);
   if (struct.type === "query_source") {
      // A source derived from a query reads what the query's base reads.
      const base = (struct as { query?: { structRef?: unknown } }).query
         ?.structRef;
      if (base && typeof base === "object") tablesOf(base as FieldLike, into);
   }
   if (key !== undefined) {
      const columns: Record<string, string> = {};
      for (const field of fields) {
         if (
            typeof field.name === "string" &&
            typeof field.type === "string" &&
            // A view is no column of the table.
            field.type !== "turtle" &&
            field.e === undefined &&
            field.join === undefined
         ) {
            columns[field.name] = field.type;
         }
      }
      into.set(key, { ...into.get(key), ...columns });
   }
   for (const field of fields) {
      if (field.join !== undefined) tablesOf(field, into);
   }
   return into;
}

/**
 * What a struct reads directly, as a record key: `connection:table` for a
 * table, `connection:sql:<select>` for a `.sql()` source; undefined for
 * anything else (a query, whose base is read instead).
 */
function relationKey(struct: FieldLike): string | undefined {
   if (typeof struct.connection !== "string") return undefined;
   if (struct.type === "table" && typeof struct.tablePath === "string") {
      // A table compiled to another address than its reader wrote (an
      // extract's reader, read at its target's generation) is named as
      // written (`credible:orders`): keyed by that name, which survives a
      // lost destination and every new generation.
      const name = (struct as { name?: unknown }).name;
      if (
         typeof name === "string" &&
         name.startsWith(`${struct.connection}:`) &&
         name !== `${struct.connection}:${struct.tablePath}`
      ) {
         return name;
      }
      return `${struct.connection}:${struct.tablePath}`;
   }
   const select = (struct as { selectStr?: unknown }).selectStr;
   if (struct.type === "sql_select" && typeof select === "string") {
      return `${struct.connection}:${SQL_PREFIX}${select}`;
   }
   return undefined;
}

/** The table part of a {@link relationKey} for a `.sql()` source. */
const SQL_PREFIX = "sql:";

/** The sources a model declares or imports, by name. */
function sourcesOf(modelDef: unknown): [string, FieldLike][] {
   const contents = (modelDef as { contents?: Record<string, FieldLike> })
      ?.contents;
   return Object.entries(contents ?? {}).filter(
      ([, def]) => Array.isArray(def?.fields) && def.type !== "query",
   );
}

/** The record of every table the compiled models read. */
export function columnRecordOf(modelDefs: Iterable<unknown>): ColumnRecord {
   const types: ColumnRecord["types"] = {};
   for (const modelDef of modelDefs) {
      for (const [, source] of sourcesOf(modelDef)) {
         for (const [table, columns] of tablesOf(source)) {
            types[table] = { ...types[table], ...columns };
         }
      }
   }
   return { types };
}

/** A table column's key: its table's record key, then the column. */
export function columnKey(table: string, column: string): string {
   return `${table}\u0000${column}`;
}

/** What a drifted table or column refuses, by a definition its version declares. */
export interface DriftRefusal {
   name: string;
   keyword: "source" | "query";
   code: string;
   connection?: string;
   table?: string;
   column?: string;
   /** For a dependent: the refused definition it reads, and how. */
   dependsOn?: string;
   via?: "join" | "extend" | "query";
   /** The definition's declaration, 0-based. */
   at?: { line: number; character: number };
}

/** What the warehouse said of a lost table, as a `load-*` code. */
export function lostTableCode(message: string): string {
   const lower = message.toLowerCase();
   if (UNREADABLE_PHRASES.some((p) => lower.includes(p))) {
      return "load-table-unreadable";
   }
   if (CONNECTION_PHRASES.some((p) => lower.includes(p))) {
      return "load-connection-unavailable";
   }
   return "load-table-missing";
}

const UNREADABLE_PHRASES = [
   "permission denied",
   "access denied",
   "not authorized",
   "insufficient privilege",
   "42501",
   "does not have privilege",
];

const CONNECTION_PHRASES = [
   "password authentication",
   "authentication failed",
   "could not connect",
   "connection refused",
   "econnrefused",
   "unknown database",
   "could not open",
   "extract-destination-unconfigured",
];

/** A compiled definition's location: its file, and the range it spans. */
export interface DeclaredAt {
   url: string;
   range: {
      start: { line: number; character: number };
      end: { line: number; character: number };
   };
}

/** Whether `inner` lies in `outer`'s file and range. */
function within(inner: DeclaredAt, outer: DeclaredAt): boolean {
   const before = (
      a: { line: number; character: number },
      b: { line: number; character: number },
   ) => a.line < b.line || (a.line === b.line && a.character <= b.character);
   return (
      inner.url === outer.url &&
      before(outer.range.start, inner.range.start) &&
      before(inner.range.end, outer.range.end)
   );
}

/** Whether two locations are one: the same file and range. */
function sameRange(a: DeclaredAt, b: DeclaredAt): boolean {
   return (
      a.url === b.url &&
      a.range.start.line === b.range.start.line &&
      a.range.start.character === b.range.start.character &&
      a.range.end.line === b.range.end.line &&
      a.range.end.character === b.range.end.character
   );
}

/** A table path as written, without the quotes a record key keeps. */
function unquoted(table: string): string {
   return /^'.*'$/s.test(table) ? table.slice(1, -1) : table;
}

function declaredIn(def: unknown, modelPath: string): boolean {
   const url = (def as { location?: { url?: string } })?.location?.url;
   if (url === undefined) return true;
   // A notebook's cells compile under the runtime's own URLs.
   if (url.startsWith("internal://")) return modelPath.endsWith(".malloynb");
   return decodeURI(url).endsWith(`/${modelPath}`);
}

function startOf(
   def: unknown,
): { line: number; character: number } | undefined {
   const start = (
      def as {
         location?: { range?: { start?: { line: number; character: number } } };
      }
   )?.location?.range?.start;
   return start ? { line: start.line, character: start.character } : undefined;
}

/** Every `sourceID`-like reference (`sourceID`, `extends`) below `def`, but its own. */
function referencedSourceIDs(def: unknown): Set<string> {
   const out = new Set<string>();
   const own = (def as { sourceID?: unknown })?.sourceID;
   const walk = (node: unknown, top: boolean) => {
      if (Array.isArray(node)) {
         for (const item of node) walk(item, false);
         return;
      }
      if (!node || typeof node !== "object") return;
      const record = node as Record<string, unknown>;
      for (const key of ["sourceID", "extends"]) {
         const value = record[key];
         if (typeof value === "string" && !(top && key === "sourceID")) {
            if (value !== own || key === "extends") out.add(value);
         }
      }
      for (const [key, value] of Object.entries(record)) {
         if (key !== "location") walk(value, false);
      }
   };
   walk(def, true);
   return out;
}

/**
 * The definitions `modelPath` declares that a drifted table or column
 * refuses, read from its compiled IR (a load answered drifted tables from
 * the accepted record, so every definition compiled): one over a table the
 * warehouse lost; one whose own fields, views, joins or filters read a
 * column that changed, or whose gate compares one; and each definition that
 * extends, joins or queries a refused one. The rest serves.
 */
export function driftRefusals(
   modelPath: string,
   modelDef: unknown,
   drift: {
      lost: ReadonlyMap<string, string>;
      changed: ReadonlyMap<string, ReadonlySet<string>>;
      /** Recorded columns a table no longer holds. */
      dropped?: ReadonlyMap<string, ReadonlySet<string>>;
      /** Definitions refused earlier in the load, in any file, by sourceID. */
      refusedIDs?: ReadonlyMap<string, unknown>;
      /** Where each of those is declared, by sourceID. */
      refusedAt?: ReadonlyMap<string, DeclaredAt>;
      /**
       * Columns (`columnKey`) whose collation changed: they refuse only a
       * gate that compares one, never a reader.
       */
      collation?: ReadonlySet<string>;
   },
): DriftRefusal[] {
   const contents =
      (modelDef as { contents?: Record<string, unknown> })?.contents ?? {};
   const refused = new Map<string, DriftRefusal>();
   // Refused definitions by compiled identity: this file's so far, and every
   // earlier file's, so an import's refused source is found by what it is.
   const refusedName = (id: unknown): string | undefined => {
      if (typeof id !== "string") return undefined;
      for (const [name] of refused) {
         if ((contents[name] as { sourceID?: unknown })?.sourceID === id) {
            return name;
         }
      }
      return drift.refusedIDs?.has(id) ? id.split("@")[0] : undefined;
   };
   // Each source a declaration names, as the compiler resolved it.
   const references = (
      ((modelDef as { references?: unknown })?.references ?? []) as {
         type?: unknown;
         location?: DeclaredAt;
         definition?: { location?: DeclaredAt };
      }[]
   ).flatMap((ref) =>
      ref.type === "exploreReference" &&
      ref.location &&
      ref.definition?.location
         ? [{ location: ref.location, definition: ref.definition.location }]
         : [],
   );
   // The refused definition a source extends, by what the compiler kept of
   // the extension: `extends`, the `referenceID` of a bare rename, or a
   // field it inherited, whose location lies in that definition's own.
   const inherited = (def: FieldLike): string | undefined => {
      for (const key of ["extends", "referenceID"]) {
         const name = refusedName((def as Record<string, unknown>)[key]);
         if (name) return name;
      }
      // The nearest first: an earlier file's, then this file's in order,
      // searched from the latest.
      const declarations: [string, DeclaredAt][] = [];
      for (const [id, at] of drift.refusedAt ?? []) {
         declarations.push([refusedName(id) ?? id.split("@")[0], at]);
      }
      for (const [name] of refused) {
         const at = (contents[name] as { location?: DeclaredAt })?.location;
         if (at) declarations.push([name, at]);
      }
      const fields = Array.isArray(def.fields)
         ? (def.fields as FieldLike[])
         : [];
      const placed = fields
         .map((field) => (field as { location?: DeclaredAt }).location)
         .filter((at): at is DeclaredAt => at !== undefined);
      declarations.reverse();
      const byField = declarations.find(([, d]) =>
         placed.some((at) => within(at, d)),
      )?.[0];
      if (byField) return byField;
      // The source it names as its base, as the compiler resolved it: a
      // reference in its declaration that no join of it holds.
      const own = (def as { location?: DeclaredAt }).location;
      if (!own) return undefined;
      const joins = fields
         .filter((f) => f.join !== undefined)
         .map((f) => (f as { location?: DeclaredAt }).location)
         .filter((at): at is DeclaredAt => at !== undefined);
      for (const ref of references) {
         if (!within(ref.location, own)) continue;
         if (joins.some((j) => within(ref.location, j))) continue;
         const base = declarations.find(([, d]) =>
            sameRange(d, ref.definition),
         );
         if (base) return base[0];
      }
      return undefined;
   };
   // In declaration order: Malloy has no forward reference, so a
   // definition's bases and joins are decided before it.
   for (const [name, def] of Object.entries(contents)) {
      if (!declaredIn(def, modelPath)) continue;
      const type = (def as { type?: unknown })?.type;
      if (type === "given" || type === "connection") continue;
      const at = startOf(def);
      const dependent = (dependsOn: string, via: "join" | "extend" | "query") =>
         refused.set(name, {
            name,
            keyword: type === "query" ? "query" : "source",
            // What it reads was refused in a file it imports.
            code: refused.has(dependsOn)
               ? "load-dependency-refused"
               : "load-import-refused",
            dependsOn,
            via,
            ...(at ? { at } : {}),
         });
      if (type === "query") {
         const reads = queryReads(def)
            .map(
               (ref) =>
                  refusedName(ref) ?? (refused.has(ref) ? ref : undefined),
            )
            .find((n) => n !== undefined);
         if (reads) {
            dependent(reads, "query");
            continue;
         }
         // An extract whose destination is lost: nothing can hold it.
         const into = extractInto(def);
         const lost = into
            ? [...drift.lost].find(([key]) =>
                 key.startsWith(`${into.connection}:`),
              )
            : undefined;
         if (into && lost) {
            refused.set(name, {
               name,
               keyword: "query",
               code: lostTableCode(lost[1]),
               connection: into.connection,
               table: into.table,
               ...(at ? { at } : {}),
            });
         }
         continue;
      }
      if (!Array.isArray((def as FieldLike).fields)) continue;
      const source = def as FieldLike;
      // A base it extends that is refused.
      const base = inherited(def as FieldLike);
      if (base) {
         dependent(base, "extend");
         continue;
      }
      // Its own table, lost or changed under it: for a source derived from
      // a query of a table, that table, and what its query reads of it.
      const inline = (def as { query?: { structRef?: unknown } }).query
         ?.structRef;
      const subject =
         source.type === "query_source" && inline && typeof inline === "object"
            ? (inline as FieldLike)
            : source;
      const reads = () =>
         subject === source
            ? readColumns(source)
            : [
                 ...readColumns(subject),
                 ...pipelineColumns(
                    subject,
                    (def as { query?: { pipeline?: unknown } }).query?.pipeline,
                 ),
              ];
      const own = relationKey(subject);
      const viaQuery =
         source.type === "query_source"
            ? refusedName(
                 (
                    (def as { query?: { structRef?: { sourceID?: unknown } } })
                       .query?.structRef as { sourceID?: unknown } | undefined
                 )?.sourceID,
              )
            : undefined;
      if (viaQuery) {
         dependent(viaQuery, "query");
         continue;
      }
      const tables = tablesOf(source);
      const lost =
         own && drift.lost.has(own)
            ? own
            : [...tables.keys()].find((t) => t === own && drift.lost.has(t));
      if (lost) {
         const [connection, ...rest] = lost.split(":");
         refused.set(name, {
            name,
            keyword: "source",
            code: lostTableCode(drift.lost.get(lost)!),
            connection,
            table: unquoted(rest.join(":")),
            ...(at ? { at } : {}),
         });
         continue;
      }
      // A join to a refused definition, or a lost table it joins, refuses
      // nothing here: a query that reads through it is refused when it runs
      // (Model.refusedReached), one that never does answers as healthy.
      // Every drifted column, its own table's or a joined one's: what the
      // source itself declares (its fields, views, join conditions and
      // gates) reads only what it names, so a join it never reads through
      // refuses nothing here (a query that does is refused when it runs,
      // Model.refusedTableRead).
      const changedKeys = new Set<string>();
      const droppedKeys = new Set<string>();
      for (const [kind, into] of [
         [drift.changed, changedKeys],
         [drift.dropped ?? new Map(), droppedKeys],
      ] as const) {
         for (const [table, columns] of kind) {
            for (const column of columns) into.add(columnKey(table, column));
         }
      }
      // A column it reads that its table no longer holds: as the healthy
      // compile would fail (`load-compile-failed`, the column in detail).
      const missing = reads().find((k) => droppedKeys.has(k));
      if (missing) {
         const [table, column] = missing.split("\u0000");
         const [connection, ...rest] = table.split(":");
         refused.set(name, {
            name,
            keyword: "source",
            code: "load-compile-failed",
            connection,
            table: unquoted(rest.join(":")),
            column,
            ...(at ? { at } : {}),
         });
         continue;
      }
      const collation = drift.collation ?? new Set<string>();
      if (changedKeys.size === 0 && collation.size === 0) continue;
      const gated = [...gateComparedColumns(source)].find(
         (k) => changedKeys.has(k) || collation.has(k),
      );
      const read = gated ?? reads().find((k) => changedKeys.has(k));
      if (!read) continue;
      const [table, column] = read.split("\u0000");
      const [connection, ...rest] = table.split(":");
      refused.set(name, {
         name,
         keyword: "source",
         code: gated ? "load-gate-compare-changed" : "load-type-changed",
         connection,
         table: unquoted(rest.join(":")),
         column,
         ...(at ? { at } : {}),
      });
   }
   // A refused definition this file imports and exports by name: refused
   // here too, so a caller its curation lets see it hears this file's 409.
   const exports = (modelDef as { exports?: unknown })?.exports;
   for (const name of Array.isArray(exports) ? exports : []) {
      const def = contents[name];
      if (typeof name !== "string" || refused.has(name)) continue;
      if (def === undefined || declaredIn(def, modelPath)) continue;
      const original = refusedName((def as { sourceID?: unknown }).sourceID);
      if (!original) continue;
      refused.set(name, {
         name,
         keyword: "source",
         code: "load-import-refused",
         dependsOn: original,
      });
   }
   return [...refused.values()];
}

/** The destination a query's `#(extract) into=` names, if it declares one. */
function extractInto(
   def: unknown,
): { connection: string; table: string } | undefined {
   const notes = (
      def as {
         annotations?: {
            notes?: { text?: unknown }[];
            blockNotes?: { text?: unknown }[];
         };
      }
   ).annotations;
   for (const note of [...(notes?.blockNotes ?? []), ...(notes?.notes ?? [])]) {
      if (typeof note.text !== "string" || !isOnRoute(note.text, "extract")) {
         continue;
      }
      const into = /\binto\s*=\s*"([^".]+)\.([^"]+)"/.exec(
         payloadOfNote(note.text),
      );
      if (into) return { connection: into[1], table: into[2] };
   }
   return undefined;
}

/** What a named query reads: its run target's name or identity, and below it. */
function queryReads(def: unknown): string[] {
   const structRef = (def as { structRef?: unknown })?.structRef;
   const out = [...referencedSourceIDs(def)];
   if (typeof structRef === "string") out.push(structRef);
   return out;
}

/**
 * The table columns, by {@link columnKey}, a source's own definitions read:
 * every field path its fields, views, joins and filters reference, and each
 * column it renames, followed to the table column it reaches. Fail closed:
 * a path that cannot be followed reads every column.
 */
function readColumns(source: FieldLike): string[] {
   const keys = new Set<string>();
   const all = () => {
      for (const [table, columns] of tablesOf(source)) {
         for (const column of Object.keys(columns)) {
            keys.add(columnKey(table, column));
         }
      }
   };
   const fields = Array.isArray(source.fields)
      ? (source.fields as FieldLike[])
      : [];
   for (const field of fields) {
      // A renamed column reads the column it renames.
      if (
         typeof field.as === "string" &&
         field.as !== field.name &&
         field.e === undefined &&
         field.join === undefined
      ) {
         const reached = columnsReached(source, [field.as], new Set());
         if (reached) reached.forEach((k) => keys.add(k));
      }
   }
   const paths = fieldReferences({
      ...(source as Record<string, unknown>),
      // A column itself references nothing; its definitions do. A join
      // reads what its `on` reads, never what the joined source declares.
      fields: fields.flatMap((f) =>
         f.join !== undefined
            ? [{ onExpression: (f as { onExpression?: unknown }).onExpression }]
            : f.e !== undefined || f.type === "turtle"
              ? [f]
              : [],
      ),
   });
   for (const path of paths) {
      const reached = columnsReached(source, path, new Set());
      if (reached === undefined) {
         all();
         break;
      }
      reached.forEach((k) => keys.add(k));
   }
   return [...keys];
}

/**
 * The payloads of the gate notes (`#(access_filter)`, `#(authorize)`) a
 * source carries, as the compiler attached them: its statement's notes and
 * its own definition's (`source:\n  #(authorize) …\n  s is …`), in any
 * spelling the registry routes there (a bracket, a block). Read from the
 * compiled source's `annotations` (`blockNotes` the statement's, `notes` its
 * own).
 */
function gatePayloads(source: FieldLike): string[] {
   type Notes = {
      notes?: { text?: unknown }[];
      blockNotes?: { text?: unknown }[];
   };
   const annotation = (source as { annotations?: Notes }).annotations;
   return [...(annotation?.blockNotes ?? []), ...(annotation?.notes ?? [])]
      .flatMap((note) => (typeof note.text === "string" ? [note.text] : []))
      .filter(
         (text) =>
            isOnRoute(text, AUTHORIZE_ROUTE) ||
            isOnRoute(text, ACCESS_FILTER_ROUTE),
      )
      .map((text) => payloadOfNote(text));
}

/** Whether a compiled expression reads a given (or a parameter). */
function readsGiven(expression: unknown): boolean {
   if (Array.isArray(expression)) return expression.some(readsGiven);
   if (!expression || typeof expression !== "object") return false;
   const node = (expression as { node?: unknown }).node;
   if (node === "given" || node === "parameter") return true;
   return Object.values(expression).some(readsGiven);
}

/** A connection as the collation read asks it: its dialect, and a raw read. */
type CollationConnection = Parameters<typeof boundedRows>[0] & {
   dialectName?: string;
};

/**
 * The physical columns, by {@link columnKey}, the gates of `source` compare.
 * Each field a gate expression (`notes`) names is resolved through the
 * compiled IR (a dimension's own expression, a rename to its column, a join
 * by its alias) to the table columns it reads. When that resolution is not
 * complete and certain (a field it cannot follow, a source over `.sql()` or
 * a query, a `where:` in `body` that reads a given beside the gate), every
 * column the source reads, through its whole chain, counts as compared:
 * precise resolution only ever narrows what a change refuses.
 */
export function gateComparedColumns(source: FieldLike): Set<string> {
   const expressions = gatePayloads(source);
   if (expressions.length === 0) return new Set();
   const keys = new Set<string>();
   let complete =
      source.type === "table" &&
      // A `where:` reading a given scopes rows as a gate does.
      !readsGiven((source as { filterList?: unknown }).filterList);
   for (const expression of expressions) {
      for (const path of malloyPaths(expression)) {
         const reached = columnsReached(source, path, new Set());
         if (reached === undefined) complete = false;
         else for (const key of reached) keys.add(key);
      }
   }
   if (complete) return keys;
   const all = new Set<string>();
   for (const [table, columns] of tablesOf(source)) {
      for (const column of Object.keys(columns)) {
         all.add(columnKey(table, column));
      }
   }
   return all;
}

/** Malloy's words a gate expression names that are no field. */
const GATE_WORDS = new Set([
   "and",
   "or",
   "not",
   "in",
   "is",
   "null",
   "true",
   "false",
   "like",
   "ilike",
]);

/**
 * The table columns, by {@link columnKey}, `path` reaches from `struct`, or
 * undefined when it cannot be followed with certainty to a table column.
 * A Malloy word (`in`, `and`) reaches nothing.
 */
function columnsReached(
   struct: FieldLike,
   path: readonly string[],
   seen: Set<unknown>,
): string[] | undefined {
   if (path.length === 1 && GATE_WORDS.has(path[0].toLowerCase())) return [];
   const fields = Array.isArray(struct.fields)
      ? (struct.fields as FieldLike[])
      : [];
   // A join or a renamed column is named by its alias (`as`); its `name`
   // is what it reads.
   const field = fields.find((f) => (f.as ?? f.name) === path[0]);
   if (!field || seen.has(field)) return undefined;
   if (path.length > 1) {
      return field.join !== undefined && field.type === "table"
         ? columnsReached(field, path.slice(1), seen)
         : undefined;
   }
   if (field.e !== undefined) {
      seen.add(field);
      const keys: string[] = [];
      for (const ref of fieldReferences(field.e)) {
         const reached = columnsReached(struct, ref, seen);
         if (reached === undefined) return undefined;
         keys.push(...reached);
      }
      return keys;
   }
   const key = relationKey(struct);
   return struct.type === "table" &&
      key !== undefined &&
      typeof field.name === "string"
      ? [columnKey(key, field.name)]
      : undefined;
}

/**
 * The table columns, by {@link columnKey}, a query pipeline over `struct`
 * reads: each field it references, followed to its column. Fail closed: a
 * path that cannot be followed reads every column.
 */
function pipelineColumns(struct: FieldLike, pipeline: unknown): string[] {
   const paths: string[][] = [];
   const walk = (node: unknown) => {
      if (Array.isArray(node)) {
         node.forEach(walk);
         return;
      }
      if (!node || typeof node !== "object") return;
      const record = node as { type?: unknown; node?: unknown; path?: unknown };
      if (
         (record.type === "fieldref" || record.node === "field") &&
         Array.isArray(record.path)
      ) {
         paths.push(record.path as string[]);
      }
      for (const value of Object.values(node)) walk(value);
   };
   walk(pipeline);
   const keys = new Set<string>();
   for (const path of paths) {
      const reached = columnsReached(struct, path, new Set());
      if (reached === undefined) {
         for (const [table, columns] of tablesOf(struct)) {
            for (const column of Object.keys(columns)) {
               keys.add(columnKey(table, column));
            }
         }
         break;
      }
      reached.forEach((k) => keys.add(k));
   }
   return [...keys];
}

/**
 * What a compiled query's plan reads of its warehouse: the tables its root
 * and the joins it uses (`activeJoins`) read, by record key, and the table
 * columns (`columnKey`) its field paths (`expandedFieldUsage`) reach.
 * `unresolved` holds a table a path reaches but cannot be followed into to a
 * column: the caller treats it as read whole (fail closed).
 */
export function planReads(
   root: unknown,
   fieldPaths: readonly (readonly string[])[],
   joinPaths: readonly (readonly string[])[],
): { tables: Set<string>; columns: Set<string>; unresolved: Set<string> } {
   const tables = new Set<string>();
   const columns = new Set<string>();
   const unresolved = new Set<string>();
   if (!root || typeof root !== "object")
      return { tables, columns, unresolved };
   let base = root as FieldLike;
   const inline = (root as { query?: { structRef?: unknown } }).query
      ?.structRef;
   if (base.type === "query_source" && inline && typeof inline === "object") {
      base = inline as FieldLike;
   }
   const own = relationKey(base);
   if (own) tables.add(own);
   const joinAt = (path: readonly string[]): FieldLike | undefined => {
      let struct: FieldLike | undefined = base;
      for (const step of path) {
         const fields: FieldLike[] = Array.isArray(struct?.fields)
            ? (struct!.fields as FieldLike[])
            : [];
         struct = fields.find(
            (f: FieldLike) => f.join !== undefined && (f.as ?? f.name) === step,
         );
         if (!struct) return undefined;
         const key = relationKey(struct);
         if (key) tables.add(key);
      }
      return struct;
   };
   for (const path of joinPaths) joinAt(path);
   for (const path of fieldPaths) {
      if (path.length === 0) continue;
      const reached = columnsReached(base, path, new Set());
      if (reached) {
         reached.forEach((k) => columns.add(k));
         continue;
      }
      // Into the deepest join the path names, if any, else the root.
      const at = joinAt(path.slice(0, -1)) ?? joinAt(path) ?? base;
      const key = relationKey(at);
      if (key) unresolved.add(key);
   }
   return { tables, columns, unresolved };
}

/** Every field path a compiled expression references. */
function fieldReferences(expression: unknown): string[][] {
   const out: string[][] = [];
   const walk = (node: unknown) => {
      if (Array.isArray(node)) {
         node.forEach(walk);
         return;
      }
      if (!node || typeof node !== "object") return;
      const record = node as { node?: unknown; path?: unknown };
      if (record.node === "field" && Array.isArray(record.path)) {
         out.push(record.path as string[]);
      }
      for (const value of Object.values(node)) walk(value);
   };
   walk(expression);
   return out;
}

/**
 * The tables whose columns the gates of a model's sources compare: only
 * their collations are recorded, since only a gate's comparison refuses on
 * a collation change.
 */
export function gatedTables(modelDef: unknown): string[] {
   const tables = new Set<string>();
   for (const [, source] of sourcesOf(modelDef)) {
      for (const key of gateComparedColumns(source)) {
         tables.add(key.split("\u0000")[0]);
      }
   }
   return [...tables];
}

/**
 * Each column's collation, for every Postgres table among `tables`, read
 * from the catalog (`pg_attribute`, which needs no privilege on the table)
 * in one statement per connection: `null` for a column with none. A
 * connection whose read fails, or on another dialect, is left out, and a
 * load then compares only its types.
 */
export async function readCollations(
   tables: readonly string[],
   types: ColumnRecord["types"],
   lookupConnection: (name: string) => Promise<unknown>,
): Promise<NonNullable<ColumnRecord["collations"]>> {
   const collations: NonNullable<ColumnRecord["collations"]> = {};
   const byConnection = new Map<string, string[]>();
   const selects: { key: string; connectionName: string; select: string }[] =
      [];
   for (const table of new Set(tables)) {
      const [connectionName, ...rest] = table.split(":");
      const name = rest.join(":");
      if (name.startsWith(SQL_PREFIX)) {
         selects.push({
            key: table,
            connectionName,
            select: name.slice(SQL_PREFIX.length),
         });
         continue;
      }
      byConnection.set(connectionName, [
         ...(byConnection.get(connectionName) ?? []),
         name,
      ]);
   }
   for (const { key, connectionName, select } of selects) {
      // Only text has a collation (`COLLATION FOR` refuses any other type).
      const columns = Object.entries(types[key] ?? {})
         .filter(([, type]) => type === "string")
         .map(([column]) => column);
      if (columns.length === 0) continue;
      try {
         const connection = (await lookupConnection(
            connectionName,
         )) as CollationConnection;
         if (connection.dialectName !== "postgres") continue;
         // `COLLATION FOR` reads a column's collation from its type, so a
         // row of NULLs (the outer join, over no rows) still answers it.
         const pairs = columns
            .map(
               (column) =>
                  `'${column.replace(/'/g, "''")}', collation for (q."${column.replace(/"/g, '""')}")`,
            )
            .join(", ");
         const rows = await boundedRows(
            connection,
            `SELECT json_build_object(${pairs}) AS row ` +
               `FROM (SELECT 1) one LEFT JOIN (${select}) q ON false`,
         );
         const row = (rows as Record<string, unknown>[])[0] ?? {};
         collations[key] = Object.fromEntries(
            columns.map((column) => [
               column,
               typeof row[column] === "string" ? (row[column] as string) : null,
            ]),
         );
      } catch {
         // Unread: this source's collations are not compared.
      }
   }
   for (const [connectionName, names] of byConnection) {
      try {
         const connection = (await lookupConnection(
            connectionName,
         )) as CollationConnection;
         if (connection.dialectName !== "postgres") continue;
         const values = names
            .map((name) => `('${name.replace(/'/g, "''")}')`)
            .join(", ");
         // Malloy's Postgres connection reads each row from a `row` column.
         const rows = await boundedRows(
            connection,
            `SELECT json_build_object('table', v.name, 'column', a.attname, 'collation', c.collname) AS row ` +
               `FROM (VALUES ${values}) v(name) ` +
               `JOIN pg_attribute a ON a.attrelid = to_regclass(v.name) AND a.attnum > 0 AND NOT a.attisdropped ` +
               `LEFT JOIN pg_collation c ON c.oid = a.attcollation`,
         );
         for (const row of rows as {
            table?: string;
            column?: string;
            collation?: string;
         }[]) {
            if (
               typeof row?.table !== "string" ||
               typeof row.column !== "string"
            )
               continue;
            const key = `${connectionName}:${row.table}`;
            collations[key] = {
               ...collations[key],
               [row.column]: row.collation ?? null,
            };
         }
      } catch {
         // Unread: this connection's collations are not compared.
      }
   }
   return collations;
}

/**
 * The columns ({@link columnKey}) whose collation `now` (read for the tables
 * the compiled model's gates compare, never for a record's keys) differs
 * from `compared`'s. A column of a table `compared` records collations for,
 * with no collation recorded, counts as changed. A table it records none
 * for is not compared here: {@link completeBaseline} takes it from the load
 * and reports it.
 */
export function collationDrift(
   compared: ColumnRecord | undefined,
   now: ColumnRecord["collations"],
): string[] {
   const changed: string[] = [];
   for (const [table, columns] of Object.entries(now ?? {})) {
      const was = compared?.collations?.[table];
      if (!was) continue;
      for (const [column, collation] of Object.entries(columns)) {
         if (!(column in was) || was[column] !== collation) {
            changed.push(columnKey(table, column));
         }
      }
   }
   return changed;
}

/** Every table a record names, in its types or its collations. */
function recordTables(record: ColumnRecord | undefined): Set<string> {
   return new Set([
      ...Object.keys(record?.types ?? {}),
      ...Object.keys(record?.collations ?? {}),
   ]);
}

/**
 * The record a load compares against, before it reads anything: per table,
 * the stored entry an accepting publish took, else the entry a placement
 * sent, else a stored entry an earlier load read (still `firstLoad`). A
 * placement fills a table the stored record holds only from a load; it never
 * overrides one an accepting publish took. Undefined when neither holds a
 * table: an empty record is no record.
 */
export function combineRecords(
   stored: ColumnRecord | undefined,
   placed: ColumnRecord | undefined,
): ColumnRecord | undefined {
   const storedFirst = new Set(stored?.firstLoad ?? []);
   const types: ColumnRecord["types"] = {};
   const collations: NonNullable<ColumnRecord["collations"]> = {};
   const firstLoad: string[] = [];
   for (const table of new Set([
      ...recordTables(stored),
      ...recordTables(placed),
   ])) {
      const accepted = stored !== undefined && !storedFirst.has(table);
      const from =
         accepted && recordTables(stored).has(table)
            ? stored
            : recordTables(placed).has(table)
              ? placed
              : stored;
      if (from === stored && storedFirst.has(table)) firstLoad.push(table);
      const typed = from?.types?.[table];
      if (typed) types[table] = typed;
      const collated = from?.collations?.[table];
      if (collated) collations[table] = collated;
   }
   if (Object.keys(types).length === 0 && Object.keys(collations).length === 0)
      return undefined;
   return {
      types,
      ...(Object.keys(collations).length > 0 ? { collations } : {}),
      ...(firstLoad.length > 0 ? { firstLoad } : {}),
   };
}

/** A column whose entry a placement's record gives differently from the accepted one. */
export interface RecordConflict {
   table: string;
   column: string;
}

/**
 * Where a placement's record disagrees with the record an accepting publish
 * took, which is immutable: each column of a table both hold whose type or
 * collation differs, or which only one of them holds. The stored record is
 * kept; the disagreement is reported (`column-record-conflict`), never
 * dropped silently.
 */
export function recordConflicts(
   stored: ColumnRecord | undefined,
   placed: ColumnRecord | undefined,
): RecordConflict[] {
   if (!stored || !placed) return [];
   const storedFirst = new Set(stored.firstLoad ?? []);
   const conflicts: RecordConflict[] = [];
   const seen = new Set<string>();
   for (const kind of ["types", "collations"] as const) {
      for (const [table, theirs] of Object.entries(placed[kind] ?? {})) {
         const ours = stored[kind]?.[table];
         if (!ours || storedFirst.has(table)) continue;
         const mine = ours as Record<string, unknown>;
         const sent = theirs as Record<string, unknown>;
         for (const column of new Set([
            ...Object.keys(mine),
            ...Object.keys(sent),
         ])) {
            const key = columnKey(table, column);
            if (seen.has(key)) continue;
            if (
               !(column in mine) ||
               !(column in sent) ||
               mine[column] !== sent[column]
            ) {
               seen.add(key);
               conflicts.push({ table, column });
            }
         }
      }
   }
   return conflicts;
}

/**
 * The baseline a load stores: `compared` ({@link combineRecords}), with each
 * table the compiled model reads that it holds no types or no collations
 * for taken from what this load read (`read`). Each table so taken is
 * `firstLoad`, never silent, unless the load is an accepting publish (a
 * strict publish sent no record), whose own read is the baseline by
 * definition.
 */
export function completeBaseline(
   compared: ColumnRecord | undefined,
   read: ColumnRecord,
   accepting: boolean,
): ColumnRecord {
   const types = { ...(compared?.types ?? {}) };
   const collations = { ...(compared?.collations ?? {}) };
   const firstLoad = new Set(compared?.firstLoad ?? []);
   for (const [table, columns] of Object.entries(read.types)) {
      if (types[table]) continue;
      types[table] = columns;
      if (!accepting) firstLoad.add(table);
   }
   for (const [table, columns] of Object.entries(read.collations ?? {})) {
      if (collations[table]) continue;
      collations[table] = columns;
      if (!accepting) firstLoad.add(table);
   }
   return {
      types,
      ...(Object.keys(collations).length > 0 ? { collations } : {}),
      ...(firstLoad.size > 0 ? { firstLoad: [...firstLoad].sort() } : {}),
   };
}

/** `record` without `tables`, in its types, collations and `firstLoad`. */
export function withoutTables(
   record: ColumnRecord,
   tables: readonly string[],
): ColumnRecord {
   if (tables.length === 0) return record;
   const drop = new Set(tables);
   const keep = <T>(map: Record<string, T>) =>
      Object.fromEntries(Object.entries(map).filter(([t]) => !drop.has(t)));
   const collations = record.collations ? keep(record.collations) : undefined;
   const firstLoad = record.firstLoad?.filter((t) => !drop.has(t));
   return {
      types: keep(record.types),
      ...(collations && Object.keys(collations).length > 0
         ? { collations }
         : {}),
      ...(firstLoad && firstLoad.length > 0 ? { firstLoad } : {}),
   };
}

/**
 * The tables a placement's record names that the version does not declare
 * (`known`: what it read, and what its refused parts read): ignored with a
 * warning (`column-record-unused`), never run.
 */
export function unknownTables(
   placed: ColumnRecord,
   read: ColumnRecord,
   /** Tables known otherwise (`connection:table`): what a refused part read, the stored record's. */
   refusedTables: Iterable<string> = [],
): string[] {
   const known = recordTables(read);
   for (const table of refusedTables) known.add(table);
   return [...recordTables(placed)].filter((table) => !known.has(table));
}

/**
 * A file a version's tree may carry claiming to be its column record. It is
 * never read as one: the package's author writes the tree, so a record there
 * could be stale or forged. A load that finds it ignores it and says so
 * (`column-record-ignored`); a host sends the record in the placement request
 * instead (`columnRecord`).
 */
export const CARRIED_COLUMN_RECORD = "publisher.columns.json";

/** Whether a version's tree carries {@link CARRIED_COLUMN_RECORD}. */
export async function treeCarriesColumnRecord(
   versionPath: string,
): Promise<boolean> {
   const { stat } = await import("fs/promises");
   const { join } = await import("path");
   return stat(join(versionPath, CARRIED_COLUMN_RECORD)).then(
      (found) => found.isFile(),
      () => false,
   );
}

/** `<connection>:<table>`: a connection name, then a non-empty table key. */
const RECORD_KEY = /^[A-Za-z0-9_][A-Za-z0-9_.-]*:\S/;

/**
 * The `columnRecord` a placement request sends, checked: `types` maps each
 * `connection:table` to its columns' Malloy types, `collations` (optional)
 * each to its columns' collation or null. Undefined when absent; throws a
 * message for a 400 when it does not read, or a key is not
 * `<connection>:<table>`. `firstLoad` is the server's own mark: a request
 * sending it is refused. A key is only ever looked up in what the compiled
 * version reads ({@link unknownTables}), never run.
 */
export function placedColumnRecord(value: unknown): ColumnRecord | undefined {
   if (value === undefined || value === null) return undefined;
   const isObject = (v: unknown): v is Record<string, unknown> =>
      typeof v === "object" && v !== null && !Array.isArray(v);
   const mapOf = <T>(
      v: unknown,
      field: string,
      leaf: (x: unknown) => x is T,
   ): Record<string, Record<string, T>> => {
      if (!isObject(v)) {
         throw new Error(`\`columnRecord.${field}\` must be an object.`);
      }
      for (const [table, columns] of Object.entries(v)) {
         if (!RECORD_KEY.test(table)) {
            throw new Error(
               `\`columnRecord.${field}\` key ${JSON.stringify(table.slice(0, 80))} is not \`<connection>:<table>\`.`,
            );
         }
         if (!isObject(columns) || !Object.values(columns).every(leaf)) {
            throw new Error(
               `\`columnRecord.${field}["${table}"]\` must map each column to ${field === "types" ? "a type" : "a collation or null"}.`,
            );
         }
      }
      return v as Record<string, Record<string, T>>;
   };
   if (!isObject(value)) throw new Error("`columnRecord` must be an object.");
   const extra = Object.keys(value).filter(
      (k) => k !== "types" && k !== "collations",
   );
   if (extra.length > 0) {
      throw new Error(
         `\`columnRecord\` takes only \`types\` and \`collations\`, not ${extra.map((k) => `\`${k}\``).join(", ")}.`,
      );
   }
   const types = mapOf(
      value.types,
      "types",
      (x): x is string => typeof x === "string",
   );
   return value.collations === undefined
      ? { types }
      : {
           types,
           collations: mapOf(
              value.collations,
              "collations",
              (x): x is string | null => x === null || typeof x === "string",
           ),
        };
}
