// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The columns a compiled model depends on, per input (docs/inputs.md, §2 and
 * §8): every table, `virtual()` handle and `.sql()` source it reads, with the
 * columns of it that something in the model, or a caller of its published
 * surface, can reach.
 *
 * Read off the compiled `ModelDef`:
 *
 * - every query stage's `expandedFieldUsage` (named queries, views, the query
 *   of a query-shaped source, nests), resolved against the stage's input;
 * - each source's own `where:`, join `on`, and `primary_key`;
 * - the published surface: every field a caller may name on a surfaced source,
 *   after `accept:` and `except:`, through its joins;
 * - each gate's field usage, compiled as a synthetic `where:` (the load's
 *   row-level probe) and handed in as paths per entry point.
 *
 * A field that is an expression resolves through its own field usage to the
 * columns it reads. Two reads are opaque: a `.sql()` source has a
 * whole-output contract (`columns: "all"`), and a raw SQL expression
 * (`sql_number()` and its siblings) or a `%{}` embed widens the relation it
 * reads to all of its columns.
 *
 * Over-approximates by design: a column read by any view, of any source, is
 * in, and a column the walk cannot place widens its relation rather than
 * dropping out. A contract larger than the model needs reports more drift,
 * never less.
 *
 * MALLOY-GAP(unfiled): Malloy's read sets and column lineage as public API
 * (docs/inputs.md, Appendix D, Malloy ask 8) replace this walk.
 *
 * Pure: reads only what it is handed.
 */

import { publisherRouteOf } from "../../core/annotations/annotation_reader";
import { holdsRawSqlExpression } from "./source_reads";
import { annotationTexts } from "./source_root";
import { isRealJoin, JOIN_TYPES } from "./fields";

/** How an input is read: a table path, a `virtual()` handle, or an `.sql()` source. */
export type InputKind = "table" | "virtual" | "sql";

/** One input a model reads, and the columns of it the model depends on. */
export interface InputRead {
   connectionName: string;
   /**
    * The handle it is bound by: the table path for a table, the handle of a
    * `virtual()`, and `sql:<name>` for an `.sql()` source, `<name>` being
    * the compiled source's name, which Malloy derives from its SQL text.
    */
   handle: string;
   kind: InputKind;
   /** The `.sql()` source's SELECT, as compiled. */
   selectStr?: string;
   /** The columns read, by the name the connection reports; `all` for an opaque read. */
   columns: Set<string> | "all";
   /** The model sources that read it, for a finding's subject. */
   sources: Set<string>;
   /**
    * For a `virtual()` handle, the fields its declared type gives it, as
    * compiled: the declared contract.
    */
   declaredFields?: unknown[];
   /**
    * For a `virtual()` handle, the fields one declaration types otherwise
    * than an earlier one: only the first type is in the contract, so the
    * load warns (`load-virtual-type-conflict`).
    */
   typeConflicts?: string[];
   /**
    * For a table, the sources with at least one plain read of it, not
    * through a declared type, `conn.table('t')::T` (Malloy keeps every
    * column and marks those outside `T` `internal`, so the type names its
    * columns on purpose). A source read only through `::T` is not in it.
    */
   plainSources?: Set<string>;
   /**
    * For an `.sql()` source, the columns every compiled struct of it still
    * holds as the SQL answers them: not renamed, dropped, annotated or given
    * an access modifier.
    */
   untouched?: Set<string>;
   /** For an `.sql()` source, the columns something in a model names; `all` when it may name any. */
   named?: Set<string> | "all";
}

/** What counts as the published surface, and the gates' field usage. */
export interface ColumnReadOptions {
   /**
    * The model sources a caller may query, by name: every field of each one
    * is a column read. `all` surfaces every source the model holds.
    */
   surface: ReadonlySet<string> | "all";
   /** Each gated entry point's gate field paths, from its compiled `where:`. */
   gateUsage?: ReadonlyMap<string, readonly (readonly string[])[]>;
}

type Obj = Record<string, unknown>;

/** Deep enough for any real model; a backstop against a cycle the guards miss. */
const MAX_DEPTH = 64;

function isObj(value: unknown): value is Obj {
   return value !== null && typeof value === "object" && !Array.isArray(value);
}

function fieldsOf(struct: Obj): Obj[] {
   return Array.isArray(struct.fields)
      ? (struct.fields as unknown[]).filter(isObj)
      : [];
}

function nameOf(field: Obj): string | undefined {
   const n = field.as ?? field.name;
   return typeof n === "string" ? n : undefined;
}

function usagePaths(summary: unknown): string[][] {
   if (!isObj(summary) || !Array.isArray(summary.fieldUsage)) return [];
   return (summary.fieldUsage as unknown[])
      .filter(isObj)
      .map((u) => u.path)
      .filter(
         (p): p is string[] =>
            Array.isArray(p) &&
            p.length > 0 &&
            p.every((s) => typeof s === "string"),
      );
}

/** The input key of `read`, unique per connection and handle. */
export function inputKey(connectionName: string, handle: string): string {
   return JSON.stringify([connectionName, handle]);
}

/**
 * The key of one read in {@link ColumnReads.inputs}: per connection, kind
 * and handle, so a `conn.table('t')` and a `conn.virtual('t')::T` of the same
 * handle are two inputs, each held to its own contract (docs/inputs.md).
 * They still name one relation, so a refusal is per handle
 * ({@link inputKey}).
 */
export function readKey(
   connectionName: string,
   kind: InputKind,
   handle: string,
): string {
   return JSON.stringify([connectionName, kind, handle]);
}

/**
 * Accumulates the column reads of one or more compiled models into one map,
 * keyed by {@link readKey}.
 */
export class ColumnReads {
   readonly inputs = new Map<string, InputRead>();
   private readonly resolving = new Set<string>();
   /**
    * Each resolution already finished, by struct, as `[source, path]` JSON:
    * a second resolution of it notes nothing new, and a dimension built on
    * the ones before it would otherwise resolve each again on every branch.
    */
   private readonly resolved = new WeakMap<object, Set<string>>();
   private readonly walkedQueries = new WeakSet<object>();
   /** How many field resolutions ran, remembered ones not counted again: a test's visit bound. */
   resolutions = 0;
   private readonly surfaced = new WeakSet<object>();
   private readonly sqlStructs = new WeakSet<object>();
   /** Every annotation text of the models added: a rule names a column in one. */
   private readonly notes = new Set<string>();

   /** Add the reads of one compiled model. */
   addModel(modelDef: unknown, options: ColumnReadOptions): void {
      if (!isObj(modelDef) || !isObj(modelDef.contents)) return;
      const contents = modelDef.contents as Record<string, unknown>;
      const surface = options.surface;
      for (const model of Object.values(modelDef.modelAnnotations ?? {})) {
         if (!isObj(model)) continue;
         for (const text of annotationTexts(model.ownNotes)) {
            this.notes.add(text);
         }
      }
      for (const [name, entry] of Object.entries(contents)) {
         if (!isObj(entry)) continue;
         this.addNotes(entry, 0);
         if (entry.type === "query") {
            this.walkQuery(entry, contents, name, 0);
            continue;
         }
         if (!isSourceStruct(entry)) continue;
         this.walkStruct(entry, contents, name, 0);
         // A surfaced source's every field is a caller's to name; a built
         // one's (#(materialize), #@ persist, a rollup, an extract) its
         // build stores, exported or not.
         if (surface === "all" || surface.has(name) || isBuilt(entry)) {
            this.surface(entry, contents, name, 0);
         }
         if (isBuilt(entry)) this.nameAll(entry, name);
      }
      // A model's anonymous `run:` queries (a notebook cell's, a report's).
      for (const query of Array.isArray(modelDef.queryList)
         ? (modelDef.queryList as unknown[]).filter(isObj)
         : []) {
         const ref = query.structRef;
         const name =
            typeof ref === "string"
               ? ref
               : isObj(ref) && typeof ref.as === "string"
                 ? ref.as
                 : "query";
         this.walkQuery(query, contents, name, 0);
      }
      for (const [name, paths] of options.gateUsage ?? []) {
         const struct = contents[name];
         if (!isObj(struct) || !isSourceStruct(struct)) continue;
         for (const p of paths) this.resolve(struct, [...p], contents, name, 0);
      }
   }

   /**
    * Add the reads of one source of a compiled model, by name: its own
    * reads (its filters, joins, key, views and query) and every field of
    * it, as a build of it stores. A named query adds its query's reads.
    * Nothing else of the model is walked.
    */
   addSource(modelDef: unknown, name: string): void {
      if (!isObj(modelDef) || !isObj(modelDef.contents)) return;
      const contents = modelDef.contents as Record<string, unknown>;
      const entry = contents[name];
      if (!isObj(entry)) return;
      if (entry.type === "query") {
         this.walkQuery(entry, contents, name, 0);
         return;
      }
      if (!isSourceStruct(entry)) return;
      this.walkStruct(entry, contents, name, 0);
      this.surface(entry, contents, name, 0);
   }

   /**
    * The columns of the `.sql()` input `read` that no model added names in
    * any way: every struct of it holds them as the SQL answers them, no
    * field, filter, join, gate or query reads them, no build stores them,
    * and no annotation's text holds their name. Only names that are not an
    * identifier, as an expression's generated name is not.
    */
   unnamedColumns(read: InputRead): string[] {
      const { named, untouched } = read;
      if (read.kind !== "sql" || named === "all" || !untouched) return [];
      const candidates = [...untouched].filter(
         (n) => !/^\w+$/.test(n) && !named?.has(n),
      );
      if (candidates.length === 0) return [];
      // A note quotes and escapes a name its own way.
      const bare = (text: string) => text.replace(/[\\`]/g, "");
      const notes = [...this.notes].map(bare);
      return candidates.filter((n) => !notes.some((t) => t.includes(bare(n))));
   }

   /** Keep the annotation texts of `entry`, its fields and its joins' fields. */
   private addNotes(entry: Obj, depth: number): void {
      for (const text of annotationTexts(entry.annotations)) {
         this.notes.add(text);
      }
      if (depth > MAX_DEPTH) return;
      for (const field of fieldsOf(entry)) this.addNotes(field, depth + 1);
   }

   /** Note that a build stores `struct` whole: every column of it is named. */
   private nameAll(struct: Obj, sourceName: string, depth = 0): void {
      if (depth > MAX_DEPTH) return;
      if (struct.type === "sql_select") {
         const read = this.relationOf(struct, sourceName);
         if (read) read.named = "all";
      }
      for (const member of membersOf(struct)) {
         this.nameAll(member, sourceName, depth + 1);
      }
      for (const field of fieldsOf(struct)) {
         if (isRealJoin(field)) this.nameAll(field, sourceName, depth + 1);
      }
   }

   /** The input a relation struct is, created on first sight; undefined for a non-relation. */
   private relationOf(struct: Obj, sourceName: string): InputRead | undefined {
      const connectionName = struct.connection;
      if (typeof connectionName !== "string") return undefined;
      let handle: string | undefined;
      let kind: InputKind;
      switch (struct.type) {
         case "table":
            if (typeof struct.tablePath !== "string") return undefined;
            handle = struct.tablePath;
            kind = "table";
            break;
         case "virtual":
            if (typeof struct.name !== "string") return undefined;
            handle = struct.name;
            kind = "virtual";
            break;
         case "sql_select":
            if (typeof struct.name !== "string") return undefined;
            handle = `sql:${struct.name}`;
            kind = "sql";
            break;
         default:
            return undefined;
      }
      const key = readKey(connectionName, kind, handle);
      let read = this.inputs.get(key);
      if (!read) {
         read = {
            connectionName,
            handle,
            kind,
            // A `.sql()` source's contract is its whole output.
            columns: kind === "sql" ? "all" : new Set(),
            sources: new Set(),
            ...(kind === "sql" && typeof struct.selectStr === "string"
               ? { selectStr: struct.selectStr }
               : {}),
            ...(kind === "virtual"
               ? {
                    declaredFields: fieldsOf(struct).filter(
                       (f) => f.e === undefined && !isRealJoin(f),
                    ),
                 }
               : {}),
         };
         this.inputs.set(key, read);
      } else if (read.kind === "virtual" && read.declaredFields) {
         // Another declaration of the same handle: every field any of them
         // declares is checked.
         const known = new Map(
            read.declaredFields.map((f) => [nameOf(f as Obj), f as Obj]),
         );
         for (const f of fieldsOf(struct)) {
            if (f.e !== undefined || isRealJoin(f)) continue;
            const earlier = known.get(nameOf(f));
            if (!earlier) {
               read.declaredFields.push(f);
               known.set(nameOf(f), f);
            } else {
               const name = nameOf(f);
               if (
                  name !== undefined &&
                  declaredType(earlier) !== declaredType(f) &&
                  !read.typeConflicts?.includes(name)
               ) {
                  (read.typeConflicts ??= []).push(name);
               }
            }
         }
      }
      read.sources.add(sourceName);
      if (kind === "sql" && !this.sqlStructs.has(struct)) {
         this.sqlStructs.add(struct);
         const held = fieldsOf(struct).filter(isUntouchedColumn).map(nameOf);
         const before = read.untouched;
         read.untouched = new Set(
            held.filter(
               (n): n is string => n !== undefined && before?.has(n) !== false,
            ),
         );
      }
      if (kind === "table" && !isTypedTable(struct)) {
         (read.plainSources ??= new Set()).add(sourceName);
      }
      return read;
   }

   /** Note column `column` of relation struct `struct`; a composite notes it on each member that has it. */
   private noteColumn(struct: Obj, column: string, sourceName: string): void {
      if (struct.type === "composite") {
         for (const member of membersOf(struct)) {
            if (fieldsOf(member).some((f) => nameOf(f) === column)) {
               this.noteColumn(member, column, sourceName);
            }
         }
         return;
      }
      const read = this.relationOf(struct, sourceName);
      if (!read || (read.columns === "all" && read.kind !== "sql")) return;
      // A renamed column is read by its own name, which `name` keeps.
      const field = fieldsOf(struct).find((f) => nameOf(f) === column);
      const physical =
         field && typeof field.name === "string" ? field.name : column;
      if (read.columns !== "all") read.columns.add(physical);
      if (read.kind === "sql" && read.named !== "all") {
         read.named = (read.named ?? new Set()).add(physical);
      }
   }

   /** Widen every relation `struct` is rooted on to all of its columns. */
   private widen(struct: Obj, sourceName: string, depth: number): void {
      if (depth > MAX_DEPTH) return;
      if (struct.type === "composite") {
         for (const m of membersOf(struct))
            this.widen(m, sourceName, depth + 1);
         return;
      }
      if (struct.type === "query_source" && isObj(struct.query)) {
         const input = queryInput(struct.query, undefined);
         if (input) this.widen(input, sourceName, depth + 1);
         return;
      }
      const read = this.relationOf(struct, sourceName);
      if (!read) return;
      read.columns = "all";
      if (read.kind === "sql") read.named = "all";
   }

   /**
    * Widen every relation a query embedded as SQL text reads: its input, the
    * joins it has, and the joins each stage's `extend:` adds. The embed's
    * SQL is opaque, so which of their columns it reads is not known.
    */
   private widenQuery(
      query: Obj,
      contents: Record<string, unknown>,
      sourceName: string,
      depth: number,
   ): void {
      if (depth > MAX_DEPTH) return;
      const input = queryInput(query, contents);
      if (input) this.widenWithJoins(input, sourceName, depth + 1);
      for (const stage of Array.isArray(query.pipeline)
         ? (query.pipeline as unknown[]).filter(isObj)
         : []) {
         for (const join of Array.isArray(stage.extendSource)
            ? (stage.extendSource as unknown[]).filter(isObj).filter(isRealJoin)
            : []) {
            this.widenWithJoins(join, sourceName, depth + 1);
         }
      }
   }

   /** Widen `struct` and every join it has, through their joins. */
   private widenWithJoins(
      struct: Obj,
      sourceName: string,
      depth: number,
   ): void {
      if (depth > MAX_DEPTH) return;
      this.widen(struct, sourceName, depth + 1);
      for (const field of fieldsOf(struct)) {
         if (isRealJoin(field))
            this.widenWithJoins(field, sourceName, depth + 1);
      }
   }

   /**
    * Resolve one field path against `struct`, noting the columns it reaches:
    * through joins, into the column a record or array member lives in, and
    * through an expression's own field usage.
    */
   private resolve(
      struct: Obj,
      path: string[],
      contents: Record<string, unknown>,
      sourceName: string,
      depth: number,
   ): void {
      if (path.length === 0) return;
      if (depth > MAX_DEPTH) {
         // A chain past the limit is kept conservatively: its relation and
         // every relation it joins are read whole, since the rest of the
         // chain may reach any of them.
         this.widenWithJoins(struct, sourceName, 0);
         return;
      }
      // Remembered even when a branch was cut at the depth limit: a cut
      // widens its relation and its joins, so what it noted covers the whole
      // resolution, at any depth it is needed again.
      const key = JSON.stringify([sourceName, path]);
      let done = this.resolved.get(struct);
      if (done?.has(key)) return;
      this.resolveOnce(struct, path, contents, sourceName, depth);
      // After the resolution, so the cycle guard still sees a field that
      // reaches itself.
      if (!done) this.resolved.set(struct, (done = new Set()));
      done.add(key);
   }

   /** {@link resolve}, not remembered. */
   private resolveOnce(
      struct: Obj,
      path: string[],
      contents: Record<string, unknown>,
      sourceName: string,
      depth: number,
   ): void {
      this.resolutions++;
      let at = struct;
      for (let i = 0; i < path.length; i++) {
         if (at.type === "query_source") {
            // A field of a query's output: the query's own reads cover it.
            if (isObj(at.query)) {
               this.walkQuery(at.query, contents, sourceName, depth + 1);
            }
            return;
         }
         const field = fieldsOf(at).find((f) => nameOf(f) === path[i]);
         if (!field) {
            // Not a declared field of this relation (an output a later stage
            // reads, or a shape this walk does not know): widen rather than
            // drop it.
            if (i === 0 && isRelation(at))
               this.widen(at, sourceName, depth + 1);
            return;
         }
         if (isRealJoin(field)) {
            at = field;
            continue;
         }
         if (field.e !== undefined) {
            if (isObj(field.e) && field.e.node === "compositeField") {
               // A composite's field names itself: each member that has it
               // reads it, as that member defines it.
               for (const member of membersOf(at)) {
                  if (fieldsOf(member).some((f) => nameOf(f) === path[i])) {
                     this.resolve(
                        member,
                        path.slice(i),
                        contents,
                        sourceName,
                        depth + 1,
                     );
                  }
               }
               return;
            }
            if (holdsRawSqlExpression(field.e)) {
               // Raw SQL may read any column of its relation; what it names
               // through a join is read too.
               this.widen(at, sourceName, depth + 1);
               this.resolveJoinedUsage(
                  at,
                  field.refSummary,
                  contents,
                  sourceName,
                  depth,
               );
               return;
            }
            const guard = JSON.stringify([sourceName, path.slice(0, i + 1)]);
            if (this.resolving.has(guard)) {
               // A field that reaches itself: widen rather than drop it.
               this.widen(at, sourceName, depth + 1);
               return;
            }
            this.resolving.add(guard);
            try {
               for (const p of usagePaths(field.refSummary)) {
                  this.resolve(at, p, contents, sourceName, depth + 1);
               }
            } finally {
               this.resolving.delete(guard);
            }
            return;
         }
         // A column: a scalar, or a record or array whose member is named
         // further down the path; the column is the top-level name.
         this.noteColumn(at, path[i], sourceName);
         return;
      }
      // The path ends on a join: reading a join itself reads its key.
      this.noteKey(at, contents, sourceName, depth + 1);
   }

   /**
    * The paths a raw SQL expression's usage names through a join, resolved:
    * the expression's own relation is widened by the caller, and a joined
    * column it names (`${cc.spare}`) is read as well.
    */
   private resolveJoinedUsage(
      struct: Obj,
      summary: unknown,
      contents: Record<string, unknown>,
      sourceName: string,
      depth: number,
   ): void {
      for (const p of usagePaths(summary)) {
         if (p.length > 1)
            this.resolve(struct, p, contents, sourceName, depth + 1);
      }
   }

   private noteKey(
      struct: Obj,
      contents: Record<string, unknown>,
      sourceName: string,
      depth: number,
   ): void {
      if (typeof struct.primaryKey === "string") {
         this.resolve(struct, [struct.primaryKey], contents, sourceName, depth);
      }
   }

   /** A source's own reads: its views, filters, join conditions, key and query. */
   private walkStruct(
      struct: Obj,
      contents: Record<string, unknown>,
      sourceName: string,
      depth: number,
   ): void {
      if (depth > MAX_DEPTH) return;
      // A source reads its relation even when nothing names a column of it
      // (a `count()`): the table must exist.
      if (isRelation(struct)) this.relationOf(struct, sourceName);
      if (struct.type === "query_source" && isObj(struct.query)) {
         this.walkQuery(struct.query, contents, sourceName, depth + 1);
      }
      if (struct.type === "composite") {
         for (const m of membersOf(struct)) {
            this.walkStruct(m, contents, sourceName, depth + 1);
         }
      }
      if (struct.type === "sql_select") {
         // Every relation a `%{}` embed reads is read whole.
         for (const segment of Array.isArray(struct.selectSegments)
            ? struct.selectSegments
            : []) {
            if (!isObj(segment)) continue;
            if (isSourceStruct(segment))
               this.widen(segment, sourceName, depth + 1);
            else if (segment.type === "query") {
               this.widenQuery(segment, contents, sourceName, depth + 1);
            }
         }
      }
      for (const filter of Array.isArray(struct.filterList)
         ? (struct.filterList as unknown[]).filter(isObj)
         : []) {
         if (holdsRawSqlExpression(filter.e)) {
            this.widen(struct, sourceName, depth + 1);
            this.resolveJoinedUsage(
               struct,
               filter.refSummary,
               contents,
               sourceName,
               depth,
            );
            continue;
         }
         for (const p of usagePaths(filter.refSummary)) {
            this.resolve(struct, p, contents, sourceName, depth + 1);
         }
      }
      if (typeof struct.primaryKey === "string") {
         this.resolve(
            struct,
            [struct.primaryKey],
            contents,
            sourceName,
            depth + 1,
         );
      }
      for (const field of fieldsOf(struct)) {
         if (field.type === "turtle") {
            this.walkPipeline(
               field.pipeline,
               struct,
               contents,
               sourceName,
               depth + 1,
            );
         } else if (isRealJoin(field)) {
            for (const p of usagePaths(field.refSummary)) {
               this.resolve(struct, p, contents, sourceName, depth + 1);
            }
            if (holdsRawSqlExpression(field.onExpression)) {
               this.widen(struct, sourceName, depth + 1);
               this.widen(field, sourceName, depth + 1);
            }
            this.walkStruct(field, contents, sourceName, depth + 1);
         }
      }
   }

   /** Every field a caller may name on a surfaced source, through its joins. */
   private surface(
      struct: Obj,
      contents: Record<string, unknown>,
      sourceName: string,
      depth: number,
   ): void {
      if (depth > MAX_DEPTH || this.surfaced.has(struct)) return;
      this.surfaced.add(struct);
      for (const field of fieldsOf(struct)) {
         // Every field, private ones included: a caller may re-expose an
         // internal one, and a build (`#(materialize)`, `#@ persist`) stores
         // a private one. Over-approximating reports more drift, never less.
         const name = nameOf(field);
         if (name === undefined || field.type === "turtle") continue;
         if (isRealJoin(field)) {
            this.surface(field, contents, sourceName, depth + 1);
            continue;
         }
         if (struct.type === "sql_select" && field.e === undefined) {
            // Its contract holds every column; being there is not being named.
            this.relationOf(struct, sourceName);
            continue;
         }
         this.resolve(struct, [name], contents, sourceName, depth + 1);
      }
   }

   private walkQuery(
      query: Obj,
      contents: Record<string, unknown>,
      sourceName: string,
      depth: number,
   ): void {
      if (depth > MAX_DEPTH || this.walkedQueries.has(query)) return;
      this.walkedQueries.add(query);
      const input = queryInput(query, contents);
      if (!input) return;
      this.walkStruct(input, contents, sourceName, depth + 1);
      this.walkPipeline(query.pipeline, input, contents, sourceName, depth + 1);
   }

   /**
    * The stages of a pipeline over `input`: the first reads `input`, the rest
    * the output before them, which holds no relation, plus whatever each
    * stage's `extend:` joins in.
    */
   private walkPipeline(
      pipeline: unknown,
      input: Obj,
      contents: Record<string, unknown>,
      sourceName: string,
      depth: number,
   ): void {
      if (!Array.isArray(pipeline) || depth > MAX_DEPTH) return;
      pipeline.forEach((stage, index) => {
         if (!isObj(stage)) return;
         this.walkStage(
            stage,
            index === 0 ? input : {},
            contents,
            sourceName,
            depth,
         );
      });
   }

   /** One stage over `input`, the pipeline's input or a prior stage's output (`{}`). */
   private walkStage(
      stage: Obj,
      input: Obj,
      contents: Record<string, unknown>,
      sourceName: string,
      depth: number,
   ): void {
      const extendSource = Array.isArray(stage.extendSource)
         ? (stage.extendSource as unknown[])
         : [];
      const extended: Obj = extendSource.length
         ? { ...input, fields: [...fieldsOf(input), ...extendSource] }
         : input;
      // A join the stage adds reads its own relation, filters, key and `on`.
      for (const join of extendSource.filter(isObj).filter(isRealJoin)) {
         for (const p of usagePaths(join.refSummary)) {
            this.resolve(extended, p, contents, sourceName, depth + 1);
         }
         if (holdsRawSqlExpression(join.onExpression)) {
            this.widen(join, sourceName, depth + 1);
         }
         this.walkStruct(join, contents, sourceName, depth + 1);
      }
      if (holdsRawSqlExpression(stage)) {
         this.widen(input, sourceName, depth + 1);
         for (const join of extendSource.filter(isObj).filter(isRealJoin)) {
            this.widen(join, sourceName, depth + 1);
         }
      }
      // A stage compiled as a query records its expanded usage; a view
      // declared on a source records its own, which `resolve` expands.
      const usage = Array.isArray(stage.expandedFieldUsage)
         ? usagePaths({ fieldUsage: stage.expandedFieldUsage })
         : isObj(stage.refSummary)
           ? [
                ...usagePaths(stage.refSummary),
                ...(Array.isArray(stage.filterList)
                   ? (stage.filterList as unknown[])
                        .filter(isObj)
                        .flatMap((f) => usagePaths(f.refSummary))
                   : []),
             ]
           : undefined;
      if (usage === undefined) {
         // No usage recorded: the stage may read anything its input has.
         this.surface(extended, contents, sourceName, depth + 1);
      } else {
         for (const p of usage) {
            this.resolve(extended, p, contents, sourceName, depth + 1);
         }
      }
      // A nested view's stages are recorded on the stage; walk them too.
      for (const qf of Array.isArray(stage.queryFields)
         ? (stage.queryFields as unknown[]).filter(isObj)
         : []) {
         if (qf.type === "turtle") {
            this.walkPipeline(
               qf.pipeline,
               extended,
               contents,
               sourceName,
               depth + 1,
            );
         }
      }
   }
}

/** The routes a build reads a source's every column for. */
const BUILD_ROUTES = new Set(["materialize", "rollup", "extract", "@"]);

/** Whether `field` is a column of its relation just as the relation answers it. */
function isUntouchedColumn(field: Obj): boolean {
   return (
      field.e === undefined &&
      !isRealJoin(field) &&
      field.type !== "turtle" &&
      (field.as === undefined || field.as === field.name) &&
      field.accessModifier === undefined &&
      annotationTexts(field.annotations).length === 0
   );
}

/** Whether `struct` carries a note a build is declared by. */
function isBuilt(struct: Obj): boolean {
   return annotationTexts(struct.annotations).some((text) => {
      const route = publisherRouteOf(text);
      return route !== undefined && BUILD_ROUTES.has(route);
   });
}

function isSourceStruct(entry: Obj): boolean {
   return (
      typeof entry.type === "string" &&
      JOIN_TYPES.has(entry.type) &&
      Array.isArray(entry.fields)
   );
}

function isRelation(struct: Obj): boolean {
   return (
      struct.type === "table" ||
      struct.type === "virtual" ||
      struct.type === "sql_select"
   );
}

function membersOf(struct: Obj): Obj[] {
   return Array.isArray(struct.sources)
      ? (struct.sources as unknown[]).filter(isObj)
      : [];
}

/** A query's input struct: a composite's resolved member, its struct, or the named source. */
function queryInput(
   query: Obj,
   contents: Record<string, unknown> | undefined,
): Obj | undefined {
   const input = query.compositeResolvedSourceDef ?? query.structRef;
   if (isObj(input)) return input;
   if (typeof input === "string" && contents) {
      const named = contents[input];
      return isObj(named) ? named : undefined;
   }
   return undefined;
}

/**
 * Whether a table struct was read through a declared type
 * (`conn.table('t')::T`): one of its columns is `internal`, which only a
 * `::T` (or an author's own `internal:` on a column) marks; `accept:` and
 * `except:` drop a column instead. An `internal:` column reads as typed
 * too, which only ever withholds the added-column report.
 */
function isTypedTable(struct: Obj): boolean {
   return fieldsOf(struct).some(
      (f) => f.e === undefined && f.accessModifier === "internal",
   );
}

/** A declared field's type, as text, to tell two declarations of it apart. */
function declaredType(field: Obj): string {
   return JSON.stringify([
      field.type,
      field.numberType,
      field.rawType,
      isObj(field.elementTypeDef) ? field.elementTypeDef.type : undefined,
   ]);
}
